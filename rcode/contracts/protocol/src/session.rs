//! Session storage/control and subagent spawning service contracts.
//!
//! Spec: PROTO-API-06, PROTO-API-12, PROTO-DEC-03

use crate::{
    child_history_prefix, AgentId, AgentMailboxMessage, AgentRecovery, ContextMode, DataEntry,
    DataExpectation, DataMutationOutcome, DataNamespace, DialogMessage, MailboxPushOutcome,
    ModelSpec, PrivateToolResult, SessionDataOwner, SessionId, SessionMeta, SessionPromptCache,
    StatusPaths,
    ThinkingLevel, TokenMeasurements, TokenUsage, ToolPresentationDetail, ToolPresentationPage,
    ToolResultDisplay, TurnCompletionStatus, TurnId, SubagentSummary, SubagentView,
    TurnDisplayAnchor, WorkspacePolicy,
};
use crate::{
    MoveOutcome, OperationContext, OperationResult, TurnCompletedEvent, WorkspaceStorageEntry,
};
use rcode_core::{CoreError, CoreResult, Scope, ScopeId};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Default number of records returned by a turn-metrics page.
pub const TURN_METRICS_PAGE_DEFAULT_LIMIT: usize = 32;
/// Maximum number of records returned by a turn-metrics page.
pub const TURN_METRICS_PAGE_MAX_LIMIT: usize = 64;

/// Reserved session metadata for durable virtual-provider affinity (`PROTO-API-05`).
pub const PROVIDER_ROUTES_KEY: &str = "provider_routes_v1";

/// Decode the complete authoritative route preference set.
pub fn route_preferences(meta: &SessionMeta) -> CoreResult<Vec<crate::RoutePreference>> {
    let preferences: Vec<crate::RoutePreference> = match meta.extra.get(PROVIDER_ROUTES_KEY) {
        None => Vec::new(),
        Some(value) => serde_json::from_value(value.clone())
            .map_err(|_| CoreError::Config("invalid stored route preferences".to_string()))?,
    };
    let mut keys = std::collections::HashSet::new();
    if preferences.iter().any(|p| !keys.insert((&p.group, &p.model))) {
        return Err(CoreError::Config("duplicate stored route preference".to_string()));
    }
    Ok(preferences)
}

/// Apply one key-scoped compare-and-patch to a private metadata candidate.
pub fn patch_route_preference(
    meta: &mut SessionMeta,
    expected: Option<&crate::RoutePreference>,
    replacement: &crate::RoutePreference,
) -> CoreResult<bool> {
    let mut preferences = route_preferences(meta)?;
    let index = preferences.iter().position(|p| p.group == replacement.group && p.model == replacement.model);
    if index.map(|i| &preferences[i]) != expected {
        return Ok(false);
    }
    if expected == Some(replacement) {
        return Ok(true);
    }
    if let Some(index) = index {
        preferences[index] = replacement.clone();
    } else {
        preferences.push(replacement.clone());
    }
    meta.extra.insert(PROVIDER_ROUTES_KEY.to_string(), serde_json::to_value(preferences)
        .map_err(|_| CoreError::Config("invalid route preferences".to_string()))?);
    Ok(true)
}

/// Restore a just-written binding after a cutover became stale under the same lease.
pub fn restore_route_preference(meta: &mut SessionMeta, expected: &crate::RoutePreference, replacement: Option<&crate::RoutePreference>) -> CoreResult<bool> {
    if let Some(replacement) = replacement {
        return patch_route_preference(meta, Some(expected), replacement);
    }
    let mut preferences = route_preferences(meta)?;
    let Some(index) = preferences.iter().position(|p| p.group == expected.group && p.model == expected.model) else { return Ok(false); };
    if &preferences[index] != expected { return Ok(false); }
    preferences.remove(index);
    if preferences.is_empty() { meta.extra.remove(PROVIDER_ROUTES_KEY); }
    else {
        meta.extra.insert(PROVIDER_ROUTES_KEY.to_string(), serde_json::to_value(preferences)
            .map_err(|_| CoreError::Config("invalid route preferences".to_string()))?);
    }
    Ok(true)
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// A normalized count with per-dimension response coverage.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnMetricCount {
    pub known_sum: u64,
    pub reported_responses: u64,
    pub overflowed: bool,
}

impl TurnMetricCount {
    fn observe(&mut self, value: u64) {
        match self.known_sum.checked_add(value) {
            Some(sum) => self.known_sum = sum,
            None => {
                self.known_sum = u64::MAX;
                self.overflowed = true;
            }
        }
        match self.reported_responses.checked_add(1) {
            Some(count) => self.reported_responses = count,
            None => {
                self.reported_responses = u64::MAX;
                self.overflowed = true;
            }
        }
    }

    fn merge(&mut self, other: &Self) {
        match self.known_sum.checked_add(other.known_sum) {
            Some(sum) => self.known_sum = sum,
            None => {
                self.known_sum = u64::MAX;
                self.overflowed = true;
            }
        }
        match self.reported_responses.checked_add(other.reported_responses) {
            Some(count) => self.reported_responses = count,
            None => {
                self.reported_responses = u64::MAX;
                self.overflowed = true;
            }
        }
        self.overflowed |= other.overflowed;
    }

    fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}


/// Paired output-token and elapsed-stream-time totals for responses with both measurements.
///
/// `reported_responses` counts only pairs with positive measured output and stream duration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnStreamOutputMetrics {
    pub output_tokens: u64,
    pub duration_ns: u64,
    pub reported_responses: u64,
    pub overflowed: bool,
}

impl TurnStreamOutputMetrics {

    fn merge(&mut self, other: &Self) {
        match self.output_tokens.checked_add(other.output_tokens) {
            Some(sum) => self.output_tokens = sum,
            None => {
                self.output_tokens = u64::MAX;
                self.overflowed = true;
            }
        }
        match self.duration_ns.checked_add(other.duration_ns) {
            Some(sum) => self.duration_ns = sum,
            None => {
                self.duration_ns = u64::MAX;
                self.overflowed = true;
            }
        }
        match self.reported_responses.checked_add(other.reported_responses) {
            Some(count) => self.reported_responses = count,
            None => {
                self.reported_responses = u64::MAX;
                self.overflowed = true;
            }
        }
        self.overflowed |= other.overflowed;
    }
}

/// Paired output-token and successful streamed-request duration totals for responses with both
/// measurements.
///
/// `reported_responses` counts only pairs with positive output tokens and request duration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnRequestOutputMetrics {
    pub output_tokens: u64,
    pub duration_ns: u64,
    pub reported_responses: u64,
    pub overflowed: bool,
}

impl TurnRequestOutputMetrics {
    fn observe(&mut self, output_tokens: u64, duration_ns: NonZeroU64) {
        match self.output_tokens.checked_add(output_tokens) {
            Some(sum) => self.output_tokens = sum,
            None => {
                self.output_tokens = u64::MAX;
                self.overflowed = true;
            }
        }
        match self.duration_ns.checked_add(duration_ns.get()) {
            Some(sum) => self.duration_ns = sum,
            None => {
                self.duration_ns = u64::MAX;
                self.overflowed = true;
            }
        }
        match self.reported_responses.checked_add(1) {
            Some(count) => self.reported_responses = count,
            None => {
                self.reported_responses = u64::MAX;
                self.overflowed = true;
            }
        }
    }

    fn merge(&mut self, other: &Self) {
        match self.output_tokens.checked_add(other.output_tokens) {
            Some(sum) => self.output_tokens = sum,
            None => {
                self.output_tokens = u64::MAX;
                self.overflowed = true;
            }
        }
        match self.duration_ns.checked_add(other.duration_ns) {
            Some(sum) => self.duration_ns = sum,
            None => {
                self.duration_ns = u64::MAX;
                self.overflowed = true;
            }
        }
        match self.reported_responses.checked_add(other.reported_responses) {
            Some(count) => self.reported_responses = count,
            None => {
                self.reported_responses = u64::MAX;
                self.overflowed = true;
            }
        }
        self.overflowed |= other.overflowed;
    }
}


/// Paired input-token and cache-read totals for responses reporting both dimensions.
///
/// `reported_responses` counts only pairs where cache reads do not exceed normalized input.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnCacheUsage {
    pub input_tokens: u64,
    pub cache_read_input_tokens: u64,
    pub reported_responses: u64,
    pub overflowed: bool,
}

impl TurnCacheUsage {
    fn observe(&mut self, input_tokens: u64, cache_read_input_tokens: u64) {
        match self.input_tokens.checked_add(input_tokens) {
            Some(sum) => self.input_tokens = sum,
            None => {
                self.input_tokens = u64::MAX;
                self.overflowed = true;
            }
        }
        match self
            .cache_read_input_tokens
            .checked_add(cache_read_input_tokens)
        {
            Some(sum) => self.cache_read_input_tokens = sum,
            None => {
                self.cache_read_input_tokens = u64::MAX;
                self.overflowed = true;
            }
        }
        match self.reported_responses.checked_add(1) {
            Some(count) => self.reported_responses = count,
            None => {
                self.reported_responses = u64::MAX;
                self.overflowed = true;
            }
        }
    }

    fn merge(&mut self, other: &Self) {
        match self.input_tokens.checked_add(other.input_tokens) {
            Some(sum) => self.input_tokens = sum,
            None => {
                self.input_tokens = u64::MAX;
                self.overflowed = true;
            }
        }
        match self
            .cache_read_input_tokens
            .checked_add(other.cache_read_input_tokens)
        {
            Some(sum) => self.cache_read_input_tokens = sum,
            None => {
                self.cache_read_input_tokens = u64::MAX;
                self.overflowed = true;
            }
        }
        match self.reported_responses.checked_add(other.reported_responses) {
            Some(count) => self.reported_responses = count,
            None => {
                self.reported_responses = u64::MAX;
                self.overflowed = true;
            }
        }
        self.overflowed |= other.overflowed;
    }
}

/// Exclusive metrics accumulated for one turn execution.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnMetricsTotals {
    pub completed_responses: u64,
    pub tool_successes: u64,
    pub tool_failures: u64,
    pub input_tokens: TurnMetricCount,
    pub output_tokens: TurnMetricCount,
    pub cache_read_input_tokens: TurnMetricCount,
    pub cache_write_input_tokens: TurnMetricCount,
    #[serde(default, skip_serializing_if = "TurnMetricCount::is_empty")]
    pub uncached_input_tokens: TurnMetricCount,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_output: Option<TurnStreamOutputMetrics>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_output: Option<TurnRequestOutputMetrics>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_usage: Option<TurnCacheUsage>,
}

impl TurnMetricsTotals {
    /// Adds one completed provider response and its known token dimensions.
    pub fn observe_provider(&mut self, measurements: TokenMeasurements) {
        self.completed_responses = self.completed_responses.saturating_add(1);
        if let Some(value) = measurements.input_tokens {
            self.input_tokens.observe(value);
        }
        if let Some(value) = measurements.output_tokens {
            self.output_tokens.observe(value);
        }
        if let Some(value) = measurements.cache_read_input_tokens {
            self.cache_read_input_tokens.observe(value);
        }
        if let Some(value) = measurements.cache_write_input_tokens {
            self.cache_write_input_tokens.observe(value);
        }
        if let Some((input, cached)) = measurements
            .input_tokens
            .zip(measurements.cache_read_input_tokens)
        {
            if let Some(uncached) = input.checked_sub(cached) {
                self.uncached_input_tokens.observe(uncached);
                self.cache_usage
                    .get_or_insert_with(TurnCacheUsage::default)
                    .observe(input, cached);
            }
        }
    }

    /// Adds one completed provider response and its paired positive successful-request output
    /// measurement, when both output tokens and request duration are available.
    pub fn observe_provider_with_request_output(
        &mut self,
        measurements: TokenMeasurements,
        request_output_duration_ns: Option<NonZeroU64>,
    ) {
        self.observe_provider(measurements);

        if let (Some(output_tokens), Some(duration_ns)) = (
            measurements.output_tokens.filter(|tokens| *tokens > 0),
            request_output_duration_ns,
        ) {
            self.request_output
                .get_or_insert_with(TurnRequestOutputMetrics::default)
                .observe(output_tokens, duration_ns);
        }
    }

    fn merge(&mut self, other: &Self) {
        self.completed_responses = self
            .completed_responses
            .saturating_add(other.completed_responses);
        self.tool_successes = self.tool_successes.saturating_add(other.tool_successes);
        self.tool_failures = self.tool_failures.saturating_add(other.tool_failures);
        self.input_tokens.merge(&other.input_tokens);
        self.output_tokens.merge(&other.output_tokens);
        self.cache_read_input_tokens
            .merge(&other.cache_read_input_tokens);
        self.cache_write_input_tokens
            .merge(&other.cache_write_input_tokens);
        self.uncached_input_tokens
            .merge(&other.uncached_input_tokens);
        if let Some(other) = other.cache_usage {
            match &mut self.cache_usage {
                Some(cache_usage) => cache_usage.merge(&other),
                None => self.cache_usage = Some(other),
            }
        }
        if let Some(other) = other.stream_output {
            match &mut self.stream_output {
                Some(stream_output) => stream_output.merge(&other),
                None => self.stream_output = Some(other),
            }
        }
        if let Some(other) = other.request_output {
            match &mut self.request_output {
                Some(request_output) => request_output.merge(&other),
                None => self.request_output = Some(other),
            }
        }
    }

    /// Resolves paired cache usage for one record or interval, using proven legacy aggregates
    /// only when no paired value was recorded.
    pub(crate) fn cache_usage_for_record(&self) -> Option<TurnCacheUsage> {
        if let Some(cache_usage) = self.cache_usage {
            return Some(cache_usage);
        }
        let completed_responses = self.completed_responses;
        if completed_responses == 0 || completed_responses == u64::MAX {
            return None;
        }
        let input_tokens = self.input_tokens;
        let cache_read_input_tokens = self.cache_read_input_tokens;
        if input_tokens.reported_responses != completed_responses
            || input_tokens.overflowed
            || cache_read_input_tokens.reported_responses != completed_responses
            || cache_read_input_tokens.overflowed
            || cache_read_input_tokens.known_sum > input_tokens.known_sum
        {
            return None;
        }
        let uncached_input_tokens = self.uncached_input_tokens;
        let uncached_proves_pair = uncached_input_tokens.reported_responses == completed_responses
            && !uncached_input_tokens.overflowed
            && input_tokens
                .known_sum
                .checked_sub(cache_read_input_tokens.known_sum)
                == Some(uncached_input_tokens.known_sum);
        if completed_responses == 1
            || cache_read_input_tokens.known_sum == 0
            || uncached_proves_pair
        {
            Some(TurnCacheUsage {
                input_tokens: input_tokens.known_sum,
                cache_read_input_tokens: cache_read_input_tokens.known_sum,
                reported_responses: completed_responses,
                overflowed: false,
            })
        } else {
            None
        }
    }
}


/// One frozen display interval within a turn execution.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnInterval {
    pub record_id: String,
    pub index: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_execution_id: Option<String>,
    pub duration_ms: u64,
    pub completed_at_ms: u64,
    pub totals: TurnMetricsTotals,
}

impl TurnInterval {
    /// Projects this frozen interval as one standalone turn-metrics view.
    ///
    /// The projected record is a modern response-ledger view and carries no nested intervals;
    /// derived fields are recomputed from the interval's exclusive totals. A caller selecting an
    /// interval from a legacy record restores that record's original ledger flag.
    ///
    /// Spec: PROTO-API-06
    pub fn to_view(
        &self,
        agent_id: &AgentId,
        turn_id: &TurnId,
        parent_record_id: Option<String>,
    ) -> TurnMetricsView {
        TurnMetricsView::from(TurnMetricsRecord {
            record_id: self.record_id.clone(),
            parent_record_id,
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            status: TurnCompletionStatus::Completed,
            completed_at_ms: self.completed_at_ms,
            duration_ms: self.duration_ms,
            totals: self.totals,
            response_ledger: true,
            intervals: Vec::new(),
        })
    }
}

/// Terminal metrics for one root or subagent execution.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnMetricsRecord {
    pub record_id: String,
    pub parent_record_id: Option<String>,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub status: TurnCompletionStatus,
    pub completed_at_ms: u64,
    pub duration_ms: u64,
    pub totals: TurnMetricsTotals,
    #[serde(default, skip_serializing_if = "is_false")]
    pub response_ledger: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub intervals: Vec<TurnInterval>,
}

impl TurnMetricsRecord {
    /// Validates ordered, zero-based display intervals for this exact execution record.
    ///
    /// Empty intervals are valid for both legacy and response-ledger records. Every interval must
    /// carry this record's exact `record_id` and its contiguous zero-based position as `index`,
    /// which also rejects duplicate or out-of-order indexes. Any interval may omit
    /// `tool_execution_id`; multiple tool-free responses are valid and a tool-free interval need
    /// not be last. Present `tool_execution_id` values must be nonblank and unique. Every interval
    /// of a response-ledger record must carry exactly one accepted response in its exclusive
    /// totals; legacy records retain their original interval meaning.
    ///
    /// Spec: PROTO-API-06
    pub fn validate_intervals(&self) -> CoreResult<()> {
        let mut tool_execution_ids = std::collections::HashSet::new();
        for (position, interval) in self.intervals.iter().enumerate() {
            if interval.record_id != self.record_id {
                return Err(CoreError::External {
                    extension: "rcode-protocol".to_string(),
                    message: "turn interval record identity does not match its record"
                        .to_string(),
                });
            }
            let expected = u32::try_from(position).map_err(|_| CoreError::External {
                extension: "rcode-protocol".to_string(),
                message: "turn interval count exceeds the supported range".to_string(),
            })?;
            if interval.index != expected {
                return Err(CoreError::External {
                    extension: "rcode-protocol".to_string(),
                    message: "turn intervals must be ordered with unique contiguous zero-based indexes"
                        .to_string(),
                });
            }
            if self.response_ledger && interval.totals.completed_responses != 1 {
                return Err(CoreError::External {
                    extension: "rcode-protocol".to_string(),
                    message: "each new turn interval must carry exactly one completed response"
                        .to_string(),
                });
            }
            let Some(tool_execution_id) = &interval.tool_execution_id else {
                continue;
            };
            if tool_execution_id.trim().is_empty() {
                return Err(CoreError::External {
                    extension: "rcode-protocol".to_string(),
                    message: "turn interval tool execution identity must not be blank".to_string(),
                });
            }
            if !tool_execution_ids.insert(tool_execution_id.as_str()) {
                return Err(CoreError::External {
                    extension: "rcode-protocol".to_string(),
                    message: "turn interval tool execution identities must be unique".to_string(),
                });
            }
        }
        Ok(())
    }
}

/// One execution record with its optional exact input-plus-output token total.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnMetricsView {
    /// Serialized as the record's fields, not a nested `record` object.
    #[serde(flatten)]
    pub record: TurnMetricsRecord,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<u64>,
}

impl TurnMetricsView {
    /// Selects one frozen display interval and recomputes derived fields.
    ///
    /// `interval_index == None` selects the latest interval. A response-ledger record with no
    /// intervals has no selectable response and never falls back to whole-execution totals; only a
    /// legacy row with no intervals projects the whole execution, and only for an absent index.
    /// An explicit index selects only that zero-based interval and is unavailable on legacy rows
    /// without intervals. Malformed intervals yield `None` rather than falling back to whole-turn
    /// totals. The returned view carries no nested intervals, preserves the source ledger flag, and
    /// keeps each response-ledger interval completed regardless of the execution's terminal status.
    ///
    /// Spec: PROTO-API-06
    pub fn select_interval(&self, interval_index: Option<u32>) -> Option<Self> {
        if self.record.intervals.is_empty() {
            if self.record.response_ledger || interval_index.is_some() {
                return None;
            }
            return Some(Self::from(self.record.clone()));
        }
        if self.record.validate_intervals().is_err() {
            return None;
        }
        let interval = match interval_index {
            None => self.record.intervals.last()?,
            Some(index) => self
                .record
                .intervals
                .get(usize::try_from(index).ok()?)
                .filter(|interval| interval.index == index)?,
        };
        let mut view = interval.to_view(
            &self.record.agent_id,
            &self.record.turn_id,
            self.record.parent_record_id.clone(),
        );
        view.record.response_ledger = self.record.response_ledger;
        if !self.record.response_ledger {
            view.record.status = self.record.status;
        }
        Some(view)
    }
}

impl From<TurnMetricsRecord> for TurnMetricsView {
    fn from(record: TurnMetricsRecord) -> Self {
        let totals = &record.totals;
        let total_tokens = if totals.completed_responses > 0
            && totals.completed_responses < u64::MAX
            && totals.input_tokens.reported_responses == totals.completed_responses
            && !totals.input_tokens.overflowed
            && totals.output_tokens.reported_responses == totals.completed_responses
            && !totals.output_tokens.overflowed
        {
            totals
                .input_tokens
                .known_sum
                .checked_add(totals.output_tokens.known_sum)
        } else {
            None
        };

        Self {
            record,
            total_tokens,
        }
    }
}

/// One append-ordered page of session turn-metrics records.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnMetricsPage {
    pub records: Vec<TurnMetricsView>,
    pub next_cursor: Option<String>,
}

/// Append-ordered session aggregate of independent turn metric records.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnMetricsSummary {
    pub root_turns: u64,
    pub subagent_turns: u64,
    pub totals: TurnMetricsTotals,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_totals: Option<TurnMetricsTotals>,
    pub last_root_turn: Option<TurnMetricsRecord>,
}

impl TurnMetricsSummary {
    /// Adds one record once, preserving append order for the last root turn.
    pub fn push(&mut self, record: &TurnMetricsRecord) {
        let mut record_totals = record.totals;
        record_totals.cache_usage = record.totals.cache_usage_for_record();
        if record.parent_record_id.is_some() {
            self.subagent_turns = self.subagent_turns.saturating_add(1);
            if let Some(totals) = &mut self.subagent_totals {
                totals.merge(&record_totals);
            }
        } else {
            self.root_turns = self.root_turns.saturating_add(1);
            self.last_root_turn = Some(record.clone());
        }
        self.totals.merge(&record_totals);
    }
}

/// A field-level patch for one reserved session model setting.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelFieldPatch<T> {
    Preserve,
    Clear,
    Set(T),
    SetIfAbsent(T),
    /// Prepend resolved preset targets to preserved fallbacks atomically.
    Prepend(T),
    /// Prepend resolved preset targets to the controller's reset defaults.
    PrependReset(T),
    /// Replace alias-expanded fallbacks, deduplicating against the preserved primary atomically.
    SetResolved(T),
}

/// Independent patches for the primary model and fallback list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionModelPatch {
    pub primary: ModelFieldPatch<ModelSpec>,
    pub fallbacks: ModelFieldPatch<Vec<ModelSpec>>,
}

/// Outcome of an atomic durable session deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoreDeleteOutcome {
    Deleted,
    NotFound,
}

/// Authoritative metadata and mutation status from a model patch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreModelPatchOutcome {
    pub meta: SessionMeta,
    pub changed: bool,
}

/// Synchronous initializer for missing runtime-owned session settings and model selections.
///
/// It operates only on a private candidate under the session lease, without I/O or reentry.
/// Only missing session settings and model selections may be supplied. Store implementations
/// commit only after successful validation.
///
/// Spec: PROTO-API-06
pub trait SessionSettingsInitializer: Send + Sync {
    /// Applies missing-only session settings and model selections to one private metadata
    /// candidate.
    fn initialize(&self, meta: &mut SessionMeta) -> CoreResult<()>;
}

/// Message persistence backend registered as a root `Service`.
///
/// Session errors use the existing `CoreError::External` variant populated with the store
/// implementation's extension identity (`PROTO-API-06`). All message access happens through the
/// session-bound [`SessionLease`], never directly through this store.
///
/// Spec: PROTO-API-06
#[async_trait::async_trait]
pub trait SessionStore: Send + Sync {
    /// Creates a session. The implementation takes the per-session lease internally, waiting
    /// cancellation-safely; a duplicate `SessionId` MUST fail without overwriting existing
    /// metadata or history (`PROTO-API-06`).
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()>;
    /// Passive list of committed session metadata in the backend's namespace, sorted ascending by
    /// `SessionId`. It reflects storage, not liveness, acquires no session lease, and includes only
    /// sessions within the single owning process's backend namespace. It is a non-atomic snapshot:
    /// an entry deleted by a concurrent in-process operation before its metadata is read is
    /// skipped rather than failing the listing, an absent namespace root yields an empty list, and
    /// any other failure is returned as the listing error (`PROTO-API-06`).
    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>>;
    /// Standalone read of one session's committed metadata: acquires that session's lease
    /// internally, waiting cancellation-safely like any other acquirer, and releases it before
    /// returning. Callers that already hold the session's [`SessionLease`] MUST use lease-bound
    /// operations instead; this method never re-enters an existing lease. A missing session
    /// returns the store's `CoreError::External` identity error.
    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta>;
    /// Patches supplied keys of a stored session's `metadata` map under its internally acquired
    /// exclusive lease: omitted keys survive, `Some` sets (including empty strings), and `None`
    /// deletes. The controller resolves reserved model-field resets to current defaults before
    /// dispatch. The default returns `CoreError::External` for stores that do not support updates.
    ///
    /// Spec: PROTO-API-06
    async fn update_session_metadata(
        &self,
        _session_id: &SessionId,
        _metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<SessionMeta> {
        Err(CoreError::External {
            extension: "rcode-protocol".to_string(),
            message: "update_session_metadata is not supported by this session store".to_string(),
        })
    }
    /// Atomically patch ordinary metadata and model fields under one lease (`PROTO-API-06`).
    async fn patch_session_metadata_and_model(
        &self,
        _session_id: &SessionId,
        _metadata: BTreeMap<String, Option<String>>,
        _patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        Err(CoreError::External {
            extension: "rcode-protocol".to_string(),
            message: "patch_session_metadata_and_model is not supported by this session store".to_string(),
        })
    }
    /// Atomically applies reserved model-field patches under one internally acquired session
    /// lease, preserving unrelated metadata and returning the authoritative post-operation meta.
    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome>;
    /// Atomically initializes only missing runtime-owned session settings and model metadata
    /// under one internally acquired exclusive lease. Invokes `initializer` synchronously on the
    /// latest metadata inside the transaction, validates and merges only absent setting paths
    /// and model selections, and writes only when changed. The default reports unsupported for
    /// stores without atomic initialization.
    ///
    /// Spec: PROTO-API-06
    async fn initialize_session_settings(
        &self,
        _session_id: &SessionId,
        _initializer: &dyn SessionSettingsInitializer,
    ) -> CoreResult<StoreModelPatchOutcome> {
        Err(CoreError::External {
            extension: "rcode-protocol".to_string(),
            message: "initialize_session_settings is not supported by this session store"
                .to_string(),
        })
    }
    /// Deletes stored metadata and history under one internally acquired session lease.
    /// Returns whether this call actually removed the session or found it absent.
    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<StoreDeleteOutcome>;
    /// Acquires the exclusive in-process per-session lease over the owning process's backend
    /// namespace and returns a handle bound to it. It waits while another holder in this process
    /// owns the lease; cross-process sharing of one session namespace is unsupported
    /// (`PROTO-INV-04`). Dropping the acquisition future is cancellation-safe, and dropping
    /// the last handle releases the lease without awaiting I/O (residual writer state is
    /// discarded, never flushed in `Drop`).
    async fn lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>>;
    /// Nonblocking standalone acquisition: fails fast when the lease is busy, returning
    /// `CoreError::External { extension: "session_store", message: "session is busy" }`, without
    /// waiting or leaving a detached waiter. Other identity/error behavior matches
    /// `lease_session`. Implementations that do not support nonblocking acquisition return the
    /// default unsupported error with no effect.
    ///
    /// Spec: PROTO-API-06
    async fn try_lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        let _ = session_id;
        Err(CoreError::External {
            extension: "session_store".to_string(),
            message: "nonblocking session lease acquisition is unsupported".to_string(),
        })
    }
    /// Explicitly transfers an unloaded, unleased session in default workspace storage to another
    /// workspace UUID (target canonical directory) without overwriting an existing target,
    /// preserving `SessionId` and durable files and projecting the target canonical directory.
    /// Returns `MoveOutcome<SessionMeta>`: transferring to a different workspace UUID clears only
    /// that session's disposable `prompt-cache.json`, while a same-workspace move is a no-op with
    /// `durability_warning == false` that never clears the cache. Before transferring into
    /// authoritative placement, staging, retiring or deleting source data, it durably syncs the
    /// target workspace parent entries (including the destination UUID root's parent entry); if
    /// target-parent durability cannot be established it fails precommit with source preserved.
    /// `durability_warning` is false on full success and same-workspace no-op and true only after a
    /// committed target-workspace publication or session-directory rename whose required
    /// directory-sync failed, with the move remaining committed and successful and never rolled
    /// back or retried. Uses a `WorkspaceStorage` transaction, checks leases via its own per-ID
    /// try-locks (never waits on a session lease while holding the transaction), and destination
    /// trust is rechecked at `to` and never copied. Default returns unsupported `CoreError::External`
    /// with zero side effects.
    ///
    /// Spec: PROTO-API-06, CTR-INV-17
    async fn move_session(
        &self,
        _session_id: &SessionId,
        _to: &Path,
    ) -> CoreResult<MoveOutcome<SessionMeta>> {
        Err(CoreError::External {
            extension: "rcode-protocol".to_string(),
            message: "move_session is not supported by this session store".to_string(),
        })
    }
    /// Rebinds the default workspace storage at canonical absolute `from` to canonical absolute
    /// `to` under one `WorkspaceStorage` transaction by updating only `metadata.json.directory`,
    /// preserving workspace UUID/root and leaving all session files, `prompt-cache.json` sidecars,
    /// workspace namespaces and MCP enable records byte-intact with zero rewriting, removal or
    /// invalidation (`CTR-INV-17`); checks every affected session via its own per-ID try-locks
    /// (never waits on a lease while holding the transaction) and fails without mutation if `from`
    /// is unbound, `to` belongs to another workspace, or any affected session is leased.
    /// `from == to` is a no-op returning `MoveOutcome` with `durability_warning: false`; a real
    /// relocation returns `MoveOutcome<WorkspaceStorageEntry>` whose `durability_warning` is true only when the committed metadata rename had a required
    /// directory-sync failure, remaining committed and successful with no rollback or retry.
    /// Destination trust is rechecked at `to` and never copied or inferred from retained project
    /// data, and path rebinding invalidates no project data. The default reports unsupported with
    /// zero side effects. User-facing moves must dispatch through `WorkspaceMoves`.
    ///
    /// Spec: PROTO-API-06, CTR-INV-17
    async fn relocate_workspace(
        &self,
        _from: &Path,
        _to: &Path,
    ) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        Err(CoreError::External {
            extension: "rcode-protocol".to_string(),
            message: "relocate_workspace is not supported by this session store".to_string(),
        })
    }
}

/// Result of one serialized message append, including retained-history removals.
///
/// `removed_positions` lists sorted unique zero-based removals from pre-append history plus the
/// new entry.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageAppendReceipt {
    pub removed_positions: Vec<usize>,
}

fn session_namespace_data_unsupported() -> CoreError {
    CoreError::External {
        extension: "session_store".to_string(),
        message: "session namespace data is unsupported".to_string(),
    }
}

fn session_private_results_unsupported() -> CoreError {
    CoreError::External {
        extension: "session_store".to_string(),
        message: "private tool results are unsupported".to_string(),
    }
}

/// Exclusive in-process, session-scoped lease over the owning process's backend namespace
/// (cross-process sharing of one session namespace is unsupported, `PROTO-INV-04`). All message
/// access for the session happens through this handle; the lease is held for exactly one turn
/// (or one standalone operation) and never across an idle gap.
///
/// Spec: PROTO-API-06
#[async_trait::async_trait]
pub trait SessionLease: Send + Sync {
    /// The single session bound to this lease.
    fn session_id(&self) -> &SessionId;
    /// Opaque per-agent namespace state (`PROTO-API-14`).
    async fn load_agent_blob(&self, _agent_id: &AgentId, _namespace: &str) -> CoreResult<Option<crate::AgentBlob>> {
        Ok(None)
    }
    /// Compare and replace opaque state; unsupported stores return false without effects.
    async fn save_agent_blob(&self, _agent_id: &AgentId, _namespace: &str, _expected_revision: Option<u64>, _blob: &crate::AgentBlob) -> CoreResult<bool> {
        Ok(false)
    }
    /// Reads one session namespace entry under the bound lease (`PROTO-API-15`).
    /// Default reports unsupported with no effect.
    async fn data_get(
        &self,
        _owner: &SessionDataOwner,
        _namespace: &DataNamespace,
        _key: &str,
    ) -> CoreResult<Option<DataEntry>> {
        Err(session_namespace_data_unsupported())
    }
    /// Checks presence of one session namespace entry under the bound lease; default unsupported.
    async fn data_contains(
        &self,
        _owner: &SessionDataOwner,
        _namespace: &DataNamespace,
        _key: &str,
    ) -> CoreResult<bool> {
        Err(session_namespace_data_unsupported())
    }
    /// Lists sorted unique keys in one session namespace under the bound lease; default unsupported.
    async fn data_keys(
        &self,
        _owner: &SessionDataOwner,
        _namespace: &DataNamespace,
    ) -> CoreResult<Vec<String>> {
        Err(session_namespace_data_unsupported())
    }
    /// Atomically applies one conditional session namespace set under the bound lease.
    /// Default reports unsupported with no effect.
    async fn data_set(
        &self,
        _owner: &SessionDataOwner,
        _namespace: &DataNamespace,
        _key: &str,
        _expectation: DataExpectation,
        _value: Value,
    ) -> CoreResult<DataMutationOutcome> {
        Err(session_namespace_data_unsupported())
    }
    /// Atomically applies one conditional session namespace removal under the bound lease.
    /// Default reports unsupported with no effect.
    async fn data_remove(
        &self,
        _owner: &SessionDataOwner,
        _namespace: &DataNamespace,
        _key: &str,
        _expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        Err(session_namespace_data_unsupported())
    }
    /// Atomically clears one session namespace under the bound lease; default unsupported.
    async fn data_clear(
        &self,
        _owner: &SessionDataOwner,
        _namespace: &DataNamespace,
    ) -> CoreResult<DataMutationOutcome> {
        Err(session_namespace_data_unsupported())
    }
    /// Read current metadata without acquiring another session lease (`PROTO-API-05`).
    async fn route_metadata(&self) -> CoreResult<SessionMeta> {
        Err(CoreError::Config("route metadata is unsupported by this session lease".to_string()))
    }
    /// Atomically compare and patch one route binding under this existing lease.
    async fn patch_route_preference(
        &self,
        _expected: Option<crate::RoutePreference>,
        _replacement: crate::RoutePreference,
    ) -> CoreResult<(SessionMeta, bool)> {
        Err(CoreError::Config("route preferences are unsupported by this session lease".to_string()))
    }
    /// Reconcile an invalidated cutover under the same held lease.
    async fn restore_route_preference(
        &self,
        _expected: crate::RoutePreference,
        _replacement: Option<crate::RoutePreference>,
    ) -> CoreResult<(SessionMeta, bool)> {
        Err(CoreError::Config("route preference restoration is unsupported by this session lease".to_string()))
    }
    async fn append_message(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<()>;
    /// Appends one message with the same serialized commit and retention semantics as
    /// `append_message`, reporting removals from pre-append history plus the new entry.
    ///
    /// The default delegates exactly once to `append_message` and reports no removal. Pruning
    /// implementations must override. Never infer success after an ambiguous write.
    ///
    /// Spec: PROTO-API-06
    async fn append_message_with_receipt(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<MessageAppendReceipt> {
        self.append_message(agent_id, message).await?;
        Ok(MessageAppendReceipt {
            removed_positions: Vec::new(),
        })
    }
    /// A missing agent within the leased session yields an empty history.
    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>>;
    /// Copies the exact point-in-time source history to `target_agent`
    /// (`ContextMode::ForkedSnapshot`) without validation, filtering, or metadata interpretation. A
    /// missing `source_agent` yields an empty target snapshot unless an explicitly specified
    /// store-specific storage-identity ambiguity makes the fork fail (`STR-API-03`).
    async fn fork_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()>;
    /// Child-only snapshot fork using validated tool history.
    ///
    /// The default validates complete history before delegating exact `fork_messages`. Legacy
    /// implementations cannot exclude an active trailing tool-call batch, so `Some` is unsupported.
    async fn fork_child_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
        active_call_ids: Option<Arc<[String]>>,
    ) -> CoreResult<()> {
        if source_agent == target_agent {
            return Err(CoreError::External {
                extension: "rcode-protocol".to_string(),
                message: "fork_child_messages source and target agents must differ".to_string(),
            });
        }

        if active_call_ids.is_some() {
            return Err(CoreError::External {
                extension: "rcode-protocol".to_string(),
                message: "fork_child_messages with active_call_ids is not supported by this session lease"
                    .to_string(),
            });
        }

        let messages = self.load_messages(source_agent).await?;
        child_history_prefix(&messages, None).map_err(|error| CoreError::External {
            extension: "rcode-protocol".to_string(),
            message: format!("fork_child_messages rejected malformed source history: {error}"),
        })?;
        self.fork_messages(source_agent, target_agent).await
    }

    /// Records one admitted execution; `false` means the backend does not support the journal.
    async fn record_turn_metrics(&self, _record: &TurnMetricsRecord) -> CoreResult<bool> {
        Ok(false)
    }
    /// Loads this session's summary; `None` means unsupported, not zero recorded turns.
    async fn summarize_turn_metrics(&self) -> CoreResult<Option<TurnMetricsSummary>> {
        Ok(None)
    }
    /// Loads an append-ordered page; `None` means this legacy backend does not support paging.
    /// `limit` MUST be in `1..=64`; `after_record_id` is an exact same-session cursor.
    async fn load_turn_metrics_page(
        &self,
        _after_record_id: Option<&str>,
        _limit: usize,
    ) -> CoreResult<Option<TurnMetricsPage>> {
        Ok(None)
    }
    /// Lists immutable registrations in this session; `None` means unsupported, not empty.
    /// Implementations return each exact child identity once in ascending `child_agent_id` order.
    async fn list_child_conversations(&self) -> CoreResult<Option<Vec<ChildConversation>>> {
        Ok(None)
    }
    /// Selects exact same-session records in journal append order; `None` means unsupported.
    /// Supporting implementations accept at most 2,000 IDs; larger requests fail without a
    /// partial result. Duplicates are deduplicated, unknown IDs omitted, and unrequested records
    /// are never returned. Empty input is a supported `Some(Vec::new())` result.
    async fn load_turn_metrics_by_record_ids(
        &self,
        _record_ids: &[String],
    ) -> CoreResult<Option<Vec<TurnMetricsView>>> {
        Ok(None)
    }

    /// Registers immutable ownership for a child conversation under this session. An identical
    /// registration is idempotent; a conflicting registration is an error. Returns `false` only
    /// when child registration is unsupported.
    async fn register_child_conversation(&self, _child: &ChildConversation) -> CoreResult<bool> {
        Ok(false)
    }
    /// Opt-in atomic named admission under the bound session, default `Ok(false)` without
    /// effects. `Some` supplies the source and active call batch for a validated child fork;
    /// conflicts are errors.
    ///
    /// Spec: PROTO-API-06
    async fn register_named_child_conversation(
        &self,
        _child: &ChildConversation,
        _fork: Option<(&AgentId, Option<Arc<[String]>>)>,
    ) -> CoreResult<bool> {
        Ok(false)
    }
    /// Updates only the last resume time of an existing registration under this session lease.
    /// Returns `false` when resume-time updates are unsupported; never creates or authorizes a
    /// child.
    async fn record_child_resume(
        &self,
        _child_agent_id: &AgentId,
        _resumed_at: u64,
    ) -> CoreResult<bool> {
        Ok(false)
    }
    /// Loads a registered child identity; `None` means unsupported or not registered.
    async fn load_child_conversation(
        &self,
        _child_agent_id: &AgentId,
    ) -> CoreResult<Option<ChildConversation>> {
        Ok(None)
    }
    /// Loads only this agent's cache records; a legacy implementation defaults to an empty cache.
    async fn load_prompt_cache(
        &self,
        _agent_id: &AgentId,
    ) -> CoreResult<Vec<SessionPromptCache>> {
        Ok(Vec::new())
    }
    /// Merges these records for this agent; `false` means unsupported. Never replaces a whole map.
    async fn store_prompt_cache(
        &self,
        _agent_id: &AgentId,
        _records: &[SessionPromptCache],
    ) -> CoreResult<bool> {
        Ok(false)
    }
    /// Loads per-agent recovery evidence; absent and unsupported both return `Ok(None)`. Recovery
    /// is not authority: callers re-check ownership and current authorization on resume or retry.
    ///
    /// Spec: PROTO-API-06
    async fn load_agent_recovery(&self, _agent_id: &AgentId) -> CoreResult<Option<AgentRecovery>> {
        Ok(None)
    }
    /// Atomically replaces one validated per-agent recovery record; `false` means unsupported.
    ///
    /// Spec: PROTO-API-06
    async fn store_agent_recovery(
        &self,
        _agent_id: &AgentId,
        _recovery: &AgentRecovery,
    ) -> CoreResult<bool> {
        Ok(false)
    }
    /// Inserts one immutable private tool result under the bound session without overwriting an
    /// existing ID. Returns `Ok(false)` only on an ID collision. The default reports unsupported
    /// without mutation.
    ///
    /// Spec: PROTO-API-16
    async fn put_private_result(&self, _result: &PrivateToolResult) -> CoreResult<bool> {
        Err(session_private_results_unsupported())
    }
    /// Loads one private tool result by exact ID under the bound session; missing or evicted
    /// returns `Ok(None)`. Corruption and I/O failures are errors. The default reports unsupported.
    ///
    /// Spec: PROTO-API-16
    async fn get_private_result(&self, _id: &str) -> CoreResult<Option<PrivateToolResult>> {
        Err(session_private_results_unsupported())
    }
    /// Explicitly ends the lease: flushes and releases the exclusive lease, discards any cached
    /// writer state for the session, and returns cleanup errors. Idempotent; a second call returns
    /// `Ok(())`. Dropping the last handle releases the lease synchronously without an asynchronous
    /// flush and cannot surface errors; it discards residual writer state, so `Drop` MUST NOT be
    /// used as a durability or error-reporting substitute for `release`.
    async fn release(&self) -> CoreResult<()>;
}

/// Immediate process-local status snapshot for one session already live in this controller.
/// This is not a durable or cross-source atomic snapshot.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveSessionStatus {
    /// Identity of this live handle's current `Session Scope`, used only to fence incarnations.
    pub scope_id: ScopeId,
    /// The live handle's current title; never a synthesized ID fallback.
    pub title: Option<String>,
    /// The frozen main role name; absent for unroled sessions.
    pub role: Option<String>,
    pub created_at_ms: u64,
    /// True while the worker has queued or running work for this session.
    pub busy: bool,
    /// True only while a root-session execution is actively running; queued work alone is false.
    pub turn_active: bool,
    /// The currently effective primary model, only when available as a valid typed model.
    pub primary_model: Option<ModelSpec>,
    /// Busy live sessions other than the requested session; `None` means not requested.
    pub background_busy_count: Option<usize>,
}

/// Result of closing a live session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionCloseOutcome {
    pub closed: bool,
}

/// Direct-only outcome of a fresh `SessionController::create_session`.
///
/// Carries the exact persisted `SessionMeta` and its coarse creation workspace trust summary
/// inline; never persisted, placed in metadata, or published on the event bus.
///
/// Spec: PROTO-API-06, PROTO-API-12
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionCreateResult {
    pub meta: SessionMeta,
    pub workspace_trust_summary: String,
}

/// Direct-only outcome of `SessionController::submit_turn_and_wait`.
///
/// `workspace_trust_summary` is `Some` only when this same call implicitly auto-created a
/// genuinely new session, and omitted from serialization when `None`.
///
/// Spec: PROTO-API-06, PROTO-API-12
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnSubmitResult {
    pub turn: TurnCompletedEvent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_trust_summary: Option<String>,
}

/// Exact live execution target for turn injection.
///
/// A fresh opaque `execution_id` identifies each root or child run, including retries and
/// resumes. Injection requests reject unknown fields so malformed targets cannot be admitted.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InjectionTarget {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub execution_id: String,
}

/// Queue selected by one injection entry. Ordinary input always uses `user`.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InjectionRole {
    User,
    System,
}

/// One live-injection admission request. `content` must be nonblank; absent `timeout_ms` waits
/// indefinitely and zero interrupts immediately.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InjectionRequest {
    pub role: InjectionRole,
    pub content: String,
    /// Absent waits indefinitely; zero interrupts immediately.
    pub timeout_ms: Option<u64>,
}

/// One pending process-local injection entry in delivery order.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingInjection {
    /// Runtime-issued entry identifier.
    pub id: String,
    /// Execution-local admission sequence.
    pub sequence: u64,
    pub role: InjectionRole,
    pub content: String,
    /// Absent waits indefinitely; zero interrupts immediately.
    pub timeout_ms: Option<u64>,
    /// Unix milliseconds when the entry was admitted.
    pub created_at_ms: u64,
    /// Trusted operation source identity.
    pub source_id: String,
}

/// Admission result of cancelling a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnCancelOutcome {
    pub accepted: bool,
}

/// Terminal status of a confirmed durable deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionDeleteStatus {
    Deleted,
    NotFound,
    ClosedButNotDeleted,
}

/// Result of confirmed session deletion, including any live close that preceded it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionDeleteOutcome {
    pub session_id: SessionId,
    pub status: SessionDeleteStatus,
    pub was_live: bool,
}
/// Observes successful turn admission, never rejection (`PROTO-API-06`).
pub trait TurnAdmissionObserver: Send + Sync {
    fn accepted(&self, session_id: &SessionId, turn_id: &TurnId);
}

/// Live session lifecycle control registered as a root `Service`.
///
/// Spec: PROTO-API-06
#[async_trait::async_trait]
pub trait SessionController: Send + Sync {
    /// Configured main-eligible names and descriptions from the current validated snapshot.
    ///
    /// Spec: PROTO-API-06
    fn available_main_roles(&self) -> Vec<AgentRoleInfo> {
        Vec::new()
    }
    /// All configured role names and descriptions (main and subagent) from the current validated
    /// snapshot.
    ///
    /// Spec: PROTO-API-06
    fn available_all_roles(&self) -> Vec<AgentRoleInfo> {
        self.available_main_roles()
    }
    /// Configured display-safe `(preset_name, summary)` pairs from the current validated snapshot.
    ///
    /// Spec: PROTO-API-06
    fn available_model_presets(&self) -> Vec<(String, String)> {
        Vec::new()
    }
    /// Creates a new live session with an optional main role, rejecting unknown or ineligible
    /// roles before creation. When the implementation mints the `SessionId`, it uses the
    /// UUIDv4 `session-<uuid>` form (`PROTO-API-01`). `outcome.meta` is the persisted metadata and
    /// `outcome.workspace_trust_summary` is the fresh creation's direct-only summary.
    ///
    /// Spec: PROTO-API-06
    async fn create_session(
        &self,
        operation: OperationContext,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
        directory: Option<PathBuf>,
        role: Option<String>,
    ) -> CoreResult<OperationResult<SessionCreateResult>>;
    /// Sessions live in this process only, sorted ascending by `SessionId`; sessions visible only
    /// through a shared `SessionStore` are absent until `attach_session`.
    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>>;
    /// Passive metadata discovery from the configured store or the runtime's internal fallback.
    /// Uses the existing non-atomic, lease-free listing semantics; it does not establish liveness
    /// or attach any session. The default reports unsupported rather than returning an empty list.
    async fn list_stored_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Err(CoreError::External {
            extension: "session_controller".to_string(),
            message: "list_stored_sessions is unsupported".to_string(),
        })
    }
    /// Immediate process-local snapshot. `Ok(None)` means the target is not live in this process;
    /// unsupported implementations return an error instead. The default never fabricates an idle
    /// snapshot.
    async fn read_live_session_status(
        &self,
        _session_id: &SessionId,
        _include_background_busy: bool,
    ) -> CoreResult<Option<LiveSessionStatus>> {
        Err(CoreError::External {
            extension: "session_controller".to_string(),
            message: "read_live_session_status is unsupported".to_string(),
        })
    }
    /// Synchronous live-only capture from the same authoritative live session's inherited current
    /// `WORKSPACE_POLICY` with no I/O; non-live target is `None`. Default: `None`.
    ///
    /// Spec: PROTO-API-06
    fn live_status_paths(&self, _id: &SessionId) -> Option<StatusPaths> {
        None
    }

    /// Admits an already-stored session into this process's live set. Its committed-metadata read
    /// is the lease-bound standalone `SessionStore::load_session` (waiting cancellation-safely like
    /// any other acquirer); registration is atomic so concurrent attaches still yield one handle.
    /// It does not call `create_session`, overwrite stored metadata/history, or publish
    /// `session.created`, and it does not hold a session lease across handle construction.
    /// Idempotent for an already-live session; a missing stored session propagates the store's
    /// identity error.
    async fn attach_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionMeta>>;
    async fn close_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        reason: String,
    ) -> CoreResult<OperationResult<SessionCloseOutcome>>;
    /// Deletes durable session data after explicit confirmation, reporting close and deletion
    /// outcomes independently.
    async fn delete_session_confirmed(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionDeleteOutcome>>;
    /// Patches supplied keys of a live session's metadata: omitted keys survive, `Some` sets
    /// (including empty strings), and `None` deletes ordinary keys; `None` for a reserved model
    /// key copies the corresponding current global default from one configuration snapshot.
    /// Model-only updates use `patch_session_model` so unrelated metadata remains untouched.
    ///
    /// Spec: PROTO-API-06, PROTO-API-12
    async fn update_session_metadata(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<OperationResult<SessionMeta>>;
    /// Applies atomic field-level model changes to a live session.
    async fn patch_session_model(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<OperationResult<StoreModelPatchOutcome>>;
    /// Cancels only the active turn (or the specified `turn_id`) within `session_id`.
    async fn cancel_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> CoreResult<OperationResult<TurnCancelOutcome>>;
    /// Lists live open injection targets for this session. No implicit attach.
    ///
    /// Spec: PROTO-API-06
    async fn list_injection_targets(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<Vec<InjectionTarget>> {
        Err(CoreError::External {
            extension: "session_controller".to_string(),
            message: "list_injection_targets is unsupported".to_string(),
        })
    }
    /// Admits one injection entry against the exact live execution target.
    ///
    /// Spec: PROTO-API-06
    async fn enqueue_injection(
        &self,
        _operation: OperationContext,
        _target: &InjectionTarget,
        _request: InjectionRequest,
    ) -> CoreResult<OperationResult<PendingInjection>> {
        Err(CoreError::External {
            extension: "session_controller".to_string(),
            message: "enqueue_injection is unsupported".to_string(),
        })
    }
    /// Atomically admits a nonempty batch of injection entries, returning receipts in request
    /// order.
    ///
    /// Spec: PROTO-API-06
    async fn enqueue_injections(
        &self,
        _operation: OperationContext,
        _target: &InjectionTarget,
        _requests: Vec<InjectionRequest>,
    ) -> CoreResult<OperationResult<Vec<PendingInjection>>> {
        Err(CoreError::External {
            extension: "session_controller".to_string(),
            message: "enqueue_injections is unsupported".to_string(),
        })
    }
    /// Lists pending entries for the exact target in delivery order.
    ///
    /// Spec: PROTO-API-06
    async fn list_injections(
        &self,
        _target: &InjectionTarget,
    ) -> CoreResult<Vec<PendingInjection>> {
        Err(CoreError::External {
            extension: "session_controller".to_string(),
            message: "list_injections is unsupported".to_string(),
        })
    }
    /// Withdraws the newest pending entry of this role, or returns `None`.
    ///
    /// Spec: PROTO-API-06
    async fn pop_injection(
        &self,
        _operation: OperationContext,
        _target: &InjectionTarget,
        _role: InjectionRole,
    ) -> CoreResult<OperationResult<Option<PendingInjection>>> {
        Err(CoreError::External {
            extension: "session_controller".to_string(),
            message: "pop_injection is unsupported".to_string(),
        })
    }
    /// Withdraws the matching pending entry, or returns `None`.
    ///
    /// Spec: PROTO-API-06
    async fn remove_injection(
        &self,
        _operation: OperationContext,
        _target: &InjectionTarget,
        _id: &str,
    ) -> CoreResult<OperationResult<Option<PendingInjection>>> {
        Err(CoreError::External {
            extension: "session_controller".to_string(),
            message: "remove_injection is unsupported".to_string(),
        })
    }
    /// Submits one input through the ordinary turn admission path and awaits that accepted job's
    /// actual typed terminal result. `outcome.turn` is the terminal `TurnCompletedEvent` and
    /// `outcome.workspace_trust_summary` is `Some` only when this call implicitly auto-created
    /// the session.
    async fn submit_turn_and_wait(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        input: String,
        images: Vec<crate::ImageInput>,
        source_frontend: String,
        admission: Option<Arc<dyn TurnAdmissionObserver>>,
    ) -> CoreResult<OperationResult<TurnSubmitResult>>;
    /// Explicitly retries only the latest proven interrupted request of an idle live session,
    /// without appending new input. Uses the same direct submission correlation, lifecycle, and
    /// operation ID handling as `submit_turn_and_wait`, returning `TurnCompletedEvent` directly
    /// with no `TurnSubmitResult` wrapper and no workspace trust summary; never creates, attaches,
    /// or queues behind other work. Default reports unsupported.
    ///
    /// Spec: PROTO-API-06
    async fn retry_turn(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _turn_id: TurnId,
        _source_frontend: String,
    ) -> CoreResult<OperationResult<TurnCompletedEvent>> {
        Err(CoreError::External {
            extension: "session_controller".to_string(),
            message: "retry_turn is unsupported".to_string(),
        })
    }
    /// Loads historical dialog messages for the specified session's main agent.
    /// Default returns an empty vector (`PROTO-API-06`).
    async fn load_session_messages(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<Vec<DialogMessage>> {
        Ok(Vec::new())
    }
    /// Loads durable turn metrics for a stored or settled session.
    /// Default returns `None` when the controller does not support metrics (`PROTO-API-06`).
    async fn load_turn_metrics_summary(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<Option<TurnMetricsSummary>> {
        Ok(None)
    }
    /// Loads an append-ordered page for the exact session; `None` means unsupported.
    /// `limit` MUST be in `1..=64`; `after_record_id` is an exact same-session cursor.
    async fn load_turn_metrics_page(
        &self,
        _session_id: &SessionId,
        _after_record_id: Option<&str>,
        _limit: usize,
    ) -> CoreResult<Option<TurnMetricsPage>> {
        Ok(None)
    }
    /// Loads exact same-session records in journal append order; `None` means unsupported.
    /// Supporting implementations accept at most 2,000 IDs; larger requests fail without a
    /// partial result. Duplicates are deduplicated, unknown IDs omitted, and unrequested records
    /// are never returned. Empty input is a supported `Some(Vec::new())` result.
    async fn load_turn_metrics_by_record_ids(
        &self,
        _session_id: &SessionId,
        _record_ids: &[String],
    ) -> CoreResult<Option<Vec<TurnMetricsView>>> {
        Ok(None)
    }
    /// Loads one exact same-session execution status projection for the latest or selected frozen
    /// display interval. `interval_index` is zero-based; `None` selects the latest interval.
    /// Response-ledger rows with no intervals never fall back to whole-execution totals; only
    /// legacy rows without intervals project the whole execution, and only for an absent index.
    /// Active snapshots are preferred without lease reacquisition; otherwise the exact journal row
    /// is projected by [`load_turn_metrics_by_record_ids`](Self::load_turn_metrics_by_record_ids).
    /// `None` means unsupported, absent, or not exactly one matching record.
    ///
    /// Spec: PROTO-API-06
    async fn load_turn_status(
        &self,
        session_id: &SessionId,
        record_id: &str,
        interval_index: Option<u32>,
    ) -> CoreResult<Option<TurnMetricsView>> {
        let record_ids = [record_id.to_string()];
        let Some(mut views) = self
            .load_turn_metrics_by_record_ids(session_id, &record_ids)
            .await?
        else {
            return Ok(None);
        };
        if views.len() != 1 {
            return Ok(None);
        }
        let view = views.remove(0);
        if view.record.record_id != record_id {
            return Ok(None);
        }
        Ok(view.select_interval(interval_index))
    }
    /// Loads root history plus bounded authenticated registered child final replies.
    /// Supporting implementations accept `max_child_replies` in `0..=2,000` and return an error
    /// without a partial replay for a larger value. `None` means unsupported.
    async fn load_session_replay(
        &self,
        _session_id: &SessionId,
        _max_child_replies: usize,
    ) -> CoreResult<Option<SessionReplay>> {
        Ok(None)
    }
    /// Lists registered child conversations for a live session; `None` means unsupported.
    async fn list_subagents(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<Option<Vec<SubagentSummary>>> {
        Ok(None)
    }
    /// Inspects one registered child conversation for a live session; `None` means unsupported.
    async fn inspect_subagent(
        &self,
        _session_id: &SessionId,
        _child_agent_id: &AgentId,
    ) -> CoreResult<Option<SubagentView>> {
        Ok(None)
    }
    /// Lists ordered tool-presentation snapshots for one session, including live work.
    ///
    /// `cursor` is the opaque cursor from a prior page; `limit` must be in `1..=100`. `None` means
    /// unsupported, while `Some` with an empty page is a supported empty view. The default reports
    /// unsupported.
    ///
    /// Spec: PROTO-API-13
    async fn list_tool_presentations(
        &self,
        _session_id: &SessionId,
        _cursor: Option<&str>,
        _limit: usize,
    ) -> CoreResult<Option<ToolPresentationPage>> {
        Ok(None)
    }
    /// Views one bounded Unicode scalar range of a session tool presentation's content.
    ///
    /// `offset_chars` defaults to zero and `limit` must be in `1..=16384`; `None` means unsupported or
    /// not found. The default reports unsupported.
    ///
    /// Spec: PROTO-API-13
    async fn view_tool_presentation(
        &self,
        _session_id: &SessionId,
        _execution_id: &str,
        _offset_chars: usize,
        _limit: usize,
    ) -> CoreResult<Option<ToolPresentationDetail>> {
        Ok(None)
    }
    /// Durably enqueues one agent mailbox message and returns only after the target mailbox's
    /// session-data mutation outcome is known (`PROTO-API-02`, `PROTO-API-15`). Only
    /// `MailboxPushOutcome.mutation == DataMutationOutcome::Applied(_)` is durable success;
    /// `Conflict` and `CommittedDurabilityFailure` are explicit failures returned to the sender,
    /// and zero capacity reports `overflowed = true` with `Unchanged` (dropped, not persisted).
    /// Event-bus publication is never a persistence acknowledgement. The default reports
    /// unsupported without effects.
    ///
    /// Spec: PROTO-API-02, PROTO-API-06
    async fn send_agent_mailbox_message(
        &self,
        _message: AgentMailboxMessage,
    ) -> CoreResult<MailboxPushOutcome> {
        Err(CoreError::External {
            extension: "session_controller".to_string(),
            message: "send_agent_mailbox_message is unsupported".to_string(),
        })
    }
}

/// One authenticated child final answer eligible for transcript replay.
///
/// The reply contains no child task, tool, thinking, or other history.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionReplayChildReply {
    pub content: String,
    pub anchor: TurnDisplayAnchor,
}

/// One validated root retry link preserving its original and attempt identities.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionReplayRootRetry {
    pub original_record_id: String,
    pub attempt_record_id: String,
    pub attempt_turn_id: TurnId,
}

/// Optional additive replay of root history, validated registered child final answers, and
/// separately projected tool-result displays.
///
/// Root messages are a sanitized frontend replay copy: private tool-presentation metadata
/// (`provider_extra`, `display_id`, `display_eligible`) is stripped after result projection while
/// stored history remains unchanged. Child replies are kept separate so they cannot enter model
/// context as root-agent history. `tool_results` maps zero-based root tool message positions to
/// display-only `PROTO-API-13` result displays.
///
/// Spec: PROTO-API-06, PROTO-API-13
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionReplay {
    pub root_messages: Vec<DialogMessage>,
    pub child_replies: Vec<SessionReplayChildReply>,
    pub root_retries: Vec<SessionReplayRootRetry>,
    pub tool_results: BTreeMap<usize, ToolResultDisplay>,
}

/// Requested configuration of one subagent run.
///
/// `name` is required and must not be blank after trimming. `extra` is an open extension slot so
/// user extensions can pass custom spawn metadata without editing `rcode-protocol`.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentSpec {
    pub name: String,
    pub task: String,
    pub context_mode: ContextMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    pub system_prompt_override: Option<String>,
    pub provider_override: Option<String>,
    pub model_override: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<ThinkingLevel>,
    /// Optional narrowed allowlist; MUST be a subset of parent's effective tools.
    pub allowed_tools: Option<Vec<String>>,
    pub max_iterations: Option<u32>,
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

/// Spawn-hook request mirroring [`SubagentSpec`].
///
/// `name` is optional only so the hook can represent a legacy unnamed resume; fresh launches
/// require a nonblank name before and after hooks. Converting to [`SubagentSpec`] enforces that
/// requirement while preserving a valid original name verbatim.
///
/// Spec: PROTO-API-03, PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubagentSpawnHookRequest {
    pub name: Option<String>,
    pub task: String,
    pub context_mode: ContextMode,
    pub role: Option<String>,
    pub system_prompt_override: Option<String>,
    pub provider_override: Option<String>,
    pub model_override: Option<String>,
    pub thinking_level: Option<ThinkingLevel>,
    pub allowed_tools: Option<Vec<String>>,
    pub max_iterations: Option<u32>,
    pub timeout_ms: Option<u64>,
    pub extra: serde_json::Map<String, Value>,
}

impl From<SubagentSpec> for SubagentSpawnHookRequest {
    fn from(spec: SubagentSpec) -> Self {
        Self {
            name: Some(spec.name),
            task: spec.task,
            context_mode: spec.context_mode,
            role: spec.role,
            system_prompt_override: spec.system_prompt_override,
            provider_override: spec.provider_override,
            model_override: spec.model_override,
            thinking_level: spec.thinking_level,
            allowed_tools: spec.allowed_tools,
            max_iterations: spec.max_iterations,
            timeout_ms: spec.timeout_ms,
            extra: spec.extra,
        }
    }
}

impl TryFrom<SubagentSpawnHookRequest> for SubagentSpec {
    type Error = CoreError;

    fn try_from(request: SubagentSpawnHookRequest) -> CoreResult<Self> {
        let name = request
            .name
            .filter(|name| !name.trim().is_empty())
            .ok_or_else(|| {
                CoreError::Config("fresh subagent launch requires a nonblank name".to_string())
            })?;
        Ok(Self {
            name,
            task: request.task,
            context_mode: request.context_mode,
            role: request.role,
            system_prompt_override: request.system_prompt_override,
            provider_override: request.provider_override,
            model_override: request.model_override,
            thinking_level: request.thinking_level,
            allowed_tools: request.allowed_tools,
            max_iterations: request.max_iterations,
            timeout_ms: request.timeout_ms,
            extra: request.extra,
        })
    }
}

/// Explicit continuation of one directly owned, registered child conversation.
///
/// `allow_builtin` and `allow_custom` are calling-bridge limits sampled at admission, never
/// persisted authority. Omission of `task` requests the same explicit interrupted-request retry
/// contract as root `retry_turn`; a supplied task continues the existing conversation.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentResume {
    pub agent_id: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    pub allow_builtin: bool,
    pub allow_custom: bool,
}

impl SubagentResume {
    /// Whether the bridge limits permit resuming a child with the original launch kind.
    ///
    /// `Direct` requires both bridge limits to be false so only direct service admission can
    /// continue a direct launch; `Root` is never resumable.
    pub fn allows_launch_kind(&self, kind: crate::AgentLaunchKind) -> bool {
        match kind {
            crate::AgentLaunchKind::Builtin => self.allow_builtin,
            crate::AgentLaunchKind::Custom => self.allow_custom,
            crate::AgentLaunchKind::Direct => !self.allow_builtin && !self.allow_custom,
            crate::AgentLaunchKind::Root => false,
        }
    }
}

/// Immutable identity and provenance for one child conversation in its parent's session.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildConversation {
    pub child_agent_id: AgentId,
    pub parent_agent_id: AgentId,
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub context_mode: ContextMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resumed_at: Option<u64>,
}

/// Information about one available agent role.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRoleInfo {
    pub name: String,
    pub description: String,
}

/// Terminal outcome of one subagent run.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentResult {
    pub child_agent_id: AgentId,
    pub status: TurnCompletionStatus,
    pub output: String,
    pub total_usage: TokenUsage,
}

/// Hierarchical subagent spawner registered as a root `Service`.
///
/// Spec: PROTO-API-06
#[async_trait::async_trait]
pub trait SubagentSpawner: Send + Sync {
    fn failure_feedback(&self) -> crate::ToolFeedback {
        crate::ToolFeedback::Standard
    }

    /// Forks and runs a single subagent under `parent_scope`, awaiting its result.
    ///
    /// `captured_policy` is the caller's captured parent `WorkspacePolicy` snapshot, when one was
    /// supplied. `Some` is the input to the normal monotonic child narrowing
    /// (`WorkspacePolicy::narrow`, `PROTO-INV-02`), which can only narrow. `None` means no explicit
    /// snapshot was supplied; it preserves the existing fallback: when `parent_scope` carries an
    /// inherited `keys::WORKSPACE_POLICY`, the child policy is derived from that inherited value by
    /// the same monotonic narrowing, and when `parent_scope` carries none, the child simply has no
    /// workspace policy. `None` never causes a policy to be invented, and it never widens.
    /// `parent_scope` remains the source for cancellation, agent context, turn state, services, the
    /// session lease, and the live effective policy used by the fallback.
    ///
    /// Spec: PROTO-API-06
    async fn run_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult>;
    /// Forks and runs multiple subagents concurrently under `parent_scope` (subject to concurrency
    /// quotas), returning results in input order. `captured_policy` carries the same `Some`/`None`
    /// semantics as [`SubagentSpawner::run_subagent`]: `Some` feeds monotonic child narrowing for
    /// every spawned child, while `None` keeps the existing `parent_scope` inheritance fallback
    /// (derive from the inherited policy when present, no child policy when absent) without
    /// inventing a policy.
    ///
    /// Spec: PROTO-API-06
    async fn run_subagents_parallel(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        specs: Vec<SubagentSpec>,
    ) -> CoreResult<Vec<SubagentResult>>;
    /// Presentation-aware single-subagent dispatch retaining the same captured-policy semantics.
    ///
    /// The default delegates unchanged to [`SubagentSpawner::run_subagent`] and ignores the
    /// handle.
    ///
    /// Spec: PROTO-API-06, PROTO-API-13
    async fn run_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        _presentation: crate::ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.run_subagent(parent_scope, captured_policy, spec).await
    }
    /// Runs a new child launched by the built-in `spawn_subagent` tool bridge.
    ///
    /// The default delegates unchanged to [`SubagentSpawner::run_subagent`].
    ///
    /// Spec: PROTO-API-06
    async fn run_builtin_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        self.run_subagent(parent_scope, captured_policy, spec).await
    }
    /// Presentation-aware built-in subagent launch retaining the same launch kind.
    ///
    /// Spec: PROTO-API-06, PROTO-API-13
    async fn run_builtin_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        presentation: crate::ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.run_subagent_presented(parent_scope, captured_policy, spec, presentation)
            .await
    }
    /// Runs a new child launched by the custom-model tool bridge.
    ///
    /// The default delegates unchanged to [`SubagentSpawner::run_subagent`].
    ///
    /// Spec: PROTO-API-06
    async fn run_custom_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        self.run_subagent(parent_scope, captured_policy, spec).await
    }
    /// Presentation-aware custom subagent launch retaining the same launch kind.
    ///
    /// Spec: PROTO-API-06, PROTO-API-13
    async fn run_custom_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        presentation: crate::ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.run_subagent_presented(parent_scope, captured_policy, spec, presentation)
            .await
    }
    /// Explicitly resumes a directly owned, registered child conversation.
    ///
    /// Default reports unsupported.
    ///
    /// Spec: PROTO-API-06
    async fn resume_subagent(
        &self,
        _parent_scope: &Scope,
        _captured_policy: Option<&WorkspacePolicy>,
        _resume: SubagentResume,
    ) -> CoreResult<SubagentResult> {
        Err(CoreError::External {
            extension: "rcode-protocol".to_string(),
            message: "resume_subagent is not supported by this subagent spawner".to_string(),
        })
    }
    /// Presentation-aware explicit child resume; default delegates to
    /// [`SubagentSpawner::resume_subagent`] and ignores the handle.
    ///
    /// Spec: PROTO-API-06, PROTO-API-13
    async fn resume_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        resume: SubagentResume,
        _presentation: crate::ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.resume_subagent(parent_scope, captured_policy, resume).await
    }
    /// Returns the currently available subagent roles and their descriptions.
    ///
    /// Spec: PROTO-API-06
    fn available_roles(&self) -> Vec<AgentRoleInfo> {
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn count(known_sum: u64, reported_responses: u64, overflowed: bool) -> TurnMetricCount {
        TurnMetricCount {
            known_sum,
            reported_responses,
            overflowed,
        }
    }

    #[test]
    fn legacy_cache_usage_fallback_is_proven_only_per_record_or_interval() {
        let legacy_interval_totals = TurnMetricsTotals {
            completed_responses: 2,
            input_tokens: count(14, 2, false),
            cache_read_input_tokens: count(4, 2, false),
            uncached_input_tokens: count(10, 2, false),
            ..TurnMetricsTotals::default()
        };
        let interval = TurnInterval {
            record_id: "record".to_string(),
            index: 0,
            tool_execution_id: None,
            duration_ms: 1,
            completed_at_ms: 1,
            totals: legacy_interval_totals,
        };
        assert_eq!(
            interval.totals.cache_usage_for_record(),
            Some(TurnCacheUsage {
                input_tokens: 14,
                cache_read_input_tokens: 4,
                reported_responses: 2,
                overflowed: false,
            })
        );

        let legacy_record_totals = TurnMetricsTotals {
            completed_responses: 1,
            input_tokens: count(9, 1, false),
            cache_read_input_tokens: count(2, 1, false),
            ..TurnMetricsTotals::default()
        };
        let record = TurnMetricsRecord {
            record_id: "record".to_string(),
            parent_record_id: None,
            agent_id: AgentId::new("agent"),
            turn_id: TurnId::new("turn"),
            status: TurnCompletionStatus::Completed,
            completed_at_ms: 1,
            duration_ms: 1,
            totals: legacy_record_totals,
            response_ledger: false,
            intervals: Vec::new(),
        };
        assert_eq!(
            record.totals.cache_usage_for_record(),
            Some(TurnCacheUsage {
                input_tokens: 9,
                cache_read_input_tokens: 2,
                reported_responses: 1,
                overflowed: false,
            })
        );

        let zero_reads = TurnMetricsTotals {
            completed_responses: 2,
            input_tokens: count(9, 2, false),
            cache_read_input_tokens: count(0, 2, false),
            ..TurnMetricsTotals::default()
        };
        assert_eq!(
            zero_reads.cache_usage_for_record(),
            Some(TurnCacheUsage {
                input_tokens: 9,
                cache_read_input_tokens: 0,
                reported_responses: 2,
                overflowed: false,
            })
        );

        let unproven = TurnMetricsTotals {
            completed_responses: 2,
            input_tokens: count(14, 2, false),
            cache_read_input_tokens: count(4, 2, false),
            ..TurnMetricsTotals::default()
        };
        assert_eq!(unproven.cache_usage_for_record(), None);

        let explicit = TurnMetricsTotals {
            completed_responses: 2,
            input_tokens: count(14, 1, false),
            cache_usage: Some(TurnCacheUsage {
                input_tokens: 7,
                cache_read_input_tokens: 2,
                reported_responses: 1,
                overflowed: false,
            }),
            ..TurnMetricsTotals::default()
        };
        assert_eq!(
            explicit.cache_usage_for_record(),
            Some(TurnCacheUsage {
                input_tokens: 7,
                cache_read_input_tokens: 2,
                reported_responses: 1,
                overflowed: false,
            })
        );
    }
}
