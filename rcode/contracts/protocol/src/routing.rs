//! Shared virtual-provider routing and administration contracts.
//!
//! Spec: PROTO-API-05, BAL-API-03, BAL-API-04, BAL-API-05, AGT-API-04

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rcode_core::{CoreResult, Scope, ScopeId};
use serde::{Deserialize, Serialize};

use crate::{AgentId, ModelCatalogSnapshot, ModelSpec, ProviderModelCatalog, SessionId, ThinkingLevel};

/// Transport failure classification, separate from the original `CoreError`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderFailure {
    Http { status: u16, retry_after: Option<Duration> },
    Network,
    Timeout,
    ContextOverflow,
    Cancelled,
    Other,
}

/// Failure classes reserved for routing rather than transport-level retry.
/// Install on a fresh invocation child scope before invoking the provider.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InvocationRetryPolicy {
    pub http_status: Vec<u16>,
    pub network_error: bool,
    pub timeout: bool,
}

impl InvocationRetryPolicy {
    pub fn matches(&self, failure: &ProviderFailure) -> bool {
        match failure {
            ProviderFailure::Http { status, .. } => self.http_status.contains(status),
            ProviderFailure::Network => self.network_error,
            ProviderFailure::Timeout => self.timeout,
            ProviderFailure::Cancelled | ProviderFailure::ContextOverflow | ProviderFailure::Other => false,
        }
    }
}

/// Invocation-local typed feedback for both method and stream-item errors.
/// The identity is an opaque adapter-provided account/route fingerprint for the exact
/// credential snapshot used by the HTTP attempt; it is never serialized or logged.
#[derive(Default)]
pub struct InvocationFailureFeedback(Mutex<InvocationFeedbackState>);

#[derive(Default)]
struct InvocationFeedbackState {
    failure: Option<ProviderFailure>,
    dispatch_identity: Option<String>,
}

impl std::fmt::Debug for InvocationFailureFeedback {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InvocationFailureFeedback").finish_non_exhaustive()
    }
}

impl InvocationFailureFeedback {
    pub fn record(&self, failure: ProviderFailure) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).failure = Some(failure);
    }

    pub fn take(&self) -> Option<ProviderFailure> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).failure.take()
    }

    /// Records the identity actually used for this invocation, not a later environment read.
    pub fn record_dispatch_identity(&self, identity: Option<String>) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).dispatch_identity = identity;
    }

    /// Returns the in-process identity only; absence never authorizes account cooldown.
    pub fn dispatch_identity(&self) -> Option<String> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).dispatch_identity.clone()
    }
}

/// Nonsecret persisted preference; `model` is absent for the primary binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutePreference {
    pub group: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub member: String,
}

/// Inputs to one virtual dispatch. Preferences are supplied by Runtime, not the router.
#[derive(Debug, Clone)]
pub struct RouteRequest {
    pub session_id: SessionId,
    pub logical: ModelSpec,
    pub preferences: Vec<RoutePreference>,
    pub excluded_members: Vec<String>,
    pub physical_candidates: Vec<String>,
    // Spec: PROTO-API-05 — nonsecret in-process routing metadata; never serialized.
    pub session_incarnation: ScopeId,
    pub agent_id: AgentId,
    pub parent_agent_id: Option<AgentId>,
    pub segment_epoch: u64,
    pub native_pinned: bool,
}

/// Generation- and identity-bound evidence for feedback on one chosen route.
#[derive(Clone, PartialEq, Eq)]
pub struct RouteOutcome {
    pub group_id: String,
    pub member_id: String,
    pub model: String,
    pub generation: u64,
    pub activation_identity: String,
    pub account_identity: Option<String>,
    pub revision: u64,
}

impl std::fmt::Debug for RouteOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RouteOutcome")
            .field("group_id", &self.group_id)
            .field("member_id", &self.member_id)
            .field("model", &self.model)
            .field("generation", &self.generation)
            .field("revision", &self.revision)
            .finish_non_exhaustive()
    }
}

/// Physical dispatch target. The logical selection remains owned by Runtime.
#[derive(Debug, Clone)]
pub struct RouteSelection {
    pub physical_provider: String,
    pub physical_model: String,
    pub thinking_level: Option<ThinkingLevel>,
    /// Effective logical route window captured for this selection; unknown remains `None`.
    pub effective_window: Option<u64>,
    pub outcome: RouteOutcome,
    pub retry_policy: InvocationRetryPolicy,
    /// Failure cooldown policy captured with this routing decision.
    pub cooldown_secs: u64,
    pub respect_retry_after: bool,
    pub preference: RoutePreference,
    /// Router-issued token fencing concurrent provisional reservations.
    pub reservation: u64,
    // Spec: PROTO-API-05 — true for per-agent cache-segment affinity, false for session affinity.
    pub segment_scoped: bool,
}

/// Router decision after a typed failure; Runtime alone decides whether switching is safe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteFeedback {
    Failover,
    OrdinaryRetry,
}

// Spec: PROTO-API-05
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteLoadScope {
    Segment,
    Attempt,
}

/// Opaque RAII load unit; dropping the last strong reference releases it (`PROTO-API-05`).
// Spec: PROTO-API-05
pub trait RouteLoadGuard: Send + Sync {}

/// One owner's virtual routing capability. It cannot modify native request history.
#[async_trait::async_trait]
pub trait ProviderRouter: Send + Sync {
    async fn resolve(&self, scope: &Scope, request: &RouteRequest) -> CoreResult<RouteSelection>;
    fn feedback(&self, selection: &RouteSelection, failure: &ProviderFailure, dispatch_identity: Option<&str>) -> RouteFeedback;
    /// Settle the exact provisional reservation after Runtime accepts or rejects it.
    fn settle(&self, selection: &RouteSelection, committed: Option<u64>);
    /// Retain segment membership or hand off reservation weight to an in-flight attempt.
    // Spec: PROTO-API-05 (PROTO-ACC-28)
    fn retain_load(&self, _selection: &RouteSelection, _scope: RouteLoadScope) -> Option<Arc<dyn RouteLoadGuard>> {
        None
    }
    /// Project only from physical rows; do not recursively invoke discovery.
    fn project_catalog(&self, group_id: &str, physical: &ModelCatalogSnapshot) -> Option<ProviderModelCatalog>;
    /// Physical members to refresh once for a targeted virtual catalog refresh.
    fn catalog_members(&self, group_id: &str) -> Vec<String>;
}

/// Safe public health classification for a member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BalanceHealth {
    Healthy,
    Cooldown,
    Unavailable,
    QuotaExcluded,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BalanceMember {
    pub id: String,
    pub session_count: u64,
    pub health: BalanceHealth,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_until_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining_ratio: Option<f64>,
}

/// A binding is projected only for an explicitly authorized live session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BalanceBinding {
    pub logical: ModelSpec,
    pub physical_provider: String,
    pub physical_model: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BalanceGroup {
    pub id: String,
    pub strategy: String,
    pub session_count: u64,
    pub members: Vec<BalanceMember>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focused_binding: Option<BalanceBinding>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RebalanceOutcome {
    pub moved: u64,
    pub pending: u64,
    pub unchanged: u64,
}

impl RebalanceOutcome {
    // Spec: PROTO-API-05 / BAL-API-05
    pub fn message(&self) -> String {
        if self.pending == 0 {
            format!("Balance rebalance: {} moved, {} pending, {} unchanged.", self.moved, self.pending, self.unchanged)
        } else {
            format!(
                "Balance rebalance: {} applied, {} queued, {} unchanged. Queued moves take effect on the next safe request for each agent. Active requests and native continuations stay on their current provider. No restart required.",
                self.moved, self.pending, self.unchanged
            )
        }
    }
}

/// Shared administration. Unknown targets and unavailable services are errors.
#[async_trait::async_trait]
pub trait BalanceService: Send + Sync {
    async fn show(&self, scope: &Scope, group_id: Option<&str>, focused_session: Option<&SessionId>) -> CoreResult<Vec<BalanceGroup>>;
    async fn rebalance(&self, scope: &Scope, group_id: Option<&str>) -> CoreResult<RebalanceOutcome>;
    /// Revalidate an administrative proposal against current routing eligibility.
    fn validate_move(&self, proposed: &RoutePreferenceMove) -> bool;
    /// Reconcile a successfully committed administrative move.
    fn move_applied(&self, proposed: &RoutePreferenceMove, revision: u64) -> bool;
    /// Release assignments belonging to this exact live session incarnation.
    fn session_closed(&self, session_id: &SessionId, incarnation: ScopeId);
}

/// Runtime-owned live preference snapshot. Scope identity fences close/reopen.
#[derive(Debug, Clone)]
pub struct RoutePreferenceSnapshot {
    pub session_id: SessionId,
    pub incarnation: ScopeId,
    pub revision: u64,
    pub busy: bool,
    pub preferences: Vec<RoutePreference>,
}

/// Compare-and-patch request for a single binding at a safe dispatch boundary.
#[derive(Debug, Clone)]
pub struct RoutePreferenceMove {
    pub session_id: SessionId,
    pub incarnation: ScopeId,
    pub revision: u64,
    /// Provider registry generation captured when the plan was created.
    pub generation: u64,
    pub expected: Option<RoutePreference>,
    pub replacement: RoutePreference,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteMoveResult {
    Moved,
    Pending,
    Stale,
}

/// Runtime owns preferences, leases, incarnation fencing and safe cutover.
#[async_trait::async_trait]
pub trait RoutePreferenceRuntime: Send + Sync {
    async fn snapshots(&self, scope: &Scope) -> CoreResult<Vec<RoutePreferenceSnapshot>>;
    async fn apply_move(&self, scope: &Scope, proposed: RoutePreferenceMove) -> CoreResult<RouteMoveResult>;
}
