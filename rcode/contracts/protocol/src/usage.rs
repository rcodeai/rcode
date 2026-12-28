//! Provider quota reporting contracts.
//!
//! Spec: PROTO-API-05

use rcode_core::{CoreResult, Scope};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "target")]
pub enum UsageScope {
    Account,
    Organization,
    Project,
    Model(String),
    ModelGroup(String),
    Custom(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "value")]
pub enum UsageUnit {
    Requests,
    Tokens,
    Percentage,
    Credits,
    Currency(String),
    Custom(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageLimit {
    pub id: String,
    pub label: String,
    pub scope: UsageScope,
    pub unit: UsageUnit,
    pub total: Option<f64>,
    pub used: Option<f64>,
    pub remaining: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining_ratio: Option<f64>,
    pub used_ratio: Option<f64>,
    pub window_ms: Option<u64>,
    pub reset_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageStatus { Ready, Unsupported, Failed, Stale }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderUsageReport {
    pub provider_id: String,
    pub observed_at_ms: Option<u64>,
    pub status: UsageStatus,
    pub limits: Vec<UsageLimit>,
    pub diagnostic: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderUsageSnapshot {
    pub providers: Vec<ProviderUsageReport>,
}

/// Identity- and activation-bound quota evidence for one physical dispatch.
/// The service must revalidate this handle immediately before it affects routing.
#[derive(Clone)]
pub struct UsageEvidence {
    pub provider: std::sync::Arc<dyn crate::LlmProvider>,
    pub identity: String,
    pub revision: u64,
    pub limits: Vec<UsageLimit>,
    pub remaining_ratio: Option<f64>,
    pub expires_at_ms: u64,
}

#[async_trait::async_trait]
pub trait ProviderUsageService: Send + Sync {
    fn snapshot(&self) -> ProviderUsageSnapshot;
    fn evidence(&self, provider: &std::sync::Arc<dyn crate::LlmProvider>, model: &str, model_groups: &[String]) -> Option<UsageEvidence>;
    fn evidence_current(&self, evidence: &UsageEvidence) -> bool;
    /// Records an adapter's inference response observation without performing I/O.
    fn begin_observation(&self, provider_id: &str, identity: &str) -> Option<u64>;
    fn observe(&self, provider_id: &str, identity: &str, epoch: u64, observed_at_ms: u64, observed_at: std::time::Instant, limits: Vec<UsageLimit>);
    async fn query(&self, scope: &Scope, provider_id: Option<&str>, refresh: bool)
        -> CoreResult<ProviderUsageSnapshot>;
}
