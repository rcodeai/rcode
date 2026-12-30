//! Public, zero-I/O model catalog contracts shared by provider and consumer extensions.
//!
//! Spec: PROTO-API-05, PROTO-API-08

use crate::{ActivityStatus, ThinkingLevel};
use serde::{Deserialize, Serialize};

/// One allowlisted, safe model description returned by a provider or supplied as a manual row.
/// Catalog presence is descriptive only and does not whitelist model requests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderModelInfo {
    /// Exact nonempty provider model identifier.
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_levels: Option<Vec<ThinkingLevel>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vision: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_calling: Option<bool>,
}

/// Public state of one enabled provider's model catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelCatalogStatus {
    Loading,
    Unsupported,
    Failed,
    Stale,
    Available,
    ManualOnly,
}

/// Synchronous model-listing capability advertised by an `LlmProvider` (`PROTO-API-05`).
// Spec: PROTO-API-05
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelDiscoveryCapability {
    /// No model listing declared (default for legacy providers).
    #[default]
    Unsupported,
    /// Supports explicit `/model refresh` only; excluded from automatic startup/periodic discovery.
    ExplicitOnly,
    /// Supports explicit refresh and opts into automatic startup, activation, and periodic discovery.
    AutoDiscover,
}

/// Catalog state for one exact configured provider instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderModelCatalog {
    /// Exact configured provider instance ID.
    pub provider_id: String,
    pub status: ModelCatalogStatus,
    /// `None` means no committed catalog generation exists yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    /// An empty list with `Available` is a successful empty discovery result.
    pub models: Vec<ProviderModelInfo>,
    /// Unix milliseconds of the last successful refresh for this instance.
    pub refreshed_at_ms: Option<u64>,
}

impl ProviderModelCatalog {
    /// Projects catalog state to a stable, safe status label for user-facing summaries.
    /// Spec: PROTO-API-08
    pub fn state_name(&self) -> &'static str {
        match self.status {
            ModelCatalogStatus::Loading => "loading",
            ModelCatalogStatus::Unsupported => "unsupported",
            ModelCatalogStatus::Failed => "failed",
            ModelCatalogStatus::Stale => "stale",
            ModelCatalogStatus::Available if self.models.is_empty() => "empty",
            ModelCatalogStatus::Available => "ready",
            ModelCatalogStatus::ManualOnly => "manual_only",
        }
    }
}

/// Immutable process-wide view of enabled provider model catalogs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelCatalogSnapshot {
    /// Enabled provider instances, sorted by exact `provider_id`.
    pub providers: Vec<ProviderModelCatalog>,
}
impl ModelCatalogSnapshot {
    /// Returns a safe count-only summary for an explicit aggregate refresh.
    /// Spec: PROTO-API-08
    pub fn refresh_summary(&self) -> (ActivityStatus, String) {
        if self.providers.is_empty() {
            return (
                ActivityStatus::NoOp,
                "Model catalog refresh: no providers to refresh.".to_string(),
            );
        }

        let mut succeeded = 0;
        let mut failed = 0;
        let mut stale = 0;
        let mut unsupported = 0;
        let mut manual_only = 0;
        let mut loading = 0;
        let mut model_rows = 0;
        for provider in &self.providers {
            match provider.status {
                ModelCatalogStatus::Available => {
                    succeeded += 1;
                    model_rows += provider.models.len();
                }
                ModelCatalogStatus::Failed => failed += 1,
                ModelCatalogStatus::Stale => stale += 1,
                ModelCatalogStatus::Unsupported => unsupported += 1,
                ModelCatalogStatus::ManualOnly => manual_only += 1,
                ModelCatalogStatus::Loading => loading += 1,
            }
        }

        let failures = failed + stale;
        let status = if succeeded > 0 && failures > 0 {
            ActivityStatus::Partial
        } else if failures > 0 {
            ActivityStatus::Failed
        } else if succeeded > 0 {
            ActivityStatus::Succeeded
        } else {
            ActivityStatus::NoOp
        };
        let summary = format!(
            "Model catalog refresh: {succeeded} succeeded, {failed} failed, {stale} stale, \
             {unsupported} unsupported, {manual_only} manual-only, {loading} loading; \
             model rows: {model_rows}."
        );
        (status, summary)
    }
}

/// Optional owner for process-wide catalog snapshots and asynchronous refreshes.
#[async_trait::async_trait]
pub trait ModelCatalogProducer: Send + Sync {
    fn snapshot(&self) -> ModelCatalogSnapshot;
    async fn prepare_refresh(
        &self,
        _scope: &rcode_core::Scope,
        _provider_id: Option<&str>,
    ) -> rcode_core::CoreResult<()> {
        Ok(())
    }

    async fn refresh(
        &self,
        scope: &rcode_core::Scope,
        provider_id: Option<&str>,
    ) -> rcode_core::CoreResult<ModelCatalogSnapshot>;

    /// Refresh only the activation and logical route captured by the registry.
    async fn refresh_current(
        &self,
        _scope: &rcode_core::Scope,
        _provider_id: &str,
        _admission: &crate::ProviderAdmission,
    ) -> rcode_core::CoreResult<ModelCatalogSnapshot> {
        Err(rcode_core::CoreError::Config("guarded catalog refresh is unsupported".to_string()))
    }
}
