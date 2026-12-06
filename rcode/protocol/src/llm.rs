//! LLM provider request/response contracts and the thread-safe provider registry.
//!
//! Spec: PROTO-API-05, PROTO-DEC-02, PROTO-DEC-03

use crate::{DialogMessage, FinishReason, ThinkingLevel, TokenUsage, ToolDefinition};
use futures_core::Stream;
use rcode_core::{CoreError, CoreResult, Scope};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, PoisonError, RwLock};

/// One fully materialized LLM call request.
///
/// `extra` is an open extension slot carrying provider-specific options without editing
/// `rcode-protocol`.
///
/// Spec: PROTO-API-05
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LlmRequest {
    pub provider: String,
    pub model: String,
    pub system_prompt: Option<String>,
    pub messages: Vec<DialogMessage>,
    pub tools: Vec<ToolDefinition>,
    pub temperature: Option<f32>,
    pub max_tokens: Option<u32>,
    /// Request deadline override. `None` uses the provider default (and no deadline when the
    /// provider has none); `Some(0)` explicitly disables the deadline. Timeout enforcement is
    /// owned by provider implementations, not by this contract crate.
    pub timeout_ms: Option<u64>,
    /// Retry-budget override. `None` uses the provider default (and no retries when the provider
    /// has none); `Some(0)` explicitly disables retries. Retry execution is owned by provider
    /// implementations, not by this contract crate.
    pub max_retries: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<ThinkingLevel>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

/// One fully assembled LLM response.
///
/// Spec: PROTO-API-05
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmResponse {
    pub message: DialogMessage,
    pub finish_reason: FinishReason,
    pub usage: TokenUsage,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

/// Incremental event emitted by a streaming LLM call.
///
/// Spec: PROTO-API-05, PROTO-DEC-02
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LlmStreamEvent {
    /// Incremental answer text only.
    TextDelta(String),
    /// Explicitly identified readable provider thinking, not answer text.
    ThinkingDelta(String),
    /// The final assembled response; the stream ends after this event.
    Completed(LlmResponse),
}

/// Async stream returned by `LlmProvider::stream` (no synchronous callback impedance mismatch).
///
/// Spec: PROTO-API-05, PROTO-DEC-02
pub type LlmEventStream = Pin<
    Box<dyn Stream<Item = rcode_core::CoreResult<LlmStreamEvent>> + Send>,
>;

/// LLM provider implementation registered by official or user extensions.
///
/// Spec: PROTO-API-05
#[async_trait::async_trait]
pub trait LlmProvider: Send + Sync {
    fn id(&self) -> &str;
    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse>;
    async fn stream(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream>;
}

/// Thread-safe provider-id → implementation registry supporting hot upsert and removal.
///
/// Spec: PROTO-API-05, PROTO-DEC-03
#[derive(Default)]
pub struct ProviderRegistry {
    providers: RwLock<HashMap<String, Arc<dyn LlmProvider>>>,
}

impl ProviderRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a provider, rejecting duplicate IDs.
    pub fn register(&self, provider: Arc<dyn LlmProvider>) -> CoreResult<()> {
        let id = provider.id().to_string();
        let mut providers = self
            .providers
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if providers.contains_key(&id) {
            return Err(CoreError::External {
                extension: "rcode-protocol".to_string(),
                message: format!("duplicate LLM provider id: {id}"),
            });
        }
        providers.insert(id, provider);
        Ok(())
    }

    /// Inserts or replaces a provider by ID (supports hot-reloading configured providers).
    pub fn upsert(&self, provider: Arc<dyn LlmProvider>) {
        let id = provider.id().to_string();
        let mut providers = self
            .providers
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        providers.insert(id, provider);
    }

    /// Removes a provider by ID, returning the previous handle if present.
    pub fn remove(&self, id: &str) -> Option<Arc<dyn LlmProvider>> {
        let mut providers = self
            .providers
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        providers.remove(id)
    }

    /// Looks up a provider by ID.
    pub fn get(&self, id: &str) -> Option<Arc<dyn LlmProvider>> {
        let providers = self.providers.read().unwrap_or_else(PoisonError::into_inner);
        providers.get(id).map(Arc::clone)
    }

    /// Lists registered provider IDs in deterministic ascending order.
    pub fn list(&self) -> Vec<String> {
        let providers = self.providers.read().unwrap_or_else(PoisonError::into_inner);
        let mut ids: Vec<String> = providers.keys().cloned().collect();
        ids.sort();
        ids
    }
}
