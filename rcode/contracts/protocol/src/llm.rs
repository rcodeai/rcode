//! LLM provider request/response contracts and the thread-safe provider registry.
//!
//! Spec: PROTO-API-05, PROTO-DEC-02, PROTO-DEC-03

use crate::{
    DialogMessage, FinishReason, LlmPromptCacheResponse, LlmPromptCacheStream, PromptCacheContext,
    Role, ThinkingLevel, TokenUsage, ToolCallRequest, ToolDefinition,
    PROVIDER_CONTINUATION_KEY, THINKING_DISPLAY_KEY,
};
use crate::domain::DebugSafeExtra;
use futures_core::Stream;
use rcode_core::{ConfigStore, CoreError, CoreResult, Scope};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{hash_map::Entry, HashMap, HashSet};
use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::{Arc, PoisonError, RwLock};

/// One fully materialized LLM call request.
///
/// `extra` is an open extension slot carrying provider-specific options without editing
/// `rcode-protocol`.
///
/// Spec: PROTO-API-05
#[derive(Clone, Serialize, Deserialize)]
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

impl std::fmt::Debug for LlmRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LlmRequest")
            .field("provider", &self.provider)
            .field("model", &self.model)
            .field("system_prompt", &self.system_prompt)
            .field("messages", &self.messages)
            .field("tools", &self.tools)
            .field("temperature", &self.temperature)
            .field("max_tokens", &self.max_tokens)
            .field("timeout_ms", &self.timeout_ms)
            .field("max_retries", &self.max_retries)
            .field("thinking_level", &self.thinking_level)
            .field("extra", &DebugSafeExtra(&self.extra))
            .finish()
    }
}

/// One fully assembled LLM response.
///
/// Spec: PROTO-API-05
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmResponse {
    pub message: DialogMessage,
    pub finish_reason: FinishReason,
    pub usage: TokenUsage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_output_duration_ns: Option<NonZeroU64>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

impl std::fmt::Debug for LlmResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LlmResponse")
            .field("message", &self.message)
            .field("finish_reason", &self.finish_reason)
            .field("request_output_duration_ns", &self.request_output_duration_ns)
            .field("usage", &self.usage)
            .field("extra", &DebugSafeExtra(&self.extra))
            .finish()
    }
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

/// Native wire dialect for provider-owned continuation state.
///
/// Spec: PROTO-API-05
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeContinuationDialect {
    /// Anthropic Messages wire dialect.
    AnthropicMessages,
    /// DeepSeek Chat Completions wire dialect.
    DeepseekChat,
    /// Kimi Chat Completions wire dialect.
    KimiChat,
    /// OpenAI Responses API wire dialect, not Chat Completions.
    OpenaiResponses,
    /// DeepSeek Responses API wire dialect, distinct from `DeepseekChat`.
    DeepseekResponses,
}

/// Provider capability for producing and replaying native continuation state.
///
/// Spec: PROTO-API-05
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeContinuationCapability {
    pub dialect: NativeContinuationDialect,
    /// Stable, nonsecret adapter label; change it whenever the effective route/account identity changes.
    pub scope: String,
}

/// Versioned provider-native continuation envelope stored in assistant message metadata.
///
/// Spec: PROTO-API-05
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderContinuation {
    /// The only currently defined envelope version is `1`.
    pub version: u32,
    /// Exact `LlmProvider::id()` registration ID that produced this value.
    pub provider: String,
    /// Exact requested model string that produced this value.
    pub model: String,
    /// Native wire dialect; MUST match the producing adapter's capability.
    pub dialect: NativeContinuationDialect,
    /// Exact nonsecret scope label from the producing adapter's capability.
    pub scope: String,
    /// Complete dialect-owned opaque wire JSON; preserve its value and array order.
    pub payload: Value,
    /// Version-1 lowercase hexadecimal SHA-256 fingerprint of the required message prefix.
    pub prefix: String,
}

impl std::fmt::Debug for ProviderContinuation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderContinuation")
            .field("version", &self.version)
            .field("provider", &self.provider)
            .field("model", &self.model)
            .field("dialect", &self.dialect)
            .field("scope", &self.scope)
            .finish()
    }
}

/// Failure to construct the canonical request-prefix preimage.
#[derive(Debug)]
pub enum NativeContinuationPrefixError {
    PrefixLengthOutOfRange { prefix_len: usize, message_count: usize },
    Serialization(serde_json::Error),
}

#[derive(Serialize)]
struct NativeContinuationRequestPrefix<'a> {
    provider: &'a str,
    model: &'a str,
    system_prompt: &'a Option<String>,
    messages: Vec<NativeContinuationMessagePrefix<'a>>,
    tools: &'a [ToolDefinition],
    temperature: &'a Option<f32>,
    max_tokens: &'a Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    thinking_level: Option<&'a ThinkingLevel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    extra: Option<NativeContinuationExtra<'a>>,
}

#[derive(Serialize)]
struct NativeContinuationMessagePrefix<'a> {
    role: Role,
    content: &'a str,
    tool_calls: &'a [ToolCallRequest],
    tool_call_id: Option<&'a str>,
    extra: NativeContinuationExtra<'a>,
}

struct NativeContinuationExtra<'a>(&'a Map<String, Value>);

impl NativeContinuationExtra<'_> {
    fn filtered_len(&self) -> usize {
        let mut entry_count = self.0.len();
        if self.0.contains_key(THINKING_DISPLAY_KEY) {
            entry_count -= 1;
        }
        if self.0.contains_key(PROVIDER_CONTINUATION_KEY) {
            entry_count -= 1;
        }
        entry_count
    }
}

impl Serialize for NativeContinuationExtra<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut map = serializer.serialize_map(Some(self.filtered_len()))?;
        for (key, value) in self.0 {
            if key.as_str() == THINKING_DISPLAY_KEY || key.as_str() == PROVIDER_CONTINUATION_KEY {
                continue;
            }
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

fn canonicalize_native_continuation_json(value: Value) -> Value {
    match value {
        Value::Array(values) => Value::Array(
            values
                .into_iter()
                .map(canonicalize_native_continuation_json)
                .collect(),
        ),
        Value::Object(values) => {
            let mut entries: Vec<_> = values.into_iter().collect();
            entries.sort_unstable_by(|(left, _), (right, _)| {
                left.as_bytes().cmp(right.as_bytes())
            });
            let mut canonical = Map::new();
            for (key, value) in entries {
                canonical.insert(key, canonicalize_native_continuation_json(value));
            }
            Value::Object(canonical)
        }
        value => value,
    }
}

/// Builds deterministic, domain-separated bytes for a prefix of an effective `LlmRequest`.
/// Pure and zero-I/O; returns the canonical preimage and does not compute SHA-256.
///
/// Spec: PROTO-API-05
pub fn native_continuation_prefix_bytes(
    effective_request: &LlmRequest,
    prefix_len: usize,
) -> Result<Vec<u8>, NativeContinuationPrefixError> {
    let message_count = effective_request.messages.len();
    if prefix_len > message_count {
        return Err(NativeContinuationPrefixError::PrefixLengthOutOfRange {
            prefix_len,
            message_count,
        });
    }

    let messages = effective_request.messages[..prefix_len]
        .iter()
        .map(|message| NativeContinuationMessagePrefix {
            role: message.role,
            content: &message.content,
            tool_calls: &message.tool_calls,
            tool_call_id: message.tool_call_id.as_deref(),
            extra: NativeContinuationExtra(&message.extra),
        })
        .collect();
    let extra = NativeContinuationExtra(&effective_request.extra);
    let extra = if extra.filtered_len() == 0 {
        None
    } else {
        Some(extra)
    };
    let projection = NativeContinuationRequestPrefix {
        provider: &effective_request.provider,
        model: &effective_request.model,
        system_prompt: &effective_request.system_prompt,
        messages,
        tools: &effective_request.tools,
        temperature: &effective_request.temperature,
        max_tokens: &effective_request.max_tokens,
        thinking_level: effective_request.thinking_level.as_ref(),
        extra,
    };
    let projection = serde_json::to_value(projection)
        .map_err(NativeContinuationPrefixError::Serialization)?;
    let projection = canonicalize_native_continuation_json(projection);

    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"rcode.provider-continuation.prefix.v1\0");
    serde_json::to_writer(&mut bytes, &projection)
        .map_err(NativeContinuationPrefixError::Serialization)?;
    Ok(bytes)
}

/// LLM provider implementation registered by official or user extensions.
///
/// Spec: PROTO-API-05
#[async_trait::async_trait]
pub trait LlmProvider: Send + Sync {
    fn id(&self) -> &str;
    /// Synchronous, object-safe capability query. The default keeps legacy providers opted out.
    fn native_continuation(&self) -> Option<&NativeContinuationCapability> {
        None
    }
    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse>;
    async fn stream(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream>;
    /// Optional cache-aware path. Legacy providers delegate unchanged and return no candidate.
    async fn complete_with_cache(
        &self,
        scope: &Scope,
        req: &LlmRequest,
        _cache: &PromptCacheContext,
    ) -> CoreResult<LlmPromptCacheResponse> {
        Ok(LlmPromptCacheResponse {
            response: self.complete(scope, req).await?,
            candidate: None,
        })
    }
    /// Optional cache-aware path. Legacy providers delegate unchanged and return no candidate.
    async fn stream_with_cache(
        &self,
        scope: &Scope,
        req: &LlmRequest,
        _cache: &PromptCacheContext,
    ) -> CoreResult<LlmPromptCacheStream> {
        Ok(LlmPromptCacheStream {
            stream: self.stream(scope, req).await?,
            candidate: None,
        })
    }
}

/// Thread-safe registry of enabled LLM providers and their startup-declared owners.
///
/// Spec: PROTO-API-05
pub struct ProviderRegistry {
    inner: Arc<ProviderRegistryInner>,
}

struct ProviderRegistryInner {
    config_store: ConfigStore,
    state: RwLock<ProviderRegistryState>,
}

#[derive(Default)]
struct ProviderRegistryState {
    plugin_providers: HashMap<String, Option<Arc<dyn LlmProvider>>>,
    configured_providers: HashMap<String, Arc<dyn LlmProvider>>,
    configured_owner_claimed: bool,
}

/// Opaque, registry-bound authority for one permanently reserved plugin provider ID.
pub struct PluginProviderOwner {
    registry: std::sync::Weak<ProviderRegistryInner>,
    id: String,
}

/// Opaque, registry-bound authority for the configured-provider set.
pub struct ConfiguredProviderOwner {
    registry: std::sync::Weak<ProviderRegistryInner>,
}

fn provider_registry_error(message: &'static str) -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: message.to_string(),
    }
}

impl ProviderRegistry {
    /// Binds this registry to the supplied composition root's configuration store.
    pub fn new(root: &Scope) -> Self {
        Self {
            inner: Arc::new(ProviderRegistryInner {
                config_store: root.config_store().clone(),
                state: RwLock::new(ProviderRegistryState::default()),
            }),
        }
    }

    /// Permanently reserves an exact plugin ID and returns authority limited to that ID.
    pub fn declare_plugin(&self, id: &str) -> CoreResult<PluginProviderOwner> {
        let id = id.to_string();
        if id.is_empty() {
            return Err(provider_registry_error("provider ID must not be empty"));
        }
        let owner_id = id.clone();
        let mut state = self
            .inner
            .state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if self.inner.config_store.is_startup_frozen() {
            return Err(CoreError::ConfigStoreStartupClosed {
                operation: "declare_plugin",
            });
        }
        if state.plugin_providers.contains_key(&id)
            || state.configured_providers.contains_key(&id)
        {
            return Err(provider_registry_error("provider ID is already reserved"));
        }
        state.plugin_providers.insert(id, None);
        Ok(PluginProviderOwner {
            registry: Arc::downgrade(&self.inner),
            id: owner_id,
        })
    }

    /// Claims the sole configured-provider authority.
    pub fn claim_configured_owner(&self) -> CoreResult<ConfiguredProviderOwner> {
        let mut state = self
            .inner
            .state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if self.inner.config_store.is_startup_frozen() {
            return Err(CoreError::ConfigStoreStartupClosed {
                operation: "claim_configured_owner",
            });
        }
        if state.configured_owner_claimed {
            return Err(provider_registry_error(
                "configured provider owner has already been claimed",
            ));
        }
        state.configured_owner_claimed = true;
        Ok(ConfiguredProviderOwner {
            registry: Arc::downgrade(&self.inner),
        })
    }

    /// Looks up an enabled provider.
    pub fn get(&self, id: &str) -> Option<Arc<dyn LlmProvider>> {
        let state = self
            .inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        state
            .plugin_providers
            .get(id)
            .and_then(Option::as_ref)
            .or_else(|| state.configured_providers.get(id))
            .map(Arc::clone)
    }

    /// Lists enabled provider IDs in deterministic ascending order.
    pub fn list(&self) -> Vec<String> {
        let state = self
            .inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let mut ids: Vec<String> = state.configured_providers.keys().cloned().collect();
        ids.extend(state.plugin_providers.iter().filter_map(|(id, provider)| {
            provider.as_ref().map(|_| id.clone())
        }));
        drop(state);
        ids.sort();
        ids
    }
}

impl PluginProviderOwner {
    /// Returns the exact ID permanently reserved by this capability.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Enables this reserved ID when disabled.
    pub fn enable(&self, provider: Arc<dyn LlmProvider>) -> CoreResult<()> {
        let registry = self
            .registry
            .upgrade()
            .ok_or_else(|| provider_registry_error("provider registry no longer exists"))?;
        let provider_id = provider.id().to_string();
        if provider_id != self.id {
            return Err(provider_registry_error(
                "provider ID does not match its reservation",
            ));
        }
        let mut state = registry
            .state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let slot = state
            .plugin_providers
            .get_mut(&self.id)
            .ok_or_else(|| provider_registry_error("plugin provider reservation is unavailable"))?;
        if slot.is_some() {
            return Err(provider_registry_error("plugin provider is already enabled"));
        }
        *slot = Some(provider);
        Ok(())
    }

    /// Replaces the enabled provider for this ID.
    pub fn replace(&self, provider: Arc<dyn LlmProvider>) -> CoreResult<()> {
        let registry = self
            .registry
            .upgrade()
            .ok_or_else(|| provider_registry_error("provider registry no longer exists"))?;
        let provider_id = provider.id().to_string();
        if provider_id != self.id {
            return Err(provider_registry_error(
                "provider ID does not match its reservation",
            ));
        }
        let mut state = registry
            .state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let slot = state
            .plugin_providers
            .get_mut(&self.id)
            .ok_or_else(|| provider_registry_error("plugin provider reservation is unavailable"))?;
        if slot.is_none() {
            return Err(provider_registry_error("plugin provider is disabled"));
        }
        let previous = slot.replace(provider);
        drop(state);
        drop(previous);
        Ok(())
    }

    /// Disables this ID without releasing its reservation.
    pub fn disable(&self) -> CoreResult<()> {
        let registry = self
            .registry
            .upgrade()
            .ok_or_else(|| provider_registry_error("provider registry no longer exists"))?;
        let mut state = registry
            .state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let slot = state
            .plugin_providers
            .get_mut(&self.id)
            .ok_or_else(|| provider_registry_error("plugin provider reservation is unavailable"))?;
        let previous = slot.take();
        drop(state);
        drop(previous);
        Ok(())
    }
}

impl ConfiguredProviderOwner {
    /// Read-only precommit check of candidate IDs against each other and plugin reservations.
    pub fn validate_ids(&self, ids: &[String]) -> CoreResult<()> {
        let registry = self
            .registry
            .upgrade()
            .ok_or_else(|| provider_registry_error("provider registry no longer exists"))?;
        let mut seen = HashSet::with_capacity(ids.len());
        for id in ids {
            if id.is_empty() {
                return Err(provider_registry_error("provider ID must not be empty"));
            }
            if !seen.insert(id.as_str()) {
                return Err(provider_registry_error("configured provider IDs must be unique"));
            }
        }
        let state = registry
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if ids
            .iter()
            .any(|id| state.plugin_providers.contains_key(id))
        {
            return Err(provider_registry_error(
                "provider ID conflicts with a plugin reservation",
            ));
        }
        Ok(())
    }

    /// Atomically replaces the configured-provider set after revalidating every ID.
    pub fn replace_all(&self, providers: Vec<Arc<dyn LlmProvider>>) -> CoreResult<()> {
        let registry = self
            .registry
            .upgrade()
            .ok_or_else(|| provider_registry_error("provider registry no longer exists"))?;
        let mut configured = HashMap::with_capacity(providers.len());
        for provider in providers {
            let id = provider.id().to_string();
            if id.is_empty() {
                return Err(provider_registry_error("provider ID must not be empty"));
            }
            match configured.entry(id) {
                Entry::Vacant(entry) => {
                    entry.insert(provider);
                }
                Entry::Occupied(_) => {
                    return Err(provider_registry_error(
                        "configured provider IDs must be unique",
                    ));
                }
            }
        }
        let mut state = registry
            .state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if configured
            .keys()
            .any(|id| state.plugin_providers.contains_key(id))
        {
            return Err(provider_registry_error(
                "provider ID conflicts with a plugin reservation",
            ));
        }
        let previous = std::mem::replace(&mut state.configured_providers, configured);
        drop(state);
        drop(previous);
        Ok(())
    }
}
