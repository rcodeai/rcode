//! LLM provider request/response contracts and the thread-safe provider registry.
//!
//! Spec: PROTO-API-05, PROTO-DEC-02, PROTO-DEC-03

use crate::{
    DialogMessage, FinishReason, LlmPromptCacheResponse, LlmPromptCacheStream, ModelCatalogProducer,
    ModelCatalogSnapshot, ModelCatalogStatus, ProviderModelCatalog, PromptCacheContext, Role,
    ThinkingLevel, TokenUsage, ToolCallRequest, ToolDefinition, BGTASK_PRIVATE_EXTRA_KEYS,
    PROVIDER_CONTINUATION_KEY, THINKING_DISPLAY_KEY, TOOL_PRESENTATION_KEY,
};
use crate::domain::DebugSafeExtra;
use crate::history::{projected_system_injection_content, TURN_INJECTION_PROJECTED_KEY};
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
    /// Streaming idle-timeout override. `None` inherits the effective request timeout;
    /// `Some(0)` disables the idle deadline. Timeout enforcement is owned by provider
    /// implementations, not by this contract crate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streaming_timeout_ms: Option<u64>,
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
            .field("streaming_timeout_ms", &self.streaming_timeout_ms)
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

struct NativeContinuationExtra<'a> {
    map: &'a Map<String, Value>,
    skip_projected: bool,
}

impl NativeContinuationExtra<'_> {
    fn filtered_len(&self) -> usize {
        let mut entry_count = self.map.len();
        if self.map.contains_key(THINKING_DISPLAY_KEY) {
            entry_count -= 1;
        }
        if self.map.contains_key(PROVIDER_CONTINUATION_KEY) {
            entry_count -= 1;
        }
        if self.map.contains_key(TOOL_PRESENTATION_KEY) {
            entry_count -= 1;
        }
        for key in BGTASK_PRIVATE_EXTRA_KEYS {
            if self.map.contains_key(*key) {
                entry_count -= 1;
            }
        }
        if self.skip_projected && self.map.contains_key(TURN_INJECTION_PROJECTED_KEY) {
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
        for (key, value) in self.map {
            if key.as_str() == THINKING_DISPLAY_KEY
                || key.as_str() == PROVIDER_CONTINUATION_KEY
                || key.as_str() == TOOL_PRESENTATION_KEY
                || BGTASK_PRIVATE_EXTRA_KEYS.contains(&key.as_str())
                || (self.skip_projected && key.as_str() == TURN_INJECTION_PROJECTED_KEY)
            {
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
        .map(|message| {
            let projected = projected_system_injection_content(message);
            let (role, content) = match projected {
                Some(content) => (Role::System, content),
                None => (message.role, message.content.as_str()),
            };
            NativeContinuationMessagePrefix {
                role,
                content,
                tool_calls: &message.tool_calls,
                tool_call_id: message.tool_call_id.as_deref(),
                extra: NativeContinuationExtra {
                    map: &message.extra,
                    skip_projected: projected.is_some(),
                },
            }
        })
        .collect();
    let extra = NativeContinuationExtra {
        map: &effective_request.extra,
        skip_projected: false,
    };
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
        extra,
    };
    let projection = serde_json::to_value(projection)
        .map_err(NativeContinuationPrefixError::Serialization)?;
    let projection = canonicalize_native_continuation_json(projection);

    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"rcode.provider-continuation.prefix.v2\0");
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
    fn native_continuation(&self) -> Option<NativeContinuationCapability> {
        None
    }
    /// Synchronous, object-safe capability query. True preserves injected system messages in
    /// place; the default keeps legacy providers non-positional so the runtime projects marked
    /// system injections as labelled user notices at the same positions.
    fn positional_system_injection(&self) -> bool {
        false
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
    /// Optional remote model discovery. `None` means unsupported; an empty vector is a successful empty result.
    async fn list_models(&self, _scope: &Scope) -> CoreResult<Option<Vec<crate::ProviderModelInfo>>> {
        Ok(None)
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

type ModelCatalogWake = dyn Fn() + Send + Sync;

#[derive(Default)]
struct ProviderRegistryState {
    plugin_providers: HashMap<String, Option<Arc<dyn LlmProvider>>>,
    configured_providers: HashMap<String, Arc<dyn LlmProvider>>,
    configured_owner_claimed: bool,
    catalog_producer: Option<std::sync::Weak<dyn ModelCatalogProducer>>,
    catalog_watchers: Vec<std::sync::Weak<ModelCatalogWake>>,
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
fn enabled_providers_from_state(
    state: &ProviderRegistryState,
) -> Vec<(String, Arc<dyn LlmProvider>)> {
    let mut providers: Vec<_> = state
        .configured_providers
        .iter()
        .map(|(id, provider)| (id.clone(), Arc::clone(provider)))
        .collect();
    providers.extend(state.plugin_providers.iter().filter_map(|(id, provider)| {
        provider
            .as_ref()
            .map(|provider| (id.clone(), Arc::clone(provider)))
    }));
    providers.sort_by(|left, right| left.0.cmp(&right.0));
    providers
}

fn unsupported_catalog_snapshot(
    providers: &[(String, Arc<dyn LlmProvider>)],
) -> ModelCatalogSnapshot {
    ModelCatalogSnapshot {
        providers: providers
            .iter()
            .map(|(provider_id, _)| ProviderModelCatalog {
                provider_id: provider_id.clone(),
                status: ModelCatalogStatus::Unsupported,
                generation: None,
                models: Vec::new(),
                refreshed_at_ms: None,
            })
            .collect(),
    }
}

fn same_enabled_provider_instances(
    before: &[(String, Arc<dyn LlmProvider>)],
    after: &[(String, Arc<dyn LlmProvider>)],
    provider_id: &str,
) -> bool {
    let Some((_, previous)) = before.iter().find(|(id, _)| id == provider_id) else {
        return false;
    };
    let Some((_, current)) = after.iter().find(|(id, _)| id == provider_id) else {
        return false;
    };
    Arc::ptr_eq(previous, current)
}

fn retain_current_catalog_instances(
    mut snapshot: ModelCatalogSnapshot,
    before: &[(String, Arc<dyn LlmProvider>)],
    after: &[(String, Arc<dyn LlmProvider>)],
) -> ModelCatalogSnapshot {
    snapshot.providers.retain(|catalog| {
        same_enabled_provider_instances(before, after, &catalog.provider_id)
    });
    snapshot
        .providers
        .sort_by(|left, right| left.provider_id.cmp(&right.provider_id));
    snapshot
}

fn provider_catalog_weak(
    state: &ProviderRegistryState,
) -> Option<std::sync::Weak<dyn ModelCatalogProducer>> {
    state.catalog_producer.as_ref().map(std::sync::Weak::clone)
}
fn notify_model_catalog_watchers(inner: &ProviderRegistryInner) {
    let callbacks = {
        let mut state = inner
            .state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let mut callbacks = Vec::with_capacity(state.catalog_watchers.len());
        state.catalog_watchers.retain(|watcher| {
            if let Some(callback) = watcher.upgrade() {
                callbacks.push(callback);
                true
            } else {
                false
            }
        });
        callbacks
    };
    for callback in callbacks {
        callback();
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
    /// Returns one coherent, sorted snapshot of enabled provider instance IDs and handles.
    pub fn enabled_providers(&self) -> Vec<(String, Arc<dyn LlmProvider>)> {
        let state = self
            .inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        enabled_providers_from_state(&state)
    }

    /// Runs a synchronous callback only while the exact provider instance remains enabled.
    ///
    /// The callback must not await, perform I/O, reenter this registry, or publish events.
    /// Spec: PROTO-API-05
    pub fn with_current_provider<R>(
        &self,
        id: &str,
        expected: &Arc<dyn LlmProvider>,
        f: impl FnOnce() -> R,
    ) -> Option<R> {
        let state = self
            .inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let provider = state
            .plugin_providers
            .get(id)
            .and_then(Option::as_ref)
            .or_else(|| state.configured_providers.get(id))?;
        if !Arc::ptr_eq(provider, expected) {
            return None;
        }
        Some(f())
    }

    /// Registers a weak, process-local catalog invalidation callback.
    ///
    /// The callback should be nonblocking and only schedule a snapshot reread. Retaining `wake`
    /// keeps the subscription live; dropping it unsubscribes.
    /// Spec: PROTO-API-05
    pub fn watch_model_catalog(&self, wake: &Arc<dyn Fn() + Send + Sync>) {
        let mut state = self
            .inner
            .state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let mut already_registered = false;
        state.catalog_watchers.retain(|watcher| {
            let Some(callback) = watcher.upgrade() else {
                return false;
            };
            already_registered |= Arc::ptr_eq(&callback, wake);
            true
        });
        if !already_registered {
            state.catalog_watchers.push(Arc::downgrade(wake));
        }
    }

    /// Signals local catalog subscribers after a producer changes its visible projection.
    ///
    /// Callbacks run after registry locks are released. This does not publish an event.
    /// Spec: PROTO-API-05
    pub fn notify_model_catalog_changed(&self) {
        notify_model_catalog_watchers(&self.inner);
    }

    /// Returns the process-wide catalog snapshot without performing provider I/O.
    pub fn model_catalog_snapshot(&self) -> ModelCatalogSnapshot {
        let (enabled, producer) = {
            let state = self
                .inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            (
                enabled_providers_from_state(&state),
                provider_catalog_weak(&state).and_then(|producer| producer.upgrade()),
            )
        };
        let Some(producer) = producer else {
            return unsupported_catalog_snapshot(&enabled);
        };
        let snapshot = producer.snapshot();
        let current = self.enabled_providers();
        retain_current_catalog_instances(snapshot, &enabled, &current)
    }

    /// Refreshes one enabled provider instance or all enabled instances through the installed owner.
    pub async fn refresh_model_catalog(
        &self,
        scope: &Scope,
        provider_id: Option<&str>,
    ) -> CoreResult<ModelCatalogSnapshot> {
        let producer = {
            let state = self
                .inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            provider_catalog_weak(&state).and_then(|producer| producer.upgrade())
        };
        if let Some(producer) = &producer {
            producer.prepare_refresh(scope, provider_id).await?;
        }
        let enabled = self.enabled_providers();
        let expected_provider = provider_id.and_then(|id| {
            enabled
                .iter()
                .find(|(enabled_id, _)| enabled_id == id)
                .map(|(_, provider)| provider)
        });
        if provider_id.is_some() && expected_provider.is_none() {
            return Err(provider_registry_error("provider is not enabled"));
        }
        let Some(producer) = producer else {
            if let (Some(provider_id), Some(expected)) = (provider_id, expected_provider) {
                let mut snapshot = unsupported_catalog_snapshot(&enabled);
                snapshot
                    .providers
                    .retain(|catalog| catalog.provider_id == provider_id);
                return Ok(self
                    .with_current_provider(provider_id, expected, || snapshot)
                    .unwrap_or_default());
            }
            return Ok(unsupported_catalog_snapshot(&enabled));
        };
        let snapshot = producer.refresh(scope, provider_id).await?;
        if let (Some(provider_id), Some(expected)) = (provider_id, expected_provider) {
            let selected = ModelCatalogSnapshot {
                providers: snapshot
                    .providers
                    .into_iter()
                    .filter(|catalog| catalog.provider_id == provider_id)
                    .collect(),
            };
            return Ok(self
                .with_current_provider(provider_id, expected, || selected)
                .unwrap_or_default());
        }
        let current = self.enabled_providers();
        Ok(retain_current_catalog_instances(
            snapshot,
            &enabled,
            &current,
        ))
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
        drop(state);
        notify_model_catalog_watchers(&registry);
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
        let changed = slot
            .as_ref()
            .is_some_and(|current| !Arc::ptr_eq(current, &provider));
        let previous = slot.replace(provider);
        drop(state);
        drop(previous);
        if changed {
            notify_model_catalog_watchers(&registry);
        }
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
        let changed = previous.is_some();
        drop(state);
        drop(previous);
        if changed {
            notify_model_catalog_watchers(&registry);
        }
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
        let changed = state.configured_providers.len() != configured.len()
            || configured.iter().any(|(id, provider)| {
                state.configured_providers.get(id).map_or(true, |current| {
                    !Arc::ptr_eq(current, provider)
                })
            });
        let previous = std::mem::replace(&mut state.configured_providers, configured);
        drop(state);
        drop(previous);
        if changed {
            notify_model_catalog_watchers(&registry);
        }
        Ok(())
    }
    /// Installs the optional process-wide model catalog producer exactly once.
    pub fn install_catalog(
        &self,
        producer: std::sync::Weak<dyn ModelCatalogProducer>,
    ) -> CoreResult<()> {
        if producer.upgrade().is_none() {
            return Err(provider_registry_error("model catalog producer is unavailable"));
        }
        let registry = self
            .registry
            .upgrade()
            .ok_or_else(|| provider_registry_error("provider registry no longer exists"))?;
        let mut state = registry
            .state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if registry.config_store.is_startup_frozen() {
            return Err(CoreError::ConfigStoreStartupClosed {
                operation: "install_catalog",
            });
        }
        if state.catalog_producer.is_some() {
            return Err(provider_registry_error(
                "model catalog producer has already been installed",
            ));
        }
        state.catalog_producer = Some(producer);
        drop(state);
        notify_model_catalog_watchers(&registry);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn request(messages: Vec<DialogMessage>) -> LlmRequest {
        LlmRequest {
            provider: "third-party".to_string(),
            model: "model".to_string(),
            system_prompt: Some("system".to_string()),
            messages,
            tools: Vec::new(),
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: None,
            extra: Map::new(),
        }
    }

    fn marked_system_injection(content: &str, timestamp_ms: u64) -> DialogMessage {
        let mut message = DialogMessage::system(content, timestamp_ms);
        message.extra.insert(
            "turn_injection".to_string(),
            json!({"id": "injection-1", "source_id": "cli"}),
        );
        message
    }

    fn projected_system_injection(content: &str, timestamp_ms: u64) -> DialogMessage {
        let mut message = DialogMessage::user(
            format!("[Turn injection injection-1 from cli]\n{content}"),
            timestamp_ms,
        );
        message.extra.insert(
            "turn_injection".to_string(),
            json!({"id": "injection-1", "source_id": "cli"}),
        );
        message
            .extra
            .insert(TURN_INJECTION_PROJECTED_KEY.to_string(), json!("system"));
        message
    }

    #[test]
    fn injection_native_prefix_canonicalizes_projected_system_notices() {
        let canonical = request(vec![
            DialogMessage::user("input", 1),
            marked_system_injection("system injection body", 2),
            DialogMessage::assistant("answer", Vec::new(), 3),
        ]);
        let mut projected = canonical.clone();
        projected.messages[1] = projected_system_injection("system injection body", 2);

        for prefix_len in [2usize, 3usize] {
            assert_eq!(
                native_continuation_prefix_bytes(&canonical, prefix_len).unwrap(),
                native_continuation_prefix_bytes(&projected, prefix_len).unwrap(),
                "projected injection must hash as its canonical system message at prefix {prefix_len}"
            );
        }

        let mut invalid_projection = canonical.clone();
        let mut mismatched_marker = projected_system_injection("system injection body", 2);
        mismatched_marker.extra.insert(
            "turn_injection".to_string(),
            json!({"id": "injection-2", "source_id": "cli"}),
        );
        invalid_projection.messages[1] = mismatched_marker;
        assert_ne!(
            native_continuation_prefix_bytes(&canonical, 2).unwrap(),
            native_continuation_prefix_bytes(&invalid_projection, 2).unwrap(),
            "invalid projected notices keep ordinary role/hash behavior"
        );

        let mut canonical_user_injection = canonical.clone();
        let mut user_injection = projected_system_injection("system injection body", 2);
        user_injection.extra.remove(TURN_INJECTION_PROJECTED_KEY);
        canonical_user_injection.messages[1] = user_injection;
        assert_ne!(
            native_continuation_prefix_bytes(&canonical, 2).unwrap(),
            native_continuation_prefix_bytes(&canonical_user_injection, 2).unwrap(),
            "canonical user injections are not reinterpreted as system messages"
        );
    }
}
