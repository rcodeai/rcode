//! LLM provider request/response contracts and the thread-safe provider registry.
//!
//! Spec: PROTO-API-05, PROTO-DEC-02, PROTO-DEC-03

use crate::{
    DialogMessage, FinishReason, LlmPromptCacheResponse, LlmPromptCacheStream,
    PromptCacheContext, Role, ThinkingLevel, TokenUsage, ToolCallRequest, ToolDefinition,
    ACCEPTED_REPLY_KEY, BGTASK_PRIVATE_EXTRA_KEYS, PROVIDER_CONTINUATION_KEY, THINKING_DISPLAY_KEY,
    TOOL_PRESENTATION_KEY,
};
use crate::domain::DebugSafeExtra;
use crate::history::{projected_system_injection_content, TURN_INJECTION_PROJECTED_KEY};
use futures_core::Stream;
use rcode_core::{CoreResult, Scope};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::num::NonZeroU64;
use std::pin::Pin;

/// One anchored native tool append delta positioned before a canonical message boundary.
///
/// Spec: PROTO-API-05
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeToolAppend {
    pub before_message: usize,
    pub add: Vec<ToolDefinition>,
    pub remove: Vec<String>,
}

/// Adapter-declared native tool append wire mechanism and exact resolved endpoint.
///
/// Spec: PROTO-API-05
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeToolAppendCapability {
    pub dialect: NativeContinuationDialect,
    pub endpoint: String,
    pub supports_replace: bool,
    pub supports_remove: bool,
}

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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub native_tool_appends: Vec<NativeToolAppend>,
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
            .field("native_tool_appends", &self.native_tool_appends)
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
    #[serde(skip_serializing_if = "Vec::is_empty")]
    native_tool_appends: Vec<&'a NativeToolAppend>,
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
        if self.map.contains_key(ACCEPTED_REPLY_KEY) {
            entry_count -= 1;
        }
        if self.map.contains_key(crate::NATIVE_COMPACTION_KEY) {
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
                || key.as_str() == ACCEPTED_REPLY_KEY
                || key.as_str() == crate::NATIVE_COMPACTION_KEY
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
    let native_tool_appends = effective_request
        .native_tool_appends
        .iter()
        .filter(|entry| entry.before_message <= prefix_len)
        .collect();
    let projection = NativeContinuationRequestPrefix {
        provider: &effective_request.provider,
        model: &effective_request.model,
        system_prompt: &effective_request.system_prompt,
        messages,
        tools: &effective_request.tools,
        native_tool_appends,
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

/// Pure guard that `after` preserves `before`'s base `tools` and prior append ledger verbatim,
/// appending only fresh legal tail boundaries beyond all retained continuation envelopes.
///
/// Spec: PROTO-API-05
pub fn native_tool_appends_preserve_prefixes(before: &LlmRequest, after: &LlmRequest) -> bool {
    if before.tools != after.tools
        || after.native_tool_appends.len() < before.native_tool_appends.len()
        || after.native_tool_appends[..before.native_tool_appends.len()]
            != before.native_tool_appends[..]
    {
        return false;
    }
    let canonical_len = |messages: &[DialogMessage]| {
        let mut end = messages.len();
        while end > 0 && crate::domain::is_volatile_tail_message(&messages[end - 1]) {
            end -= 1;
        }
        end
    };
    let after_canonical_len = canonical_len(&after.messages);
    let before_canonical_len = canonical_len(&before.messages);
    let mut min_exclusive = before
        .native_tool_appends
        .last()
        .map_or(0, |entry| entry.before_message);
    for (index, message) in before.messages[..before_canonical_len].iter().enumerate() {
        if message.role == Role::Assistant && message.extra.contains_key(PROVIDER_CONTINUATION_KEY) {
            min_exclusive = min_exclusive.max(index);
        }
    }
    for entry in &after.native_tool_appends[before.native_tool_appends.len()..] {
        if entry.before_message == 0
            || entry.before_message > after_canonical_len
            || entry.before_message <= min_exclusive
        {
            return false;
        }
        min_exclusive = entry.before_message;
    }
    true
}

/// Includes the exact compaction layer in a provider-continuation proof (`PROTO-API-05`).
pub fn native_continuation_replay_prefix_bytes(
    effective_request: &LlmRequest,
    prefix_len: usize,
) -> Result<Vec<u8>, NativeContinuationPrefixError> {
    let prefix = native_continuation_prefix_bytes(effective_request, prefix_len)?;
    let Some(layer) = effective_request.extra.get(crate::NATIVE_COMPACTION_KEY) else {
        return Ok(prefix);
    };
    let mut bytes = Vec::with_capacity(prefix.len() + 64);
    bytes.extend_from_slice(b"rcode.provider-continuation.replay.v1\0");
    bytes.extend_from_slice(&(prefix.len() as u64).to_be_bytes());
    bytes.extend_from_slice(&prefix);
    let canonical = canonicalize_native_continuation_json(layer.clone());
    serde_json::to_writer(&mut bytes, &canonical)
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
    /// Synchronous native tool append wire mechanism declaration (`PROTO-API-05`).
    fn native_tool_append_capability(&self, _model: &str) -> Option<NativeToolAppendCapability> {
        None
    }
    /// Synchronous zero-I/O preflight over the adapter's actual wire-body serializer.
    fn preflight_native_tool_appends(&self, request: &LlmRequest) -> bool {
        request.native_tool_appends.is_empty()
    }
    /// Optional native context compaction (`PROTO-API-14`).
    async fn compact_native(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<Option<crate::NativeCompaction>> {
        Ok(None)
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
    /// Synchronous, object-safe model-discovery capability query (`PROTO-API-05`).
    ///
    /// Default keeps legacy providers opted out of automatic startup/periodic discovery while
    /// explicit refresh may still probe `list_models`.
    // Spec: PROTO-API-05
    fn model_discovery(&self) -> crate::ModelDiscoveryCapability {
        crate::ModelDiscoveryCapability::Unsupported
    }
    /// Optional remote model discovery. `None` means unsupported; an empty vector is a successful empty result.
    async fn list_models(&self, _scope: &Scope) -> CoreResult<Option<Vec<crate::ProviderModelInfo>>> {
        Ok(None)
    }
    /// Optional provider quota discovery.
    async fn query_usage(&self, _scope: &Scope) -> CoreResult<Option<Vec<crate::UsageLimit>>> {
        Ok(None)
    }
    /// Opaque account identity associated with usage observations.
    fn usage_identity(&self) -> Option<String> {
        None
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
            native_tool_appends: Vec::new(),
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
    fn replay_prefix_binds_canonical_compaction_layer() {
        let mut req = request(vec![DialogMessage::user("input", 1)]);
        assert_eq!(
            native_continuation_replay_prefix_bytes(&req, 1).unwrap(),
            native_continuation_prefix_bytes(&req, 1).unwrap()
        );
        let layer = json!({"version":1,"provider":"p","model":"m","dialect":"openai_responses",
            "scope":"s","source_prefix":"a".repeat(64),"payload":[{"type":"compaction",
            "encrypted_content":"opaque","id":"c"}]});
        req.extra.insert(crate::NATIVE_COMPACTION_KEY.into(), layer);
        let first = native_continuation_replay_prefix_bytes(&req, 1).unwrap();
        assert_ne!(first, native_continuation_prefix_bytes(&req, 1).unwrap());
        assert_eq!(first, native_continuation_replay_prefix_bytes(&req, 1).unwrap());
        req.extra.get_mut(crate::NATIVE_COMPACTION_KEY).unwrap()["payload"][0]["encrypted_content"] = json!("other");
        assert_ne!(first, native_continuation_replay_prefix_bytes(&req, 1).unwrap());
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

    fn sample_tool(name: &str) -> crate::ToolDefinition {
        crate::ToolDefinition {
            name: name.to_string(),
            description: format!("{name} description"),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn entry(before_message: usize, add: &[&str], remove: &[&str]) -> NativeToolAppend {
        NativeToolAppend {
            before_message,
            add: add.iter().map(|name| sample_tool(name)).collect(),
            remove: remove.iter().map(|name| name.to_string()).collect(),
        }
    }

    struct MockProvider;

    #[async_trait::async_trait]
    impl LlmProvider for MockProvider {
        fn id(&self) -> &str {
            "mock"
        }
        async fn complete(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmResponse> {
            Err(rcode_core::CoreError::External {
                extension: "mock".to_string(),
                message: "offline mock".to_string(),
            })
        }
        async fn stream(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmEventStream> {
            Err(rcode_core::CoreError::External {
                extension: "mock".to_string(),
                message: "offline mock".to_string(),
            })
        }
    }

    // Spec: PROTO-ACC-27, PROTO-API-05
    #[test]
    fn native_tool_append_wire_and_trait_defaults() {
        let append = entry(2, &["added"], &["removed"]);
        let encoded = serde_json::to_value(&append).unwrap();
        assert_eq!(encoded["before_message"], json!(2));
        assert_eq!(
            serde_json::from_value::<NativeToolAppend>(encoded).unwrap(),
            append
        );
        let mut unknown = serde_json::to_value(&append).unwrap();
        unknown["extra"] = json!(true);
        assert!(serde_json::from_value::<NativeToolAppend>(unknown).is_err());

        let cap = NativeToolAppendCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            endpoint: "http://127.0.0.1:8080/custom/v1/messages".to_string(),
            supports_replace: true,
            supports_remove: true,
        };
        let cap_json = serde_json::to_value(&cap).unwrap();
        assert_eq!(
            serde_json::from_value::<NativeToolAppendCapability>(cap_json.clone()).unwrap(),
            cap
        );
        let mut bad_cap = cap_json;
        bad_cap["model"] = json!("wildcard");
        assert!(serde_json::from_value::<NativeToolAppendCapability>(bad_cap).is_err());

        let mut req = request(vec![DialogMessage::user("u", 1)]);
        let empty_json = serde_json::to_value(&req).unwrap();
        assert!(empty_json.get("native_tool_appends").is_none());
        assert_eq!(
            serde_json::from_value::<LlmRequest>(empty_json).unwrap().native_tool_appends,
            Vec::new()
        );
        req.native_tool_appends.push(append);
        let ledger_json = serde_json::to_value(&req).unwrap();
        assert!(ledger_json.get("native_tool_appends").is_some());

        let provider: &dyn LlmProvider = &MockProvider;
        assert!(provider.native_tool_append_capability("any-model").is_none());
        assert!(provider.preflight_native_tool_appends(&request(vec![DialogMessage::user("u", 1)])));
        assert!(!provider.preflight_native_tool_appends(&req));
    }

    // Spec: PROTO-ACC-27, PROTO-API-05
    #[test]
    fn native_tool_append_preimage_and_preserve_prefixes_rules() {
        let base = request(vec![
            DialogMessage::user("u1", 1),
            DialogMessage::assistant("a1", Vec::new(), 2),
            DialogMessage::user("u2", 3),
        ]);
        let mut with_tail = base.clone();
        with_tail.native_tool_appends.push(entry(3, &["tail"], &[]));

        // Prefix smaller than before_message and volatile tail markers keep pre-amendment bytes.
        assert_eq!(
            native_continuation_prefix_bytes(&base, 2).unwrap(),
            native_continuation_prefix_bytes(&with_tail, 2).unwrap()
        );
        let mut volatile_req = with_tail.clone();
        let mut volatile_notice = DialogMessage::user("volatile notice", 4);
        volatile_notice
            .extra
            .insert(crate::VOLATILE_TAIL_KEY.to_string(), json!(true));
        volatile_req.messages.push(volatile_notice);
        assert_eq!(
            native_continuation_prefix_bytes(&with_tail, 2).unwrap(),
            native_continuation_prefix_bytes(&volatile_req, 2).unwrap()
        );

        // A covered entry participates in canonical preimage bytes at its boundary and later.
        let covered_before = native_continuation_prefix_bytes(&base, 3).unwrap();
        let covered_after = native_continuation_prefix_bytes(&with_tail, 3).unwrap();
        assert_ne!(covered_before, covered_after);
        let mut changed_add = with_tail.clone();
        changed_add.native_tool_appends[0].add[0].description = "changed".to_string();
        assert_ne!(
            covered_after,
            native_continuation_prefix_bytes(&changed_add, 3).unwrap()
        );
        let mut changed_remove = with_tail.clone();
        changed_remove.native_tool_appends[0].remove = vec!["removed".to_string()];
        assert_ne!(
            covered_after,
            native_continuation_prefix_bytes(&changed_remove, 3).unwrap()
        );
        let mut earlier_boundary = with_tail.clone();
        earlier_boundary.native_tool_appends[0].before_message = 2;
        assert_ne!(
            covered_after,
            native_continuation_prefix_bytes(&earlier_boundary, 3).unwrap()
        );
        // An entry past prefix_len is excluded from the filtered subsequence.
        let mut later_boundary = base.clone();
        later_boundary.native_tool_appends.push(entry(4, &["tail"], &[]));
        assert_eq!(
            native_continuation_prefix_bytes(&base, 3).unwrap(),
            native_continuation_prefix_bytes(&later_boundary, 3).unwrap()
        );

        // Pure tail append preserves original envelope boundaries while later post-entry
        // assistant boundaries legitimately include the new ledger entry.
        let mut before = request(vec![
            DialogMessage::user("u1", 1),
            DialogMessage::assistant("a1", Vec::new(), 2),
            DialogMessage::user("u2", 3),
        ]);
        before.messages[1]
            .extra
            .insert(PROVIDER_CONTINUATION_KEY.to_string(), json!({"version": 1}));
        let mut after = before.clone();
        after
            .native_tool_appends
            .push(entry(3, &["selected_tool"], &[]));
        assert!(native_tool_appends_preserve_prefixes(&before, &after));
        assert_eq!(
            native_continuation_prefix_bytes(&before, 1).unwrap(),
            native_continuation_prefix_bytes(&after, 1).unwrap()
        );

        // Later canonical reply at prefix_len 4 legitimately hashes over the tail entry.
        let mut later_reply = after.clone();
        later_reply
            .messages
            .push(DialogMessage::assistant("a2", Vec::new(), 4));
        let next_prefix = native_continuation_prefix_bytes(&later_reply, 4).unwrap();
        assert_ne!(
            next_prefix,
            native_continuation_prefix_bytes(&before, 3).unwrap()
        );
        assert_eq!(
            native_continuation_prefix_bytes(&before, 2).unwrap(),
            native_continuation_prefix_bytes(&later_reply, 2).unwrap()
        );
        assert_ne!(
            native_continuation_prefix_bytes(&before, 3).unwrap(),
            native_continuation_prefix_bytes(&later_reply, 3).unwrap()
        );

        // Edit / delete / reorder / non-ascending / tools-change rejections.
        let mut edited = before.clone();
        edited.native_tool_appends = after.native_tool_appends.clone();
        edited.native_tool_appends[0].before_message = 1;
        assert!(!native_tool_appends_preserve_prefixes(&after, &edited));

        // Dropped or rewritten retained ledger is never a pure tail append.
        let mut dropped_ledger = after.clone();
        dropped_ledger.native_tool_appends.clear();
        assert!(!native_tool_appends_preserve_prefixes(
            &after,
            &dropped_ledger
        ));
        let mut rewritten_ledger = after.clone();
        rewritten_ledger.native_tool_appends[0].add[0].description = "rewritten".to_string();
        assert!(!native_tool_appends_preserve_prefixes(
            &after,
            &rewritten_ledger
        ));

        // A second tail append must sit at a legal fresh canonical boundary greater than all
        // prior ledger entries and original envelope boundaries, not merely any boundary.
        let prior = later_reply.clone();
        let mut extended = prior.clone();
        extended
            .native_tool_appends
            .push(entry(4, &["second"], &[]));
        assert!(native_tool_appends_preserve_prefixes(&prior, &extended));
        extended.native_tool_appends[0].remove = vec!["x".to_string()];
        assert!(!native_tool_appends_preserve_prefixes(&prior, &extended));

        let mut non_ascending = after.clone();
        non_ascending.messages.push(DialogMessage::assistant("a2", Vec::new(), 4));
        non_ascending.native_tool_appends.push(entry(3, &["other"], &[]));
        assert!(!native_tool_appends_preserve_prefixes(&after, &non_ascending));

        let mut tools_changed = after.clone();
        tools_changed.tools.push(sample_tool("base-added"));
        assert!(!native_tool_appends_preserve_prefixes(&after, &tools_changed));

        let mut zero_boundary = before.clone();
        zero_boundary.native_tool_appends.push(entry(0, &["bad"], &[]));
        assert!(!native_tool_appends_preserve_prefixes(&before, &zero_boundary));

        let mut over_boundary = before.clone();
        over_boundary.messages.push({
            let mut m = DialogMessage::user("volatile", 5);
            m.extra.insert(crate::VOLATILE_TAIL_KEY.to_string(), json!(true));
            m
        });
        over_boundary.native_tool_appends.push(entry(4, &["bad"], &[]));
        assert!(!native_tool_appends_preserve_prefixes(&before, &over_boundary));

        let mut before_envelope_boundary = before.clone();
        before_envelope_boundary
            .native_tool_appends
            .push(entry(1, &["too_early"], &[]));
        assert!(!native_tool_appends_preserve_prefixes(
            &before,
            &before_envelope_boundary
        ));
    }
}
