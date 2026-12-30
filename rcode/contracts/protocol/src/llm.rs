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
}
