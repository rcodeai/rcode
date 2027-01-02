//! Anthropic Messages API adapter with top-level `system` mapping.
//!
//! Spec: LLM-API-01, LLM-API-03, LLM-ACC-02, LLM-ACC-03

use crate::config::{EnvSource, PromptCacheConfig, ProviderSettings};
use crate::native_scope::{NativeBinding, NativeKey};
use crate::schema::{json_kind, map_finish_reason, tool_json_schema, validate_tool_call_ids};
use crate::sse::{stream_response, Assembled, AssembledDelta, SseAssembler, SseEvent};
use crate::transport::{
    list_anthropic_models, AuthStyle, BuiltinModelDiscovery, DiscoveryCredential,
    DispatchCredential, ObservedHttpClient, RedirectMode, WireClient,
};
use crate::{external, now_ms};
use rcode_core::{CoreResult, Scope};
use crate::turn_injection::canonical_system_notice;
use rcode_protocol::{
    active_tool_history_start, native_continuation_replay_prefix_bytes, DialogMessage, LlmEventStream,
    LlmPromptCacheResponse, LlmPromptCacheStream, LlmProvider, LlmRequest, LlmResponse,
    NativeContinuationCapability, NativeContinuationDialect, PromptCacheCandidate,
    PromptCacheContext, PromptCacheStreamCandidate, PromptCacheStrategy, Role, ThinkingLevel,
    TokenMeasurements, TokenUsage, ToolCallRequest, PROVIDER_CONTINUATION_KEY,
    TOOL_RESULT_IS_ERROR_KEY, ProviderModelInfo,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// Anthropic's Messages API requires an explicit output cap; this is used only when the request
/// leaves `max_tokens` unset.
const DEFAULT_MAX_TOKENS: u32 = 4096;
/// Exact Anthropic model IDs documented as supporting prompt caching.
const ANTHROPIC_PROMPT_CACHE_MODELS: &[&str] = &[
    "claude-fable-5-2",
    "claude-mythos-5-2",
    "claude-fable-5-1",
    "claude-mythos-5-1",
    "claude-fable-5",
    "claude-mythos-5",
    "claude-mythos-preview",
    "claude-opus-5-5",
    "claude-opus-5",
    "claude-sonnet-5-5",
    "claude-sonnet-5",
    "claude-haiku-5-5",
    "claude-haiku-4-5-20251001",
    "claude-opus-4-8",
    "claude-opus-4-7",
    "claude-opus-4-6",
    "claude-sonnet-4-6",
    "claude-opus-4-5-20251101",
];

fn supports_anthropic_prompt_cache(model: &str) -> bool {
    ANTHROPIC_PROMPT_CACHE_MODELS.contains(&model)
}

/// Anthropic Messages API provider (`LLM-API-01`).
pub struct AnthropicProvider {
    wire: WireClient,
    native_binding: NativeBinding,
    native_tool_append: bool,
}

impl AnthropicProvider {
    /// Builds a provider with its own `reqwest` client (loopback-testable, injectable env).
    pub fn new(
        provider_id: impl Into<String>,
        settings: ProviderSettings,
        env: Arc<dyn EnvSource>,
    ) -> CoreResult<Self> {
        let client = ObservedHttpClient::build(crate::USER_AGENT).map_err(|error| {
            external(format!(
                "failed to build HTTP client: {}",
                error.without_url()
            ))
        })?;
        Self::with_client(client, provider_id, settings, env, None, None)
    }

    /// Builds a provider over an existing shared client (used by the extension).
    pub(crate) fn with_client(
        client: ObservedHttpClient,
        provider_id: impl Into<String>,
        settings: ProviderSettings,
        env: Arc<dyn EnvSource>,
        prompt_cache: Option<PromptCacheConfig>,
        native_key: Option<Arc<NativeKey>>,
    ) -> CoreResult<Self> {
        let native_binding = NativeBinding::new(
            NativeContinuationDialect::AnthropicMessages,
            settings.native_context_scope.clone(),
            native_key,
        )?;
        let native_tool_append = settings.native_tool_append;
        let wire = WireClient::new(
            client,
            provider_id.into(),
            settings,
            &["messages"],
            &[("anthropic-version", "2023-06-01")],
            AuthStyle::XApiKey,
            env,
        )?
        .with_prompt_cache(prompt_cache, Some(("api.anthropic.com", "/v1/messages")))?;
        Ok(Self {
            wire,
            native_binding,
            native_tool_append,
        })
    }

    /// Derives the lineage capability from the canonical pinned header snapshot shared by
    /// advertisement, preflight, complete and stream (`LLM-API-03`).
    fn lineage_capability(
        &self,
        credential: &DispatchCredential,
    ) -> NativeContinuationCapability {
        let mut scope_credential = credential.clone();
        crate::native_append::canonicalize_anthropic_scope_headers(
            scope_credential.headers_mut(),
            self.native_tool_append,
        );
        self.native_binding.capability(&self.wire, &scope_credential)
    }

    fn advertised_capability(&self) -> Option<NativeContinuationCapability> {
        let credential = self.wire.resolve_dispatch().ok()?;
        Some(self.lineage_capability(&credential))
    }

    #[cfg(test)]
    fn prepare_request(
        &self,
        req: &LlmRequest,
        stream: bool,
    ) -> CoreResult<PreparedAnthropicRequest> {
        let capability = self.advertised_capability();
        self.prepare_request_with_capability(req, stream, capability.as_ref())
    }

    fn prepare_request_with_capability(
        &self,
        req: &LlmRequest,
        stream: bool,
        capability: Option<&NativeContinuationCapability>,
    ) -> CoreResult<PreparedAnthropicRequest> {
        let cache_control = self.wire.cache_control_enabled()
            && self
                .wire
                .prompt_cache_settings()
                .is_some_and(|policy| policy.explicit_writes)
            && supports_anthropic_prompt_cache(&req.model);
        let append_capability = self.native_tool_append_capability(&req.model);
        let (body, native_continuation) = request_body(
            req,
            stream,
            self.wire.provider_id(),
            capability,
            cache_control,
            append_capability.as_ref(),
            self.wire.endpoint_str(),
        )?;
        Ok(PreparedAnthropicRequest {
            body,
            native_continuation,
            redirect_mode: if cache_control || !req.native_tool_appends.is_empty() {
                RedirectMode::Disabled
            } else {
                RedirectMode::Normal
            },
        })
    }

    fn prompt_cache_candidate(&self, req: &LlmRequest) -> Option<PromptCacheCandidate> {
        if !self.wire.cache_control_enabled()
            || !supports_anthropic_prompt_cache(&req.model)
        {
            return None;
        }
        Some(PromptCacheCandidate {
            version: 1,
            binding: self
                .wire
                .prompt_cache_binding(&req.model, "anthropic_messages")?,
            strategy: PromptCacheStrategy::AnthropicMessagesAuto,
        })
    }

    async fn complete_request(
        &self,
        scope: &Scope,
        req: &LlmRequest,
    ) -> CoreResult<(LlmResponse, bool)> {
        crate::images::validate_vision(scope, req, self.wire.provider_id())?;
        let mut credential = self.wire.resolve_dispatch()?;
        crate::native_append::apply_anthropic_headers(
            credential.headers_mut(),
            self.native_tool_append,
            !req.native_tool_appends.is_empty(),
        )?;
        let capability = self.lineage_capability(&credential);
        let prepared =
            self.prepare_request_with_capability(req, false, Some(&capability))?;
        let PreparedAnthropicRequest {
            body,
            native_continuation,
            redirect_mode,
        } = prepared;
        let provider_id = self.wire.provider_id();
        self.wire
            .send_json_with_redirect_mode(
                &credential,
                self.native_binding.automatic(),
                scope,
                req,
                &body,
                "Messages",
                redirect_mode,
                |bytes| {
                    let value: Value = serde_json::from_slice(bytes)
                        .map_err(|_| external(format!("{provider_id} returned invalid JSON")))?;
                    parse_message(provider_id, native_continuation.as_ref(), &credential, value)
                },
            )
            .await
    }

    async fn stream_request(
        &self,
        scope: &Scope,
        req: &LlmRequest,
    ) -> CoreResult<(LlmEventStream, bool)> {
        crate::images::validate_vision(scope, req, self.wire.provider_id())?;
        let mut credential = self.wire.resolve_dispatch()?;
        crate::native_append::apply_anthropic_headers(
            credential.headers_mut(),
            self.native_tool_append,
            !req.native_tool_appends.is_empty(),
        )?;
        let capability = self.lineage_capability(&credential);
        let prepared =
            self.prepare_request_with_capability(req, true, Some(&capability))?;
        let PreparedAnthropicRequest {
            body,
            native_continuation,
            redirect_mode,
        } = prepared;
        let idle_timeout_ms = self.wire.effective_streaming_timeout_ms(req);
        let (response, dispatched_at, request_deadline) = self
            .wire
            .send_stream_with_redirect_mode(
                &credential,
                self.native_binding.automatic(),
                scope,
                req,
                &body,
                "Messages",
                redirect_mode,
            )
            .await?;
        let response_matches_endpoint = self.wire.cache_response_matches(&response);
        let stream = stream_response(
            scope.clone(),
            self.wire.provider_id().to_string(),
            response,
            request_deadline,
            idle_timeout_ms,
            AnthropicAssembler::new(
                self.wire.provider_id().to_string(),
                native_continuation,
                credential.clone(),
                native_signature_secrets(&body),
                crate::transport::native_diagnostic_secrets(req)
                    .map(|secrets| secrets.into_iter().map(str::to_owned).collect()),
            ),
            dispatched_at,
        );
        Ok((stream, response_matches_endpoint))
    }
}

struct PreparedAnthropicRequest {
    body: Value,
    native_continuation: Option<NativeContinuationContext>,
    redirect_mode: RedirectMode,
}

impl fmt::Debug for AnthropicProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // `WireClient` redacts the credential, header values, and URL query (`LLM-ACC-01`).
        f.debug_struct("AnthropicProvider")
            .field("wire", &self.wire)
            .finish()
    }
}

#[async_trait::async_trait]
impl LlmProvider for AnthropicProvider {
    fn id(&self) -> &str {
        self.wire.provider_id()
    }
    fn usage_identity(&self) -> Option<String> { self.wire.usage_identity() }
    // Spec: PROTO-API-05, LLM-API-05.
    fn model_discovery(&self) -> rcode_protocol::ModelDiscoveryCapability {
        rcode_protocol::ModelDiscoveryCapability::ExplicitOnly
    }
    // Spec: PROTO-API-05, LLM-API-05.
    async fn list_models(&self, scope: &Scope) -> CoreResult<Option<Vec<ProviderModelInfo>>> {
        let credential = <Self as BuiltinModelDiscovery>::resolve_credential(self)?;
        <Self as BuiltinModelDiscovery>::list_models_with_credential(self, scope, &credential)
            .await
    }

    fn native_continuation(&self) -> Option<NativeContinuationCapability> {
        self.advertised_capability()
    }

    // Spec: PROTO-API-05, LLM-API-03: opt-in mechanism only; no model or URL allowlist.
    fn native_tool_append_capability(
        &self,
        _model: &str,
    ) -> Option<rcode_protocol::NativeToolAppendCapability> {
        if !self.native_tool_append {
            return None;
        }
        Some(rcode_protocol::NativeToolAppendCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            endpoint: self.wire.endpoint_str().to_string(),
            supports_replace: true,
            supports_remove: true,
        })
    }

    fn preflight_native_tool_appends(&self, request: &LlmRequest) -> bool {
        let built = (|| -> CoreResult<()> {
            let mut credential = self.wire.resolve_dispatch()?;
            crate::native_append::apply_anthropic_headers(
                credential.headers_mut(),
                self.native_tool_append,
                !request.native_tool_appends.is_empty(),
            )?;
            let capability = self.lineage_capability(&credential);
            self.prepare_request_with_capability(request, false, Some(&capability))?;
            Ok(())
        })();
        built.is_ok()
    }

    // Spec: PROTO-API-05, LLM-API-03: Anthropic Messages receives labelled user notices for
    // system injections at their original positions instead of inline system messages.
    fn positional_system_injection(&self) -> bool {
        false
    }

    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse> {
        self.complete_request(scope, req)
            .await
            .map(|(response, _)| response)
    }

    async fn stream(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream> {
        self.stream_request(scope, req)
            .await
            .map(|(stream, _)| stream)
    }

    async fn complete_with_cache(
        &self,
        scope: &Scope,
        req: &LlmRequest,
        _cache: &PromptCacheContext,
    ) -> CoreResult<LlmPromptCacheResponse> {
        let (response, response_matches_endpoint) = self.complete_request(scope, req).await?;
        let candidate = if response_matches_endpoint {
            self.prompt_cache_candidate(req)
        } else {
            None
        };
        Ok(LlmPromptCacheResponse {
            response,
            candidate,
        })
    }

    async fn stream_with_cache(
        &self,
        scope: &Scope,
        req: &LlmRequest,
        _cache: &PromptCacheContext,
    ) -> CoreResult<LlmPromptCacheStream> {
        let (stream, response_matches_endpoint) = self.stream_request(scope, req).await?;
        let candidate = if response_matches_endpoint {
            self.prompt_cache_candidate(req)
                .map(PromptCacheStreamCandidate::from)
        } else {
            None
        };
        Ok(LlmPromptCacheStream { stream, candidate })
    }
}
#[async_trait::async_trait]
impl BuiltinModelDiscovery for AnthropicProvider {
    fn resolve_credential(&self) -> CoreResult<DiscoveryCredential> {
        self.wire.resolve_model_listing_credential()
    }

    async fn list_models_with_credential(
        &self,
        scope: &Scope,
        credential: &DiscoveryCredential,
    ) -> CoreResult<Option<Vec<ProviderModelInfo>>> {
        Ok(Some(
            list_anthropic_models(&self.wire, scope, credential).await?,
        ))
    }
}


/// Request-bound metadata used to attach newly returned Anthropic continuation state.
struct NativeContinuationContext {
    provider: String,
    model: String,
    scope: String,
    prefix: String,
}

/// Serializes one `LlmRequest` into an Anthropic Messages wire body.
fn request_body(
    req: &LlmRequest,
    stream: bool,
    provider_id: &str,
    capability: Option<&NativeContinuationCapability>,
    cache_control: bool,
    append_capability: Option<&rcode_protocol::NativeToolAppendCapability>,
    resolved_endpoint: &str,
) -> CoreResult<(Value, Option<NativeContinuationContext>)> {
    if req.extra.contains_key(rcode_protocol::NATIVE_COMPACTION_KEY) {
        return Err(external("Anthropic Messages cannot replay native compaction"));
    }
    let canonical_prefix_len = crate::native_append::validate_ledger(
        provider_id,
        req,
        append_capability,
        NativeContinuationDialect::AnthropicMessages,
        resolved_endpoint,
    )?;
    let native_continuation = continuation_context(req, provider_id, capability)?;
    let (system, messages) = build_messages(req, provider_id, capability, canonical_prefix_len)?;
    let mut body = Map::new();
    body.insert("model".to_string(), Value::String(req.model.clone()));
    body.insert(
        "max_tokens".to_string(),
        json!(req.max_tokens.unwrap_or(DEFAULT_MAX_TOKENS)),
    );
    body.insert("messages".to_string(), Value::Array(messages));
    if let Some(system) = system {
        body.insert("system".to_string(), Value::String(system));
    }
    if let Some(temperature) = req.temperature {
        body.insert("temperature".to_string(), json!(temperature));
    }
    if let Some(level) = req.thinking_level.as_ref() {
        let effort = match level {
            ThinkingLevel::None => None,
            ThinkingLevel::Minimal | ThinkingLevel::Low => Some("low"),
            ThinkingLevel::Medium => Some("medium"),
            ThinkingLevel::High => Some("high"),
            ThinkingLevel::Xhigh | ThinkingLevel::Max => Some("max"),
            ThinkingLevel::Custom(value) => Some(value.as_str()),
        };
        if let Some(effort) = effort {
            body.insert("thinking".to_string(), json!({ "type": "adaptive" }));
            body.insert("output_config".to_string(), json!({ "effort": effort }));
        }
    }
    body.insert("stream".to_string(), Value::Bool(stream));
    if cache_control {
        body.insert(
            "cache_control".to_string(),
            json!({ "type": "ephemeral" }),
        );
    }
    if !req.tools.is_empty() {
        let mut tools = Vec::with_capacity(req.tools.len());
        for tool in &req.tools {
            tools.push(json!({
                "name": tool.name,
                "description": tool.description,
                "input_schema": tool_json_schema(tool),
                "strict": false,
            }));
        }
        body.insert("tools".to_string(), Value::Array(tools));
    }
    Ok((Value::Object(body), native_continuation))
}

fn mailbox_source(message: &DialogMessage) -> Option<&str> {
    if message.role != Role::System {
        return None;
    }
    message
        .extra
        .get("mailbox_from")
        .and_then(Value::as_str)
        .filter(|source| !source.is_empty())
}

struct AnthropicTurn {
    start: usize,
    end: usize,
    assistant: bool,
    blocks: Vec<Value>,
}

fn anthropic_turn_value(turn: &AnthropicTurn) -> Value {
    json!({
        "role": if turn.assistant { "assistant" } else { "user" },
        "content": &turn.blocks,
    })
}

/// Standalone `role: "system"` append blocks must follow a `user` turn and precede an
/// `assistant` turn or end `messages` (`LLM-API-03`).
fn valid_anthropic_append_placement(messages: &[Value]) -> bool {
    for (index, message) in messages.iter().enumerate() {
        if message.get("role").and_then(Value::as_str) != Some("system") {
            continue;
        }
        let prev_user = index > 0
            && messages[index - 1].get("role").and_then(Value::as_str) == Some("user");
        let next_assistant_or_end = index + 1 == messages.len()
            || messages[index + 1].get("role").and_then(Value::as_str) == Some("assistant");
        if !prev_user || !next_assistant_or_end {
            return false;
        }
    }
    true
}

fn build_messages(
    req: &LlmRequest,
    provider_id: &str,
    capability: Option<&NativeContinuationCapability>,
    canonical_prefix_len: usize,
) -> CoreResult<(Option<String>, Vec<Value>)> {
    validate_tool_pairs(req, provider_id)?;
    let first_active = active_tool_history_start(&req.messages);
    let mut system_parts: Vec<&str> = Vec::new();
    if let Some(system) = &req.system_prompt {
        if !system.is_empty() {
            system_parts.push(system.as_str());
        }
    }
    let has_ledger = !req.native_tool_appends.is_empty();
    let mut turns: Vec<AnthropicTurn> = Vec::new();
    let mut replayed_native_assistant = false;
    for (index, message) in req.messages.iter().enumerate() {
        let images = crate::images::attachments(message)?;
        let volatile = index >= canonical_prefix_len;
        let mailbox_from = if volatile { None } else { mailbox_source(message) };
        let injection_notice = if volatile {
            None
        } else {
            canonical_system_notice(message)
        };
        let native_content = if volatile {
            None
        } else {
            validate_native_message(
                req,
                message,
                index,
                first_active,
                provider_id,
                capability,
            )?
        };
        replayed_native_assistant |= native_content.is_some();
        let assistant = match message.role {
            Role::System if volatile || mailbox_from.is_some() || injection_notice.is_some() => {
                false
            }
            Role::System => {
                if !message.content.is_empty() {
                    // This suffix is outside the hash but would change the producing prompt.
                    if replayed_native_assistant {
                        return Err(external(format!(
                            "{provider_id} request changes the system prompt after native continuation"
                        )));
                    }
                    system_parts.push(message.content.as_str());
                }
                continue;
            }
            Role::User | Role::Tool => false,
            Role::Assistant => true,
        };
        let mut blocks = native_content.map_or_else(Vec::new, |content| content.to_vec());
        match message.role {
            Role::User => {
                if native_content.is_none() {
                    push_text_block(&mut blocks, &message.content);
                }
                blocks.extend(images.iter().map(crate::images::anthropic_block));
            }
            Role::Assistant => {
                if native_content.is_none() {
                    push_text_block(&mut blocks, &message.content);
                    for call in &message.tool_calls {
                        blocks.push(json!({
                            "type": "tool_use",
                            "id": call.id,
                            "name": call.name,
                            "input": &call.arguments,
                        }));
                    }
                }
            },
            Role::Tool => {
                let tool_use_id = message.tool_call_id.as_deref().ok_or_else(|| {
                    external("anthropic request contains a tool result without tool_call_id")
                })?;
                let content = if images.is_empty() {
                    Value::String(message.content.clone())
                } else {
                    let mut content = Vec::new();
                    push_text_block(&mut content, &message.content);
                    content.extend(images.iter().map(crate::images::anthropic_block));
                    Value::Array(content)
                };
                blocks.push(json!({
                    "type": "tool_result",
                    "tool_use_id": tool_use_id,
                    "content": content,
                    "is_error": tool_result_is_error(message, provider_id)?,
                }));
            }
            Role::System => {
                let text = if volatile {
                    crate::volatile_tail::labelled_system_notice(&message.content)
                } else if let Some(notice) = injection_notice {
                    notice
                } else {
                    let source = mailbox_from.expect(
                        "non-mailbox system messages were folded into the top-level system",
                    );
                    format!("[Mailbox from {source}]\n{}", message.content)
                };
                push_text_block(&mut blocks, &text);
            }
        }
        if blocks.is_empty() && native_content.is_none() {
            continue;
        }
        let can_merge = turns.last().is_some_and(|last| {
            last.assistant == assistant
                && if has_ledger {
                    last.end == index && (last.start < canonical_prefix_len) == !volatile
                } else {
                    true
                }
        });
        if can_merge {
            if let Some(last) = turns.last_mut() {
                last.blocks.extend(blocks);
                last.end = index + 1;
            }
        } else {
            turns.push(AnthropicTurn {
                start: index,
                end: index + 1,
                assistant,
                blocks,
            });
        }
    }

    let canonical_turns: Vec<&AnthropicTurn> = turns
        .iter()
        .filter(|turn| turn.start < canonical_prefix_len)
        .collect();
    let volatile_values: Vec<Value> = turns
        .iter()
        .filter(|turn| turn.start >= canonical_prefix_len)
        .map(anthropic_turn_value)
        .collect();

    let messages = if !has_ledger {
        turns.iter().map(anthropic_turn_value).collect::<Vec<Value>>()
    } else {
        let mut canonical_values = Vec::new();
        let mut cursor = 0usize;
        for entry in &req.native_tool_appends {
            let boundary = entry.before_message;
            if boundary > canonical_prefix_len
                || canonical_turns[cursor.min(canonical_turns.len())..]
                    .iter()
                    .any(|turn| turn.start < boundary && boundary < turn.end)
            {
                return Err(external(format!(
                    "{provider_id} native tool append boundary splits a canonical wire turn"
                )));
            }
            while cursor < canonical_turns.len() && canonical_turns[cursor].end <= boundary {
                canonical_values.push(anthropic_turn_value(canonical_turns[cursor]));
                cursor += 1;
            }
            canonical_values.push(crate::native_append::anthropic_ledger_message(entry));
        }
        while cursor < canonical_turns.len() {
            canonical_values.push(anthropic_turn_value(canonical_turns[cursor]));
            cursor += 1;
        }
        let mut with_volatile = canonical_values;
        with_volatile.extend(volatile_values.iter().cloned());
        if !valid_anthropic_append_placement(&with_volatile) {
            // Never silently discard volatile tail notices: real dynamic instructions or
            // notices must survive, and a conflicting new tail append delta must fail
            // preflight so Runtime replans by deferring only that new delta (`AGT-API-11`).
            return Err(external(format!(
                "{provider_id} native tool append placement conflicts with volatile tail notices"
            )));
        }
        with_volatile
    };

    if messages.is_empty() {
        return Err(external(
            "anthropic request requires at least one user or assistant message",
        ));
    }
    let system = if system_parts.is_empty() {
        None
    } else {
        Some(system_parts.join("\n\n"))
    };
    Ok((system, messages))
}

fn continuation_context(
    req: &LlmRequest,
    provider_id: &str,
    capability: Option<&NativeContinuationCapability>,
) -> CoreResult<Option<NativeContinuationContext>> {
    let Some(capability) = capability else {
        return Ok(None);
    };
    if capability.dialect != NativeContinuationDialect::AnthropicMessages
        || capability.scope.trim().is_empty()
        || req.provider.as_str() != provider_id
    {
        return Err(external(format!(
            "{provider_id} cannot bind Anthropic native continuation to this request"
        )));
    }
    let canonical_prefix_len =
        crate::volatile_tail::canonical_prefix_len(provider_id, &req.messages)?;
    Ok(Some(NativeContinuationContext {
        provider: provider_id.to_string(),
        model: req.model.clone(),
        scope: capability.scope.clone(),
        prefix: prefix_fingerprint(req, canonical_prefix_len, provider_id)?,
    }))
}

fn prefix_fingerprint(
    req: &LlmRequest,
    prefix_len: usize,
    provider_id: &str,
) -> CoreResult<String> {
    let bytes = native_continuation_replay_prefix_bytes(req, prefix_len).map_err(|_| {
        external(format!(
            "{provider_id} could not fingerprint the native continuation request prefix"
        ))
    })?;
    let digest = Sha256::digest(bytes);
    let mut prefix = String::with_capacity(64);
    for byte in digest {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        prefix.push(HEX[(byte >> 4) as usize] as char);
        prefix.push(HEX[(byte & 0x0f) as usize] as char);
    }
    Ok(prefix)
}

fn validate_native_message<'a>(
    req: &LlmRequest,
    message: &'a DialogMessage,
    index: usize,
    first_active: usize,
    provider_id: &str,
    capability: Option<&NativeContinuationCapability>,
) -> CoreResult<Option<&'a [Value]>> {
    let Some(raw) = message.extra.get(PROVIDER_CONTINUATION_KEY) else {
        if message.role == Role::Assistant
            && !message.tool_calls.is_empty()
            && index >= first_active
        {
            return Err(external(format!(
                "{provider_id} request contains assistant tool calls without native continuation"
            )));
        }
        return Ok(None);
    };
    if message.role != Role::Assistant {
        return Err(external(format!(
            "{provider_id} request contains native continuation on a non-assistant message"
        )));
    }
    let Some(capability) = capability else {
        return Err(external(format!(
            "{provider_id} cannot replay native continuation without configured scope"
        )));
    };
    if req.provider.as_str() != provider_id {
        return Err(external(format!(
            "{provider_id} native continuation source does not match the request provider"
        )));
    }
    if capability.dialect != NativeContinuationDialect::AnthropicMessages
        || capability.scope.trim().is_empty()
    {
        return Err(external(format!(
            "{provider_id} has an invalid Anthropic native continuation capability"
        )));
    }
    let envelope = raw.as_object().ok_or_else(|| {
        external(format!(
            "{provider_id} request contains a malformed native continuation envelope"
        ))
    })?;
    if envelope.len() != 7
        || envelope.keys().any(|key| {
            !matches!(
                key.as_str(),
                "version" | "provider" | "model" | "dialect" | "scope" | "payload" | "prefix"
            )
        })
    {
        return Err(external(format!(
            "{provider_id} request contains a malformed native continuation envelope"
        )));
    }
    if envelope.get("version").and_then(Value::as_u64) != Some(1) {
        return Err(external(format!(
            "{provider_id} native continuation has an unsupported version"
        )));
    }
    if envelope.get("provider").and_then(Value::as_str) != Some(provider_id) {
        return Err(external(format!(
            "{provider_id} native continuation source does not match this provider"
        )));
    }
    if envelope.get("model").and_then(Value::as_str) != Some(req.model.as_str()) {
        return Err(external(format!(
            "{provider_id} native continuation model does not match the request"
        )));
    }
    if envelope.get("dialect").and_then(Value::as_str) != Some("anthropic_messages") {
        return Err(external(format!(
            "{provider_id} native continuation dialect does not match Anthropic Messages"
        )));
    }
    if envelope.get("scope").and_then(Value::as_str) != Some(capability.scope.as_str()) {
        return Err(external(format!(
            "{provider_id} native continuation scope does not match this provider"
        )));
    }
    let prefix = envelope.get("prefix").and_then(Value::as_str).ok_or_else(|| {
        external(format!(
            "{provider_id} native continuation has a malformed prefix fingerprint"
        ))
    })?;
    let expected_prefix = prefix_fingerprint(req, index, provider_id)?;
    if prefix != expected_prefix.as_str() {
        return Err(external(format!(
            "{provider_id} native continuation request prefix fingerprint does not match"
        )));
    }
    let content = envelope
        .get("payload")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            external(format!(
                "{provider_id} native continuation payload is not an ordered content-block array"
            ))
        })?;
    validate_native_projection(provider_id, content, message)?;
    Ok(Some(content))
}

fn has_thinking_signature(block: &Value) -> bool {
    block
        .get("signature")
        .and_then(Value::as_str)
        .is_some_and(|signature| !signature.is_empty())
}

fn validate_native_projection(
    provider_id: &str,
    content: &[Value],
    message: &DialogMessage,
) -> CoreResult<()> {
    let mut text_offset = 0usize;
    let mut tool_call_index = 0;
    for (index, block) in content.iter().enumerate() {
        if !block.is_object() {
            return Err(external(format!(
                "{provider_id} native continuation payload contains malformed block #{index}"
            )));
        }
        let kind = block
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                external(format!(
                    "{provider_id} native continuation payload block #{index} has no type"
                ))
            })?;
        match kind {
            "text" => {
                let text = block
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        external(format!(
                            "{provider_id} native continuation payload has malformed text block #{index}"
                        ))
                    })?;
                let end = text_offset.checked_add(text.len()).ok_or_else(|| {
                    external(format!(
                        "{provider_id} native continuation text projection is invalid"
                    ))
                })?;
                if message.content.get(text_offset..end) != Some(text) {
                    return Err(external(format!(
                        "{provider_id} native continuation payload does not match its assistant projection"
                    )));
                }
                text_offset = end;
            }
            "thinking" => {
                if block.get("thinking").and_then(Value::as_str).is_none() {
                    return Err(external(format!(
                        "{provider_id} native continuation payload has malformed thinking block #{index}"
                    )));
                }
                if !has_thinking_signature(block) {
                    return Err(external(format!(
                        "{provider_id} native thinking block #{index} lacks a nonempty signature"
                    )));
                }
            }
            "redacted_thinking" => {
                if block.get("data").and_then(Value::as_str).is_none() {
                    return Err(external(format!(
                        "{provider_id} native continuation payload has malformed redacted block #{index}"
                    )));
                }
            }
            "tool_use" => {
                let id = block
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| {
                        external(format!(
                            "{provider_id} native continuation payload has tool block #{index} without an id"
                        ))
                    })?;
                let name = block
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty())
                    .ok_or_else(|| {
                        external(format!(
                            "{provider_id} native continuation payload has tool block #{index} without a name"
                        ))
                    })?;
                let call = message.tool_calls.get(tool_call_index).ok_or_else(|| {
                    external(format!(
                        "{provider_id} native continuation payload does not match its assistant projection"
                    ))
                })?;
                if id != call.id.as_str() || name != call.name.as_str() {
                    return Err(external(format!(
                        "{provider_id} native continuation payload does not match its assistant projection"
                    )));
                }
                match block.get("input") {
                    Some(Value::Object(arguments)) if arguments == &call.arguments => {}
                    Some(Value::Object(_)) => {
                        return Err(external(format!(
                            "{provider_id} native continuation payload does not match its assistant projection"
                        )))
                    }
                    Some(input) => {
                        return Err(external(format!(
                            "{provider_id} native continuation payload has non-object tool arguments: got {}",
                            json_kind(input)
                        )))
                    }
                    None if call.arguments.is_empty() => {}
                    None => {
                        return Err(external(format!(
                            "{provider_id} native continuation payload does not match its assistant projection"
                        )))
                    }
                }
                tool_call_index += 1;
            }
            _ => {}
        }
    }
    if text_offset != message.content.len() || tool_call_index != message.tool_calls.len() {
        return Err(external(format!(
            "{provider_id} native continuation payload does not match its assistant projection"
        )));
    }
    Ok(())
}

fn validate_tool_pairs(req: &LlmRequest, provider_id: &str) -> CoreResult<()> {
    let mut pending: Vec<&str> = Vec::new();
    let mut next_result = 0;
    for (index, message) in req.messages.iter().enumerate() {
        match message.role {
            Role::Assistant => {
                if next_result < pending.len() {
                    return Err(external(format!(
                        "{provider_id} request has an incomplete tool-call/result pair before message #{index}"
                    )));
                }
                pending.clear();
                next_result = 0;
                validate_tool_call_ids(provider_id, &message.tool_calls).map_err(|_| {
                    external(format!("{provider_id} request has invalid or duplicate tool-call ids"))
                })?;
                pending.extend(message.tool_calls.iter().map(|call| call.id.as_str()));
            }
            Role::Tool => {
                tool_result_is_error(message, provider_id)?;
                let call_id = message
                    .tool_call_id
                    .as_deref()
                    .filter(|call_id| !call_id.is_empty())
                    .ok_or_else(|| {
                        external(format!(
                            "{provider_id} request contains a tool result without a non-empty tool_call_id"
                        ))
                    })?;
                let Some(expected) = pending.get(next_result) else {
                    return Err(external(format!(
                        "{provider_id} request contains a tool result without a matching tool call"
                    )));
                };
                if call_id != *expected {
                    return Err(external(format!(
                        "{provider_id} request tool-call/result order does not match"
                    )));
                }
                next_result += 1;
                if next_result == pending.len() {
                    pending.clear();
                    next_result = 0;
                }
            }
            Role::User | Role::System => {
                if next_result < pending.len() {
                    return Err(external(format!(
                        "{provider_id} request has an incomplete tool-call/result pair before message #{index}"
                    )));
                }
            }
        }
    }
    if next_result < pending.len() {
        return Err(external(format!(
            "{provider_id} request ends with an incomplete tool-call/result pair"
        )));
    }
    Ok(())
}

fn tool_result_is_error(message: &DialogMessage, provider_id: &str) -> CoreResult<bool> {
    match message.extra.get(TOOL_RESULT_IS_ERROR_KEY) {
        None => Ok(false),
        Some(Value::Bool(is_error)) => Ok(*is_error),
        Some(_) => Err(external(format!(
            "{provider_id} request contains a malformed tool-result error marker"
        ))),
    }
}

fn tool_input_object<'a>(
    provider_id: &str,
    input: &'a Value,
) -> CoreResult<&'a Map<String, Value>> {
    input.as_object().ok_or_else(|| {
        external(format!(
            "{provider_id} returned non-object JSON tool arguments: got {}",
            json_kind(input)
        ))
    })
}

fn project_content_blocks(
    provider_id: &str,
    content: &[Value],
    truncated: bool,
    native_replay: bool,
) -> CoreResult<(String, String, Vec<ToolCallRequest>)> {
    let mut text = String::new();
    let mut thinking = String::new();
    let mut tool_calls = Vec::new();
    for (index, block) in content.iter().enumerate() {
        if !block.is_object() {
            return Err(external(format!(
                "{provider_id} returned malformed content block #{index}"
            )));
        }
        let kind = block
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                external(format!(
                    "{provider_id} returned content block #{index} without a type"
                ))
            })?;
        match kind {
            "text" => {
                let chunk = block
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        external(format!(
                            "{provider_id} returned malformed text block #{index}"
                        ))
                    })?;
                text.push_str(chunk);
            }
            "thinking" => {
                let chunk = block
                    .get("thinking")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        external(format!(
                            "{provider_id} returned malformed thinking block #{index}"
                        ))
                    })?;
                if native_replay && !has_thinking_signature(block) {
                    return Err(external(format!(
                        "{provider_id} native thinking block #{index} lacks a nonempty signature"
                    )));
                }
                if !truncated && block.get("signature").is_some_and(|signature| !signature.is_string()) {
                    return Err(external(format!(
                        "{provider_id} returned malformed thinking signature in block #{index}"
                    )));
                }
                thinking.push_str(chunk);
            }
            "redacted_thinking" if !truncated => {
                if block.get("data").and_then(Value::as_str).is_none() {
                    return Err(external(format!(
                        "{provider_id} returned malformed redacted thinking block #{index}"
                    )));
                }
            }
            "tool_use" if !truncated => {
                let name = block
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty())
                    .ok_or_else(|| {
                        external(format!(
                            "{provider_id} returned tool block #{index} without a name"
                        ))
                    })?;
                let id = block
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| {
                        external(format!(
                            "{provider_id} returned tool block #{index} without a non-empty id"
                        ))
                    })?
                    .to_string();
                let arguments = match block.get("input") {
                    Some(input) => tool_input_object(provider_id, input)?.clone(),
                    None => Map::new(),
                };
                tool_calls.push(ToolCallRequest {
                    id,
                    name: name.to_string(),
                    arguments,
                });
            }
            _ => {}
        }
    }
    validate_tool_call_ids(provider_id, &tool_calls).map_err(|_| {
        external(format!("{provider_id} returned invalid or duplicate tool-call ids"))
    })?;
    Ok((text, thinking, tool_calls))
}

fn native_continuation_required(content: &[Value]) -> bool {
    if !content
        .iter()
        .any(|block| block.get("type").and_then(Value::as_str) == Some("tool_use"))
    {
        return false;
    }
    content.iter().any(|block| {
        match block.get("type").and_then(Value::as_str) {
            Some("text") => has_unknown_block_fields(block, &["type", "text"]),
            Some("thinking") => {
                has_thinking_signature(block)
                    || has_unknown_block_fields(block, &["type", "thinking", "signature"])
            }
            Some("redacted_thinking") => true,
            Some("tool_use") => has_unknown_block_fields(block, &["type", "id", "name", "input"]),
            _ => true,
        }
    })
}

fn has_unknown_block_fields(block: &Value, known: &[&str]) -> bool {
    let Some(block) = block.as_object() else {
        return true;
    };
    block
        .keys()
        .any(|field| !known.contains(&field.as_str()))
}

fn push_text_block(blocks: &mut Vec<Value>, content: &str) {
    if !content.is_empty() {
        blocks.push(json!({"type": "text", "text": content}));
    }
}

#[derive(Deserialize)]
struct AnthropicMessage {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    content: Vec<Value>,
    #[serde(default)]
    stop_reason: Option<String>,
    #[serde(default)]
    usage: Option<AnthropicUsage>,
}

#[derive(Deserialize, Default)]
struct AnthropicUsage {
    #[serde(default)]
    input_tokens: ReportedTokenCount,
    #[serde(default)]
    output_tokens: ReportedTokenCount,
    #[serde(default)]
    cache_read_input_tokens: Option<Value>,
    #[serde(default)]
    cache_creation_input_tokens: Option<Value>,
}

impl AnthropicUsage {
    fn to_usage(self) -> TokenUsage {
        let cache_read_input_tokens = self
            .cache_read_input_tokens
            .as_ref()
            .and_then(Value::as_u64);
        let cache_write_input_tokens = self
            .cache_creation_input_tokens
            .as_ref()
            .and_then(Value::as_u64);
        let input_tokens = self
            .input_tokens
            .reported
            .then_some(self.input_tokens.value)
            .zip(cache_read_input_tokens)
            .and_then(|(input_tokens, cache_read)| input_tokens.checked_add(cache_read))
            .zip(cache_write_input_tokens)
            .and_then(|(input_tokens, cache_write)| input_tokens.checked_add(cache_write));
        TokenUsage {
            input_tokens: self.input_tokens.value,
            output_tokens: self.output_tokens.value,
            measured: TokenMeasurements {
                input_tokens,
                output_tokens: self
                    .output_tokens
                    .reported
                    .then_some(self.output_tokens.value),
                cache_read_input_tokens,
                cache_write_input_tokens,
            },
        }
    }
}

#[derive(Default, Clone, Copy)]
struct ReportedTokenCount {
    value: u64,
    reported: bool,
}

impl<'de> Deserialize<'de> for ReportedTokenCount {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        u64::deserialize(deserializer).map(|value| Self {
            value,
            reported: true,
        })
    }
}

fn is_truncated_stop_reason(reason: Option<&str>) -> bool {
    matches!(reason, Some("max_tokens" | "length"))
}

fn parse_message(
    provider_id: &str,
    native_continuation: Option<&NativeContinuationContext>,
    credential: &DispatchCredential,
    value: Value,
) -> CoreResult<LlmResponse> {
    let message: AnthropicMessage = serde_json::from_value(value)
        .map_err(|_| external(format!("{provider_id} returned an invalid message payload")))?;
    let truncated = is_truncated_stop_reason(message.stop_reason.as_deref());
    let native_continuation = native_continuation.filter(|_| !truncated);
    let payload = Value::Array(message.content);
    let content = payload
        .as_array()
        .expect("Anthropic message content is an array");
    if native_continuation.is_some() {
        credential.validate_native_payload(&payload)?;
    }
    if !truncated
        && native_continuation.is_none()
        && native_continuation_required(content)
    {
        return Err(external(format!(
            "{provider_id} returned a tool-use exchange with native content that requires native continuation scope"
        )));
    }
    let (text, thinking, tool_calls) = project_content_blocks(
        provider_id,
        content,
        truncated,
        native_continuation.is_some(),
    )?;
    let finish_reason = map_finish_reason(message.stop_reason.as_deref(), !tool_calls.is_empty());
    let usage = message
        .usage
        .map_or_else(TokenUsage::default, AnthropicUsage::to_usage);
    let mut extra = Map::new();
    if let Some(id) = message.id {
        extra.insert("id".to_string(), Value::String(id));
    }
    if let Some(model) = message.model {
        extra.insert("model".to_string(), Value::String(model));
    }
    if !thinking.is_empty() {
        extra.insert("thinking".to_string(), Value::String(thinking));
    }
    let mut assistant = DialogMessage::assistant(text, tool_calls, now_ms());
    if let Some(native_continuation) = native_continuation {
        assistant.extra.insert(
            PROVIDER_CONTINUATION_KEY.to_string(),
            native_continuation_value(native_continuation, payload),
        );
    }
    Ok(LlmResponse {
        message: assistant,
        finish_reason,
        usage,
        request_output_duration_ns: None,
        extra,
    })
}

fn native_continuation_value(
    context: &NativeContinuationContext,
    payload: Value,
) -> Value {
    let mut envelope = Map::new();
    envelope.insert("version".to_string(), Value::from(1));
    envelope.insert(
        "provider".to_string(),
        Value::String(context.provider.clone()),
    );
    envelope.insert("model".to_string(), Value::String(context.model.clone()));
    envelope.insert(
        "dialect".to_string(),
        Value::String("anthropic_messages".to_string()),
    );
    envelope.insert("scope".to_string(), Value::String(context.scope.clone()));
    envelope.insert("payload".to_string(), payload);
    envelope.insert("prefix".to_string(), Value::String(context.prefix.clone()));
    Value::Object(envelope)
}

struct NativeContentBlock {
    value: Value,
    input_json: String,
    closed: bool,
}

fn native_signature_secrets(body: &Value) -> Vec<String> {
    let mut signatures: Vec<String> = Vec::new();
    let messages = body.get("messages").and_then(Value::as_array);
    for message in messages.into_iter().flatten() {
        let content = message.get("content").and_then(Value::as_array);
        for block in content.into_iter().flatten() {
            let signature = block
                .get("signature")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty());
            if let Some(signature) = signature {
                if !signatures.iter().any(|known| known == signature) {
                    signatures.push(signature.to_string());
                }
            }
        }
    }
    signatures
}

struct AnthropicAssembler {
    provider_id: String,
    credential: DispatchCredential,
    native_continuation: Option<NativeContinuationContext>,
    native_signatures: Vec<String>,
    native_secrets: Option<Vec<String>>,
    blocks: BTreeMap<u32, NativeContentBlock>,
    unsupported_native_block_mutation: bool,
    stop_reason: Option<String>,
    usage: TokenUsage,
    input_tokens: Option<u64>,
    cache_read_input_tokens: Option<u64>,
    cache_creation_input_tokens: Option<u64>,
    extra: Map<String, Value>,
    completed: bool,
    context_overflow: bool,
}

impl AnthropicAssembler {
    fn new(
        provider_id: String,
        native_continuation: Option<NativeContinuationContext>,
        credential: DispatchCredential,
        native_signatures: Vec<String>,
        native_secrets: Option<Vec<String>>,
    ) -> Self {
        Self {
            provider_id,
            credential,
            native_continuation,
            native_signatures,
            native_secrets,
            blocks: BTreeMap::new(),
            unsupported_native_block_mutation: false,
            stop_reason: None,
            usage: TokenUsage::default(),
            input_tokens: None,
            cache_read_input_tokens: None,
            cache_creation_input_tokens: None,
            extra: Map::new(),
            completed: false,
            context_overflow: false,
        }
    }

    fn update_usage(&mut self, usage: Option<&Value>) {
        let usage = match usage {
            Some(usage) => usage,
            None => return,
        };
        if let Some(input_tokens) = usage.get("input_tokens") {
            if let Some(input_tokens) = input_tokens.as_u64() {
                self.usage.input_tokens = input_tokens;
            }
            self.input_tokens = input_tokens.as_u64();
        }
        if let Some(output_tokens) = usage.get("output_tokens") {
            if let Some(output_tokens) = output_tokens.as_u64() {
                self.usage.output_tokens = output_tokens;
            }
            self.usage.measured.output_tokens = output_tokens.as_u64();
        }
        if let Some(cache_read_input_tokens) = usage.get("cache_read_input_tokens") {
            self.cache_read_input_tokens = cache_read_input_tokens.as_u64();
        }
        if let Some(cache_creation_input_tokens) = usage.get("cache_creation_input_tokens") {
            self.cache_creation_input_tokens = cache_creation_input_tokens.as_u64();
        }
        self.usage.measured.input_tokens = self
            .input_tokens
            .zip(self.cache_read_input_tokens)
            .and_then(|(input_tokens, cache_read)| input_tokens.checked_add(cache_read))
            .zip(self.cache_creation_input_tokens)
            .and_then(|(input_tokens, cache_write)| input_tokens.checked_add(cache_write));
        self.usage.measured.cache_read_input_tokens = self.cache_read_input_tokens;
        self.usage.measured.cache_write_input_tokens = self.cache_creation_input_tokens;
    }

    fn record_metadata(&mut self, message: &Value) {
        if let Some(id) = message.get("id").and_then(Value::as_str) {
            if !id.is_empty() && !self.extra.contains_key("id") {
                self.extra.insert("id".to_string(), Value::String(id.to_string()));
            }
        }
        if let Some(model) = message.get("model").and_then(Value::as_str) {
            if !model.is_empty() && !self.extra.contains_key("model") {
                self.extra.insert("model".to_string(), Value::String(model.to_string()));
            }
        }
    }

    fn append_block_field(
        &mut self,
        index: u32,
        block_type: &str,
        field: &str,
        chunk: &str,
    ) -> CoreResult<()> {
        let provider_id = self.provider_id.as_str();
        let Some(block) = self.blocks.get_mut(&index) else {
            return Err(external(format!(
                "{provider_id} returned a delta for an unknown content block"
            )));
        };
        if block.closed {
            return Err(external(format!(
                "{provider_id} returned a delta after a content block stopped"
            )));
        }
        if block.value.get("type").and_then(Value::as_str) != Some(block_type) {
            return Err(external(format!(
                "{provider_id} returned a {field} delta for an incompatible content block"
            )));
        }
        if chunk.is_empty() {
            return Ok(());
        }
        let Some(fields) = block.value.as_object_mut() else {
            return Err(external(format!(
                "{provider_id} returned a delta for a malformed content block"
            )));
        };
        match fields.get_mut(field) {
            Some(Value::String(value)) => value.push_str(chunk),
            Some(_) => {
                return Err(external(format!(
                    "{provider_id} returned a malformed content-block {field} delta"
                )))
            }
            None => {
                fields.insert(field.to_string(), Value::String(chunk.to_string()));
            }
        }
        Ok(())
    }

    fn append_citation(&mut self, index: u32, citation: Value) -> CoreResult<()> {
        let provider_id = self.provider_id.as_str();
        let Some(block) = self.blocks.get_mut(&index) else {
            return Err(external(format!(
                "{provider_id} returned a citation for an unknown content block"
            )));
        };
        if block.closed {
            return Err(external(format!(
                "{provider_id} returned a citation after a content block stopped"
            )));
        }
        if block.value.get("type").and_then(Value::as_str) != Some("text") {
            return Err(external(format!(
                "{provider_id} returned a citation for a non-text content block"
            )));
        }
        let Some(fields) = block.value.as_object_mut() else {
            return Err(external(format!(
                "{provider_id} returned a citation for a malformed content block"
            )));
        };
        match fields.get_mut("citations") {
            Some(Value::Array(citations)) => citations.push(citation),
            Some(slot @ Value::Null) => *slot = Value::Array(vec![citation]),
            Some(_) => {
                return Err(external(format!(
                    "{provider_id} returned malformed native citations"
                )))
            }
            None => {
                fields.insert("citations".to_string(), Value::Array(vec![citation]));
            }
        }
        Ok(())
    }

    fn observe_native_delta_fields(&mut self, delta: &Value, known: &[&str]) {
        if self.native_continuation.is_some() && has_unknown_block_fields(delta, known) {
            self.unsupported_native_block_mutation = true;
        }
    }

    fn finish(&mut self) -> CoreResult<LlmResponse> {
        let truncated = is_truncated_stop_reason(self.stop_reason.as_deref());
        let native_continuation = self.native_continuation.as_ref().filter(|_| !truncated);
        if native_continuation.is_some() && self.unsupported_native_block_mutation {
            return Err(external(format!(
                "{} returned an unsupported native content-block mutation",
                self.provider_id
            )));
        }
        let blocks = std::mem::take(&mut self.blocks);
        let mut content = Vec::with_capacity(blocks.len());
        for (expected_index, (index, mut block)) in blocks.into_iter().enumerate() {
            if !truncated && !block.closed {
                return Err(external(format!(
                    "{} returned message_stop with an unclosed content block",
                    self.provider_id
                )));
            }
            if index as usize != expected_index {
                return Err(external(format!(
                    "{} returned a non-contiguous content-block sequence",
                    self.provider_id
                )));
            }
            if !truncated && !block.input_json.trim().is_empty() {
                if let Some(input) = block.value.get("input") {
                    tool_input_object(&self.provider_id, input)?;
                }
                let input: Value = serde_json::from_str(&block.input_json).map_err(|_| {
                    external(format!(
                        "{} returned invalid JSON tool arguments",
                        self.provider_id
                    ))
                })?;
                tool_input_object(&self.provider_id, &input)?;
                let Some(fields) = block.value.as_object_mut() else {
                    return Err(external(format!(
                        "{} returned a malformed tool block",
                        self.provider_id
                    )));
                };
                fields.insert("input".to_string(), input);
            }
            content.push(block.value);
        }
        let payload = Value::Array(content);
        let content = payload
            .as_array()
            .expect("assembled Anthropic message content is an array");
        if native_continuation.is_some() {
            self.credential.validate_native_payload(&payload)?;
        }
        if !truncated
            && self.native_continuation.is_none()
            && native_continuation_required(content)
        {
            return Err(external(format!(
                "{} returned a tool-use exchange with native content that requires native continuation scope",
                self.provider_id
            )));
        }
        let (text, thinking, tool_calls) = project_content_blocks(
            &self.provider_id,
            content,
            truncated,
            native_continuation.is_some(),
        )?;
        let finish_reason = map_finish_reason(self.stop_reason.as_deref(), !tool_calls.is_empty());
        let mut extra = std::mem::take(&mut self.extra);
        if !thinking.is_empty() {
            extra.insert("thinking".to_string(), Value::String(thinking));
        }
        let mut assistant = DialogMessage::assistant(text, tool_calls, now_ms());
        if let Some(native_continuation) = native_continuation {
            assistant.extra.insert(
                PROVIDER_CONTINUATION_KEY.to_string(),
                native_continuation_value(native_continuation, payload),
            );
        }
        Ok(LlmResponse {
            message: assistant,
            finish_reason,
            usage: self.usage,
            request_output_duration_ns: None,
            extra,
        })
    }
}

fn content_block_index(provider_id: &str, value: &Value) -> CoreResult<u32> {
    value
        .get("index")
        .and_then(Value::as_u64)
        .and_then(|index| u32::try_from(index).ok())
        .ok_or_else(|| {
            external(format!(
                "{provider_id} returned an invalid content-block index"
            ))
        })
}

impl SseAssembler for AnthropicAssembler {
    fn failure(&self) -> Option<rcode_protocol::ProviderFailure> {
        self.context_overflow.then_some(rcode_protocol::ProviderFailure::ContextOverflow)
    }

    fn handle(&mut self, event: SseEvent) -> CoreResult<Assembled> {
        let data = event.data.trim();
        if data.is_empty() {
            return Ok(Assembled::default());
        }
        let value: Value = serde_json::from_str(data)
            .map_err(|_| external(format!("{} returned invalid SSE JSON", self.provider_id)))?;
        let kind = value
            .get("type")
            .and_then(Value::as_str)
            .or(event.event.as_deref())
            .unwrap_or("");
        let mut deltas = Vec::new();
        match kind {
            "message_start" => {
                if let Some(message) = value.get("message") {
                    self.record_metadata(message);
                    self.update_usage(message.get("usage"));
                }
            }
            "content_block_start" => {
                let index = content_block_index(&self.provider_id, &value)?;
                let block = value.get("content_block").cloned().ok_or_else(|| {
                    external(format!(
                        "{} returned a content-block start without a block",
                        self.provider_id
                    ))
                })?;
                if self.blocks.contains_key(&index) {
                    return Err(external(format!(
                        "{} returned a duplicate content-block start",
                        self.provider_id
                    )));
                }
                let kind = block.get("type").and_then(Value::as_str).unwrap_or("");
                let initial_text = (kind == "text")
                    .then(|| block.get("text").and_then(Value::as_str))
                    .flatten()
                    .filter(|text| !text.is_empty())
                    .map(str::to_string);
                let initial_thinking = (kind == "thinking")
                    .then(|| block.get("thinking").and_then(Value::as_str))
                    .flatten()
                    .filter(|text| !text.is_empty())
                    .map(str::to_string);
                self.blocks.insert(
                    index,
                    NativeContentBlock {
                        value: block,
                        input_json: String::new(),
                        closed: false,
                    },
                );
                if let Some(text) = initial_text {
                    deltas.push(AssembledDelta::Text(text));
                }
                if let Some(thinking) = initial_thinking {
                    deltas.push(AssembledDelta::Thinking(thinking));
                }
            }
            "content_block_stop" => {
                let index = content_block_index(&self.provider_id, &value)?;
                let Some(block) = self.blocks.get_mut(&index) else {
                    return Err(external(format!(
                        "{} stopped an unknown content block",
                        self.provider_id
                    )));
                };
                if block.closed {
                    return Err(external(format!(
                        "{} returned a duplicate content-block stop",
                        self.provider_id
                    )));
                }
                block.closed = true;
            }
            "content_block_delta" => {
                let Some(delta) = value.get("delta") else {
                    self.unsupported_native_block_mutation = true;
                    return Ok(Assembled::default());
                };
                match delta.get("type").and_then(Value::as_str).unwrap_or("") {
                    "text_delta" => {
                        self.observe_native_delta_fields(delta, &["type", "text"]);
                        let index = content_block_index(&self.provider_id, &value)?;
                        let text = delta.get("text").and_then(Value::as_str).ok_or_else(|| {
                            external(format!("{} returned a malformed text delta", self.provider_id))
                        })?;
                        self.append_block_field(index, "text", "text", text)?;
                        if !text.is_empty() {
                            deltas.push(AssembledDelta::Text(text.to_string()));
                        }
                    }
                    "thinking_delta" => {
                        self.observe_native_delta_fields(delta, &["type", "thinking"]);
                        let index = content_block_index(&self.provider_id, &value)?;
                        let thinking = delta
                            .get("thinking")
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                external(format!(
                                    "{} returned a malformed thinking delta",
                                    self.provider_id
                                ))
                            })?;
                        self.append_block_field(index, "thinking", "thinking", thinking)?;
                        if !thinking.is_empty() {
                            deltas.push(AssembledDelta::Thinking(thinking.to_string()));
                        }
                    }
                    "signature_delta" => {
                        self.observe_native_delta_fields(delta, &["type", "signature"]);
                        let index = content_block_index(&self.provider_id, &value)?;
                        let signature = delta
                            .get("signature")
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                external(format!(
                                    "{} returned a malformed signature delta",
                                    self.provider_id
                                ))
                            })?;
                        self.append_block_field(index, "thinking", "signature", signature)?;
                    }
                    "input_json_delta" => {
                        self.observe_native_delta_fields(delta, &["type", "partial_json"]);
                        let index = content_block_index(&self.provider_id, &value)?;
                        let partial = delta
                            .get("partial_json")
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                external(format!(
                                    "{} returned a malformed tool-input delta",
                                    self.provider_id
                                ))
                            })?;
                        let provider_id = self.provider_id.as_str();
                        let Some(block) = self.blocks.get_mut(&index) else {
                            return Err(external(format!(
                                "{provider_id} returned a delta for an unknown content block"
                            )));
                        };
                        if block.closed {
                            return Err(external(format!(
                                "{provider_id} returned a delta after a content block stopped"
                            )));
                        }
                        if block.value.get("type").and_then(Value::as_str) != Some("tool_use") {
                            return Err(external(format!(
                                "{provider_id} returned a tool-input delta for a non-tool block"
                            )));
                        }
                        block.input_json.push_str(partial);
                    }
                    "citations_delta" if self.native_continuation.is_some() => {
                        self.observe_native_delta_fields(delta, &["type", "citation"]);
                        let index = content_block_index(&self.provider_id, &value)?;
                        let citation = delta
                            .get("citation")
                            .filter(|citation| citation.is_object())
                            .ok_or_else(|| {
                                external(format!(
                                    "{} returned a malformed citations delta",
                                    self.provider_id
                                ))
                            })?;
                        self.append_citation(index, citation.clone())?;
                    }
                    _ if self.native_continuation.is_some() => {
                        // Defer rejection until we know whether this message will be replayable.
                        self.unsupported_native_block_mutation = true;
                    }
                    _ => {}
                }
            }
            "message_delta" => {
                if let Some(reason) = value
                    .get("delta")
                    .and_then(|delta| delta.get("stop_reason"))
                    .and_then(Value::as_str)
                {
                    self.stop_reason = Some(reason.to_string());
                }
                self.update_usage(value.get("usage"));
            }
            "message_stop" => {
                if self.completed {
                    return Ok(Assembled::default());
                }
                self.completed = true;
                return Ok(Assembled::completed(self.finish()?));
            }
            "error" => {
                self.context_overflow = event.data.len() <= 8 * 1024
                    && crate::transport::structured_context_overflow(&value, true);
                let prefix = format!("{} returned an upstream stream error", self.provider_id);
                let Some(native_secrets) = &self.native_secrets else {
                    return Err(external(prefix));
                };
                let mut secrets = self.credential.diagnostic_secrets();
                secrets.extend(self.native_signatures.iter().map(String::as_str));
                secrets.extend(native_secrets.iter().map(String::as_str));
                return Err(external(crate::sse::stream_failure_detail(
                    &prefix, &event.data, &value, &secrets,
                )));
            }
            _ if kind.starts_with("content_block_") && self.native_continuation.is_some() => {
                self.unsupported_native_block_mutation = true;
            }
            _ => {}
        }
        Ok(Assembled {
            deltas,
            ..Assembled::default()
        })
    }
}

#[cfg(test)]
mod prompt_cache_tests {
    use super::*;
    use crate::config::ApiKeySource;
    use rcode_protocol::ProviderContinuation;
    use std::collections::HashMap;

    fn provider(
        base_url: &str,
        scope: Option<&str>,
        explicit_writes: bool,
        native_context_scope: Option<&str>,
    ) -> AnthropicProvider {
        let settings = ProviderSettings {
            base_url: base_url.to_string(),
            chat_protocol: None,
            thinking_source: crate::config::ThinkingSource::LiveFirst,
            native_context_scope: native_context_scope.map(str::to_string),
            api_key: Some(ApiKeySource::Env("ANTHROPIC_TEST_KEY".to_string())),
            default_timeout_ms: None,
            default_max_retries: None,
            extra_headers: HashMap::new(),
            native_tool_append: false,
        };
        let policy = scope.map(|scope| PromptCacheConfig {
            scope: scope.to_string(),
            explicit_writes,
        });
        let mut provider = AnthropicProvider::with_client(
            ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
            "anthropic",
            settings,
            Arc::new(crate::config::SystemEnv),
            policy.clone(),
            None,
        )
        .expect("build Anthropic provider");
        provider.wire = provider
            .wire
            .with_prompt_cache_for_test(
                policy,
                Some(("api.anthropic.com", "/v1/messages")),
                false,
            )
            .expect("configure test prompt-cache route");
        provider
    }

    fn request(model: &str) -> LlmRequest {
        LlmRequest {
            provider: "anthropic".to_string(),
            model: model.to_string(),
            system_prompt: Some("system instructions".to_string()),
            thinking_level: None,
            messages: vec![DialogMessage::user("question", 1)],
            tools: Vec::new(),
            temperature: None,
            max_tokens: Some(64),
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: Some(0),
            extra: Map::new(),
            native_tool_appends: Vec::new(),
        }
    }
    #[test]
    fn image_inputs_use_anthropic_content_blocks() {
        let mut req = request("model");
        req.messages[0].extra.insert(rcode_protocol::IMAGE_ATTACHMENTS_KEY.to_string(), json!({
            "version": 1, "images": [{"mime_type": "image/png", "data_base64": "YWJj"}]
        }));
        let call = rcode_protocol::ToolCallRequest { id: "call".into(), name: "read".into(), arguments: Map::new() };
        req.messages.push(DialogMessage::assistant("", vec![call], 2));
        let mut tool = DialogMessage::tool_result(&rcode_protocol::ToolCallResult {
            call_id: "call".into(), name: "read".into(), output: "done".into(),
            is_error: false, truncated: false, images: Vec::new(),
        }, 3);
        tool.extra.insert(rcode_protocol::IMAGE_ATTACHMENTS_KEY.into(), json!({
            "version": 1, "images": [{"mime_type": "image/jpeg", "data_base64": "ZGVm"}]
        }));
        req.messages.push(tool);
        req.messages.push(DialogMessage::user("continue", 4));
        let canonical_len = req.messages.len();
        let (_, messages) = super::build_messages(&req, "anthropic", None, canonical_len).unwrap();
        assert_eq!(messages[0]["content"][0]["text"], "question");
        assert_eq!(messages[0]["content"][1]["source"]["media_type"], "image/png");
        assert_eq!(messages[0]["content"][1]["source"]["data"], "YWJj");
        assert_eq!(messages[2]["content"][0]["tool_use_id"], "call");
        assert_eq!(messages[2]["content"][0]["content"][1]["source"]["data"], "ZGVm");
    }


    #[test]
    fn prompt_cache_control_requires_exact_endpoint_and_documented_model() {
        let known = provider(
            "https://api.anthropic.com/v1",
            Some("account-a"),
            true,
            None,
        );
        for stream in [false, true] {
            let prepared = known
                .prepare_request(&request("claude-opus-5-5"), stream)
                .expect("prepare eligible cache request");
            assert_eq!(prepared.body["cache_control"], json!({"type": "ephemeral"}));
            assert_eq!(prepared.body["stream"], json!(stream));
            assert!(matches!(prepared.redirect_mode, RedirectMode::Disabled));
        }

        for (base_url, model) in [
            (
                "https://api.anthropic.com.attacker.test/v1",
                "claude-opus-5-5",
            ),
            (
                "https://api.anthropic.com/v2",
                "claude-opus-5-5",
            ),
            (
                "https://api.anthropic.com/v1",
                "claude-opus-5-5-latest",
            ),
            (
                "https://api.anthropic.com/v1",
                "claude-opus-5-5-20261210",
            ),
        ] {
            let provider = provider(base_url, Some("account-a"), true, None);
            let prepared = provider
                .prepare_request(&request(model), false)
                .expect("prepare ineligible cache request");
            assert!(prepared.body.get("cache_control").is_none());
            assert!(matches!(prepared.redirect_mode, RedirectMode::Normal));
            assert!(provider.prompt_cache_candidate(&request(model)).is_none());
        }
    }

    #[test]
    fn prompt_cache_default_and_missing_policy_keep_ordinary_messages() {
        for policy in [
            provider(
                "https://api.anthropic.com/v1",
                Some("account-a"),
                false,
                None,
            ),
            provider("https://api.anthropic.com/v1", None, true, None),
        ] {
            let prepared = policy
                .prepare_request(&request("claude-opus-5-5"), false)
                .expect("prepare ordinary Messages request");
            assert!(prepared.body.get("cache_control").is_none());
            assert!(matches!(prepared.redirect_mode, RedirectMode::Normal));
        }
    }

    #[test]
    fn stream_error_detail_redacts_native_signatures() {
        let body = json!({
            "messages": [
                {"role": "user", "content": "ordinary prompt"},
                {"role": "assistant", "content": [
                    {"type": "thinking", "thinking": "plan", "signature": "native-sig-canary-123456"},
                    {"type": "thinking", "thinking": "again", "signature": "native-sig-canary-123456"},
                    {"type": "thinking", "thinking": "unsigned", "signature": ""}
                ]}
            ]
        });
        let signatures = super::native_signature_secrets(&body);
        assert_eq!(signatures, vec!["native-sig-canary-123456".to_string()]);
        let secret_refs = signatures.iter().map(String::as_str).collect::<Vec<_>>();
        let value = json!({
            "type": "error",
            "error": {
                "type": "invalid_request_error",
                "message": "prompt is too long (model claude-test): native-sig-canary-123456"
            }
        });
        let prefix = "anthropic returned an upstream stream error";
        let message = crate::sse::stream_failure_detail(prefix, &value.to_string(), &value, &secret_refs);
        assert!(message.contains("prompt is too long (model claude-test)"), "{message}");
        assert!(message.contains("[REDACTED]"), "{message}");
        assert!(!message.contains("native-sig-canary-123456"), "{message}");
    }

    #[test]
    fn prompt_cache_candidate_is_bound_to_scope_and_exact_model() {
        let req = request("claude-opus-5-5");
        let first = provider(
            "https://api.anthropic.com/v1",
            Some("account-a"),
            true,
            None,
        )
        .prompt_cache_candidate(&req)
        .expect("eligible cache candidate");
        let second = provider(
            "https://api.anthropic.com/v1",
            Some("account-b"),
            true,
            None,
        )
        .prompt_cache_candidate(&req)
        .expect("eligible cache candidate");
        assert_eq!(first.version, 1);
        assert_eq!(first.strategy, PromptCacheStrategy::AnthropicMessagesAuto);
        assert_eq!(first.binding.version, 1);
        assert_eq!(first.binding.digest.len(), 64);
        assert!(first
            .binding
            .digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
        assert_ne!(first.binding, second.binding);
    }

    #[test]
    fn prompt_cache_control_preserves_native_blocks_and_system_placement() {
        let mut req = request("claude-opus-5-5");
        req.tools = vec![
            rcode_protocol::ToolDefinition {
                name: "first".to_string(),
                description: "first tool".to_string(),
                parameters: Vec::new(),
                raw_json_schema: Some(json!({"type": "object", "properties": {}})),
            },
            rcode_protocol::ToolDefinition {
                name: "second".to_string(),
                description: "second tool".to_string(),
                parameters: Vec::new(),
                raw_json_schema: Some(json!({"type": "object", "properties": {}})),
            },
        ];
        let native_content = json!([
            {
                "type": "thinking",
                "thinking": "private plan",
                "signature": "signature",
            },
            {
                "type": "text",
                "text": "native answer",
                "cache_control": {"type": "ephemeral"},
                "vendor_text": {"segment": 2},
            },
            {"type": "future_native_block", "payload": [1, 2, 3]},
        ]);
        let mut assistant = DialogMessage::assistant("native answer", Vec::new(), 2);
        assistant.extra.insert(
            PROVIDER_CONTINUATION_KEY.to_string(),
            serde_json::to_value(ProviderContinuation {
                version: 1,
                provider: req.provider.clone(),
                model: req.model.clone(),
                dialect: NativeContinuationDialect::AnthropicMessages,
                scope: "native-scope".to_string(),
                payload: native_content.clone(),
                prefix: prefix_fingerprint(&req, req.messages.len(), "anthropic")
                    .expect("prefix fingerprint"),
            })
            .expect("serialize continuation"),
        );
        req.messages.push(assistant);

        let provider = provider(
            "https://api.anthropic.com/v1",
            Some("account-a"),
            true,
            Some("native-scope"),
        );
        let prepared = provider
            .prepare_request(&req, false)
            .expect("prepare native replay");
        assert_eq!(prepared.body["system"], json!("system instructions"));
        assert_eq!(prepared.body["tools"][0]["name"], json!("first"));
        assert_eq!(prepared.body["tools"][0]["strict"], json!(false));
        assert_eq!(prepared.body["tools"][1]["name"], json!("second"));
        assert_eq!(prepared.body["tools"][1]["strict"], json!(false));
        assert_eq!(prepared.body["messages"][1]["content"], native_content);
        assert_eq!(prepared.body["cache_control"], json!({"type": "ephemeral"}));
    }
}
#[cfg(test)]
mod model_listing_tests {
    use super::*;
    use crate::config::{ApiKeySource, EnvSource};
    use crate::transport::{model_listing_test_support, BuiltinModelDiscovery};
    use rcode_core::ConfigDocument;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct RotatingEnv(AtomicUsize);

    impl EnvSource for RotatingEnv {
        fn get(&self, name: &str) -> Option<String> {
            (name == "MODEL_LISTING_KEY").then(|| {
                format!(
                    "local-anthropic-key-{}",
                    self.0.fetch_add(1, Ordering::SeqCst)
                )
            })
        }
    }

    #[tokio::test]
    async fn anthropic_model_listing_follows_after_id_pages_safely() {
        let (base_url, server) = model_listing_test_support::model_server_with_status(vec![
            (503, r#"{"error":"temporary"}"#.to_string()),
            (
                200,
                r#"{"data":[{"id":"claude/first&before=bad","display_name":"Claude One","vision":true}],"has_more":true,"last_id":"claude/first&before=bad"}"#
                    .to_string(),
            ),
            (
                200,
                r#"{"data":[{"id":"claude-second","display_name":"Claude Two","tool_calling":true}],"has_more":false,"last_id":"claude-second"}"#
                    .to_string(),
            ),
        ])
        .await;
        let env = Arc::new(RotatingEnv(AtomicUsize::new(0)));
        let provider = AnthropicProvider::with_client(
            ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
            "anthropic",
            ProviderSettings {
                base_url: format!("{base_url}?tenant=anthropic"),
                api_key: Some(ApiKeySource::Env("MODEL_LISTING_KEY".to_string())),
                default_timeout_ms: Some(1_000),
                default_max_retries: Some(1),
                native_tool_append: false,
                ..ProviderSettings::default()
            },
            env.clone(),
            None,
            None,
        )
        .expect("build Anthropic provider");
        let scope = Scope::new_root(ConfigDocument::new());
        let credential = provider
            .resolve_credential()
            .expect("resolve listing credential");
        let models = provider
            .list_models_with_credential(&scope, &credential)
            .await
            .expect("list Anthropic models")
            .expect("listing is supported");

        assert_eq!(models.len(), 2);
        assert_eq!(models[0].id, "claude/first&before=bad");
        assert_eq!(models[0].display_name.as_deref(), Some("Claude One"));
        assert_eq!(models[0].vision, None);
        assert_eq!(models[1].id, "claude-second");
        assert_eq!(models[1].display_name.as_deref(), Some("Claude Two"));
        assert_eq!(models[1].tool_calling, None);
        assert_eq!(env.0.load(Ordering::SeqCst), 1);

        let requests = server.await.expect("join local model server");
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0].method, "GET");
        assert_eq!(requests[0].target, "/v1/models?tenant=anthropic");
        assert_eq!(requests[1].method, "GET");
        assert_eq!(requests[1].target, "/v1/models?tenant=anthropic");
        assert_eq!(requests[2].method, "GET");
        assert_eq!(
            requests[2].target,
            "/v1/models?tenant=anthropic&after_id=claude%2Ffirst%26before%3Dbad"
        );
        for request in requests {
            assert_eq!(
                request.headers.get("x-api-key").map(String::as_str),
                Some("local-anthropic-key-0")
            );
            assert_eq!(
                request
                    .headers
                    .get("anthropic-version")
                    .map(String::as_str),
                Some("2023-06-01")
            );
        }
    }
}

#[cfg(test)]
mod native_tool_append_tests {
    use super::*;
    use crate::config::ThinkingSource;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{NativeToolAppend, ToolDefinition, NATIVE_COMPACTION_KEY, VOLATILE_TAIL_KEY};

    fn tool(name: &str) -> ToolDefinition {
        ToolDefinition {
            name: name.to_string(),
            description: format!("{name} description"),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn append(before_message: usize, add: &[&str], remove: &[&str]) -> NativeToolAppend {
        NativeToolAppend {
            before_message,
            add: add.iter().map(|name| tool(name)).collect(),
            remove: remove.iter().map(|name| name.to_string()).collect(),
        }
    }

    fn provider(base_url: &str, opted_in: bool) -> AnthropicProvider {
        let settings = ProviderSettings {
            base_url: base_url.to_string(),
            thinking_source: ThinkingSource::LiveFirst,
            native_tool_append: opted_in,
            native_context_scope: Some("append-test-scope".to_string()),
            extra_headers: [("anthropic-beta".to_string(), "existing-beta".to_string())]
                .into_iter()
                .collect(),
            ..ProviderSettings::default()
        };
        AnthropicProvider::new(
            "anthropic",
            settings,
            Arc::new(crate::config::SystemEnv),
        )
        .expect("build Anthropic provider")
    }

    fn shared_key_provider(
        key: &Arc<NativeKey>,
        base_url: &str,
        headers: &[(&str, &str)],
        api_key: Option<&str>,
        opted_in: bool,
    ) -> AnthropicProvider {
        let settings = ProviderSettings {
            base_url: base_url.to_string(),
            thinking_source: ThinkingSource::LiveFirst,
            native_tool_append: opted_in,
            api_key: api_key.map(|key| {
                crate::config::ApiKeySource::Secret(secrecy::SecretString::from(key.to_string()))
            }),
            extra_headers: headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
            ..ProviderSettings::default()
        };
        AnthropicProvider::with_client(
            ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
            "anthropic",
            settings,
            Arc::new(crate::config::SystemEnv),
            None,
            Some(Arc::clone(key)),
        )
        .expect("build shared-key Anthropic provider")
    }

    // Spec: LLM-API-02, LLM-API-03, LLM-ACC-19(c): the canonical lineage scope pins the opted-in
    // wire version and excludes only the volatile append beta token, while every other header
    // and credential stays bound.
    #[test]
    fn automatic_scope_binds_pinned_version_and_headers_but_excludes_append_beta() {
        let key = NativeKey::ephemeral().expect("random key");
        let endpoint = "http://127.0.0.1:18093/v1";
        let base = shared_key_provider(
            &key,
            endpoint,
            &[
                ("x-test-header", "configured"),
                ("anthropic-beta", "existing-beta"),
            ],
            Some("sk-test"),
            true,
        );
        let advertised = base.native_continuation().expect("automatic capability").scope;

        let with_append_beta = shared_key_provider(
            &key,
            endpoint,
            &[
                ("x-test-header", "configured"),
                (
                    "anthropic-beta",
                    "existing-beta,inline-tools-2026-09-15",
                ),
            ],
            Some("sk-test"),
            true,
        );
        assert_eq!(
            with_append_beta.native_continuation().unwrap().scope,
            advertised
        );

        let only_append_beta = shared_key_provider(
            &key,
            endpoint,
            &[
                ("x-test-header", "configured"),
                ("anthropic-beta", "inline-tools-2026-09-15"),
            ],
            Some("sk-test"),
            true,
        );
        let without_beta = shared_key_provider(
            &key,
            endpoint,
            &[("x-test-header", "configured")],
            Some("sk-test"),
            true,
        );
        assert_eq!(
            only_append_beta.native_continuation().unwrap().scope,
            without_beta.native_continuation().unwrap().scope
        );

        let other_beta = shared_key_provider(
            &key,
            endpoint,
            &[
                ("x-test-header", "configured"),
                ("anthropic-beta", "other-beta"),
            ],
            Some("sk-test"),
            true,
        );
        let other_header = shared_key_provider(
            &key,
            endpoint,
            &[
                ("x-test-header", "changed"),
                ("anthropic-beta", "existing-beta"),
            ],
            Some("sk-test"),
            true,
        );
        let other_credential = shared_key_provider(
            &key,
            endpoint,
            &[
                ("x-test-header", "configured"),
                ("anthropic-beta", "existing-beta"),
            ],
            Some("sk-other"),
            true,
        );
        let non_opted = shared_key_provider(
            &key,
            endpoint,
            &[
                ("x-test-header", "configured"),
                ("anthropic-beta", "existing-beta"),
            ],
            Some("sk-test"),
            false,
        );
        for changed in [other_beta, other_header, other_credential, non_opted] {
            assert_ne!(
                changed.native_continuation().unwrap().scope,
                advertised
            );
        }
    }

    // Spec: LLM-ACC-19(b), LLM-ACC-19(c)
    #[test]
    fn anthropic_append_capability_and_wire_blocks() {
        let opted = provider("http://127.0.0.1:18089/proxy/v1", true);
        for model in ["", "future-model-2099", "totally-custom:variant"] {
            let cap = opted.native_tool_append_capability(model).expect("opted-in capability");
            assert_eq!(cap.dialect, NativeContinuationDialect::AnthropicMessages);
            assert_eq!(cap.endpoint, opted.wire.endpoint_str());
            assert!(cap.endpoint.starts_with("http://127.0.0.1:18089/proxy/v1/messages"));
            assert!(cap.supports_replace && cap.supports_remove);
        }
        assert!(provider("https://api.anthropic.com/v1", false)
            .native_tool_append_capability("any")
            .is_none());

        // Settled tool batch followed by assistant text; boundary 2 sits after the complete
        // tool-result user turn and directly before the next assistant turn.
        let call = rcode_protocol::ToolCallRequest {
            id: "call_1".to_string(),
            name: "base_tool".to_string(),
            arguments: Map::new(),
        };
        let assistant_call = DialogMessage::assistant("", vec![call.clone()], 1);
        let tool_result = DialogMessage::tool_result(
            &rcode_protocol::ToolCallResult {
                call_id: "call_1".to_string(),
                name: "base_tool".to_string(),
                output: "done".to_string(),
                is_error: false,
                truncated: false,
                images: Vec::new(),
            },
            2,
        );
        let mut req = LlmRequest {
            provider: "anthropic".to_string(),
            model: "any-model".to_string(),
            system_prompt: None,
            messages: vec![
                assistant_call,
                tool_result,
                DialogMessage::assistant("next", Vec::new(), 3),
            ],
            tools: vec![tool("base_tool")],
            native_tool_appends: vec![append(2, &["mcp_read"], &["stale_tool"])],
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: None,
            extra: Map::new(),
        };
        let cap = opted.native_tool_append_capability(&req.model);
        let (body, _) = request_body(
            &req,
            false,
            "anthropic",
            None,
            false,
            cap.as_ref(),
            opted.wire.endpoint_str(),
        )
        .expect("valid Anthropic append body");
        assert_eq!(body["tools"].as_array().unwrap().len(), 1);
        assert_eq!(body["tools"][0]["name"], json!("base_tool"));
        let messages = body["messages"].as_array().unwrap();
        let system_pos = messages
            .iter()
            .position(|m| m["role"] == json!("system"))
            .expect("standalone system append message");
        assert_eq!(messages[system_pos - 1]["role"], json!("user"));
        assert_eq!(messages[system_pos + 1]["role"], json!("assistant"));
        assert_eq!(messages[system_pos - 1]["content"][0]["type"], json!("tool_result"));
        let blocks = messages[system_pos]["content"].as_array().unwrap();
        assert_eq!(blocks[0]["type"], json!("tool_addition"));
        let definition = &blocks[0]["tool"]["definition"];
        assert_eq!(definition["name"], json!("mcp_read"));
        assert!(definition.get("input_schema").is_some());
        assert!(definition.get("strict").is_none());
        assert!(definition.get("defer_loading").is_none());
        assert!(definition.get("cache_control").is_none());
        assert_eq!(blocks[1]["type"], json!("tool_removal"));
        assert_eq!(blocks[1]["tool"]["type"], json!("tool_reference"));
        assert_eq!(blocks[1]["tool"]["name"], json!("stale_tool"));
        req.native_tool_appends.clear();
        assert!(opted.preflight_native_tool_appends(&req));
    }

    // Spec: AGT-API-11, LLM-API-03: real volatile cards never silently disappear; a
    // tail-boundary append block conflicting with volatile notices fails preflight/builder
    // so Runtime can defer only the new delta and keep required cards.
    #[test]
    fn anthropic_volatile_tail_conflict_rejects_instead_of_dropping() {
        let opted = provider("http://127.0.0.1:18090/v1", true);
        let mut volatile = DialogMessage::system("volatile runtime card", 9);
        volatile.extra.insert(VOLATILE_TAIL_KEY.to_string(), json!(true));
        let mut req = LlmRequest {
            provider: "anthropic".to_string(),
            model: "model-x".to_string(),
            system_prompt: None,
            messages: vec![
                DialogMessage::assistant("tool turn placeholder", Vec::new(), 1),
                DialogMessage::user("completed turn", 2),
            ],
            tools: Vec::new(),
            native_tool_appends: vec![append(2, &["new_tool"], &[])],
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: None,
            extra: Map::new(),
        };
        req.messages.insert(2, volatile);
        let cap = opted.native_tool_append_capability(&req.model);
        assert!(request_body(
            &req,
            false,
            "anthropic",
            None,
            false,
            cap.as_ref(),
            opted.wire.endpoint_str(),
        )
        .is_err());
        assert!(!opted.preflight_native_tool_appends(&req));
    }

    // Volatile notices stay after every protected append block when placement permits and are
    // emitted verbatim, never before or inside an append block's protected canonical prefix.
    #[test]
    fn anthropic_volatile_tail_emitted_after_non_conflicting_append_blocks() {
        let opted = provider("http://127.0.0.1:18092/v1", true);
        let mut volatile = DialogMessage::system("volatile runtime card", 9);
        volatile.extra.insert(VOLATILE_TAIL_KEY.to_string(), json!(true));
        let req = LlmRequest {
            provider: "anthropic".to_string(),
            model: "model-x".to_string(),
            system_prompt: None,
            messages: vec![
                DialogMessage::user("start", 1),
                DialogMessage::assistant("answer", Vec::new(), 2),
                DialogMessage::user("continue", 3),
                volatile,
            ],
            tools: Vec::new(),
            // Boundary 1 sits after the initial user turn and directly before an assistant turn.
            native_tool_appends: vec![append(1, &["new_tool"], &[])],
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: None,
            extra: Map::new(),
        };
        let cap = opted.native_tool_append_capability(&req.model);
        let (body, _) = request_body(
            &req,
            false,
            "anthropic",
            None,
            false,
            cap.as_ref(),
            opted.wire.endpoint_str(),
        )
        .expect("non-conflicting append body with volatile tail");
        let messages = body["messages"].as_array().unwrap();
        let append_pos = messages
            .iter()
            .position(|m| m["role"] == json!("system"))
            .expect("append block");
        assert_eq!(messages[append_pos + 1]["role"], json!("assistant"));
        let volatile_json = messages.last().unwrap().to_string();
        assert!(volatile_json.contains("volatile runtime card"));
        assert!(messages.len() - 1 > append_pos);
        assert!(opted.preflight_native_tool_appends(&req));
    }

    // Spec: LLM-ACC-19(e), LLM-ACC-19(f): preflight runs the real builder and all complete/stream
    // surfaces fail locally with zero HTTP connections on invalid ledgers.
    #[tokio::test]
    async fn anthropic_fail_closed_preflight_and_zero_http() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let opted = provider(&base_url, true);
        let non_opted = provider(&base_url, false);

        let bad_placement = LlmRequest {
            provider: "anthropic".to_string(),
            model: "m".to_string(),
            system_prompt: None,
            messages: vec![
                DialogMessage::assistant("a0", Vec::new(), 1),
                DialogMessage::user("u1", 2),
            ],
            tools: Vec::new(),
            // Boundary 1 directly follows an assistant turn: illegal adjacency.
            native_tool_appends: vec![append(1, &["t"], &[])],
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: Some(2),
            thinking_level: None,
            extra: Map::new(),
        };
        assert!(!opted.preflight_native_tool_appends(&bad_placement));
        let scope = Scope::new_root(ConfigDocument::new());
        let err = opted.complete(&scope, &bad_placement).await.unwrap_err();
        assert!(matches!(err, rcode_core::CoreError::External { .. }));
        assert!(opted.stream(&scope, &bad_placement).await.is_err());
        let cache = rcode_protocol::PromptCacheContext::new(Vec::new(), [7; 32]);
        assert!(opted.complete_with_cache(&scope, &bad_placement, &cache).await.is_err());
        assert!(opted.stream_with_cache(&scope, &bad_placement, &cache).await.is_err());

        // Compaction combination fails pre-network on both preflight and dispatch.
        let mut compacted = bad_placement.clone();
        compacted.extra.insert(NATIVE_COMPACTION_KEY.to_string(), json!({}));
        assert!(!opted.preflight_native_tool_appends(&compacted));
        assert!(opted.complete(&scope, &compacted).await.is_err());

        // Non-opted-in adapter rejects nonempty ledger on complete and stream locally.
        let mut non_opted_req = bad_placement.clone();
        non_opted_req.native_tool_appends = vec![append(2, &["t2"], &[])];
        assert!(non_opted.native_tool_append_capability("m").is_none());
        assert!(!non_opted.preflight_native_tool_appends(&non_opted_req));
        assert!(non_opted.complete(&scope, &non_opted_req).await.is_err());
        assert!(non_opted.stream(&scope, &non_opted_req).await.is_err());

        // Valid preflight on the actual builder succeeds without sending any HTTP: append
        // after the trailing user turn of a user-ended canonical conversation.
        let mut valid_base = bad_placement.clone();
        valid_base.messages = vec![
            DialogMessage::assistant("a0", Vec::new(), 1),
            DialogMessage::user("u1", 2),
        ];
        // Boundary 2 follows the trailing user turn and ends messages.
        let valid = LlmRequest {
            native_tool_appends: vec![append(2, &["tail_tool"], &[])],
            ..valid_base
        };
        assert!(opted.preflight_native_tool_appends(&valid));
        let mut messages_only = valid.clone();
        messages_only.native_tool_appends.clear();
        assert!(opted.preflight_native_tool_appends(&messages_only));

        match listener.accept() {
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            other => panic!("expected zero HTTP connections, got {other:?}"),
        }
    }
}

