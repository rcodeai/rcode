//! OpenAI-compatible Chat Completions adapter for `openai_compat`.
//!
//! Spec: LLM-API-01, LLM-API-03, LLM-ACC-02, LLM-ACC-03, LLM-ACC-07

use crate::config::{EnvSource, PromptCacheConfig, ProviderSettings};
use crate::native_scope::{NativeBinding, NativeKey};
use crate::schema::{
    arguments_from_value, map_finish_reason, parse_arguments_json, tool_json_schema,
    validate_tool_call_ids,
};
use crate::sse::{stream_response, Assembled, AssembledDelta, SseAssembler, SseEvent};
use crate::transport::{
    AuthStyle, BuiltinModelDiscovery, DiscoveryCredential, DispatchCredential,
    ObservedHttpClient, RedirectMode, WireClient, parse_openai_model_list,
};
use crate::{external, now_ms};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    native_continuation_replay_prefix_bytes, DialogMessage, LlmEventStream, LlmPromptCacheResponse,
    LlmPromptCacheStream, LlmProvider, LlmRequest, LlmResponse, NativeContinuationCapability,
    NativeContinuationDialect, PromptCacheCandidate, PromptCacheContext,
    PromptCacheStreamCandidate, PromptCacheStrategy, ProviderContinuation, Role, ThinkingLevel,
    TokenMeasurements, TokenUsage, ToolCallRequest, PROVIDER_CONTINUATION_KEY,
    ProviderModelInfo,
    TOOL_RESULT_IS_ERROR_KEY,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChatProtocol {
    Generic,
    Deepseek,
    Kimi,
}

impl ChatProtocol {
    fn from_config(provider_id: &str, value: Option<&str>) -> CoreResult<Self> {
        match value.unwrap_or("generic") {
            "generic" => Ok(Self::Generic),
            "deepseek" => Ok(Self::Deepseek),
            "kimi" => Ok(Self::Kimi),
            other => Err(external(format!(
                "provider '{provider_id}' has unsupported chat_protocol '{other}'"
            ))),
        }
    }

    fn native_dialect(self) -> Option<NativeContinuationDialect> {
        match self {
            Self::Generic => None,
            Self::Deepseek => Some(NativeContinuationDialect::DeepseekChat),
            Self::Kimi => Some(NativeContinuationDialect::KimiChat),
        }
    }
}

/// OpenAI-compatible Chat Completions provider (`LLM-API-01`).
pub struct OpenAiCompatProvider {
    wire: WireClient,
    chat_protocol: ChatProtocol,
    native_binding: Option<NativeBinding>,
}

impl OpenAiCompatProvider {
    /// Builds a provider with its configured Chat dialect and own HTTP client.
    pub fn new(
        provider_id: impl Into<String>,
        settings: ProviderSettings,
        env: Arc<dyn EnvSource>,
    ) -> CoreResult<Self> {
        let client = ObservedHttpClient::build(crate::USER_AGENT).map_err(|error| {
            external(format!("failed to build HTTP client: {}", error.without_url()))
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
        let provider_id = provider_id.into();
        let chat_protocol =
            ChatProtocol::from_config(&provider_id, settings.chat_protocol.as_deref())?;
        if let Some(scope) = settings.native_context_scope.as_ref() {
            if scope.trim().is_empty() {
                return Err(external("native_context_scope must be nonempty"));
            }
        }
        let native_binding = chat_protocol
            .native_dialect()
            .map(|dialect| {
                NativeBinding::new(
                    dialect,
                    settings.native_context_scope.clone(),
                    native_key,
                )
            })
            .transpose()?;
        let wire = WireClient::new(
            client,
            provider_id,
            settings,
            &["chat", "completions"],
            &[],
            AuthStyle::Bearer,
            env,
        )?
        .with_prompt_cache(prompt_cache, None)?;
        Ok(Self {
            wire,
            chat_protocol,
            native_binding,
        })
    }

    fn prompt_cache_candidate(&self, req: &LlmRequest) -> Option<PromptCacheCandidate> {
        let dialect = match self.chat_protocol {
            ChatProtocol::Generic => "openai_compat_generic",
            ChatProtocol::Deepseek => "deepseek_chat",
            ChatProtocol::Kimi => "kimi_chat",
        };
        Some(PromptCacheCandidate {
            version: 1,
            binding: self.wire.prompt_cache_binding(&req.model, dialect)?,
            strategy: PromptCacheStrategy::Implicit,
        })
    }
    async fn complete_request(
        &self,
        scope: &Scope,
        req: &LlmRequest,
    ) -> CoreResult<(LlmResponse, bool)> {
        crate::images::validate_vision(scope, req, self.wire.provider_id())?;
        let credential = self.wire.resolve_dispatch()?;
        let capability = self
            .native_binding
            .as_ref()
            .map(|binding| binding.capability(&self.wire, &credential));
        let prepared = prepare_request_body(
            req,
            false,
            self.wire.provider_id(),
            self.chat_protocol,
            capability.as_ref(),
        )?;
        let provider_id = self.wire.provider_id();
        self.wire
            .send_json_with_redirect_mode(
                &credential,
                self.native_binding
                    .as_ref()
                    .is_some_and(|binding| binding.automatic()),
                scope,
                req,
                &prepared.body,
                "Chat Completions",
                RedirectMode::Normal,
                |bytes| {
                    parse_completion(
                        provider_id,
                        self.chat_protocol,
                        prepared.native_continuation.as_ref(),
                        &credential,
                        bytes,
                    )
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
        let credential = self.wire.resolve_dispatch()?;
        let capability = self
            .native_binding
            .as_ref()
            .map(|binding| binding.capability(&self.wire, &credential));
        let prepared = prepare_request_body(
            req,
            true,
            self.wire.provider_id(),
            self.chat_protocol,
            capability.as_ref(),
        )?;
        let idle_timeout_ms = self.wire.effective_streaming_timeout_ms(req);
        let (response, dispatched_at, request_deadline) = self
            .wire
            .send_stream_with_redirect_mode(
                &credential,
                self.native_binding
                    .as_ref()
                    .is_some_and(|binding| binding.automatic()),
                scope,
                req,
                &prepared.body,
                "Chat Completions",
                RedirectMode::Normal,
            )
            .await?;
        let response_matches_endpoint = self.wire.cache_response_matches(&response);
        let stream = stream_response(
            scope.clone(),
            self.wire.provider_id().to_string(),
            response,
            request_deadline,
            idle_timeout_ms,
            OpenAiAssembler::new(
                self.wire.provider_id().to_string(),
                self.chat_protocol,
                prepared.native_continuation,
                Some(credential),
                crate::transport::native_diagnostic_secrets(req)
                    .map(|secrets| secrets.into_iter().map(str::to_owned).collect()),
            ),
            dispatched_at,
        );
        Ok((stream, response_matches_endpoint))
    }
}

impl fmt::Debug for OpenAiCompatProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // `WireClient` redacts the credential, header values, and URL query (`LLM-ACC-01`).
        f.debug_struct("OpenAiCompatProvider")
            .field("wire", &self.wire)
            .field("chat_protocol", &self.chat_protocol)
            .finish()
    }
}

#[async_trait::async_trait]
impl LlmProvider for OpenAiCompatProvider {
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
        self.native_binding
            .as_ref()
            .and_then(|binding| binding.current(&self.wire))
    }

    // Spec: PROTO-API-05, LLM-API-03: Chat Completions preserves injected system messages in
    // place rather than hoisting them into a system prompt.
    fn positional_system_injection(&self) -> bool {
        true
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
impl BuiltinModelDiscovery for OpenAiCompatProvider {
    fn resolve_credential(&self) -> CoreResult<DiscoveryCredential> {
        self.wire.resolve_model_listing_credential()
    }

    async fn list_models_with_credential(
        &self,
        scope: &Scope,
        credential: &DiscoveryCredential,
    ) -> CoreResult<Option<Vec<ProviderModelInfo>>> {
        let bytes = self
            .wire
            .get_model_listing_page(scope, None, credential)
            .await?;
        let models = parse_openai_model_list(self.wire.provider_id(), &bytes)?;
        self.wire
            .validate_discovered_models(&models, credential)?;
        Ok(Some(models))
    }
}


struct PreparedRequest {
    body: Value,
    native_continuation: Option<NativeContinuationBinding>,
}

struct NativeContinuationBinding {
    provider: String,
    model: String,
    dialect: NativeContinuationDialect,
    scope: String,
    prefix: String,
}

/// Serializes one request, validating native state before any network dispatch.
fn prepare_request_body(
    req: &LlmRequest,
    stream: bool,
    provider_id: &str,
    chat_protocol: ChatProtocol,
    capability: Option<&NativeContinuationCapability>,
) -> CoreResult<PreparedRequest> {
    if !req.native_tool_appends.is_empty() {
        return Err(external(format!(
            "{provider_id} Chat Completions does not support native tool appends"
        )));
    }
    if req.extra.contains_key(rcode_protocol::NATIVE_COMPACTION_KEY) {
        return Err(external("Chat Completions cannot replay native compaction"));
    }
    let canonical_prefix_len =
        crate::volatile_tail::canonical_prefix_len(provider_id, &req.messages)?;
    let has_native_state = req
        .messages
        .iter()
        .any(|message| message.extra.contains_key(PROVIDER_CONTINUATION_KEY));
    if capability.is_none() && has_native_state {
        return Err(external(format!(
            "{provider_id} cannot replay provider-native continuation without a matching capability"
        )));
    }
    if let Some(capability) = capability {
        if chat_protocol.native_dialect() != Some(capability.dialect) {
            return Err(external(format!(
                "{provider_id} has an inconsistent native continuation capability"
            )));
        }
        if req.provider != provider_id {
            return Err(external(format!(
                "native continuation request provider '{}' does not match adapter '{provider_id}'",
                req.provider
            )));
        }
        validate_tool_pairs(provider_id, &req.messages)?;
    }

    let native_continuation = capability
        .map(|capability| -> CoreResult<NativeContinuationBinding> {
            Ok(NativeContinuationBinding {
                provider: provider_id.to_string(),
                model: req.model.clone(),
                dialect: capability.dialect,
                scope: capability.scope.clone(),
                prefix: native_prefix_fingerprint(req, canonical_prefix_len, provider_id)?,
            })
        })
        .transpose()?;

    let mut messages =
        Vec::with_capacity(req.messages.len() + req.system_prompt.is_some() as usize);
    if let Some(system_prompt) = &req.system_prompt {
        messages.push(json!({"role": "system", "content": system_prompt}));
    }
    let mut tool_images = Vec::new();
    for (index, message) in req.messages.iter().enumerate() {
        if message.role != Role::Tool && !tool_images.is_empty() {
            messages.push(json!({"role": "user", "content": std::mem::take(&mut tool_images)}));
        }
        let images = crate::images::attachments(message)?;
        let native_payload = if index >= canonical_prefix_len {
            None
        } else {
            match message.extra.get(PROVIDER_CONTINUATION_KEY) {
                None => None,
                Some(value) => {
                    let capability = capability.ok_or_else(|| {
                        external(format!(
                            "{provider_id} cannot replay provider-native continuation without a matching capability"
                        ))
                    })?;
                    if message.role != Role::Assistant {
                        return Err(external(format!(
                            "{provider_id} found provider-native continuation on a non-assistant message"
                        )));
                    }
                    let continuation: ProviderContinuation =
                        serde_json::from_value(value.clone()).map_err(|_| {
                            external(format!(
                                "{provider_id} found a malformed provider-native continuation"
                            ))
                        })?;
                    if continuation.version != 1
                        || continuation.provider != provider_id
                        || continuation.model != req.model
                        || continuation.dialect != capability.dialect
                        || continuation.scope != capability.scope
                    {
                        return Err(external(format!(
                            "{provider_id} found an incompatible provider-native continuation"
                        )));
                    }
                    let expected_prefix = native_prefix_fingerprint(req, index, provider_id)?;
                    if continuation.prefix != expected_prefix {
                        return Err(external(format!(
                            "{provider_id} found a provider-native continuation with a mismatched request prefix"
                        )));
                    }
                    validate_native_chat_message(
                        provider_id,
                        chat_protocol,
                        &continuation.payload,
                        message,
                    )?;
                    Some(continuation.payload)
                }
            }
        };
        messages.push(message_body(
            message,
            chat_protocol,
            native_payload,
            !req.tools.is_empty(),
        )?);
        if message.role == Role::Tool && !images.is_empty() {
            tool_images.push(json!({"type": "text", "text": format!("Images from tool call {}", message.tool_call_id.as_deref().unwrap_or(""))}));
            tool_images.extend(images.iter().map(|image| json!({"type": "image_url", "image_url": {"url": crate::images::data_url(image)}})));
        } else if message.role == Role::User && !images.is_empty() {
            let mut content = vec![json!({"type": "text", "text": message.content})];
            content.extend(images.iter().map(|image| json!({"type": "image_url", "image_url": {"url": crate::images::data_url(image)}})));
            messages.last_mut().unwrap()["content"] = Value::Array(content);
        }
    }
    if !tool_images.is_empty() {
        messages.push(json!({"role": "user", "content": tool_images}));
    }

    let mut body = Map::new();
    body.insert("model".to_string(), Value::String(req.model.clone()));
    body.insert("messages".to_string(), Value::Array(messages));
    body.insert("stream".to_string(), Value::Bool(stream));
    if stream {
        body.insert(
            "stream_options".to_string(),
            json!({ "include_usage": true }),
        );
    }
    if let Some(temperature) = req.temperature {
        body.insert("temperature".to_string(), json!(temperature));
    }
    if let Some(max_tokens) = req.max_tokens {
        body.insert("max_tokens".to_string(), json!(max_tokens));
    }
    if let Some(level) = req.thinking_level.as_ref() {
        let effort = match level {
            ThinkingLevel::Custom(value) => value.as_str(),
            ThinkingLevel::None => "none",
            ThinkingLevel::Minimal => "minimal",
            ThinkingLevel::Low => "low",
            ThinkingLevel::Medium => "medium",
            ThinkingLevel::High => "high",
            ThinkingLevel::Xhigh => "xhigh",
            ThinkingLevel::Max => "max",
        };
        body.insert("reasoning_effort".to_string(), json!(effort));
    }
    if !req.tools.is_empty() {
        let mut tools = Vec::with_capacity(req.tools.len());
        for tool in &req.tools {
            tools.push(json!({
                "type": "function",
                "function": {
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool_json_schema(tool),
                    "strict": false,
                },
            }));
        }
        body.insert("tools".to_string(), Value::Array(tools));
    }
    Ok(PreparedRequest {
        body: Value::Object(body),
        native_continuation,
    })
}

fn native_prefix_fingerprint(
    req: &LlmRequest,
    prefix_len: usize,
    provider_id: &str,
) -> CoreResult<String> {
    let bytes = native_continuation_replay_prefix_bytes(req, prefix_len).map_err(|_| {
        external(format!(
            "{provider_id} could not serialize native continuation request prefix"
        ))
    })?;
    let digest = Sha256::digest(bytes);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut fingerprint = String::with_capacity(64);
    for byte in digest {
        fingerprint.push(HEX[(byte >> 4) as usize] as char);
        fingerprint.push(HEX[(byte & 0x0f) as usize] as char);
    }
    Ok(fingerprint)
}

fn validate_tool_pairs(provider_id: &str, messages: &[DialogMessage]) -> CoreResult<()> {
    let mut calls = HashMap::<&str, usize>::new();
    let mut results = HashMap::<&str, usize>::new();
    for (index, message) in messages.iter().enumerate() {
        if message.role != Role::Tool && message.extra.contains_key(TOOL_RESULT_IS_ERROR_KEY) {
            return Err(external(format!(
                "{provider_id} found tool-result error metadata on a non-tool message"
            )));
        }
        match message.role {
            Role::Assistant => {
                if message.tool_call_id.is_some() {
                    return Err(external(format!(
                        "{provider_id} found a tool result ID on an assistant message"
                    )));
                }
                for call in &message.tool_calls {
                    if call.id.is_empty() || call.name.is_empty() {
                        return Err(external(format!(
                            "{provider_id} found a malformed assistant tool call"
                        )));
                    }
                    if calls.insert(&call.id, index).is_some() {
                        return Err(external(format!(
                            "{provider_id} found duplicate tool call ID '{}' in request history",
                            call.id
                        )));
                    }
                }
            }
            Role::Tool => {
                if !message.tool_calls.is_empty() {
                    return Err(external(format!(
                        "{provider_id} found tool calls on a tool-result message"
                    )));
                }
                let call_id = message.tool_call_id.as_deref().filter(|id| !id.is_empty()).ok_or_else(|| {
                    external(format!("{provider_id} found a tool result without a call ID"))
                })?;
                if let Some(error) = message.extra.get(TOOL_RESULT_IS_ERROR_KEY) {
                    if !error.is_boolean() {
                        return Err(external(format!(
                            "{provider_id} found a non-boolean tool-result error marker"
                        )));
                    }
                }
                if results.insert(call_id, index).is_some() {
                    return Err(external(format!(
                        "{provider_id} found duplicate tool results for call '{call_id}'"
                    )));
                }
            }
            Role::System | Role::User => {
                if !message.tool_calls.is_empty() || message.tool_call_id.is_some() {
                    return Err(external(format!(
                        "{provider_id} found tool-call metadata on a non-tool message"
                    )));
                }
            }
        }
    }
    for (call_id, call_index) in &calls {
        match results.get(*call_id) {
            Some(result_index) if result_index > call_index => {}
            Some(_) => {
                return Err(external(format!(
                    "{provider_id} found a tool result before call '{call_id}'"
                )))
            }
            None => {
                return Err(external(format!(
                    "{provider_id} found an unmatched tool call '{call_id}'"
                )))
            }
        }
    }
    for call_id in results.keys() {
        if !calls.contains_key(*call_id) {
            return Err(external(format!(
                "{provider_id} found an orphan tool result for call '{call_id}'"
            )));
        }
    }
    Ok(())
}

fn validate_native_chat_message(
    provider_id: &str,
    chat_protocol: ChatProtocol,
    payload: &Value,
    projected: &DialogMessage,
) -> CoreResult<()> {
    if chat_protocol.native_dialect().is_none() {
        return Err(external(format!(
            "{provider_id} cannot validate native continuation for generic Chat Completions"
        )));
    }
    let object = payload.as_object().ok_or_else(|| {
        external(format!("{provider_id} native Chat continuation payload must be an object"))
    })?;
    if object.get("role").and_then(Value::as_str) != Some("assistant") {
        return Err(external(format!(
            "{provider_id} native Chat continuation payload must be an assistant message"
        )));
    }
    let content = match object.get("content") {
        None | Some(Value::Null) => "",
        Some(Value::String(content)) => content,
        Some(_) => {
            return Err(external(format!(
                "{provider_id} native Chat continuation content must be a string or null"
            )))
        }
    };
    if content != projected.content {
        return Err(external(format!(
            "{provider_id} native Chat continuation content does not match message history"
        )));
    }
    let tool_calls = parse_wire_tool_calls(provider_id, object.get("tool_calls"))?;
    if tool_calls != projected.tool_calls {
        return Err(external(format!(
            "{provider_id} native Chat continuation tool calls do not match message history"
        )));
    }
    if chat_protocol == ChatProtocol::Deepseek {
        if let Some(reasoning) = object.get("reasoning_content") {
            if !reasoning.is_string() && !reasoning.is_null() {
                return Err(external(format!(
                    "{provider_id} native Chat continuation reasoning_content must be a string or null"
                )));
            }
        }
    }
    Ok(())
}

fn parse_wire_tool_calls(
    provider_id: &str,
    value: Option<&Value>,
) -> CoreResult<Vec<ToolCallRequest>> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let calls = value.as_array().ok_or_else(|| {
        external(format!("{provider_id} Chat tool_calls payload must be an array"))
    })?;
    let mut parsed = Vec::with_capacity(calls.len());
    for (index, call) in calls.iter().enumerate() {
        parsed.push(parse_tool_call(provider_id, index, call)?);
    }
    validate_tool_call_ids(provider_id, &parsed)?;
    Ok(parsed)
}

fn message_body(
    message: &DialogMessage,
    chat_protocol: ChatProtocol,
    native_payload: Option<Value>,
    request_has_tools: bool,
) -> CoreResult<Value> {
    if message.role == Role::Assistant {
        if let Some(payload) = native_payload {
            match chat_protocol {
                ChatProtocol::Kimi => return Ok(payload),
                ChatProtocol::Deepseek => {
                    let mut body = standard_message_body(message)?;
                    if request_has_tools {
                        if let Some(reasoning) = payload
                            .as_object()
                            .and_then(|object| object.get("reasoning_content"))
                        {
                            body.as_object_mut()
                                .expect("standard Chat message is an object")
                                .insert("reasoning_content".to_string(), reasoning.clone());
                        }
                    }
                    return Ok(body);
                }
                ChatProtocol::Generic => {
                    return Err(external(
                        "generic Chat Completions cannot replay native continuation",
                    ));
                }
            }
        }
    }
    standard_message_body(message)
}

fn standard_message_body(message: &DialogMessage) -> CoreResult<Value> {
    let mut body = Map::with_capacity(4);
    body.insert(
        "role".to_string(),
        Value::String(role_name(message.role).to_string()),
    );
    match message.role {
        Role::Assistant => {
            body.insert(
                "content".to_string(),
                Value::String(message.content.clone()),
            );
            if !message.tool_calls.is_empty() {
                let mut calls = Vec::with_capacity(message.tool_calls.len());
                for call in &message.tool_calls {
                    let arguments = serde_json::to_string(&call.arguments).map_err(|error| {
                        external(format!(
                            "failed to serialize tool call '{}' arguments: {error}",
                            call.name
                        ))
                    })?;
                    calls.push(json!({
                        "id": call.id,
                        "type": "function",
                        "function": { "name": call.name, "arguments": arguments },
                    }));
                }
                body.insert("tool_calls".to_string(), Value::Array(calls));
            }
        }
        Role::Tool => {
            body.insert(
                "content".to_string(),
                Value::String(message.content.clone()),
            );
            if let Some(tool_call_id) = &message.tool_call_id {
                body.insert(
                    "tool_call_id".to_string(),
                    Value::String(tool_call_id.clone()),
                );
            }
        }
        Role::System | Role::User => {
            body.insert(
                "content".to_string(),
                Value::String(message.content.clone()),
            );
        }
    }
    Ok(Value::Object(body))
}

fn role_name(role: Role) -> &'static str {
    match role {
        Role::System => "system",
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::Tool => "tool",
    }
}

#[derive(Deserialize)]
struct ChatCompletion {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    choices: Vec<CompletionChoice>,
    #[serde(default)]
    usage: Option<ChatUsage>,
}

#[derive(Deserialize)]
struct CompletionChoice {
    #[serde(default)]
    message: Option<Value>,
    #[serde(default)]
    finish_reason: Option<String>,
}


/// Distinguishes a missing field (`None`) from a field explicitly set to JSON `null`
/// (`Some(Value::Null)`), which `Option<Value>` alone would collapse to `None`.
fn deserialize_present_value<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

#[derive(Deserialize, Default)]
struct ChatUsage {
    #[serde(default)]
    prompt_tokens: ReportedTokenCount,
    #[serde(default)]
    completion_tokens: ReportedTokenCount,
    #[serde(default, deserialize_with = "deserialize_present_value")]
    prompt_tokens_details: Option<Value>,
    #[serde(default, deserialize_with = "deserialize_present_value")]
    prompt_cache_hit_tokens: Option<Value>,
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

impl ChatUsage {
    fn to_usage(&self, chat_protocol: ChatProtocol) -> TokenUsage {
        let prompt_details = self.prompt_tokens_details.as_ref();
        let cache_read_input_tokens = match chat_protocol {
            ChatProtocol::Generic => prompt_details
                .and_then(|details| details.get("cached_tokens"))
                .and_then(Value::as_u64),
            ChatProtocol::Deepseek => self
                .prompt_cache_hit_tokens
                .as_ref()
                .and_then(Value::as_u64),
            ChatProtocol::Kimi => prompt_details
                .and_then(|details| details.get("cached_tokens"))
                .and_then(Value::as_u64),
        };
        let cache_write_input_tokens = match chat_protocol {
            ChatProtocol::Kimi => prompt_details
                .and_then(|details| details.get("cache_write_tokens"))
                .and_then(Value::as_u64),
            ChatProtocol::Generic | ChatProtocol::Deepseek => None,
        };
        TokenUsage {
            input_tokens: self.prompt_tokens.value,
            output_tokens: self.completion_tokens.value,
            measured: TokenMeasurements {
                input_tokens: self
                    .prompt_tokens
                    .reported
                    .then_some(self.prompt_tokens.value),
                output_tokens: self
                    .completion_tokens
                    .reported
                    .then_some(self.completion_tokens.value),
                cache_read_input_tokens,
                cache_write_input_tokens,
            },
        }
    }
    fn merge_into(&self, chat_protocol: ChatProtocol, usage: &mut TokenUsage) {
        let next = self.to_usage(chat_protocol);
        usage.input_tokens = next.input_tokens;
        usage.output_tokens = next.output_tokens;
        if self.prompt_tokens.reported {
            usage.measured.input_tokens = next.measured.input_tokens;
        }
        if self.completion_tokens.reported {
            usage.measured.output_tokens = next.measured.output_tokens;
        }

        let prompt_details = self.prompt_tokens_details.as_ref();
        match chat_protocol {
            ChatProtocol::Generic => {
                if let Some(details) = prompt_details {
                    if details.is_object() {
                        if let Some(cached_tokens) = details.get("cached_tokens") {
                            usage.measured.cache_read_input_tokens = cached_tokens.as_u64();
                        }
                    } else {
                        usage.measured.cache_read_input_tokens = None;
                    }
                }
            }
            ChatProtocol::Deepseek => {
                if let Some(cache_hit_tokens) = self.prompt_cache_hit_tokens.as_ref() {
                    usage.measured.cache_read_input_tokens = cache_hit_tokens.as_u64();
                }
            }
            ChatProtocol::Kimi => {
                if let Some(details) = prompt_details {
                    if details.is_object() {
                        if let Some(cached_tokens) = details.get("cached_tokens") {
                            usage.measured.cache_read_input_tokens = cached_tokens.as_u64();
                        }
                        if let Some(cache_write_tokens) = details.get("cache_write_tokens") {
                            usage.measured.cache_write_input_tokens =
                                cache_write_tokens.as_u64();
                        }
                    } else {
                        usage.measured.cache_read_input_tokens = None;
                        usage.measured.cache_write_input_tokens = None;
                    }
                }
            }
        }
    }
}

struct ParsedAssistantMessage {
    content: String,
    reasoning_content: Option<String>,
    tool_calls: Vec<ToolCallRequest>,
}

fn parse_completion(
    provider_id: &str,
    chat_protocol: ChatProtocol,
    continuation: Option<&NativeContinuationBinding>,
    credential: &DispatchCredential,
    bytes: &[u8],
) -> CoreResult<LlmResponse> {
    let completion: ChatCompletion = serde_json::from_slice(bytes).map_err(|error| {
        external(format!("{provider_id} returned an invalid completion payload: {error}"))
    })?;
    let choice = completion.choices.into_iter().next().ok_or_else(|| {
        external(format!("{provider_id} returned no completion choices"))
    })?;
    let raw_message = choice
        .message
        .unwrap_or_else(|| Value::Object(Map::new()));
    if continuation.is_some() {
        credential.validate_native_payload(&raw_message)?;
    }
    let parsed = parse_assistant_message(provider_id, &raw_message)?;
    let finish_reason = map_finish_reason(
        choice.finish_reason.as_deref(),
        !parsed.tool_calls.is_empty(),
    );
    let mut extra = Map::new();
    if let Some(id) = completion.id {
        extra.insert("id".to_string(), Value::String(id));
    }
    if let Some(model) = completion.model {
        extra.insert("model".to_string(), Value::String(model));
    }
    if let Some(thinking) = parsed.reasoning_content {
        if !thinking.is_empty() {
            extra.insert("thinking".to_string(), Value::String(thinking));
        }
    }
    let mut message = DialogMessage::assistant(parsed.content, parsed.tool_calls, now_ms());
    if let Some(continuation) = continuation {
        attach_native_continuation(
            provider_id,
            chat_protocol,
            continuation,
            raw_message,
            &mut message,
        )?;
    }
    let usage = completion
        .usage
        .map_or_else(TokenUsage::default, |usage| usage.to_usage(chat_protocol));
    Ok(LlmResponse {
        message,
        finish_reason,
        usage,
        request_output_duration_ns: None,
        extra,
    })
}

fn parse_assistant_message(
    provider_id: &str,
    value: &Value,
) -> CoreResult<ParsedAssistantMessage> {
    let object = value.as_object().ok_or_else(|| {
        external(format!("{provider_id} returned a non-object assistant message"))
    })?;
    let content = match object.get("content") {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(content)) => content.clone(),
        Some(_) => {
            return Err(external(format!(
                "{provider_id} returned non-string assistant content"
            )))
        }
    };
    let reasoning_content = match object.get("reasoning_content") {
        None | Some(Value::Null) => None,
        Some(Value::String(thinking)) => Some(thinking.clone()),
        Some(_) => {
            return Err(external(format!(
                "{provider_id} returned non-string reasoning_content"
            )))
        }
    };
    let tool_calls = parse_wire_tool_calls(provider_id, object.get("tool_calls"))?;
    Ok(ParsedAssistantMessage {
        content,
        reasoning_content,
        tool_calls,
    })
}

fn attach_native_continuation(
    provider_id: &str,
    chat_protocol: ChatProtocol,
    binding: &NativeContinuationBinding,
    payload: Value,
    message: &mut DialogMessage,
) -> CoreResult<()> {
    validate_native_chat_message(provider_id, chat_protocol, &payload, message)?;
    let continuation = ProviderContinuation {
        version: 1,
        provider: binding.provider.clone(),
        model: binding.model.clone(),
        dialect: binding.dialect,
        scope: binding.scope.clone(),
        payload,
        prefix: binding.prefix.clone(),
    };
    let continuation = serde_json::to_value(continuation).map_err(|_| {
        external(format!("{provider_id} could not encode native continuation"))
    })?;
    message
        .extra
        .insert(PROVIDER_CONTINUATION_KEY.to_string(), continuation);
    Ok(())
}

fn parse_tool_call(
    provider_id: &str,
    index: usize,
    call: &Value,
) -> CoreResult<ToolCallRequest> {
    let call = call.as_object().ok_or_else(|| {
        external(format!("{provider_id} returned malformed tool call #{index}"))
    })?;
    let function = call
        .get("function")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            external(format!(
                "{provider_id} returned tool call #{index} without a function payload"
            ))
        })?;
    let name = function
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .ok_or_else(|| {
            external(format!(
                "{provider_id} returned tool call #{index} without a function name"
            ))
        })?
        .to_string();
    let id = call
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| {
            external(format!(
                "{provider_id} returned tool call #{index} without a non-empty id"
            ))
        })?
        .to_string();
    let arguments = match function.get("arguments") {
        None => Map::new(),
        Some(Value::String(raw)) => parse_arguments_json(provider_id, &name, raw)?,
        Some(value) => arguments_from_value(provider_id, &name, value.clone())?,
    };
    Ok(ToolCallRequest { id, name, arguments })
}


#[derive(Deserialize)]
struct ChatChunk {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    choices: Vec<ChunkChoice>,
    #[serde(default)]
    usage: Option<ChatUsage>,
}

#[derive(Deserialize)]
struct ChunkChoice {
    #[serde(default)]
    delta: ChunkDelta,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Deserialize, Default)]
struct ChunkDelta {
    #[serde(default)]
    role: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present_value")]
    content: Option<Value>,
    #[serde(default, deserialize_with = "deserialize_present_value")]
    reasoning_content: Option<Value>,
    #[serde(default)]
    tool_calls: Option<Vec<ChunkToolCall>>,
    #[serde(flatten)]
    extra: Map<String, Value>,
}
#[derive(Deserialize)]
struct ChunkToolCall {
    #[serde(default)]
    index: u32,
    #[serde(default)]
    id: Option<String>,
    #[serde(default, rename = "type")]
    call_type: Option<Value>,
    #[serde(default)]
    function: Option<ChunkFunction>,
    #[serde(flatten)]
    extra: Map<String, Value>,
}
#[derive(Deserialize, Default)]
struct ChunkFunction {
    #[serde(default)]
    name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present_value")]
    arguments: Option<Value>,
    #[serde(flatten)]
    extra: Map<String, Value>,
}


#[derive(Default)]
struct ToolCallAccumulator {
    id: Option<String>,
    call_type: Option<Value>,
    extra: Map<String, Value>,
    name: String,
    function_extra: Map<String, Value>,
    arguments: String,
    arguments_present: bool,
    explicit_null_argument: bool,
}

struct OpenAiAssembler {
    provider_id: String,
    chat_protocol: ChatProtocol,
    native_continuation: Option<NativeContinuationBinding>,
    credential: Option<DispatchCredential>,
    native_secrets: Option<Vec<String>>,
    text: String,
    thinking: String,
    tool_calls_present: bool,
    native_message: Map<String, Value>,
    calls: BTreeMap<u32, ToolCallAccumulator>,
    finish_reason: Option<String>,
    usage: TokenUsage,
    extra: Map<String, Value>,
    completed: bool,
    context_overflow: bool,
}


impl OpenAiAssembler {
    fn new(
        provider_id: String,
        chat_protocol: ChatProtocol,
        native_continuation: Option<NativeContinuationBinding>,
        credential: Option<DispatchCredential>,
        native_secrets: Option<Vec<String>>,
    ) -> Self {
        Self {
            provider_id,
            chat_protocol,
            native_continuation,
            credential,
            native_secrets,
            text: String::new(),
            thinking: String::new(),
            tool_calls_present: false,
            native_message: Map::new(),
            calls: BTreeMap::new(),
            finish_reason: None,
            usage: TokenUsage::default(),
            extra: Map::new(),
            completed: false,
            context_overflow: false,
        }
    }

    fn finish(&mut self) -> CoreResult<LlmResponse> {
        let calls = std::mem::take(&mut self.calls);
        let mut tool_calls = Vec::with_capacity(calls.len());
        let mut native_calls = self
            .native_continuation
            .as_ref()
            .map(|_| Vec::with_capacity(calls.len()));
        for (index, call) in calls {
            if call.name.is_empty() {
                return Err(external(format!(
                    "{} returned tool call #{index} without a function name",
                    self.provider_id
                )));
            }
            if call.explicit_null_argument {
                return Err(external(format!(
                    "{} returned non-object JSON arguments for tool '{}': got null",
                    self.provider_id, call.name
                )));
            }
            let id = call
                .id
                .filter(|id| !id.is_empty())
                .ok_or_else(|| {
                    external(format!(
                        "{} returned tool call #{index} without a non-empty id",
                        self.provider_id
                    ))
                })?;
            let name = call.name.clone();
            let arguments = parse_arguments_json(&self.provider_id, &name, &call.arguments)?;
            tool_calls.push(ToolCallRequest {
                id: id.clone(),
                name: name.clone(),
                arguments,
            });
            if let Some(native_calls) = &mut native_calls {
                let mut function = call.function_extra;
                function.insert("name".to_string(), Value::String(name));
                if call.arguments_present {
                    function.insert(
                        "arguments".to_string(),
                        Value::String(call.arguments),
                    );
                }
                let mut native_call = call.extra;
                native_call.insert("id".to_string(), Value::String(id));
                native_call.insert(
                    "type".to_string(),
                    call.call_type
                        .unwrap_or_else(|| Value::String("function".to_string())),
                );
                native_call.insert("function".to_string(), Value::Object(function));
                native_calls.push(Value::Object(native_call));
            }
        }
        validate_tool_call_ids(&self.provider_id, &tool_calls)?;
        let finish_reason = map_finish_reason(self.finish_reason.as_deref(), !tool_calls.is_empty());
        let mut extra = std::mem::take(&mut self.extra);
        let mut message = DialogMessage::assistant(
            std::mem::take(&mut self.text),
            tool_calls,
            now_ms(),
        );
        if !self.thinking.is_empty() {
            extra.insert(
                "thinking".to_string(),
                Value::String(std::mem::take(&mut self.thinking)),
            );
        }
        if let (Some(binding), Some(native_calls)) =
            (self.native_continuation.take(), native_calls)
        {
            let mut payload = std::mem::take(&mut self.native_message);
            payload
                .entry("role".to_string())
                .or_insert_with(|| Value::String("assistant".to_string()));
            if !payload.contains_key("content") && !message.content.is_empty() {
                payload.insert(
                    "content".to_string(),
                    Value::String(message.content.clone()),
                );
            }
            if self.tool_calls_present || !native_calls.is_empty() {
                payload.insert("tool_calls".to_string(), Value::Array(native_calls));
            }
            let payload = Value::Object(payload);
            self.credential
                .as_ref()
                .ok_or_else(|| {
                    external(format!(
                        "{} has no dispatch credential for native continuation",
                        self.provider_id
                    ))
                })?
                .validate_native_payload(&payload)?;
            attach_native_continuation(
                &self.provider_id,
                self.chat_protocol,
                &binding,
                payload,
                &mut message,
            )?;
        }
        Ok(LlmResponse {
            message,
            finish_reason,
            usage: self.usage,
            request_output_duration_ns: None,
            extra,
        })
    }
}


impl SseAssembler for OpenAiAssembler {
    fn failure(&self) -> Option<rcode_protocol::ProviderFailure> {
        self.context_overflow.then_some(rcode_protocol::ProviderFailure::ContextOverflow)
    }

    fn handle(&mut self, event: SseEvent) -> CoreResult<Assembled> {
        let data = event.data.trim();
        if data == "[DONE]" {
            if self.completed {
                return Ok(Assembled::default());
            }
            self.completed = true;
            return Ok(Assembled::completed(self.finish()?));
        }
        if data.is_empty() {
            return Ok(Assembled::default());
        }
        let value: Value = serde_json::from_str(data).map_err(|error| {
            external(format!(
                "{} returned invalid SSE JSON: {error}",
                self.provider_id
            ))
        })?;
        if value.get("error").is_some() {
            self.context_overflow = event.data.len() <= 8 * 1024
                && crate::transport::structured_context_overflow(&value, false);
            let prefix = format!("{} reported an upstream stream error", self.provider_id);
            let Some(native_secrets) = &self.native_secrets else {
                return Err(external(prefix));
            };
            let mut secrets = self
                .credential
                .as_ref()
                .map(DispatchCredential::diagnostic_secrets)
                .unwrap_or_default();
            secrets.extend(native_secrets.iter().map(String::as_str));
            return Err(external(crate::sse::stream_failure_detail(
                &prefix, &event.data, &value, &secrets,
            )));
        }
        if self.chat_protocol == ChatProtocol::Deepseek
            && value.get("choices").is_none()
            && crate::transport::structured_context_overflow(&value, false)
        {
            self.context_overflow = event.data.len() <= 8 * 1024;
            let prefix = format!("{} reported an upstream stream error", self.provider_id);
            let Some(native_secrets) = &self.native_secrets else {
                return Err(external(prefix));
            };
            let mut secrets = self
                .credential
                .as_ref()
                .map(DispatchCredential::diagnostic_secrets)
                .unwrap_or_default();
            secrets.extend(native_secrets.iter().map(String::as_str));
            return Err(external(crate::sse::stream_failure_detail(
                &prefix, &event.data, &value, &secrets,
            )));
        }
        let chunk: ChatChunk = serde_json::from_value(value).map_err(|error| {
            external(format!(
                "{} returned an invalid SSE chunk: {error}",
                self.provider_id
            ))
        })?;
        if let Some(id) = chunk.id {
            if !id.is_empty() && !self.extra.contains_key("id") {
                self.extra.insert("id".to_string(), Value::String(id));
            }
        }
        if let Some(model) = chunk.model {
            if !model.is_empty() && !self.extra.contains_key("model") {
                self.extra.insert("model".to_string(), Value::String(model));
            }
        }
        if let Some(usage) = chunk.usage {
            usage.merge_into(self.chat_protocol, &mut self.usage);
        }

        let mut deltas = Vec::new();
        if let Some(choice) = chunk.choices.into_iter().next() {
            let delta = choice.delta;
            if self.native_continuation.is_some() {
                if let Some(role) = delta.role {
                    self.native_message
                        .insert("role".to_string(), Value::String(role));
                }
                for (key, value) in delta.extra {
                    self.native_message.entry(key).or_insert(value);
                }
            }
            if let Some(reasoning) = delta.reasoning_content {
                match reasoning {
                    Value::String(fragment) => {
                        if self.native_continuation.is_some() {
                            let entry = self
                                .native_message
                                .entry("reasoning_content".to_string())
                                .or_insert_with(|| Value::String(String::new()));
                            let null_reasoning_is_absent = self
                                .native_continuation
                                .as_ref()
                                .is_some_and(|binding| {
                                    binding.dialect == NativeContinuationDialect::DeepseekChat
                                });
                            match entry {
                                Value::String(content) => content.push_str(&fragment),
                                Value::Null if null_reasoning_is_absent => {
                                    *entry = Value::String(fragment.clone())
                                }
                                _ => {
                                    return Err(external(format!(
                                        "{} returned inconsistent reasoning_content fragments",
                                        self.provider_id
                                    )))
                                }
                            }
                        }
                        if !fragment.is_empty() {
                            self.thinking.push_str(&fragment);
                            deltas.push(AssembledDelta::Thinking(fragment));
                        }
                    }
                    Value::Null if self.native_continuation.is_some() => {
                        self.native_message
                            .insert("reasoning_content".to_string(), Value::Null);
                    }
                    Value::Null => {}
                    other => {
                        return Err(external(format!(
                            "{} returned non-string reasoning_content: {}",
                            self.provider_id,
                            crate::schema::json_kind(&other)
                        )))
                    }
                }
            }
            if let Some(content) = delta.content {
                match content {
                    Value::String(content) => {
                        if self.native_continuation.is_some() {
                            let entry = self
                                .native_message
                                .entry("content".to_string())
                                .or_insert_with(|| Value::String(String::new()));
                            match entry {
                                Value::String(current) => current.push_str(&content),
                                _ => {
                                    return Err(external(format!(
                                        "{} returned inconsistent assistant content fragments",
                                        self.provider_id
                                    )))
                                }
                            }
                        }
                        if !content.is_empty() {
                            self.text.push_str(&content);
                            deltas.push(AssembledDelta::Text(content));
                        }
                    }
                    Value::Null if self.native_continuation.is_some() => {
                        if self.native_message.contains_key("content") {
                            return Err(external(format!(
                                "{} returned inconsistent assistant content fragments",
                                self.provider_id
                            )));
                        }
                        self.native_message.insert("content".to_string(), Value::Null);
                    }
                    Value::Null => {}
                    other => {
                        return Err(external(format!(
                            "{} returned non-string assistant content: {}",
                            self.provider_id,
                            crate::schema::json_kind(&other)
                        )))
                    }
                }
            }
            let provider_id = self.provider_id.as_str();
            if let Some(calls) = delta.tool_calls {
                if self.native_continuation.is_some() {
                    self.tool_calls_present = true;
                }
                for call in calls {
                    let accumulator = self.calls.entry(call.index).or_default();
                    if let Some(id) = call.id {
                        if !id.is_empty() {
                            accumulator.id = Some(id);
                        }
                    }
                    if let Some(call_type) = call.call_type {
                        accumulator.call_type = Some(call_type);
                    }
                    for (key, value) in call.extra {
                        accumulator.extra.entry(key).or_insert(value);
                    }
                    if let Some(function) = call.function {
                        if let Some(name) = function.name {
                            accumulator.name.push_str(&name);
                        }
                        for (key, value) in function.extra {
                            accumulator.function_extra.entry(key).or_insert(value);
                        }
                        if let Some(arguments) = function.arguments {
                            accumulator.arguments_present = true;
                            match arguments {
                                Value::String(fragment) => {
                                    accumulator.arguments.push_str(&fragment);
                                }
                                Value::Null => {
                                    accumulator.explicit_null_argument = true;
                                }
                                other => {
                                    let serialized = serde_json::to_string(&other)
                                        .map_err(|error| {
                                            external(format!(
                                                "{} returned unserializable tool arguments: {error}",
                                                provider_id
                                            ))
                                        })?;
                                    accumulator.arguments = serialized;
                                }
                            }
                        }
                    }
                }
            }
            if let Some(reason) = choice.finish_reason {
                self.finish_reason = Some(reason);
            }
        }
        Ok(Assembled {
            deltas,
            ..Assembled::default()
        })
    }
}
#[cfg(test)]
mod tests {
    use super::{ChatProtocol, OpenAiAssembler, SseAssembler, SseEvent};
    use serde_json::json;

    #[test]
    fn image_inputs_follow_paired_tool_results() {
        use rcode_protocol::{DialogMessage, LlmRequest, ToolCallRequest, ToolCallResult, IMAGE_ATTACHMENTS_KEY};
        let mut user = DialogMessage::user("look", 1);
        user.extra.insert(IMAGE_ATTACHMENTS_KEY.into(), json!({"version": 1, "images": [
            {"mime_type": "image/png", "data_base64": "YWJj"}
        ]}));
        let call = ToolCallRequest { id: "call".into(), name: "read".into(), arguments: Default::default() };
        let mut result = DialogMessage::tool_result(&ToolCallResult {
            call_id: "call".into(), name: "read".into(), output: "done".into(),
            is_error: false, truncated: false, images: Vec::new(),
        }, 3);
        result.extra.insert(IMAGE_ATTACHMENTS_KEY.into(), json!({"version": 1, "images": [
            {"mime_type": "image/jpeg", "data_base64": "ZGVm"}
        ]}));
        let req = LlmRequest {
            provider: "test".into(), model: "model".into(), system_prompt: None,
            messages: vec![user, DialogMessage::assistant("", vec![call], 2), result],
            tools: Vec::new(), temperature: None, max_tokens: None, timeout_ms: None,
            streaming_timeout_ms: None, max_retries: None, thinking_level: None, extra: Default::default(),
            native_tool_appends: Vec::new(),
        };
        let body = super::prepare_request_body(&req, false, "test", ChatProtocol::Generic, None).unwrap().body;
        assert_eq!(body["messages"][0]["content"][1]["image_url"]["url"], "data:image/png;base64,YWJj");
        assert_eq!(body["messages"][2]["tool_call_id"], "call");
        assert_eq!(body["messages"][3]["content"][1]["image_url"]["url"], "data:image/jpeg;base64,ZGVm");
    }

    #[test]
    fn chat_stream_error_detail_preserves_context_and_keeps_fixed_fallback() {
        let mut assembler =
            OpenAiAssembler::new("openai_compat".to_string(), ChatProtocol::Generic, None, None, Some(Vec::new()));
        let error = assembler
            .handle(SseEvent {
                event: None,
                data: json!({
                    "error": {
                        "code": "context_length_exceeded",
                        "message": "model gpt-4.1 request req-123 too long api_key=short-secret-123",
                    }
                })
                .to_string(),
            })
            .err().expect("upstream error frame");
        let rcode_core::CoreError::External { message, .. } = error else {
            panic!("expected external error");
        };
        assert_eq!(
            assembler.failure(),
            Some(rcode_protocol::ProviderFailure::ContextOverflow)
        );
        assert!(message.contains("reported an upstream stream error: "), "{message}");
        assert!(message.contains("model gpt-4.1 request req-123"), "{message}");
        assert!(!message.contains("short-secret-123"), "{message}");

        let mut fallback =
            OpenAiAssembler::new("openai_compat".to_string(), ChatProtocol::Generic, None, None, Some(Vec::new()));
        let error = fallback
            .handle(SseEvent {
                event: None,
                data: json!({"error": {"message": "   "}}).to_string(),
            })
            .err().expect("blank error message");
        let rcode_core::CoreError::External { message, .. } = error else {
            panic!("expected external error");
        };
        assert_eq!(message, "openai_compat reported an upstream stream error");
    }

    #[test]
    fn chat_stream_error_redacts_request_native_secrets_and_fails_closed() {
        let data = json!({"error": {"message": "native opaque-proof-42 request req-42"}}).to_string();
        for native_secrets in [Some(vec!["opaque-proof-42".to_string()]), None] {
            let mut assembler = OpenAiAssembler::new(
                "openai_compat".to_string(),
                ChatProtocol::Generic,
                None,
                None,
                native_secrets,
            );
            let error = assembler
                .handle(SseEvent { event: None, data: data.clone() })
                .err()
                .expect("error frame");
            let rcode_core::CoreError::External { message, .. } = error else {
                panic!("expected external error");
            };
            assert!(!message.contains("opaque-proof-42"));
            if assembler.native_secrets.is_some() {
                assert!(message.contains("request req-42"));
                assert!(message.contains("[REDACTED]"));
            } else {
                assert_eq!(message, "openai_compat reported an upstream stream error");
            }
        }
    }

    #[test]
    fn tool_argument_snapshots_and_fragments_assemble() {
        let mut assembler =
            OpenAiAssembler::new("openai_compat".to_string(), ChatProtocol::Generic, None, None, Some(Vec::new()));
        let initial_empty_snapshot = json!({
            "choices": [{
                "delta": {"tool_calls": [{
                    "index": 0,
                    "function": {"arguments": {}}
                }]}
            }]
        })
        .to_string();
        assembler
            .handle(SseEvent {
                event: None,
                data: initial_empty_snapshot,
            })
            .expect("valid empty initial tool arguments");
        assert_eq!(
            assembler.calls.get(&0).expect("tool call accumulator").arguments,
            "{}"
        );

        let replacement_snapshot = json!({
            "choices": [{
                "delta": {"tool_calls": [{
                    "index": 0,
                    "function": {"arguments": {"x": 1}}
                }]}
            }]
        })
        .to_string();
        assembler
            .handle(SseEvent {
                event: None,
                data: replacement_snapshot,
            })
            .expect("valid replacement tool arguments");
        assert_eq!(
            assembler.calls.get(&0).expect("tool call accumulator").arguments,
            r#"{"x":1}"#
        );

        assembler
            .handle(SseEvent {
                event: None,
                data: json!({
                    "choices": [{
                        "delta": {"tool_calls": [{
                            "index": 1,
                            "function": {"arguments": "{\"y\":"}
                        }]}
                    }]
                })
                .to_string(),
            })
            .expect("valid initial string argument fragment");
        assembler
            .handle(SseEvent {
                event: None,
                data: json!({
                    "choices": [{
                        "delta": {"tool_calls": [{
                            "index": 1,
                            "function": {"arguments": "2}"}
                        }]}
                    }]
                })
                .to_string(),
            })
            .expect("valid appended string argument fragment");
        assert_eq!(
            assembler.calls.get(&1).expect("string tool call accumulator").arguments,
            r#"{"y":2}"#
        );
    }
}
#[cfg(test)]
mod model_listing_tests {
    use super::*;
    use crate::config::ApiKeySource;
    use crate::transport::model_listing_test_support;
    use rcode_core::ConfigDocument;
    use rcode_protocol::LlmProvider;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[tokio::test]
    async fn openai_compat_lists_models_from_the_configured_base_path() {
        let (base_url, server) = model_listing_test_support::model_server(vec![
            r#"{"data":[{"id":"chat-model","context_window":128000,"vision":true,"tool_calling":true}]}"#
                .to_string(),
        ])
        .await;
        let provider = OpenAiCompatProvider::with_client(
            ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
            "openai_compat",
            ProviderSettings {
                base_url: format!("{base_url}?tenant=chat"),
                api_key: Some(ApiKeySource::Secret(secrecy::SecretString::from(
                    "local-chat-key".to_string(),
                ))),
                default_timeout_ms: Some(1_000),
                default_max_retries: Some(0),
                extra_headers: HashMap::from([(
                    "x-route-label".to_string(),
                    "chat-test".to_string(),
                )]),
                native_tool_append: false,
                ..ProviderSettings::default()
            },
            Arc::new(crate::config::SystemEnv),
            None,
            None,
        )
        .expect("build Chat Completions provider");
        let scope = Scope::new_root(ConfigDocument::new());
        let models = provider
            .list_models(&scope)
            .await
            .expect("list Chat Completions models")
            .expect("listing is supported");

        assert_eq!(models.len(), 1);
        assert_eq!(models[0].id, "chat-model");
        assert_eq!(models[0].context_window, Some(128000));
        assert_eq!(models[0].vision, None);
        assert_eq!(models[0].tool_calling, None);

        let requests = server.await.expect("join local model server");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "GET");
        assert_eq!(requests[0].target, "/v1/models?tenant=chat");
        assert_eq!(
            requests[0].headers.get("authorization").map(String::as_str),
            Some("Bearer local-chat-key")
        );
        assert_eq!(
            requests[0]
                .headers
                .get("x-route-label")
                .map(String::as_str),
            Some("chat-test")
        );
    }

    #[tokio::test]
    async fn openai_model_listing_rejects_reflected_credentials_and_headers() {
        let (base_url, server) = model_listing_test_support::model_server(vec![
            r#"{"data":[{"id":"prefix-local-chat-key-suffix"}]}"#.to_string(),
            r#"{"data":[{"id":"prefix-chat-test-suffix"}]}"#.to_string(),
        ])
        .await;
        let provider = OpenAiCompatProvider::with_client(
            ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
            "openai_compat",
            ProviderSettings {
                base_url,
                api_key: Some(ApiKeySource::Secret(secrecy::SecretString::from(
                    "local-chat-key".to_string(),
                ))),
                default_timeout_ms: Some(1_000),
                default_max_retries: Some(0),
                extra_headers: HashMap::from([(
                    "x-route-label".to_string(),
                    "chat-test".to_string(),
                )]),
                native_tool_append: false,
                ..ProviderSettings::default()
            },
            Arc::new(crate::config::SystemEnv),
            None,
            None,
        )
        .expect("build Chat Completions provider");
        let scope = Scope::new_root(ConfigDocument::new());
        let credential_error = provider
            .list_models(&scope)
            .await
            .expect_err("reflected credential must fail");
        assert!(!credential_error.to_string().contains("local-chat-key"));
        let header_error = provider
            .list_models(&scope)
            .await
            .expect_err("reflected configured header must fail");
        assert!(!header_error.to_string().contains("chat-test"));

        let requests = server.await.expect("join local model server");
        assert_eq!(requests.len(), 2);
    }

    #[tokio::test]
    async fn openai_model_listing_distinguishes_empty_from_malformed() {
        let (base_url, server) = model_listing_test_support::model_server(vec![
            r#"{"data":[]}"#.to_string(),
            r#"{"unexpected":[]}"#.to_string(),
        ])
        .await;
        let provider = OpenAiCompatProvider::with_client(
            ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
            "openai_compat",
            ProviderSettings {
                base_url,
                api_key: Some(ApiKeySource::Secret(secrecy::SecretString::from(
                    "local-chat-key".to_string(),
                ))),
                default_timeout_ms: Some(1_000),
                default_max_retries: Some(0),
                native_tool_append: false,
                ..ProviderSettings::default()
            },
            Arc::new(crate::config::SystemEnv),
            None,
            None,
        )
        .expect("build Chat Completions provider");
        let scope = Scope::new_root(ConfigDocument::new());
        let models = provider
            .list_models(&scope)
            .await
            .expect("empty listing succeeds")
            .expect("built-in listing is supported");
        assert!(models.is_empty());
        assert!(provider
            .list_models(&scope)
            .await
            .is_err());

        let requests = server.await.expect("join local model server");
        assert_eq!(requests.len(), 2);
    }
}

#[cfg(test)]
mod native_append_guard_tests {
    use super::*;
    use rcode_protocol::NativeToolAppend;

    // Spec: LLM-ACC-19(e): openai_compat rejects nonempty ledgers locally in its real builder
    // (shared by complete/stream) while keeping default trait capability/preflight opted out.
    #[test]
    fn chat_completions_builder_rejects_native_tool_appends() {
        let req = LlmRequest {
            provider: "compat".to_string(),
            model: "m".to_string(),
            system_prompt: None,
            messages: vec![DialogMessage::user("hi", 1)],
            tools: Vec::new(),
            native_tool_appends: vec![NativeToolAppend {
                before_message: 1,
                add: Vec::new(),
                remove: Vec::new(),
            }],
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: None,
            extra: Map::new(),
        };
        assert!(prepare_request_body(&req, false, "compat", ChatProtocol::Generic, None).is_err());
        assert!(prepare_request_body(&req, true, "compat", ChatProtocol::Generic, None).is_err());
    }
}
