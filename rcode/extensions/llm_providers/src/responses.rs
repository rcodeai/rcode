//! OpenAI and DeepSeek Responses API adapters.
//!
//! Native response output is retained as an opaque, ordered continuation payload. The two
//! dialects share the Responses envelope shape but keep their request fields and SSE events
//! explicitly separated.
//!
//! Spec: LLM-API-03, LLM-ACC-02

use crate::config::{EnvSource, PromptCacheConfig, ProviderSettings};
use crate::native_scope::{NativeBinding, NativeKey};
use crate::schema::{
    arguments_from_value, parse_arguments_json, tool_json_schema, validate_tool_call_ids,
};
use crate::sse::{stream_response, Assembled, AssembledDelta, SseAssembler, SseEvent};
use crate::transport::{
    AuthStyle, BuiltinModelDiscovery, DispatchCredential, DiscoveryCredential,
    ObservedHttpClient, RedirectMode, WireClient, parse_openai_model_list,
};
use crate::{external, now_ms, ThinkingSource};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    native_continuation_prefix_bytes, DialogMessage, LlmEventStream, LlmPromptCacheResponse,
    LlmPromptCacheStream, LlmProvider, LlmRequest, LlmResponse, NativeContinuationCapability,
    NativeContinuationDialect, PromptCacheBinding, PromptCacheCandidate, PromptCacheContext,
    PromptCacheStrategy, PromptCacheStreamApproval, PromptCacheStreamCandidate,
    ProviderContinuation, Role, ThinkingLevel, TokenMeasurements, TokenUsage, ToolCallRequest,
    NativeCompaction, PROVIDER_CONTINUATION_KEY, TOOL_RESULT_IS_ERROR_KEY,
    ProviderModelInfo, NATIVE_COMPACTION_KEY,
};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

const PROMPT_CACHE_VERSION: u32 = 1;
const PROMPT_CACHE_AFFINITY_DOMAIN: &[u8] = b"rcode.openai-responses.affinity.v1\0";

/// Responses API dialect selected by the provider kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponsesDialect {
    /// OpenAI's Responses API, including encrypted reasoning continuation.
    Openai,
    /// DeepSeek's stateless Responses API with plaintext continuation items.
    Deepseek,
}

impl ResponsesDialect {
    fn native_continuation_dialect(self) -> NativeContinuationDialect {
        match self {
            Self::Openai => NativeContinuationDialect::OpenaiResponses,
            Self::Deepseek => NativeContinuationDialect::DeepseekResponses,
        }
    }

    fn is_openai(self) -> bool {
        matches!(self, Self::Openai)
    }
}

/// Provider implementation for OpenAI Responses and DeepSeek Responses.
pub struct ResponsesProvider {
    wire: WireClient,
    dialect: ResponsesDialect,
    binding: NativeBinding,
    thinking_source: ThinkingSource,
    native_tool_append: bool,
}

impl ResponsesProvider {
    /// Builds a provider with its own HTTP client and an injectable environment source.
    pub fn new(
        provider_id: impl Into<String>,
        settings: ProviderSettings,
        dialect: ResponsesDialect,
        env: Arc<dyn EnvSource>,
    ) -> CoreResult<Self> {
        let client = ObservedHttpClient::build(crate::USER_AGENT).map_err(|error| {
            external(format!(
                "failed to build HTTP client: {}",
                error.without_url()
            ))
        })?;
        Self::with_client(client, provider_id, settings, dialect, env, None, None)
    }

    /// Builds a provider over the extension's shared HTTP client.
    pub(crate) fn with_client(
        client: ObservedHttpClient,
        provider_id: impl Into<String>,
        settings: ProviderSettings,
        dialect: ResponsesDialect,
        env: Arc<dyn EnvSource>,
        prompt_cache: Option<PromptCacheConfig>,
        native_key: Option<Arc<NativeKey>>,
    ) -> CoreResult<Self> {
        let provider_id = provider_id.into();
        let thinking_source = settings.thinking_source;
        let native_tool_append = settings.native_tool_append;
        let binding = NativeBinding::new(
            dialect.native_continuation_dialect(),
            settings.native_context_scope.clone(),
            native_key,
        )?;
        let wire = WireClient::new(
            client,
            provider_id,
            settings,
            &["responses"],
            &[],
            AuthStyle::Bearer,
            env,
        )?;
        let control_endpoint = match dialect {
            ResponsesDialect::Openai => Some(("api.openai.com", "/v1/responses")),
            ResponsesDialect::Deepseek => None,
        };
        let wire = wire.with_prompt_cache(prompt_cache, control_endpoint)?;
        Ok(Self {
            wire,
            dialect,
            binding,
            thinking_source,
            native_tool_append,
        })
    }

    fn prepare_request(
        &self,
        req: &LlmRequest,
        stream: bool,
        cache: Option<&PromptCacheContext>,
        capability: &NativeContinuationCapability,
    ) -> CoreResult<PreparedResponsesRequest> {
        let append_capability = self.native_tool_append_capability(&req.model);
        let (mut body, continuation) = request_body(
            self.wire.provider_id(),
            self.dialect,
            req,
            stream,
            Some(capability),
            append_capability.as_ref(),
            self.wire.endpoint_str(),
        )?;
        let (candidate, cache_controlled) = cache.map_or((None, false), |cache| {
            apply_prompt_cache(&self.wire, self.dialect, &req.model, &mut body, cache)
        });
        Ok(PreparedResponsesRequest {
            body,
            continuation,
            candidate,
            redirect_mode: if cache_controlled || !req.native_tool_appends.is_empty() {
                RedirectMode::Disabled
            } else {
                RedirectMode::Normal
            },
        })
    }

    async fn complete_request(
        &self,
        scope: &Scope,
        req: &LlmRequest,
        cache: Option<&PromptCacheContext>,
    ) -> CoreResult<(LlmResponse, Option<PromptCacheCandidate>)> {
        crate::images::validate_vision(scope, req, self.wire.provider_id())?;
        let credential = self.wire.resolve_dispatch()?;
        let capability = self.binding.capability(&self.wire, &credential);
        let PreparedResponsesRequest {
            mut body,
            continuation,
            candidate,
            redirect_mode,
        } = self.prepare_request(req, false, cache, &capability)?;
        apply_native_compaction(scope, self.wire.provider_id(), self.dialect, req, &capability, &credential, &mut body)?;
        let provider_id = self.wire.provider_id();
        let dialect = self.dialect;
        let native_secrets = crate::transport::native_diagnostic_secrets(req);
        let (response, cache_response_matches) = self
            .wire
            .send_json_with_redirect_mode(
                &credential,
                self.binding.automatic(),
                scope,
                req,
                &body,
                "Responses",
                redirect_mode,
                |bytes| {
                    let response: Value = serde_json::from_slice(bytes).map_err(|_| {
                        external(format!("{provider_id} returned invalid Responses JSON"))
                    })?;
                    parse_terminal_response(
                        provider_id,
                        dialect,
                        &credential,
                        native_secrets.as_deref(),
                        continuation.as_ref(),
                        response,
                        None,
                        None,
                    )
                    .map(|parsed| parsed.response)
                },
            )
            .await?;
        let candidate = if cache_response_matches
            && response.finish_reason != rcode_protocol::FinishReason::MaxTokens
        {
            candidate
        } else {
            None
        };
        Ok((response, candidate))
    }

    async fn stream_request(
        &self,
        scope: &Scope,
        req: &LlmRequest,
        cache: Option<&PromptCacheContext>,
    ) -> CoreResult<(LlmEventStream, Option<PromptCacheStreamCandidate>)> {
        crate::images::validate_vision(scope, req, self.wire.provider_id())?;
        let credential = self.wire.resolve_dispatch()?;
        let capability = self.binding.capability(&self.wire, &credential);
        let PreparedResponsesRequest {
            mut body,
            continuation,
            candidate,
            redirect_mode,
        } = self.prepare_request(req, true, cache, &capability)?;
        apply_native_compaction(scope, self.wire.provider_id(), self.dialect, req, &capability, &credential, &mut body)?;
        let idle_timeout_ms = self.wire.effective_streaming_timeout_ms(req);
        let (response, dispatched_at, request_deadline) = self
            .wire
            .send_stream_with_redirect_mode(
                &credential,
                self.binding.automatic(),
                scope,
                req,
                &body,
                "Responses",
                redirect_mode,
            )
            .await?;
        let candidate = candidate.filter(|_| self.wire.cache_response_matches(&response));
        let (candidate, approval) = match candidate {
            Some(candidate) => {
                let (candidate, approval) = PromptCacheStreamCandidate::deferred(candidate);
                (Some(candidate), Some(approval))
            }
            None => (None, None),
        };
        let stream = stream_response(
            scope.clone(),
            self.wire.provider_id().to_string(),
            response,
            request_deadline,
            idle_timeout_ms,
            {
                let mut assembler = ResponsesAssembler::new(
                    self.wire.provider_id().to_string(), self.dialect, self.thinking_source,
                    credential.clone(), continuation, approval,
                );
                assembler.native_secrets = crate::transport::native_diagnostic_secrets(req)
                    .map(|values| values.into_iter().map(str::to_owned).collect());
                assembler
            },
            dispatched_at,
        );
        Ok((stream, candidate))
    }
}

struct PreparedResponsesRequest {
    body: Value,
    continuation: Option<ContinuationContext>,
    candidate: Option<PromptCacheCandidate>,
    redirect_mode: RedirectMode,
}

impl fmt::Debug for ResponsesProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // `WireClient` redacts credentials, configured header values, and URL query data.
        f.debug_struct("ResponsesProvider")
            .field("wire", &self.wire)
            .field("dialect", &self.dialect)
            .finish()
    }
}

#[async_trait::async_trait]
impl LlmProvider for ResponsesProvider {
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
        self.binding.current(&self.wire)
    }

    // Spec: PROTO-API-05, LLM-API-03: additive-only OpenAI Responses opt-in mechanism.
    fn native_tool_append_capability(
        &self,
        _model: &str,
    ) -> Option<rcode_protocol::NativeToolAppendCapability> {
        if !self.native_tool_append || self.dialect != ResponsesDialect::Openai {
            return None;
        }
        Some(rcode_protocol::NativeToolAppendCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            endpoint: self.wire.endpoint_str().to_string(),
            supports_replace: false,
            supports_remove: false,
        })
    }

    fn preflight_native_tool_appends(&self, request: &LlmRequest) -> bool {
        (|| -> CoreResult<()> {
            let credential = self.wire.resolve_dispatch()?;
            let capability = self.binding.capability(&self.wire, &credential);
            self.prepare_request(request, false, None, &capability)?;
            Ok(())
        })()
        .is_ok()
    }

    // Spec: PROTO-API-05, LLM-API-03: Responses preserves injected system messages in place
    // rather than hoisting them into instructions.
    fn positional_system_injection(&self) -> bool {
        true
    }

    // Spec: PROTO-API-05, PROTO-API-14, LLM-API-03.
    async fn compact_native(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<Option<NativeCompaction>> {
        if self.dialect != ResponsesDialect::Openai {
            return Ok(None);
        }
        crate::images::validate_vision(scope, req, self.wire.provider_id())?;
        let credential = self.wire.resolve_dispatch()?;
        let capability = self.binding.capability(&self.wire, &credential);
        if req.provider != self.wire.provider_id() || capability.dialect != NativeContinuationDialect::OpenaiResponses {
            return Err(external("native compaction does not match the physical provider"));
        }
        let append_capability = self.native_tool_append_capability(&req.model);
        let (mut effective, _) = request_body(
            self.wire.provider_id(), self.dialect, req, false, Some(&capability),
            append_capability.as_ref(), self.wire.endpoint_str(),
        )?;
        apply_native_compaction(scope, self.wire.provider_id(), self.dialect, req, &capability, &credential, &mut effective)?;
        let input = effective.as_object_mut().and_then(|body| body.remove("input"))
            .ok_or_else(|| external("Responses compact input is malformed"))?;
        let mut body = Map::new();
        body.insert("model".into(), Value::String(req.model.clone()));
        body.insert("input".into(), input);
        if let Some(instructions) = &req.system_prompt {
            body.insert("instructions".into(), Value::String(instructions.clone()));
        }
        let canonical_prefix_len =
            crate::volatile_tail::canonical_prefix_len(self.wire.provider_id(), &req.messages)?;
        let prefix = native_prefix_hash(self.wire.provider_id(), req, canonical_prefix_len)?;
        let (payload, _) = self.wire.send_json_with_redirect_mode(
            &credential, true, scope, req, &Value::Object(body),
            "Responses compact", RedirectMode::Disabled,
            |bytes| {
                let value: Value = serde_json::from_slice(bytes)
                    .map_err(|_| external("Responses compact returned invalid JSON"))?;
                if value.get("object").and_then(Value::as_str) != Some("response.compaction")
                    || value.get("id").and_then(Value::as_str).is_none_or(str::is_empty)
                    || value.get("created_at").and_then(Value::as_u64).is_none()
                {
                    return Err(external("Responses compact returned an incomplete response"));
                }
                let output = value.get("output").and_then(Value::as_array)
                    .filter(|items| !items.is_empty())
                    .ok_or_else(|| external("Responses compact returned an incomplete output"))?;
                if !output.iter().all(|item| item.get("type").and_then(Value::as_str).is_some_and(|kind| !kind.is_empty()))
                    || !output.iter().any(|item| item.get("type").and_then(Value::as_str) == Some("compaction")
                        && item.get("encrypted_content").and_then(Value::as_str).is_some_and(|content| !content.is_empty()))
                {
                    return Err(external("Responses compact returned malformed output"));
                }
                let payload = Value::Array(output.clone());
                credential.validate_native_payload(&payload)?;
                Ok(payload)
            },
        ).await?;
        Ok(Some(NativeCompaction {
            version: 1, provider: self.wire.provider_id().to_string(), model: req.model.clone(),
            dialect: capability.dialect, scope: capability.scope, source_prefix: prefix, payload,
        }))
    }

    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse> {
        self.complete_request(scope, req, None)
            .await
            .map(|(response, _)| response)
    }

    async fn stream(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream> {
        self.stream_request(scope, req, None)
            .await
            .map(|(stream, _)| stream)
    }

    async fn complete_with_cache(
        &self,
        scope: &Scope,
        req: &LlmRequest,
        cache: &PromptCacheContext,
    ) -> CoreResult<LlmPromptCacheResponse> {
        let (response, candidate) = self.complete_request(scope, req, Some(cache)).await?;
        Ok(LlmPromptCacheResponse {
            response,
            candidate,
        })
    }

    async fn stream_with_cache(
        &self,
        scope: &Scope,
        req: &LlmRequest,
        cache: &PromptCacheContext,
    ) -> CoreResult<LlmPromptCacheStream> {
        let (stream, candidate) = self.stream_request(scope, req, Some(cache)).await?;
        Ok(LlmPromptCacheStream { stream, candidate })
    }
}
#[async_trait::async_trait]
impl BuiltinModelDiscovery for ResponsesProvider {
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


#[derive(Clone)]
struct ContinuationContext {
    provider: String,
    model: String,
    dialect: NativeContinuationDialect,
    scope: String,
    prefix: String,
}


fn apply_prompt_cache(
    wire: &WireClient,
    dialect: ResponsesDialect,
    model: &str,
    body: &mut Value,
    cache: &PromptCacheContext,
) -> (Option<PromptCacheCandidate>, bool) {
    if dialect == ResponsesDialect::Openai && !wire.cache_control_enabled() {
        return (None, false);
    }
    let binding_dialect = match dialect {
        ResponsesDialect::Openai => "openai_responses",
        ResponsesDialect::Deepseek => "deepseek_responses",
    };
    let Some(binding) = wire.prompt_cache_binding(model, binding_dialect) else {
        return (None, false);
    };

    if dialect == ResponsesDialect::Deepseek {
        return (
            Some(PromptCacheCandidate {
                version: PROMPT_CACHE_VERSION,
                binding,
                strategy: PromptCacheStrategy::Implicit,
            }),
            false,
        );
    }

    let Some(affinity_binding) = wire.prompt_cache_affinity_binding(binding_dialect) else {
        return (None, false);
    };
    let previous_affinity = cache.records().iter().find_map(|record| {
        (record.version == PROMPT_CACHE_VERSION
            && same_prompt_cache_binding(&record.binding, &binding))
        .then_some(&record.strategy)
        .and_then(|strategy| match strategy {
            PromptCacheStrategy::OpenaiResponses { affinity }
                if is_lowercase_sha256(affinity) =>
            {
                Some(affinity.as_str())
            }
            _ => None,
        })
    });
    let affinity = previous_affinity
        .map(str::to_owned)
        .unwrap_or_else(|| derive_prompt_cache_affinity(cache, &affinity_binding));
    let Some(body) = body.as_object_mut() else {
        return (None, false);
    };
    body.insert(
        "prompt_cache_key".to_string(),
        Value::String(affinity.clone()),
    );

    (
        Some(PromptCacheCandidate {
            version: PROMPT_CACHE_VERSION,
            binding,
            strategy: PromptCacheStrategy::OpenaiResponses { affinity },
        }),
        true,
    )
}

fn same_prompt_cache_binding(left: &PromptCacheBinding, right: &PromptCacheBinding) -> bool {
    left.version == right.version && left.digest == right.digest
}

fn derive_prompt_cache_affinity(
    cache: &PromptCacheContext,
    binding: &PromptCacheBinding,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(PROMPT_CACHE_AFFINITY_DOMAIN);
    hasher.update(cache.opaque_seed());
    hasher.update(binding.version.to_be_bytes());
    hasher.update(binding.digest.as_bytes());
    sha256_digest_hex(hasher.finalize())
}

fn request_body(
    provider_id: &str,
    dialect: ResponsesDialect,
    req: &LlmRequest,
    stream: bool,
    capability: Option<&NativeContinuationCapability>,
    append_capability: Option<&rcode_protocol::NativeToolAppendCapability>,
    resolved_endpoint: &str,
) -> CoreResult<(Value, Option<ContinuationContext>)> {
    crate::native_append::validate_ledger(
        provider_id,
        req,
        append_capability,
        dialect.native_continuation_dialect(),
        resolved_endpoint,
    )?;
    let input = build_input(provider_id, dialect, req, capability)?;
    let canonical_prefix_len =
        crate::volatile_tail::canonical_prefix_len(provider_id, &req.messages)?;
    let mut body = Map::new();
    body.insert("model".to_string(), Value::String(req.model.clone()));
    body.insert("input".to_string(), Value::Array(input));
    body.insert("stream".to_string(), Value::Bool(stream));
    if let Some(instructions) = &req.system_prompt {
        body.insert("instructions".to_string(), Value::String(instructions.clone()));
    }
    if let Some(temperature) = req.temperature {
        body.insert("temperature".to_string(), json!(temperature));
    }
    if let Some(max_tokens) = req.max_tokens {
        body.insert("max_output_tokens".to_string(), json!(max_tokens));
    }
    if let Some(level) = req.thinking_level.as_ref() {
        let reasoning = match dialect {
            // LLM-API-03: enable a readable summary for explicitly enabled OpenAI thinking
            // levels; `ThinkingLevel::None` sends effort only.
            ResponsesDialect::Openai if !matches!(level, ThinkingLevel::None) => {
                json!({"effort": level.as_str(), "summary": "auto"})
            }
            ResponsesDialect::Openai => json!({"effort": level.as_str()}),
            ResponsesDialect::Deepseek => {
                let effort = match level {
                    ThinkingLevel::Custom(value) => value.as_str(),
                    ThinkingLevel::None => "none",
                    ThinkingLevel::Minimal | ThinkingLevel::Low => "low",
                    ThinkingLevel::Medium | ThinkingLevel::High => "high",
                    ThinkingLevel::Xhigh | ThinkingLevel::Max => "max",
                };
                json!({"effort": effort})
            }
        };
        body.insert("reasoning".to_string(), reasoning);
    }
    if !req.tools.is_empty() {
        let mut tools = Vec::with_capacity(req.tools.len());
        for tool in &req.tools {
            tools.push(json!({
                "type": "function",
                "name": tool.name,
                "description": tool.description,
                "parameters": tool_json_schema(tool),
                "strict": false,
            }));
        }
        body.insert("tools".to_string(), Value::Array(tools));
    }
    match dialect {
        ResponsesDialect::Openai => {
            body.insert("store".to_string(), Value::Bool(false));
            body.insert(
                "include".to_string(),
                json!(["reasoning.encrypted_content"]),
            );
        }
        ResponsesDialect::Deepseek => {}
    }

    let continuation = match capability {
        Some(capability) => {
            if capability.dialect != dialect.native_continuation_dialect() {
                return Err(external(format!(
                    "{provider_id} has a native continuation capability for the wrong Responses dialect"
                )));
            }
            if req.provider != provider_id {
                return Err(external(format!(
                    "{provider_id} cannot create native continuation for request provider '{}'",
                    req.provider
                )));
            }
            Some(ContinuationContext {
                provider: provider_id.to_string(),
                model: req.model.clone(),
                dialect: capability.dialect,
                scope: capability.scope.clone(),
                prefix: native_replay_prefix_hash(provider_id, req, canonical_prefix_len)?,
            })
        }
        None => None,
    };
    Ok((Value::Object(body), continuation))
}

// Spec: PROTO-API-14, LLM-API-03. Only an invocation-scoped runtime binding authorizes replay.
fn apply_native_compaction(
    scope: &Scope,
    provider_id: &str,
    dialect: ResponsesDialect,
    req: &LlmRequest,
    capability: &NativeContinuationCapability,
    credential: &DispatchCredential,
    body: &mut Value,
) -> CoreResult<()> {
    let Some(raw) = req.extra.get(NATIVE_COMPACTION_KEY) else { return Ok(()); };
    let native: NativeCompaction = serde_json::from_value(raw.clone())
        .map_err(|_| external("malformed native compaction"))?;
    let binding = scope.service::<rcode_protocol::NativeCompactionBinding>()
        .ok_or_else(|| external("native compaction lacks a trusted invocation binding"))?;
    if binding.0 != native || dialect != ResponsesDialect::Openai
        || native.version != 1 || native.provider != provider_id || req.provider != provider_id
        || native.model != req.model || native.dialect != capability.dialect
        || native.scope != capability.scope || !is_lowercase_sha256(&native.source_prefix)
    {
        return Err(external("native compaction does not match the physical invocation"));
    }
    let items = native.payload.as_array().filter(|items| !items.is_empty())
        .ok_or_else(|| external("native compaction contains malformed output"))?;
    if !items.iter().all(|item| item.get("type").and_then(Value::as_str).is_some_and(|kind| !kind.is_empty()))
        || !items.iter().any(|item| item.get("type").and_then(Value::as_str) == Some("compaction")
            && item.get("encrypted_content").and_then(Value::as_str).is_some_and(|content| !content.is_empty()))
    {
        return Err(external("native compaction contains malformed output"));
    }
    credential.validate_native_payload(&native.payload)?;
    let boundary = compaction_boundary(provider_id, req, &native)?;
    let mut prefix = req.clone();
    prefix.messages.truncate(boundary);
    // Entries strictly before the compaction boundary belong to the compacted prefix;
    // entries at or after `boundary` remain intact after the compaction output items.
    prefix
        .native_tool_appends
        .retain(|entry| entry.before_message < boundary);
    // Retain the layer while constructing the prefix so covered native entries are skipped.
    let prefix_input = build_input(provider_id, dialect, &prefix, Some(capability))?;
    let input = body.get_mut("input").and_then(Value::as_array_mut)
        .ok_or_else(|| external("Responses input is malformed"))?;
    if !input.starts_with(&prefix_input) {
        return Err(external("native compaction splits an input boundary"));
    }
    input.splice(..prefix_input.len(), items.iter().cloned());
    Ok(())
}

fn compaction_boundary(provider_id: &str, req: &LlmRequest, native: &NativeCompaction) -> CoreResult<usize> {
    let canonical_prefix_len =
        crate::volatile_tail::canonical_prefix_len(provider_id, &req.messages)?;
    let mut boundary = None;
    for index in 1..=canonical_prefix_len {
        if native_prefix_hash(provider_id, req, index)? == native.source_prefix {
            if boundary.replace(index).is_some() {
                return Err(external("native compaction has an ambiguous source boundary"));
            }
        }
    }
    boundary.ok_or_else(|| external("native compaction source prefix does not match"))
}

fn build_input(
    provider_id: &str,
    dialect: ResponsesDialect,
    req: &LlmRequest,
    capability: Option<&NativeContinuationCapability>,
) -> CoreResult<Vec<Value>> {
    let canonical_prefix_len =
        crate::volatile_tail::canonical_prefix_len(provider_id, &req.messages)?;
    let covered = req.extra.get(NATIVE_COMPACTION_KEY).map(|raw| {
        let native: NativeCompaction = serde_json::from_value(raw.clone())
            .map_err(|_| external("malformed native compaction"))?;
        compaction_boundary(provider_id, req, &native)
    }).transpose()?.unwrap_or(0);
    let mut input = Vec::with_capacity(req.messages.len());
    let mut pending_calls: HashMap<String, ()> = HashMap::new();
    let mut seen_call_ids = HashSet::new();
    let mut tool_images = Vec::new();
    let appends = &req.native_tool_appends;
    let mut append_cursor = 0usize;

    for (message_index, message) in req.messages.iter().enumerate() {
        while append_cursor < appends.len() && appends[append_cursor].before_message == message_index {
            if !tool_images.is_empty() {
                input.push(json!({"role": "user", "content": std::mem::take(&mut tool_images)}));
            }
            if !pending_calls.is_empty() {
                return Err(external(format!(
                    "{provider_id} native tool append boundary splits a tool-call/output pair"
                )));
            }
            input.push(crate::native_append::openai_additional_tools_item(
                &appends[append_cursor],
            ));
            append_cursor += 1;
        }
        if message.role != Role::Tool && !tool_images.is_empty() {
            input.push(json!({"role": "user", "content": std::mem::take(&mut tool_images)}));
        }
        let images = crate::images::attachments(message)?;
        if !pending_calls.is_empty() && message.role != Role::Tool {
            return Err(external(format!(
                "{provider_id} received a new conversation message before all assistant tool calls had results"
            )));
        }
        if message.role != Role::Tool && message.extra.contains_key(TOOL_RESULT_IS_ERROR_KEY) {
            return Err(external(format!(
                "{provider_id} received {TOOL_RESULT_IS_ERROR_KEY} on a non-tool message"
            )));
        }
        if message.role != Role::Assistant
            && message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
        {
            return Err(external(format!(
                "{provider_id} received native continuation on a non-assistant message"
            )));
        }

        match message.role {
            Role::System | Role::User => {
                if !message.tool_calls.is_empty() || message.tool_call_id.is_some() {
                    return Err(external(format!(
                        "{provider_id} received tool-call fields on a {} message",
                        role_name(message.role)
                    )));
                }
                let content = if images.is_empty() {
                    Value::String(message.content.clone())
                } else {
                    let mut blocks = vec![json!({"type": "input_text", "text": message.content})];
                    blocks.extend(images.iter().map(|image| json!({"type": "input_image", "image_url": crate::images::data_url(image)})));
                    Value::Array(blocks)
                };
                input.push(json!({"role": role_name(message.role), "content": content}));
            }
            Role::Assistant => {
                if message.tool_call_id.is_some() {
                    return Err(external(format!(
                        "{provider_id} received tool_call_id on an assistant message"
                    )));
                }
                let native_items = if message_index >= covered
                    && message_index < canonical_prefix_len
                    && message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
                {
                    Some(validate_continuation(
                        provider_id,
                        dialect,
                        capability,
                        req,
                        message_index,
                        message,
                    )?)
                } else {
                    None
                };
                register_tool_calls(
                    provider_id,
                    &message.tool_calls,
                    &mut pending_calls,
                    &mut seen_call_ids,
                )?;
                if let Some(items) = native_items {
                    input.extend(items);
                } else {
                    if !message.content.is_empty() || message.tool_calls.is_empty() {
                        input.push(json!({
                            "role": "assistant",
                            "content": message.content,
                        }));
                    }
                    for call in &message.tool_calls {
                        let arguments = serde_json::to_string(&call.arguments).map_err(|error| {
                            external(format!(
                                "{provider_id} failed to serialize tool call '{}' arguments: {error}",
                                call.name
                            ))
                        })?;
                        input.push(json!({
                            "type": "function_call",
                            "call_id": call.id,
                            "name": call.name,
                            "arguments": arguments,
                        }));
                    }
                }
            }
            Role::Tool => {
                if !message.tool_calls.is_empty() {
                    return Err(external(format!(
                        "{provider_id} received tool_calls on a tool-result message"
                    )));
                }
                let call_id = message.tool_call_id.as_deref().filter(|id| !id.is_empty())
                    .ok_or_else(|| external(format!(
                        "{provider_id} received a tool-result message without a non-empty tool_call_id"
                    )))?;
                validate_tool_result_error_flag(provider_id, message)?;
                if pending_calls.remove(call_id).is_none() {
                    return Err(external(format!(
                        "{provider_id} received tool result for unmatched call_id '{call_id}'"
                    )));
                }
                input.push(json!({
                    "type": "function_call_output",
                    "call_id": call_id,
                    "output": message.content,
                }));
                if !images.is_empty() {
                    tool_images.push(json!({"type": "input_text", "text": format!("Images from tool call {call_id}")}));
                    tool_images.extend(images.iter().map(|image| json!({"type": "input_image", "image_url": crate::images::data_url(image)})));
                }
            }
        }
    }
    if !tool_images.is_empty() {
        input.push(json!({"role": "user", "content": tool_images}));
    }
    if !pending_calls.is_empty() {
        return Err(external(format!(
            "{provider_id} received assistant tool calls without matching tool results"
        )));
    }
    while append_cursor < appends.len() {
        input.push(crate::native_append::openai_additional_tools_item(
            &appends[append_cursor],
        ));
        append_cursor += 1;
    }
    Ok(input)
}

fn validate_tool_result_error_flag(provider_id: &str, message: &DialogMessage) -> CoreResult<bool> {
    match message.extra.get(TOOL_RESULT_IS_ERROR_KEY) {
        None => Ok(false),
        Some(Value::Bool(is_error)) => Ok(*is_error),
        Some(_) => Err(external(format!(
            "{provider_id} received a non-boolean {TOOL_RESULT_IS_ERROR_KEY} value"
        ))),
    }
}

fn register_tool_calls(
    provider_id: &str,
    calls: &[ToolCallRequest],
    pending_calls: &mut HashMap<String, ()>,
    seen_call_ids: &mut HashSet<String>,
) -> CoreResult<()> {
    for (index, call) in calls.iter().enumerate() {
        if call.id.is_empty() {
            return Err(external(format!(
                "{provider_id} received assistant tool call #{index} without a non-empty id"
            )));
        }
        if call.name.is_empty() {
            return Err(external(format!(
                "{provider_id} received assistant tool call #{index} without a function name"
            )));
        }
        if !seen_call_ids.insert(call.id.clone()) {
            return Err(external(format!(
                "{provider_id} received duplicate assistant tool call id '{}' in history",
                call.id
            )));
        }
        pending_calls.insert(call.id.clone(), ());
    }
    Ok(())
}

fn validate_continuation(
    provider_id: &str,
    dialect: ResponsesDialect,
    capability: Option<&NativeContinuationCapability>,
    req: &LlmRequest,
    message_index: usize,
    message: &DialogMessage,
) -> CoreResult<Vec<Value>> {
    let capability = capability.ok_or_else(|| {
        external(format!(
            "{provider_id} cannot replay native continuation without an active native continuation capability"
        ))
    })?;
    if req.provider != provider_id {
        return Err(external(format!(
            "{provider_id} cannot replay native continuation for request provider '{}'",
            req.provider
        )));
    }
    if capability.dialect != dialect.native_continuation_dialect() {
        return Err(external(format!(
            "{provider_id} has a native continuation capability for the wrong Responses dialect"
        )));
    }
    let encoded = message
        .extra
        .get(PROVIDER_CONTINUATION_KEY)
        .cloned()
        .ok_or_else(|| external(format!("{provider_id} continuation value is missing")))?;
    let continuation: ProviderContinuation = serde_json::from_value(encoded).map_err(|error| {
        external(format!("{provider_id} received malformed native continuation: {error}"))
    })?;
    if continuation.version != 1 {
        return Err(external(format!(
            "{provider_id} cannot replay native continuation version {}",
            continuation.version
        )));
    }
    if continuation.provider != provider_id {
        return Err(external(format!(
            "{provider_id} received native continuation from provider '{}'",
            continuation.provider
        )));
    }
    if continuation.model != req.model {
        return Err(external(format!(
            "{provider_id} received native continuation for a different model"
        )));
    }
    if continuation.dialect != dialect.native_continuation_dialect() {
        return Err(external(format!(
            "{provider_id} received native continuation for a different Responses dialect"
        )));
    }
    if continuation.scope != capability.scope {
        return Err(external(format!(
            "{provider_id} received native continuation for a different native_context_scope"
        )));
    }
    if !is_lowercase_sha256(&continuation.prefix) {
        return Err(external(format!(
            "{provider_id} received native continuation with an invalid prefix fingerprint"
        )));
    }
    let expected_prefix = native_replay_prefix_hash(provider_id, req, message_index)?;
    if continuation.prefix != expected_prefix {
        return Err(external(format!(
            "{provider_id} received native continuation with a stale request-prefix fingerprint"
        )));
    }
    let items = continuation.payload.as_array().ok_or_else(|| {
        external(format!(
            "{provider_id} received native continuation payload that is not an output-item array"
        ))
    })?;
    let projection = project_output(provider_id, dialect, items, true, true, None)?;
    if projection.text != message.content || projection.tool_calls != message.tool_calls {
        return Err(external(format!(
            "{provider_id} native continuation does not match the assistant content and tool calls"
        )));
    }
    Ok(items.clone())
}

fn native_prefix_hash(provider_id: &str, req: &LlmRequest, prefix_len: usize) -> CoreResult<String> {
    let bytes = native_continuation_prefix_bytes(req, prefix_len).map_err(|error| {
        external(format!(
            "{provider_id} could not fingerprint native continuation request prefix: {error:?}"
        ))
    })?;
    Ok(sha256_hex(&bytes))
}

fn native_replay_prefix_hash(provider_id: &str, req: &LlmRequest, prefix_len: usize) -> CoreResult<String> {
    let bytes = rcode_protocol::native_continuation_replay_prefix_bytes(req, prefix_len).map_err(|error| {
        external(format!("{provider_id} could not fingerprint native replay prefix: {error:?}"))
    })?;
    Ok(sha256_hex(&bytes))
}

fn sha256_hex(bytes: &[u8]) -> String {
    sha256_digest_hex(Sha256::digest(bytes))
}

fn sha256_digest_hex(digest: impl AsRef<[u8]>) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(64);
    for &byte in digest.as_ref() {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn is_lowercase_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .as_bytes()
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
}

fn role_name(role: Role) -> &'static str {
    match role {
        Role::System => "system",
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::Tool => "tool",
    }
}

#[derive(Default)]
struct OutputProjection {
    text: String,
    thinking: String,
    tool_calls: Vec<ToolCallRequest>,
    items: Vec<OutputItemProjection>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReasoningSource {
    Summary,
    ReasoningText,
}

#[derive(Default)]
struct OutputItemProjection {
    id: Option<String>,
    kind: String,
    call_id: Option<String>,
    name: Option<String>,
    text: String,
    thinking: String,
    summary: String,
    summary_parts: Vec<Range<usize>>,
    reasoning_text: String,
    reasoning_text_parts: Vec<Range<usize>>,
    text_parts: Vec<Range<usize>>,
    thinking_parts: Vec<Range<usize>>,
    reasoning_source: Option<ReasoningSource>,
    arguments: Option<String>,
}

fn project_output(
    provider_id: &str,
    dialect: ResponsesDialect,
    items: &[Value],
    parse_calls: bool,
    completed: bool,
    selected_sources: Option<&BTreeMap<u64, StreamItem>>,
) -> CoreResult<OutputProjection> {
    let mut output = OutputProjection {
        text: String::new(),
        thinking: String::new(),
        tool_calls: Vec::new(),
        items: Vec::with_capacity(items.len()),
    };
    let mut item_ids = HashSet::new();
    let mut call_ids = HashSet::new();

    for (index, item) in items.iter().enumerate() {
        if !item.is_object() {
            return Err(external(format!(
                "{provider_id} returned non-object Responses output item #{index}"
            )));
        }
        if matches!(dialect, ResponsesDialect::Deepseek) && contains_encrypted_content(item) {
            return Err(external(format!(
                "{provider_id} DeepSeek Responses output contained OpenAI encrypted reasoning"
            )));
        }
        let kind = required_string(provider_id, item, "type", "Responses output item")?;
        let item_id = optional_string(provider_id, item, "id", "Responses output item")?;
        if dialect.is_openai() && item_id.is_none() {
            return Err(external(format!(
                "{provider_id} returned Responses output item #{index} without an item id"
            )));
        }
        if let Some(id) = item_id {
            if !item_ids.insert(id.to_string()) {
                return Err(external(format!(
                    "{provider_id} returned duplicate Responses output item id '{id}'"
                )));
            }
        }
        validate_output_item_status(provider_id, item, completed)?;

        let mut projection = OutputItemProjection {
            id: item_id.map(str::to_string),
            kind: kind.to_string(),
            ..OutputItemProjection::default()
        };
        match kind {
            "message" => project_message_item(provider_id, dialect, item, &mut projection)?,
            "reasoning" => project_reasoning_item(provider_id, dialect, item, &mut projection)?,
            "function_call" => {
                let call_id = required_nonempty_string(
                    provider_id,
                    item,
                    "call_id",
                    "Responses function_call item",
                )?;
                let name = required_nonempty_string(
                    provider_id,
                    item,
                    "name",
                    "Responses function_call item",
                )?;
                projection.call_id = Some(call_id.to_string());
                projection.name = Some(name.to_string());
                if !call_ids.insert(call_id.to_string()) {
                    return Err(external(format!(
                        "{provider_id} returned duplicate Responses function call id '{call_id}'"
                    )));
                }
                let arguments = item.get("arguments");
                if let Some(Value::String(raw)) = arguments {
                    projection.arguments = Some(raw.clone());
                } else if let Some(Value::Object(_)) = arguments {
                    projection.arguments = Some(serde_json::to_string(arguments.unwrap()).map_err(
                        |error| {
                            external(format!(
                                "{provider_id} returned unserializable function arguments: {error}"
                            ))
                        },
                    )?);
                }
                if parse_calls
                    && arguments.is_some_and(|arguments| {
                        !arguments.is_string() && !arguments.is_object()
                    })
                {
                    return Err(external(format!(
                        "{provider_id} returned function_call arguments that are not a string or object"
                    )));
                }
                if parse_calls {
                    let arguments = parse_call_arguments(provider_id, name, arguments).map_err(|_| {
                        external(format!(
                            "{provider_id} returned invalid Responses function-call arguments"
                        ))
                    })?;
                    output.tool_calls.push(ToolCallRequest {
                        id: call_id.to_string(),
                        name: name.to_string(),
                        arguments,
                    });
                }
            }
            other => {
                return Err(external(format!(
                    "{provider_id} returned unsupported Responses output item type '{other}'"
                )));
            }
        }
        if kind == "reasoning" && dialect.is_openai() {
            let index = u64::try_from(index).ok();
            projection.reasoning_source = index
                .and_then(|index| {
                    selected_sources.and_then(|sources| {
                        sources
                            .get(&index)
                            .and_then(|item| item.reasoning_source)
                    })
                })
                .or_else(|| {
                    if !projection.summary.is_empty() {
                        Some(ReasoningSource::Summary)
                    } else if !projection.reasoning_text.is_empty() {
                        Some(ReasoningSource::ReasoningText)
                    } else {
                        None
                    }
                });
            match projection.reasoning_source {
                Some(ReasoningSource::Summary) => output.thinking.push_str(&projection.summary),
                Some(ReasoningSource::ReasoningText) => {
                    output.thinking.push_str(&projection.reasoning_text)
                }
                None => {}
            }
        } else {
            output.thinking.push_str(&projection.thinking);
        }
        output.text.push_str(&projection.text);
        output.items.push(projection);
    }
    if parse_calls {
        validate_tool_call_ids(provider_id, &output.tool_calls)?;
    }
    Ok(output)
}

fn message_part_kinds(item: &Value) -> Vec<&str> {
    item.get("content")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|part| part.get("type").and_then(Value::as_str))
        .collect()
}

fn nonempty_string_field<'a>(item: &'a Value, field: &str) -> Option<&'a str> {
    item.get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
}

fn validate_output_item_status(
    provider_id: &str,
    item: &Value,
    completed: bool,
) -> CoreResult<()> {
    let Some(status) = optional_string(provider_id, item, "status", "Responses output item")? else {
        return Ok(());
    };
    match status {
        "completed" => Ok(()),
        "in_progress" | "incomplete" if !completed => Ok(()),
        _ => Err(external(format!(
            "{provider_id} returned Responses output item with invalid terminal status '{status}'"
        ))),
    }
}

fn project_message_item(
    provider_id: &str,
    dialect: ResponsesDialect,
    item: &Value,
    projection: &mut OutputItemProjection,
) -> CoreResult<()> {
    if let Some(role) = optional_string(provider_id, item, "role", "Responses message item")? {
        if role != "assistant" {
            return Err(external(format!(
                "{provider_id} returned Responses output message with unsupported role '{role}'"
            )));
        }
    } else if dialect.is_openai() {
        return Err(external(format!(
            "{provider_id} returned OpenAI Responses message without an assistant role"
        )));
    }
    let Some(content) = item.get("content") else {
        return if dialect == ResponsesDialect::Deepseek {
            Ok(())
        } else {
            Err(external(format!(
                "{provider_id} returned OpenAI Responses message without content"
            )))
        };
    };
    let content = content.as_array().ok_or_else(|| {
        external(format!(
            "{provider_id} returned Responses message content that is not an array"
        ))
    })?;
    for (part_index, part) in content.iter().enumerate() {
        if !part.is_object() {
            return Err(external(format!(
                "{provider_id} returned non-object Responses message content part #{part_index}"
            )));
        }
        let kind = required_string(provider_id, part, "type", "Responses message content part")?;
        match kind {
            "output_text" => {
                let text = optional_text(provider_id, part, "text", "output_text part")?;
                if text.is_none() && dialect.is_openai() {
                    return Err(external(format!(
                        "{provider_id} returned OpenAI output_text without text"
                    )));
                }
                let text = text.unwrap_or_default();
                let start = projection.text.len();
                projection.text.push_str(text);
                projection.text_parts.push(start..projection.text.len());
            }
            "refusal" if dialect.is_openai() => {
                let refusal = required_string(provider_id, part, "refusal", "Responses refusal part")?;
                let start = projection.text.len();
                projection.text.push_str(refusal);
                projection.text_parts.push(start..projection.text.len());
            }
            other => {
                return Err(external(format!(
                    "{provider_id} returned unsupported Responses message content type '{other}'"
                )));
            }
        }
    }
    Ok(())
}

fn project_reasoning_item(
    provider_id: &str,
    dialect: ResponsesDialect,
    item: &Value,
    projection: &mut OutputItemProjection,
) -> CoreResult<()> {
    match dialect {
        ResponsesDialect::Openai => {
            if let Some(encrypted) = item.get("encrypted_content") {
                if !encrypted.is_string() && !encrypted.is_null() {
                    return Err(external(format!(
                        "{provider_id} returned invalid encrypted reasoning content"
                    )));
                }
            }
            if let Some(summary) = item.get("summary") {
                let summary = summary.as_array().ok_or_else(|| {
                    external(format!(
                        "{provider_id} returned OpenAI reasoning summary that is not an array"
                    ))
                })?;
                for (index, part) in summary.iter().enumerate() {
                    if !part.is_object() {
                        return Err(external(format!(
                            "{provider_id} returned non-object reasoning summary part #{index}"
                        )));
                    }
                    let kind = required_string(
                        provider_id,
                        part,
                        "type",
                        "OpenAI reasoning summary part",
                    )?;
                    if kind != "summary_text" {
                        return Err(external(format!(
                            "{provider_id} returned unsupported OpenAI reasoning summary type '{kind}'"
                        )));
                    }
                    let text = required_string(
                        provider_id,
                        part,
                        "text",
                        "OpenAI reasoning summary part",
                    )?;
                    let start = projection.summary.len();
                    projection.summary.push_str(text);
                    projection.summary_parts.push(start..projection.summary.len());
                }
            }
            if let Some(content) = item.get("content").filter(|value| !value.is_null()) {
                let content = content.as_array().ok_or_else(|| {
                    external(format!(
                        "{provider_id} returned OpenAI reasoning content that is not an array"
                    ))
                })?;
                for (index, part) in content.iter().enumerate() {
                    if !part.is_object() {
                        return Err(external(format!(
                            "{provider_id} returned non-object OpenAI reasoning content part #{index}"
                        )));
                    }
                    let kind =
                        required_string(provider_id, part, "type", "OpenAI reasoning content part")?;
                    if kind != "reasoning_text" {
                        return Err(external(format!(
                            "{provider_id} returned unsupported OpenAI reasoning content type '{kind}'"
                        )));
                    }
                    let text =
                        required_string(provider_id, part, "text", "OpenAI reasoning text")?;
                    let start = projection.reasoning_text.len();
                    projection.reasoning_text.push_str(text);
                    projection
                        .reasoning_text_parts
                        .push(start..projection.reasoning_text.len());
                }
            }
        }
        ResponsesDialect::Deepseek => {
            let Some(content) = item.get("content") else {
                return Ok(());
            };
            match content {
                Value::Null => {}
                Value::String(text) => {
                    let start = projection.thinking.len();
                    projection.thinking.push_str(text);
                    projection.thinking_parts.push(start..projection.thinking.len());
                },
                Value::Array(parts) => {
                    for (index, part) in parts.iter().enumerate() {
                        if !part.is_object() {
                            return Err(external(format!(
                                "{provider_id} returned non-object DeepSeek reasoning part #{index}"
                            )));
                        }
                        let kind = required_string(
                            provider_id,
                            part,
                            "type",
                            "DeepSeek reasoning part",
                        )?;
                        if kind != "reasoning_text" {
                            return Err(external(format!(
                                "{provider_id} returned unsupported DeepSeek reasoning content type '{kind}'"
                            )));
                        }
                        let text = optional_text(
                            provider_id,
                            part,
                            "text",
                            "DeepSeek reasoning text",
                        )?
                        .unwrap_or_default();
                        let start = projection.thinking.len();
                        projection.thinking.push_str(text);
                        projection.thinking_parts.push(start..projection.thinking.len());
                    }
                }
                _ => {
                    return Err(external(format!(
                        "{provider_id} returned malformed DeepSeek reasoning content"
                    )));
                }
            }
        }
    }
    Ok(())
}

fn parse_call_arguments(
    provider_id: &str,
    name: &str,
    arguments: Option<&Value>,
) -> CoreResult<Map<String, Value>> {
    match arguments {
        None => Ok(Map::new()),
        Some(Value::String(raw)) => parse_arguments_json(provider_id, name, raw),
        Some(value) => arguments_from_value(provider_id, name, value.clone()),
    }
}

fn contains_encrypted_content(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(contains_encrypted_content),
        Value::Object(object) => object.iter().any(|(key, value)| {
            key == "encrypted_content" || contains_encrypted_content(value)
        }),
        _ => false,
    }
}

struct ParsedResponse {
    response: LlmResponse,
    output_items: Vec<OutputItemProjection>,
}

/// Reports whether a top-level Responses `reasoning.summary` bare string is one of upstream's
/// summary-mode enum spellings rather than readable summary text.
///
/// Spec: LLM-API-03, LLM-ACC-02
fn is_reasoning_summary_mode(value: &str) -> bool {
    matches!(value, "auto" | "concise" | "detailed")
}

fn collect_native_opaque_strings(value: &Value, out: &mut Vec<String>, budget: &mut usize) {
    if *budget == 0 {
        return;
    }
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                if *budget == 0 {
                    return;
                }
                if key == "encrypted_content" || key == "proof" || key.ends_with("_proof") {
                    if let Some(text) = child.as_str().filter(|text| !text.is_empty()) {
                        *budget -= 1;
                        out.push(text.to_string());
                    }
                } else {
                    collect_native_opaque_strings(child, out, budget);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                if *budget == 0 {
                    return;
                }
                collect_native_opaque_strings(item, out, budget);
            }
        }
        _ => {}
    }
}

fn failure_detail_message(
    prefix: String,
    error: &Value,
    credential: &DispatchCredential,
    outbound_secrets: Option<&[&str]>,
    native_source: &Value,
) -> String {
    let Some(outbound_secrets) = outbound_secrets else { return prefix; };
    let mut native_strings = Vec::new();
    let mut budget = 64usize;
    collect_native_opaque_strings(native_source, &mut native_strings, &mut budget);
    let mut secrets = credential.diagnostic_secrets();
    secrets.extend(native_strings.iter().map(String::as_str));
    secrets.extend_from_slice(outbound_secrets);
    crate::transport::failure_detail(&prefix, error, &secrets)
}

fn parse_terminal_response(
    provider_id: &str,
    dialect: ResponsesDialect,
    credential: &DispatchCredential,
    outbound_secrets: Option<&[&str]>,
    continuation: Option<&ContinuationContext>,
    response: Value,
    expected_status: Option<&str>,
    selected_sources: Option<&BTreeMap<u64, StreamItem>>,
) -> CoreResult<ParsedResponse> {
    if !response.is_object() {
        return Err(external(format!(
            "{provider_id} returned a non-object Responses terminal payload"
        )));
    }
    if response.get("status").and_then(Value::as_str) != Some("failed")
        && crate::transport::structured_context_overflow(&response, false)
    {
        return Err(external(format!("{provider_id} Responses response reported context overflow")));
    }
    let status = required_string(provider_id, &response, "status", "Responses terminal payload")?;
    if let Some(expected) = expected_status {
        if status != expected {
            return Err(external(format!(
                "{provider_id} returned response status '{status}' for {expected} terminal"
            )));
        }
    }
    let output_value = response
        .get("output")
        .filter(|output| output.is_array())
        .ok_or_else(|| {
            external(format!(
                "{provider_id} returned a Responses terminal payload without an output array"
            ))
        })?;
    credential.validate_native_payload(output_value)?;
    let output = output_value
        .as_array()
        .expect("validated Responses output array");
    let response_id = optional_string(provider_id, &response, "id", "Responses terminal payload")?;
    if dialect.is_openai() && response_id.is_none() {
        return Err(external(format!(
            "{provider_id} returned OpenAI Responses terminal payload without a response id"
        )));
    }
    let model = optional_string(provider_id, &response, "model", "Responses terminal payload")?;
    let usage = parse_usage(provider_id, &response, dialect)?;

    let (finish_reason, parse_calls, save_continuation) = match status {
        "completed" => (None, true, true),
        "incomplete" => {
            let reason = response
                .get("incomplete_details")
                .and_then(|details| details.get("reason"))
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    external(format!(
                        "{provider_id} returned an incomplete Responses payload without a reason"
                    ))
                })?;
            if reason != "max_output_tokens" {
                return Err(external(format!(
                    "{provider_id} returned an unsupported incomplete Responses terminal"
                )));
            }
            (Some(rcode_protocol::FinishReason::MaxTokens), false, false)
        }
        "failed" => {
            let message = failure_detail_message(
                format!("{provider_id} Responses response failed"),
                &response,
                credential,
                outbound_secrets,
                &response,
            );
            return Err(external(message));
        }
        _ => {
            return Err(external(format!(
                "{provider_id} returned an unsupported Responses terminal status"
            )));
        }
    };

    let mut projection = project_output(
        provider_id,
        dialect,
        output,
        parse_calls,
        status == "completed",
        selected_sources,
    )?;
    let finish_reason = finish_reason.unwrap_or_else(|| {
        if projection.tool_calls.is_empty() {
            rcode_protocol::FinishReason::Stop
        } else {
            rcode_protocol::FinishReason::ToolCalls
        }
    });
    let mut extra = Map::new();
    if let Some(id) = response_id {
        extra.insert("id".to_string(), Value::String(id.to_string()));
    }
    if let Some(model) = model {
        extra.insert("model".to_string(), Value::String(model.to_string()));
    }
    if !projection.thinking.is_empty() {
        extra.insert(
            "thinking".to_string(),
            Value::String(std::mem::take(&mut projection.thinking)),
        );
    } else if status == "completed" && dialect.is_openai() {
        // Spec: LLM-API-03, LLM-ACC-02: reasoning summaries are readable plaintext. The
        // output-level summary projection is authoritative; only when it is empty may a completed
        // terminal's nonempty top-level `reasoning.summary` bare string relay as readable
        // thinking. Upstream may echo the summary-mode enum there, so exactly `auto`, `concise`,
        // and `detailed` relay nothing while every other string relays unchanged. Explicit
        // streamed summary deltas and output-item summary text are never filtered.
        if let Some(Value::String(summary)) = response
            .get("reasoning")
            .and_then(|reasoning| reasoning.get("summary"))
        {
            if !summary.is_empty() && !is_reasoning_summary_mode(summary) {
                extra.insert("thinking".to_string(), Value::String(summary.clone()));
            }
        }
    }
    let mut message = DialogMessage::assistant(
        std::mem::take(&mut projection.text),
        std::mem::take(&mut projection.tool_calls),
        now_ms(),
    );
    if save_continuation {
        if let Some(continuation) = continuation {
            let value = ProviderContinuation {
                version: 1,
                provider: continuation.provider.clone(),
                model: continuation.model.clone(),
                dialect: continuation.dialect,
                scope: continuation.scope.clone(),
                payload: Value::Array(output.clone()),
                prefix: continuation.prefix.clone(),
            };
            let value = serde_json::to_value(value).map_err(|error| {
                external(format!(
                    "{provider_id} failed to serialize native continuation: {error}"
                ))
            })?;
            message
                .extra
                .insert(PROVIDER_CONTINUATION_KEY.to_string(), value);
        }
    }
    Ok(ParsedResponse {
        response: LlmResponse {
            message,
            finish_reason,
            usage,
            request_output_duration_ns: None,
            extra,
        },
        output_items: std::mem::take(&mut projection.items),
    })
}

#[cfg(test)]
fn test_dispatch_credential(provider_id: &str) -> DispatchCredential {
    let client = ObservedHttpClient::build(crate::USER_AGENT)
        .expect("build test HTTP client");
    WireClient::new(
        client,
        provider_id.to_string(),
        ProviderSettings {
            base_url: "https://example.test/v1".to_string(),
            native_tool_append: false,
            ..ProviderSettings::default()
        },
        &["responses"],
        &[],
        AuthStyle::Bearer,
        Arc::new(crate::config::SystemEnv),
    )
    .expect("build test Responses wire")
    .resolve_dispatch()
    .expect("resolve test dispatch credential")
}

fn parse_usage(
    provider_id: &str,
    response: &Value,
    dialect: ResponsesDialect,
) -> CoreResult<TokenUsage> {
    let Some(usage) = response.get("usage") else {
        return Ok(TokenUsage::default());
    };
    if usage.is_null() {
        return Ok(TokenUsage::default());
    }
    if !usage.is_object() {
        return Err(external(format!(
            "{provider_id} returned Responses usage that is not an object"
        )));
    }
    let input_tokens = optional_usage_counter(provider_id, usage, "input_tokens")?;
    let output_tokens = optional_usage_counter(provider_id, usage, "output_tokens")?;
    let input_tokens_details = usage.get("input_tokens_details");
    let mut measured = TokenMeasurements {
        input_tokens: usage.get("input_tokens").and_then(Value::as_u64),
        output_tokens: usage.get("output_tokens").and_then(Value::as_u64),
        cache_read_input_tokens: None,
        cache_write_input_tokens: None,
    };
    match dialect {
        ResponsesDialect::Openai => {
            measured.cache_read_input_tokens = input_tokens_details
                .and_then(|details| details.get("cached_tokens"))
                .and_then(Value::as_u64);
            measured.cache_write_input_tokens = usage
                .get("cache_write_tokens")
                .and_then(Value::as_u64);
        }
        ResponsesDialect::Deepseek => {
            measured.cache_read_input_tokens = input_tokens_details
                .and_then(|details| details.get("cached_tokens"))
                .and_then(Value::as_u64);
        }
    }
    Ok(TokenUsage {
        input_tokens,
        output_tokens,
        measured,
    })
}

fn optional_usage_counter(provider_id: &str, usage: &Value, field: &str) -> CoreResult<u64> {
    match usage.get(field) {
        None | Some(Value::Null) => Ok(0),
        Some(value) => value.as_u64().ok_or_else(|| {
            external(format!(
                "{provider_id} returned invalid Responses usage field '{field}'"
            ))
        }),
    }
}

fn required_string<'a>(
    provider_id: &str,
    value: &'a Value,
    field: &str,
    context: &str,
) -> CoreResult<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| external(format!("{provider_id} returned {context} without string '{field}'")))
}

fn required_nonempty_string<'a>(
    provider_id: &str,
    value: &'a Value,
    field: &str,
    context: &str,
) -> CoreResult<&'a str> {
    required_string(provider_id, value, field, context).and_then(|text| {
        if text.is_empty() {
            Err(external(format!(
                "{provider_id} returned {context} with an empty '{field}'"
            )))
        } else {
            Ok(text)
        }
    })
}

fn optional_text<'a>(
    provider_id: &str,
    value: &'a Value,
    field: &str,
    context: &str,
) -> CoreResult<Option<&'a str>> {
    match value.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text)),
        Some(_) => Err(external(format!(
            "{provider_id} returned {context} with non-string '{field}'"
        ))),
    }
}

fn optional_string<'a>(
    provider_id: &str,
    value: &'a Value,
    field: &str,
    context: &str,
) -> CoreResult<Option<&'a str>> {
    match value.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) if !text.is_empty() => Ok(Some(text)),
        Some(Value::String(_)) => Err(external(format!(
            "{provider_id} returned {context} with an empty '{field}'"
        ))),
        Some(_) => Err(external(format!(
            "{provider_id} returned {context} with non-string '{field}'"
        ))),
    }
}

fn optional_u64(
    provider_id: &str,
    value: &Value,
    field: &str,
    context: &str,
) -> CoreResult<Option<u64>> {
    match value.get(field) {
        None => Ok(None),
        Some(Value::Number(number)) => number.as_u64().map(Some).ok_or_else(|| {
            external(format!("{provider_id} returned invalid {context} field '{field}'"))
        }),
        Some(_) => Err(external(format!(
            "{provider_id} returned invalid {context} field '{field}'"
        ))),
    }
}

#[derive(Clone, Copy)]
enum TextChannel {
    Output,
    Thinking,
    OpenaiReasoningText,
}

struct StreamItem {
    id: Option<String>,
    kind: Option<String>,
    call_id: Option<String>,
    name: Option<String>,
    text_parts: BTreeMap<u64, String>,
    thinking_parts: BTreeMap<u64, String>,
    reasoning_text_parts: BTreeMap<u64, String>,
    arguments: String,
    text_done: BTreeMap<u64, String>,
    thinking_done: BTreeMap<u64, String>,
    reasoning_text_done: BTreeMap<u64, String>,
    reasoning_source: Option<ReasoningSource>,
    arguments_done: Option<String>,
    complete_item: Option<Value>,
}

impl Default for StreamItem {
    fn default() -> Self {
        Self {
            id: None,
            kind: None,
            call_id: None,
            name: None,
            text_parts: BTreeMap::new(),
            thinking_parts: BTreeMap::new(),
            reasoning_text_parts: BTreeMap::new(),
            arguments: String::new(),
            text_done: BTreeMap::new(),
            thinking_done: BTreeMap::new(),
            reasoning_text_done: BTreeMap::new(),
            reasoning_source: None,
            arguments_done: None,
            complete_item: None,
        }
    }
}

enum BufferedDelta {
    Reasoning {
        output_index: u64,
        source: ReasoningSource,
        text: String,
    },
    Visible(AssembledDelta),
}

struct ResponsesAssembler {
    provider_id: String,
    dialect: ResponsesDialect,
    thinking_source: ThinkingSource,
    credential: DispatchCredential,
    native_secrets: Option<Vec<String>>,
    continuation: Option<ContinuationContext>,
    items: BTreeMap<u64, StreamItem>,
    item_indices: HashMap<String, u64>,
    buffered_deltas: VecDeque<BufferedDelta>,
    next_index: u64,
    response_id: Option<String>,
    model: Option<String>,
    last_sequence_number: Option<u64>,
    terminal_seen: bool,
    terminal_response: Option<LlmResponse>,
    terminal_completed: bool,
    sentinel_seen: bool,
    context_overflow: bool,
    approval: Option<PromptCacheStreamApproval>,
}

impl ResponsesAssembler {
    fn new(
        provider_id: String,
        dialect: ResponsesDialect,
        thinking_source: ThinkingSource,
        credential: DispatchCredential,
        continuation: Option<ContinuationContext>,
        approval: Option<PromptCacheStreamApproval>,
    ) -> Self {
        Self {
            provider_id,
            dialect,
            thinking_source,
            continuation,
            credential,
            native_secrets: Some(Vec::new()),
            items: BTreeMap::new(),
            item_indices: HashMap::new(),
            buffered_deltas: VecDeque::new(),
            next_index: 0,
            response_id: None,
            model: None,
            last_sequence_number: None,
            terminal_seen: false,
            terminal_response: None,
            terminal_completed: false,
            sentinel_seen: false,
            context_overflow: false,
            approval,
        }
    }

    fn record_sequence_number(&mut self, value: &Value) -> CoreResult<()> {
        if self.dialect != ResponsesDialect::Deepseek {
            return Ok(());
        }
        let Some(sequence) = optional_u64(
            &self.provider_id,
            value,
            "sequence_number",
            "DeepSeek Responses event",
        )? else {
            return Ok(());
        };
        if self
            .last_sequence_number
            .is_some_and(|previous| sequence <= previous)
        {
            return Err(external(format!(
                "{} returned non-monotonic DeepSeek Responses sequence_number",
                self.provider_id
            )));
        }
        self.last_sequence_number = Some(sequence);
        Ok(())
    }

    fn event_kind(&self, event: &SseEvent, value: &Value) -> CoreResult<String> {
        let data_kind = optional_string(
            &self.provider_id,
            value,
            "type",
            "Responses SSE event",
        )?;
        let frame_kind = event.event.as_deref().filter(|kind| !kind.is_empty());
        if let (Some(frame_kind), Some(data_kind)) = (frame_kind, data_kind) {
            if frame_kind != data_kind {
                return Err(external(format!(
                    "{} Responses SSE event name '{frame_kind}' disagrees with payload type '{data_kind}'",
                    self.provider_id
                )));
            }
        }
        frame_kind
            .or(data_kind)
            .map(str::to_string)
            .ok_or_else(|| external(format!("{} Responses SSE event has no type", self.provider_id)))
    }

    fn ensure_item(
        &mut self,
        item_id: Option<&str>,
        output_index: Option<u64>,
        kind: Option<&str>,
    ) -> CoreResult<u64> {
        let item_id = match item_id {
            Some("") => {
                return Err(external(format!(
                    "{} returned an empty Responses SSE item_id",
                    self.provider_id
                )))
            }
            Some(id) => Some(id),
            None => None,
        };
        if self.dialect.is_openai() && output_index.is_none() {
            return Err(external(format!(
                "{} OpenAI Responses SSE item omitted output_index",
                self.provider_id
            )));
        }
        let known_index = item_id.and_then(|id| self.item_indices.get(id).copied());
        if let (Some(index), Some(known_index)) = (output_index, known_index) {
            if index != known_index {
                return Err(external(format!(
                    "{} Responses SSE item_id was reused at a different output_index",
                    self.provider_id
                )));
            }
        }
        let index = output_index.or(known_index).unwrap_or(self.next_index);
        if output_index.is_none() && known_index.is_none() {
            self.next_index = self.next_index.checked_add(1).ok_or_else(|| {
                external(format!("{} Responses output_index overflowed", self.provider_id))
            })?;
        } else if let Some(next) = index.checked_add(1) {
            self.next_index = self.next_index.max(next);
        }
        if let Some(item_id) = item_id {
            if let Some(existing) = self.item_indices.insert(item_id.to_string(), index) {
                if existing != index {
                    return Err(external(format!(
                        "{} Responses SSE item_id was reused at a different output_index",
                        self.provider_id
                    )));
                }
            }
        }
        let item = self.items.entry(index).or_default();
        if let (Some(existing), Some(item_id)) = (item.id.as_deref(), item_id) {
            if existing != item_id {
                return Err(external(format!(
                    "{} Responses SSE output_index was reused for a different item_id",
                    self.provider_id
                )));
            }
        }
        if item.id.is_none() {
            item.id = item_id.map(str::to_string);
        }
        if let (Some(existing), Some(kind)) = (item.kind.as_deref(), kind) {
            if existing != kind {
                return Err(external(format!(
                    "{} Responses SSE item changed type from '{existing}' to '{kind}'",
                    self.provider_id
                )));
            }
        }
        if item.kind.is_none() {
            item.kind = kind.map(str::to_string);
        }
        Ok(index)
    }

    fn output_index(&self, value: &Value, required: bool) -> CoreResult<Option<u64>> {
        let index = optional_u64(
            &self.provider_id,
            value,
            "output_index",
            "Responses event",
        )?;
        if required && index.is_none() {
            return Err(external(format!(
                "{} OpenAI Responses event omitted output_index",
                self.provider_id
            )));
        }
        Ok(index)
    }

    fn text_part_index(&self, value: &Value, channel: TextChannel) -> CoreResult<u64> {
        let field = match channel {
            TextChannel::Thinking if self.dialect.is_openai() => "summary_index",
            TextChannel::Output | TextChannel::Thinking | TextChannel::OpenaiReasoningText => {
                "content_index"
            }
        };
        match optional_u64(
            &self.provider_id,
            value,
            field,
            "Responses text event",
        )? {
            Some(index) => Ok(index),
            None if !self.dialect.is_openai() => Ok(0),
            None => Err(external(format!(
                "{} OpenAI Responses text event omitted {field}",
                self.provider_id
            ))),
        }
    }

    fn queue_visible_delta(&mut self, delta: AssembledDelta) -> Vec<AssembledDelta> {
        if matches!(
            &delta,
            AssembledDelta::Text(text) | AssembledDelta::Thinking(text) if text.is_empty()
        ) {
            return Vec::new();
        }
        if self.buffered_deltas.is_empty() {
            return vec![delta];
        }
        self.buffered_deltas.push_back(BufferedDelta::Visible(delta));
        self.drain_buffered_deltas()
    }

    fn reasoning_delta(
        &mut self,
        output_index: u64,
        source: ReasoningSource,
        text: &str,
    ) -> Vec<AssembledDelta> {
        if text.is_empty() {
            return Vec::new();
        }
        if !self.dialect.is_openai() {
            return vec![AssembledDelta::Thinking(text.to_string())];
        }

        let promote_summary = self.thinking_source == ThinkingSource::PreferSummary
            && source == ReasoningSource::Summary
            && self
                .items
                .get(&output_index)
                .is_some_and(|item| item.reasoning_source.is_none())
            && self.buffered_deltas.iter().any(|delta| {
                matches!(
                    delta,
                    BufferedDelta::Reasoning {
                        output_index: pending_index,
                        source: ReasoningSource::ReasoningText,
                        ..
                    } if *pending_index == output_index
                )
            });
        let item = self.items.get_mut(&output_index).expect("inserted Responses item");
        let undecided = match self.thinking_source {
            ThinkingSource::LiveFirst => {
                let selected = item.reasoning_source.get_or_insert(source);
                if *selected != source {
                    return Vec::new();
                }
                false
            }
            ThinkingSource::PreferSummary => match item.reasoning_source {
                Some(selected) if selected != source => return Vec::new(),
                Some(_) => false,
                None if source == ReasoningSource::Summary => {
                    item.reasoning_source = Some(source);
                    false
                }
                None => true,
            },
        };

        if promote_summary {
            let mut promoted = false;
            for delta in &mut self.buffered_deltas {
                if let BufferedDelta::Reasoning {
                    output_index: pending_index,
                    source: pending_source,
                    text: pending_text,
                } = delta
                {
                    if *pending_index == output_index
                        && *pending_source == ReasoningSource::ReasoningText
                    {
                        *pending_source = ReasoningSource::Summary;
                        pending_text.clear();
                        pending_text.push_str(text);
                        promoted = true;
                        break;
                    }
                }
            }
            if promoted {
                return self.drain_buffered_deltas();
            }
        }

        if undecided || !self.buffered_deltas.is_empty() {
            self.buffered_deltas.push_back(BufferedDelta::Reasoning {
                output_index,
                source,
                text: text.to_string(),
            });
            self.drain_buffered_deltas()
        } else {
            vec![AssembledDelta::Thinking(text.to_string())]
        }
    }

    fn drain_buffered_deltas(&mut self) -> Vec<AssembledDelta> {
        let mut deltas = Vec::new();
        loop {
            let decision = match self.buffered_deltas.front() {
                Some(BufferedDelta::Visible(_)) => Some(None),
                Some(BufferedDelta::Reasoning { output_index, .. }) => self
                    .items
                    .get(output_index)
                    .and_then(|item| item.reasoning_source)
                    .map(Some),
                None => break,
            };
            let Some(decision) = decision else {
                break;
            };
            match self.buffered_deltas.pop_front().expect("buffer front exists") {
                BufferedDelta::Visible(delta) => deltas.push(delta),
                BufferedDelta::Reasoning {
                    source,
                    text,
                    ..
                } => {
                    if decision == Some(source) {
                        deltas.push(AssembledDelta::Thinking(text));
                    }
                }
            }
        }
        deltas
    }


    fn adopt_terminal_sources(&mut self, output_items: &[OutputItemProjection]) -> CoreResult<()> {
        for (index, projection) in output_items.iter().enumerate() {
            if projection.kind != "reasoning" {
                continue;
            }
            let Some(source) = projection.reasoning_source else {
                continue;
            };
            let Ok(index) = u64::try_from(index) else {
                continue;
            };
            let Some(item) = self.items.get_mut(&index) else {
                continue;
            };
            if item.reasoning_source.is_some_and(|previous| previous != source) {
                return Err(external(format!(
                    "{} Responses terminal reasoning source changed at output_index {index}",
                    self.provider_id
                )));
            }
            item.reasoning_source = Some(source);
        }
        if self.buffered_deltas.iter().any(|delta| {
            matches!(
                delta,
                BufferedDelta::Reasoning { output_index, .. }
                    if self.items.get(output_index).map_or(true, |item| item.reasoning_source.is_none())
            )
        }) {
            return Err(external(format!(
                "{} Responses terminal left reasoning source selection unresolved",
                self.provider_id
            )));
        }
        Ok(())
    }

    fn bind_function_identity(
        &mut self,
        output_index: u64,
        call_id: &str,
        name: &str,
    ) -> CoreResult<()> {
        let state = self.items.get_mut(&output_index).expect("inserted Responses item");
        if let Some(previous) = state.call_id.as_deref() {
            if previous != call_id {
                return Err(external(format!(
                    "{} Responses function_call changed call_id at output_index {output_index}",
                    self.provider_id
                )));
            }
        } else {
            state.call_id = Some(call_id.to_string());
        }
        if let Some(previous) = state.name.as_deref() {
            if previous != name {
                return Err(external(format!(
                    "{} Responses function_call changed name at output_index {output_index}",
                    self.provider_id
                )));
            }
        } else {
            state.name = Some(name.to_string());
        }
        Ok(())
    }

    fn item_added_or_done(&mut self, value: &Value, done: bool) -> CoreResult<Assembled> {
        let index = self.output_index(value, self.dialect.is_openai())?;
        let item = value.get("item").filter(|item| item.is_object()).ok_or_else(|| {
            external(format!(
                "{} returned a Responses output-item event without an item object",
                self.provider_id
            ))
        })?;
        let kind = required_string(
            &self.provider_id,
            item,
            "type",
            "Responses SSE output item",
        )?;
        if !matches!(kind, "message" | "reasoning" | "function_call") {
            return Err(external(format!(
                "{} returned an unsupported Responses output-item type",
                self.provider_id
            )));
        }
        let item_id = optional_string(
            &self.provider_id,
            item,
            "id",
            "Responses SSE output item",
        )?;
        let function_identity = if kind == "function_call" {
            Some((
                required_nonempty_string(
                    &self.provider_id,
                    item,
                    "call_id",
                    "Responses function_call item",
                )?,
                required_nonempty_string(
                    &self.provider_id,
                    item,
                    "name",
                    "Responses function_call item",
                )?,
            ))
        } else {
            None
        };
        let output_index = self.ensure_item(item_id, index, Some(kind))?;
        if done {
            let state = self.items.get(&output_index).expect("inserted Responses item");
            if state.id.is_some() && item_id.is_none() {
                return Err(external(format!(
                    "{} Responses output_item.done omitted its announced item id",
                    self.provider_id
                )));
            }
            if self.dialect.is_openai() && item_id.is_none() {
                return Err(external(format!(
                    "{} OpenAI Responses output_item.done omitted its item id",
                    self.provider_id
                )));
            }
        }
        if done {
            if kind == "function_call" {
                validate_output_item_status(&self.provider_id, item, false)?;
            } else {
                project_output(
                    &self.provider_id,
                    self.dialect,
                    std::slice::from_ref(item),
                    false,
                    false,
                    None,
                )?;
            }
        }
        if let Some((call_id, name)) = function_identity {
            self.bind_function_identity(output_index, call_id, name)?;
        }
        if done {
            let state = self.items.get_mut(&output_index).expect("inserted Responses item");
            if let Some(previous) = &state.complete_item {
                if previous != item {
                    return Err(external(format!(
                        "{} returned conflicting duplicate Responses output_item.done events",
                        self.provider_id
                    )));
                }
            } else {
                state.complete_item = Some(item.clone());
            }
        }
        Ok(Assembled::default())
    }

    fn text_delta(
        &mut self,
        value: &Value,
        kind: &str,
        channel: TextChannel,
    ) -> CoreResult<Assembled> {
        let item_id = required_nonempty_string(
            &self.provider_id,
            value,
            "item_id",
            "Responses text delta",
        )?;
        let output_index = self.output_index(value, self.dialect.is_openai())?;
        let part_index = self.text_part_index(value, channel)?;
        let item_kind = if matches!(channel, TextChannel::Output) {
            "message"
        } else {
            "reasoning"
        };
        let output_index = self.ensure_item(Some(item_id), output_index, Some(item_kind))?;
        let delta = required_string(&self.provider_id, value, "delta", kind)?;
        let deltas = match channel {
            TextChannel::Output => {
                self.items
                    .get_mut(&output_index)
                    .expect("inserted Responses item")
                    .text_parts
                    .entry(part_index)
                    .or_default()
                    .push_str(delta);
                self.queue_visible_delta(AssembledDelta::Text(delta.to_string()))
            }
            TextChannel::Thinking => {
                self.items
                    .get_mut(&output_index)
                    .expect("inserted Responses item")
                    .thinking_parts
                    .entry(part_index)
                    .or_default()
                    .push_str(delta);
                self.reasoning_delta(output_index, ReasoningSource::Summary, delta)
            }
            TextChannel::OpenaiReasoningText => {
                self.items
                    .get_mut(&output_index)
                    .expect("inserted Responses item")
                    .reasoning_text_parts
                    .entry(part_index)
                    .or_default()
                    .push_str(delta);
                self.reasoning_delta(output_index, ReasoningSource::ReasoningText, delta)
            }
        };
        Ok(Assembled {
            deltas,
            ..Assembled::default()
        })
    }

    fn text_done(
        &mut self,
        value: &Value,
        kind: &str,
        channel: TextChannel,
        field: &str,
    ) -> CoreResult<Assembled> {
        let item_id = required_nonempty_string(
            &self.provider_id,
            value,
            "item_id",
            "Responses text-done event",
        )?;
        let output_index = self.output_index(value, self.dialect.is_openai())?;
        let part_index = self.text_part_index(value, channel)?;
        let item_kind = if matches!(channel, TextChannel::Output) {
            "message"
        } else {
            "reasoning"
        };
        let output_index = self.ensure_item(Some(item_id), output_index, Some(item_kind))?;
        let text = required_string(&self.provider_id, value, field, kind)?.to_string();
        let reasoning_source = match channel {
            TextChannel::Thinking if self.dialect.is_openai() => Some(ReasoningSource::Summary),
            TextChannel::OpenaiReasoningText => Some(ReasoningSource::ReasoningText),
            TextChannel::Output | TextChannel::Thinking => None,
        };
        let emit_missing = {
            let state = self.items.get_mut(&output_index).expect("inserted Responses item");
            let (fragments, done) = match channel {
                TextChannel::Output => (&state.text_parts, &mut state.text_done),
                TextChannel::Thinking => (&state.thinking_parts, &mut state.thinking_done),
                TextChannel::OpenaiReasoningText => {
                    (&state.reasoning_text_parts, &mut state.reasoning_text_done)
                }
            };
            if let Some(fragments) = fragments.get(&part_index) {
                if fragments != &text {
                    return Err(external(format!(
                        "{} Responses done event disagrees with its indexed text fragments",
                        self.provider_id
                    )));
                }
            }
            let first_done = !done.contains_key(&part_index);
            if let Some(previous) = done.get(&part_index) {
                if previous != &text {
                    return Err(external(format!(
                        "{} Responses emitted conflicting text-done events",
                        self.provider_id
                    )));
                }
            }
            done.insert(part_index, text.clone());
            first_done && fragments.get(&part_index).is_none() && !text.is_empty()
        };
        let deltas = match (emit_missing, reasoning_source) {
            (true, Some(source)) => self.reasoning_delta(output_index, source, &text),
            _ => Vec::new(),
        };
        Ok(Assembled {
            deltas,
            ..Assembled::default()
        })
    }

    fn function_arguments_delta(&mut self, value: &Value, done: bool) -> CoreResult<Assembled> {
        let item_id = required_nonempty_string(
            &self.provider_id,
            value,
            "item_id",
            "Responses function-call arguments event",
        )?;
        let index = self.output_index(value, self.dialect.is_openai())?;
        let output_index = self.ensure_item(Some(item_id), index, Some("function_call"))?;
        let state = self.items.get_mut(&output_index).expect("inserted Responses item");
        if done {
            let arguments = required_string(
                &self.provider_id,
                value,
                "arguments",
                "Responses function-call arguments-done event",
            )?;
            if !state.arguments.is_empty() && state.arguments != arguments {
                return Err(external(format!(
                    "{} Responses arguments-done event disagrees with its indexed fragments",
                    self.provider_id
                )));
            }
            if let Some(previous) = state.arguments_done.as_deref() {
                if previous != arguments {
                    return Err(external(format!(
                        "{} Responses emitted conflicting arguments-done events",
                        self.provider_id
                    )));
                }
            }
            state.arguments_done = Some(arguments.to_string());
        } else {
            let delta = required_string(
                &self.provider_id,
                value,
                "delta",
                "Responses function-call arguments-delta event",
            )?;
            state.arguments.push_str(delta);
        }
        Ok(Assembled::default())
    }

    fn content_part(&mut self, value: &Value, done: bool) -> CoreResult<Assembled> {
        let item_id = required_nonempty_string(
            &self.provider_id,
            value,
            "item_id",
            "Responses content-part event",
        )?;
        let index = self.output_index(value, self.dialect.is_openai())?;
        let part = value.get("part").filter(|part| part.is_object()).ok_or_else(|| {
            external(format!(
                "{} returned a Responses content-part event without a part object",
                self.provider_id
            ))
        })?;
        let kind = required_string(
            &self.provider_id,
            part,
            "type",
            "Responses content part",
        )?;
        let (channel, item_kind) = match kind {
            "output_text" => (TextChannel::Output, "message"),
            "refusal" if self.dialect.is_openai() => (TextChannel::Output, "message"),
            "reasoning_text" if self.dialect.is_openai() => {
                (TextChannel::OpenaiReasoningText, "reasoning")
            }
            other => {
                return Err(external(format!(
                    "{} returned unsupported Responses content-part type '{other}'",
                    self.provider_id
                )))
            }
        };
        let part_index = self.text_part_index(value, channel)?;
        let output_index = self.ensure_item(Some(item_id), index, Some(item_kind))?;
        let text = match kind {
            "output_text" | "reasoning_text" => match optional_text(
                &self.provider_id,
                part,
                "text",
                "Responses text content part",
            )? {
                Some(text) => text.to_string(),
                None if !done => String::new(),
                None => {
                    return Err(external(format!(
                        "{} returned a completed {kind} part without text",
                        self.provider_id
                    )))
                }
            },
            "refusal" => required_string(
                &self.provider_id,
                part,
                "refusal",
                "Responses refusal part",
            )?
            .to_string(),
            _ => unreachable!("content-part type was validated"),
        };
        let reasoning_source = match channel {
            TextChannel::OpenaiReasoningText => Some(ReasoningSource::ReasoningText),
            TextChannel::Output | TextChannel::Thinking => None,
        };
        if done {
            let emit_missing = {
                let state = self.items.get_mut(&output_index).expect("inserted Responses item");
                let (fragments, previous_done) = match channel {
                    TextChannel::Output => (&state.text_parts, &mut state.text_done),
                    TextChannel::OpenaiReasoningText => {
                        (&state.reasoning_text_parts, &mut state.reasoning_text_done)
                    }
                    TextChannel::Thinking => unreachable!("content part is not summary text"),
                };
                if let Some(fragments) = fragments.get(&part_index) {
                    if fragments != &text {
                        return Err(external(format!(
                            "{} Responses content_part.done disagrees with indexed text fragments",
                            self.provider_id
                        )));
                    }
                }
                let first_done = !previous_done.contains_key(&part_index);
                if let Some(previous) = previous_done.get(&part_index) {
                    if previous != &text {
                        return Err(external(format!(
                            "{} Responses emitted conflicting content_part.done events",
                            self.provider_id
                        )));
                    }
                }
                previous_done.insert(part_index, text.clone());
                first_done && fragments.get(&part_index).is_none() && !text.is_empty()
            };
            let deltas = match (emit_missing, reasoning_source) {
                (true, Some(source)) => self.reasoning_delta(output_index, source, &text),
                _ => Vec::new(),
            };
            return Ok(Assembled {
                deltas,
                ..Assembled::default()
            });
        }
        if !text.is_empty() {
            let state = self.items.get_mut(&output_index).expect("inserted Responses item");
            match channel {
                TextChannel::Output => state
                    .text_parts
                    .entry(part_index)
                    .or_default()
                    .push_str(&text),
                TextChannel::OpenaiReasoningText => state
                    .reasoning_text_parts
                    .entry(part_index)
                    .or_default()
                    .push_str(&text),
                TextChannel::Thinking => unreachable!("content part is not summary text"),
            }
        }
        let deltas = match reasoning_source {
            Some(source) => self.reasoning_delta(output_index, source, &text),
            None => self.queue_visible_delta(AssembledDelta::Text(text)),
        };
        Ok(Assembled {
            deltas,
            ..Assembled::default()
        })
    }

    fn reasoning_summary_part(
        &mut self,
        value: &Value,
        done: bool,
    ) -> CoreResult<Assembled> {
        let item_id = required_nonempty_string(
            &self.provider_id,
            value,
            "item_id",
            "OpenAI reasoning-summary-part event",
        )?;
        let index = self.output_index(value, true)?;
        let part_index = self.text_part_index(value, TextChannel::Thinking)?;
        let output_index = self.ensure_item(Some(item_id), index, Some("reasoning"))?;
        let part = value.get("part").filter(|part| part.is_object()).ok_or_else(|| {
            external(format!(
                "{} returned a reasoning-summary-part event without a part object",
                self.provider_id
            ))
        })?;
        let kind = required_string(
            &self.provider_id,
            part,
            "type",
            "OpenAI reasoning summary part",
        )?;
        if kind != "summary_text" {
            return Err(external(format!(
                "{} returned unsupported OpenAI reasoning summary type '{kind}'",
                self.provider_id
            )));
        }
        let text = if done {
            required_string(
                &self.provider_id,
                part,
                "text",
                "OpenAI reasoning summary part",
            )?
            .to_string()
        } else {
            optional_text(
                &self.provider_id,
                part,
                "text",
                "OpenAI reasoning summary part",
            )?
            .unwrap_or_default()
            .to_string()
        };
        if done {
            let emit_missing = {
                let state = self.items.get_mut(&output_index).expect("inserted Responses item");
                if let Some(fragments) = state.thinking_parts.get(&part_index) {
                    if fragments != &text {
                        return Err(external(format!(
                            "{} reasoning_summary_part.done disagrees with indexed fragments",
                            self.provider_id
                        )));
                    }
                }
                let first_done = !state.thinking_done.contains_key(&part_index);
                if let Some(previous) = state.thinking_done.get(&part_index) {
                    if previous != &text {
                        return Err(external(format!(
                            "{} Responses emitted conflicting reasoning-summary done events",
                            self.provider_id
                        )));
                    }
                }
                let no_fragments = !state.thinking_parts.contains_key(&part_index);
                state.thinking_done.insert(part_index, text.clone());
                first_done && no_fragments && !text.is_empty()
            };
            let deltas = if emit_missing {
                self.reasoning_delta(output_index, ReasoningSource::Summary, &text)
            } else {
                Vec::new()
            };
            return Ok(Assembled {
                deltas,
                ..Assembled::default()
            });
        }
        if !text.is_empty() {
            self.items
                .get_mut(&output_index)
                .expect("inserted Responses item")
                .thinking_parts
                .entry(part_index)
                .or_default()
                .push_str(&text);
        }
        let deltas = self.reasoning_delta(output_index, ReasoningSource::Summary, &text);
        Ok(Assembled {
            deltas,
            ..Assembled::default()
        })
    }


    fn record_identity(&mut self, response: &Value) -> CoreResult<()> {
        let id = optional_string(
            &self.provider_id,
            response,
            "id",
            "Responses event response",
        )?;
        if let Some(id) = id {
            if self.response_id.as_deref().is_some_and(|previous| previous != id) {
                return Err(external(format!(
                    "{} Responses stream changed response id",
                    self.provider_id
                )));
            }
            if self.response_id.is_none() {
                self.response_id = Some(id.to_string());
            }
        }
        let model = optional_string(
            &self.provider_id,
            response,
            "model",
            "Responses event response",
        )?;
        if let Some(model) = model {
            if self.model.as_deref().is_some_and(|previous| previous != model) {
                return Err(external(format!(
                    "{} Responses stream changed model",
                    self.provider_id
                )));
            }
            if self.model.is_none() {
                self.model = Some(model.to_string());
            }
        }
        Ok(())
    }

    fn progress_event(&mut self, value: &Value, kind: &str) -> CoreResult<Assembled> {
        let response = value
            .get("response")
            .filter(|response| response.is_object())
            .ok_or_else(|| {
                external(format!(
                    "{} returned {kind} without a response object",
                    self.provider_id
                ))
            })?;
        let status = required_string(
            &self.provider_id,
            response,
            "status",
            "Responses progress response",
        )?;
        let expected = if kind == "response.queued" {
            "queued"
        } else {
            "in_progress"
        };
        if status != expected {
            return Err(external(format!(
                "{} returned status '{status}' for {kind}",
                self.provider_id
            )));
        }
        self.record_identity(response)?;
        Ok(Assembled::default())
    }

    fn verify_complete_item_matches_terminal(
        &self,
        index: u64,
        done_item: &Value,
        terminal_item: &Value,
        terminal_projection: &OutputItemProjection,
    ) -> CoreResult<()> {
        // Spec: LLM-API-03
        if done_item == terminal_item {
            return Ok(());
        }
        let done_output = project_output(
            &self.provider_id,
            self.dialect,
            std::slice::from_ref(done_item),
            false,
            false,
            None,
        )?;
        let done_projection = done_output.items.first().ok_or_else(|| {
            external(format!(
                "{} Responses output_item.done projected no item for output_index {index}",
                self.provider_id
            ))
        })?;
        match terminal_projection.kind.as_str() {
            "message" => {
                let done_kinds = message_part_kinds(done_item);
                let terminal_kinds = message_part_kinds(terminal_item);
                let both_empty_non_refusal = done_projection.text.is_empty()
                    && terminal_projection.text.is_empty()
                    && !done_kinds.contains(&"refusal")
                    && !terminal_kinds.contains(&"refusal");
                if !both_empty_non_refusal && done_kinds != terminal_kinds {
                    return Err(external(format!(
                        "{} Responses output_item.done message content part types disagree with terminal output_index {index}",
                        self.provider_id
                    )));
                }
                if done_projection.text != terminal_projection.text
                    || (!both_empty_non_refusal
                        && done_projection.text_parts != terminal_projection.text_parts)
                {
                    return Err(external(format!(
                        "{} Responses output_item.done message content disagrees with terminal output_index {index}",
                        self.provider_id
                    )));
                }
                Ok(())
            }
            "reasoning" => {
                if self.dialect.is_openai() {
                    let summary_both_empty = done_projection.summary.is_empty()
                        && terminal_projection.summary.is_empty();
                    if done_projection.summary != terminal_projection.summary
                        || (!summary_both_empty
                            && done_projection.summary_parts != terminal_projection.summary_parts)
                    {
                        return Err(external(format!(
                            "{} Responses output_item.done reasoning summary disagrees with terminal output_index {index}",
                            self.provider_id
                        )));
                    }
                    let reasoning_both_empty = done_projection.reasoning_text.is_empty()
                        && terminal_projection.reasoning_text.is_empty();
                    if done_projection.reasoning_text != terminal_projection.reasoning_text
                        || (!reasoning_both_empty
                            && done_projection.reasoning_text_parts
                                != terminal_projection.reasoning_text_parts)
                    {
                        return Err(external(format!(
                            "{} Responses output_item.done reasoning text disagrees with terminal output_index {index}",
                            self.provider_id
                        )));
                    }
                    if let (Some(done_encrypted), Some(terminal_encrypted)) = (
                        nonempty_string_field(done_item, "encrypted_content"),
                        nonempty_string_field(terminal_item, "encrypted_content"),
                    ) {
                        if done_encrypted != terminal_encrypted {
                            return Err(external(format!(
                                "{} Responses output_item.done encrypted_content disagrees with terminal output_index {index}",
                                self.provider_id
                            )));
                        }
                    }
                } else {
                    let thinking_both_empty = done_projection.thinking.is_empty()
                        && terminal_projection.thinking.is_empty();
                    if done_projection.thinking != terminal_projection.thinking
                        || (!thinking_both_empty
                            && done_projection.thinking_parts != terminal_projection.thinking_parts)
                    {
                        return Err(external(format!(
                            "{} Responses output_item.done reasoning content disagrees with terminal output_index {index}",
                            self.provider_id
                        )));
                    }
                }
                Ok(())
            }
            _ => Err(external(format!(
                "{} Responses output_item.done disagrees with terminal output_index {index}",
                self.provider_id
            ))),
        }
    }

    fn verify_indexed_parts(
        provider_id: &str,
        output_index: u64,
        streamed: &BTreeMap<u64, String>,
        terminal_content: &str,
        terminal_ranges: &[Range<usize>],
        channel: &str,
    ) -> CoreResult<()> {
        for (part_index, text) in streamed {
            let terminal_text = usize::try_from(*part_index)
                .ok()
                .and_then(|part_index| terminal_ranges.get(part_index))
                .and_then(|range| terminal_content.get(range.start..range.end))
                .ok_or_else(|| {
                    external(format!(
                        "{provider_id} Responses terminal omitted {channel} part {part_index} for output_index {output_index}"
                    ))
                })?;
            if text != terminal_text {
                return Err(external(format!(
                    "{provider_id} Responses {channel} part {part_index} disagrees with terminal output_index {output_index}"
                )));
            }
        }
        Ok(())
    }

    fn verify_stream_items(
        &self,
        response: &Value,
        output_items: &[OutputItemProjection],
        validate_arguments: bool,
    ) -> CoreResult<()> {
        let output = response
            .get("output")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                external(format!(
                    "{} returned a Responses terminal payload without an output array",
                    self.provider_id
                ))
            })?;
        for (index, state) in &self.items {
            let terminal_item = usize::try_from(*index)
                .ok()
                .and_then(|index| output.get(index))
                .ok_or_else(|| {
                    external(format!(
                        "{} Responses terminal omitted indexed output item {index}",
                        self.provider_id
                    ))
                })?;
            let projection = usize::try_from(*index)
                .ok()
                .and_then(|index| output_items.get(index))
                .ok_or_else(|| {
                    external(format!(
                        "{} Responses terminal omitted indexed output item {index}",
                        self.provider_id
                    ))
                })?;
            if let Some(item_id) = state.id.as_deref() {
                if projection.id.as_deref() != Some(item_id) {
                    return Err(external(format!(
                        "{} Responses terminal item id disagrees with output_index {index}",
                        self.provider_id
                    )));
                }
            }
            if let Some(kind) = state.kind.as_deref() {
                if projection.kind != kind {
                    return Err(external(format!(
                        "{} Responses terminal item type disagrees with output_index {index}",
                        self.provider_id
                    )));
                }
            }
            if let Some(call_id) = state.call_id.as_deref() {
                if projection.call_id.as_deref() != Some(call_id) {
                    return Err(external(format!(
                        "{} Responses terminal call_id disagrees with output_index {index}",
                        self.provider_id
                    )));
                }
            }
            if let Some(name) = state.name.as_deref() {
                if projection.name.as_deref() != Some(name) {
                    return Err(external(format!(
                        "{} Responses terminal function name disagrees with output_index {index}",
                        self.provider_id
                    )));
                }
            }
            if state.kind.as_deref() == Some("function_call") {
                if validate_arguments {
                    if let Some(item) = &state.complete_item {
                        let name = state.name.as_deref().ok_or_else(|| {
                            external(format!(
                                "{} Responses function_call.done omitted its name at output_index {index}",
                                self.provider_id
                            ))
                        })?;
                        let item_arguments = parse_call_arguments(
                            &self.provider_id,
                            name,
                            item.get("arguments"),
                        )
                        .map_err(|_| {
                            external(format!(
                                "{} Responses output_item.done contained invalid function-call arguments",
                                self.provider_id
                            ))
                        })?;
                        let terminal_arguments = parse_call_arguments(
                            &self.provider_id,
                            name,
                            terminal_item.get("arguments"),
                        )
                        .map_err(|_| {
                            external(format!(
                                "{} Responses terminal contained invalid function-call arguments",
                                self.provider_id
                            ))
                        })?;
                        if item_arguments != terminal_arguments {
                            return Err(external(format!(
                                "{} Responses output_item.done function-call arguments disagree with terminal output_index {index}",
                                self.provider_id
                            )));
                        }
                    }
                }
            } else if let Some(item) = &state.complete_item {
                self.verify_complete_item_matches_terminal(
                    *index,
                    item,
                    terminal_item,
                    projection,
                )?;
            }
            Self::verify_indexed_parts(
                &self.provider_id,
                *index,
                &state.text_parts,
                &projection.text,
                &projection.text_parts,
                "text fragment",
            )?;
            if self.dialect.is_openai() && state.kind.as_deref() == Some("reasoning") {
                Self::verify_indexed_parts(
                    &self.provider_id,
                    *index,
                    &state.thinking_parts,
                    &projection.summary,
                    &projection.summary_parts,
                    "reasoning summary fragment",
                )?;
                Self::verify_indexed_parts(
                    &self.provider_id,
                    *index,
                    &state.thinking_done,
                    &projection.summary,
                    &projection.summary_parts,
                    "reasoning summary done",
                )?;
                Self::verify_indexed_parts(
                    &self.provider_id,
                    *index,
                    &state.reasoning_text_parts,
                    &projection.reasoning_text,
                    &projection.reasoning_text_parts,
                    "reasoning-text fragment",
                )?;
                Self::verify_indexed_parts(
                    &self.provider_id,
                    *index,
                    &state.reasoning_text_done,
                    &projection.reasoning_text,
                    &projection.reasoning_text_parts,
                    "reasoning-text done",
                )?;
            } else {
                Self::verify_indexed_parts(
                    &self.provider_id,
                    *index,
                    &state.thinking_parts,
                    &projection.thinking,
                    &projection.thinking_parts,
                    "reasoning fragment",
                )?;
                Self::verify_indexed_parts(
                    &self.provider_id,
                    *index,
                    &state.thinking_done,
                    &projection.thinking,
                    &projection.thinking_parts,
                    "reasoning-done",
                )?;
            }
            if validate_arguments
                && !state.arguments.is_empty()
                && projection.arguments.as_deref() != Some(state.arguments.as_str())
            {
                return Err(external(format!(
                    "{} Responses argument fragments disagree with terminal output_index {index}",
                    self.provider_id
                )));
            }
            Self::verify_indexed_parts(
                &self.provider_id,
                *index,
                &state.text_done,
                &projection.text,
                &projection.text_parts,
                "text-done",
            )?;
            if validate_arguments
                && state
                    .arguments_done
                    .as_deref()
                    .is_some_and(|text| projection.arguments.as_deref() != Some(text))
            {
                return Err(external(format!(
                    "{} Responses function-call-arguments.done disagrees with terminal output_index {index}",
                    self.provider_id
                )));
            }
        }
        Ok(())
    }
}

impl SseAssembler for ResponsesAssembler {
    fn failure(&self) -> Option<rcode_protocol::ProviderFailure> {
        self.context_overflow.then_some(rcode_protocol::ProviderFailure::ContextOverflow)
    }

    fn requires_eof(&self) -> bool {
        true
    }

    fn on_eof(&mut self) -> CoreResult<Assembled> {
        let response = self.terminal_response.take().ok_or_else(|| {
            external(format!(
                "{} Responses stream ended before a terminal event",
                self.provider_id
            ))
        })?;
        if !self.buffered_deltas.is_empty() {
            return Err(external(format!(
                "{} Responses stream ended with unresolved thinking selection",
                self.provider_id
            )));
        }
        if self.terminal_completed
            && response.finish_reason != rcode_protocol::FinishReason::MaxTokens
        {
            if let Some(approval) = &self.approval {
                approval.approve();
            }
        }
        Ok(Assembled::completed(response))
    }

    fn handle(&mut self, event: SseEvent) -> CoreResult<Assembled> {
        if self.terminal_seen {
            if self.dialect.is_openai()
                && !self.sentinel_seen
                && event.event.is_none()
                && event.data == "[DONE]"
            {
                self.sentinel_seen = true;
                return Ok(Assembled::default());
            }
            return Err(external(format!(
                "{} returned data after a Responses terminal event",
                self.provider_id
            )));
        }
        let data = event.data.trim();
        if data.is_empty() {
            return Ok(Assembled::default());
        }
        if event.data == "[DONE]" {
            return Err(external(format!(
                "{} returned a Chat Completions [DONE] marker before a Responses terminal event",
                self.provider_id
            )));
        }
        let value: Value = serde_json::from_str(data).map_err(|_| {
            external(format!(
                "{} returned invalid Responses SSE JSON",
                self.provider_id
            ))
        })?;
        if event.data.len() > 8 * 1024 {
            self.context_overflow = false;
        }
        if value.get("error").is_some() {
            self.context_overflow = event.data.len() <= 8 * 1024
                && event.event.as_deref().is_none_or(|kind| kind == "error")
                && value.get("type").is_none_or(|kind| kind.as_str() == Some("error"))
                && crate::transport::structured_context_overflow(&value, false);
            let prefix = format!("{} returned a Responses stream error", self.provider_id);
            let message = if event.data.len() <= 8 * 1024 {
                failure_detail_message(prefix, &value, &self.credential, self.native_secrets.as_ref().map(|v| v.iter().map(String::as_str).collect::<Vec<_>>()).as_deref(), &value)
            } else {
                prefix
            };
            return Err(external(message));
        }
        let kind = self.event_kind(&event, &value)?;
        if kind == "error" {
            self.context_overflow = event.data.len() <= 8 * 1024
                && crate::transport::structured_context_overflow(&value, false);
            let prefix = format!("{} returned a Responses stream error", self.provider_id);
            let message = if event.data.len() <= 8 * 1024 {
                failure_detail_message(prefix, &value, &self.credential, self.native_secrets.as_ref().map(|v| v.iter().map(String::as_str).collect::<Vec<_>>()).as_deref(), &value)
            } else {
                prefix
            };
            return Err(external(message));
        }
        self.record_sequence_number(&value)?;
        match kind.as_str() {
            "response.created" | "response.in_progress" => {
                self.progress_event(&value, &kind)
            }
            "response.queued" if self.dialect.is_openai() => {
                self.progress_event(&value, &kind)
            }
            "response.output_item.added" => self.item_added_or_done(&value, false),
            "response.output_item.done" => self.item_added_or_done(&value, true),
            "response.content_part.added" => self.content_part(&value, false),
            "response.content_part.done" => self.content_part(&value, true),
            "response.output_text.delta" => self.text_delta(&value, &kind, TextChannel::Output),
            "response.output_text.done" => {
                self.text_done(&value, &kind, TextChannel::Output, "text")
            }
            "response.refusal.delta" if self.dialect.is_openai() => {
                self.text_delta(&value, &kind, TextChannel::Output)
            }
            "response.refusal.done" if self.dialect.is_openai() => {
                self.text_done(&value, &kind, TextChannel::Output, "refusal")
            }
            "response.reasoning_summary_text.delta" if self.dialect.is_openai() => {
                self.text_delta(&value, &kind, TextChannel::Thinking)
            }
            "response.reasoning_summary_text.done" if self.dialect.is_openai() => {
                self.text_done(&value, &kind, TextChannel::Thinking, "text")
            }
            "response.reasoning_summary_part.added" if self.dialect.is_openai() => {
                self.reasoning_summary_part(&value, false)
            }
            "response.reasoning_summary_part.done" if self.dialect.is_openai() => {
                self.reasoning_summary_part(&value, true)
            }
            "response.reasoning_text.delta" if self.dialect.is_openai() => {
                self.text_delta(&value, &kind, TextChannel::OpenaiReasoningText)
            }
            "response.reasoning_text.done" if self.dialect.is_openai() => {
                self.text_done(&value, &kind, TextChannel::OpenaiReasoningText, "text")
            }
            "response.reasoning_text.delta" if self.dialect == ResponsesDialect::Deepseek => {
                self.text_delta(&value, &kind, TextChannel::Thinking)
            }
            "response.reasoning_text.done" if self.dialect == ResponsesDialect::Deepseek => {
                self.text_done(&value, &kind, TextChannel::Thinking, "text")
            }
            "response.function_call_arguments.delta" => {
                self.function_arguments_delta(&value, false)
            }
            "response.function_call_arguments.done" => {
                self.function_arguments_delta(&value, true)
            }
            "response.output_text.annotation.added" if self.dialect.is_openai() => {
                self.annotation_added(&value)
            }
            "response.completed" | "response.incomplete" | "response.failed" => {
                let response = value
                    .get("response")
                    .filter(|response| response.is_object())
                    .cloned()
                    .ok_or_else(|| {
                        external(format!(
                            "{} returned {kind} without a response object",
                            self.provider_id
                        ))
                    })?;
                self.record_identity(&response)?;
                let expected_status = match kind.as_str() {
                    "response.completed" => "completed",
                    "response.incomplete" => "incomplete",
                    _ => "failed",
                };
                self.context_overflow = kind == "response.failed"
                    && event.data.len() <= 8 * 1024
                    && response.get("status").and_then(Value::as_str) == Some("failed")
                    && response.get("id").and_then(Value::as_str).is_some_and(|id| !id.is_empty())
                    && response.get("output").and_then(Value::as_array).is_some()
                    && crate::transport::structured_context_overflow(&value, false);
                let mut parsed = parse_terminal_response(
                    &self.provider_id,
                    self.dialect,
                    &self.credential,
                    self.native_secrets.as_ref().map(|v| v.iter().map(String::as_str).collect::<Vec<_>>()).as_deref(),
                    self.continuation.as_ref(),
                    response.clone(),
                    Some(expected_status),
                    Some(&self.items),
                )?;
                self.verify_stream_items(
                    &response,
                    &parsed.output_items,
                    expected_status == "completed",
                )?;
                self.adopt_terminal_sources(&parsed.output_items)?;
                let deltas = self.drain_buffered_deltas();
                if !self.buffered_deltas.is_empty() {
                    return Err(external(format!(
                        "{} Responses terminal left ordered deltas unresolved",
                        self.provider_id
                    )));
                }
                if !parsed.response.extra.contains_key("id") {
                    if let Some(id) = &self.response_id {
                        parsed
                            .response
                            .extra
                            .insert("id".to_string(), Value::String(id.clone()));
                    }
                }
                if !parsed.response.extra.contains_key("model") {
                    if let Some(model) = &self.model {
                        parsed
                            .response
                            .extra
                            .insert("model".to_string(), Value::String(model.clone()));
                    }
                }
                self.terminal_seen = true;
                self.terminal_completed = kind == "response.completed";
                self.terminal_response = Some(parsed.response);
                Ok(Assembled {
                    deltas,
                    terminal_received: true,
                    ..Assembled::default()
                })
            }
            other => Err(external(format!(
                "{} returned unsupported {:#?} Responses SSE event '{other}'",
                self.provider_id, self.dialect
            ))),
        }
    }
}

impl ResponsesAssembler {
    fn annotation_added(&mut self, value: &Value) -> CoreResult<Assembled> {
        let item_id = required_nonempty_string(
            &self.provider_id,
            value,
            "item_id",
            "OpenAI output-text annotation event",
        )?;
        let index = self.output_index(value, true)?;
        let output_index = self.ensure_item(Some(item_id), index, Some("message"))?;
        let annotation = value
            .get("annotation")
            .filter(|annotation| annotation.is_object())
            .ok_or_else(|| {
                external(format!(
                    "{} returned output-text annotation event without an annotation object",
                    self.provider_id
                ))
            })?;
        let _ = self.items.get(&output_index).expect("inserted Responses item");
        let _ = annotation;
        Ok(Assembled::default())
    }
}
#[cfg(test)]
mod prompt_cache_tests {
    use super::*;
    use crate::sse::SseDecoder;
    use rcode_protocol::SessionPromptCache;

    const PROVIDER_ID: &str = "responses-prompt-cache-test";

    fn provider(
        dialect: ResponsesDialect,
        base_url: &str,
        explicit_writes: Option<bool>,
    ) -> ResponsesProvider {
        let client = ObservedHttpClient::build(crate::USER_AGENT)
            .expect("build test HTTP client");
        let settings = ProviderSettings {
            base_url: base_url.to_string(),
            api_key: Some(crate::config::ApiKeySource::Secret(
                secrecy::SecretString::from("responses-cache-test-key".to_string()),
            )),
            native_tool_append: false,
            ..ProviderSettings::default()
        };
        let cache = explicit_writes.map(|explicit_writes| PromptCacheConfig {
            scope: "cache-test-account".to_string(),
            explicit_writes,
        });
        let control_endpoint = match dialect {
            ResponsesDialect::Openai => Some(("api.openai.com", "/v1/responses")),
            ResponsesDialect::Deepseek => None,
        };
        let wire = WireClient::new(
            client,
            PROVIDER_ID.to_string(),
            settings,
            &["responses"],
            &[],
            AuthStyle::Bearer,
            Arc::new(crate::config::SystemEnv),
        )
        .expect("build test Responses wire")
        .with_prompt_cache_for_test(cache, control_endpoint, false)
        .expect("configure test prompt-cache route");
        ResponsesProvider {
            wire,
            dialect,
            binding: NativeBinding::new(
                dialect.native_continuation_dialect(),
                None,
                None,
            )
            .expect("build test native binding"),
            thinking_source: crate::ThinkingSource::LiveFirst,
            native_tool_append: false,
        }
    }

    fn native_capability(provider: &ResponsesProvider) -> NativeContinuationCapability {
        provider
            .binding
            .current(&provider.wire)
            .expect("resolve test native capability")
    }

    fn request(model: &str, messages: Vec<DialogMessage>) -> LlmRequest {
        LlmRequest {
            provider: PROVIDER_ID.to_string(),
            model: model.to_string(),
            system_prompt: Some("Follow the instructions.".to_string()),
            messages,
            tools: Vec::new(),
            temperature: Some(0.2),
            max_tokens: Some(64),
            timeout_ms: Some(5_000),
            streaming_timeout_ms: None,
            max_retries: Some(0),
            thinking_level: None,
            extra: Map::new(),
            native_tool_appends: Vec::new(),
        }
    }
    #[test]
    fn image_inputs_preserve_tool_pairing() {
        let mut user = DialogMessage::user("look", 1);
        user.extra.insert(rcode_protocol::IMAGE_ATTACHMENTS_KEY.to_string(), json!({
            "version": 1, "images": [{"mime_type": "image/png", "data_base64": "YWJj"}]
        }));
        let mut tool = DialogMessage::tool_result(&rcode_protocol::ToolCallResult {
            call_id: "call".into(), name: "read".into(), output: "done".into(),
            is_error: false, truncated: false, images: Vec::new(),
        }, 3);
        tool.extra.insert(rcode_protocol::IMAGE_ATTACHMENTS_KEY.to_string(), json!({
            "version": 1, "images": [{"mime_type": "image/jpeg", "data_base64": "ZGVm"}]
        }));
        let call = rcode_protocol::ToolCallRequest { id: "call".into(), name: "read".into(), arguments: Map::new() };
        let req = request("model", vec![user, DialogMessage::assistant("", vec![call], 2), tool]);
        let input = super::build_input(PROVIDER_ID, super::ResponsesDialect::Openai, &req, None).unwrap();
        assert_eq!(input[0]["content"][1]["image_url"], "data:image/png;base64,YWJj");
        assert_eq!(input[2]["type"], "function_call_output");
        assert_eq!(input[2]["call_id"], "call");
        assert_eq!(input[3]["content"][1]["image_url"], "data:image/jpeg;base64,ZGVm");
    }


    fn record(candidate: &PromptCacheCandidate) -> SessionPromptCache {
        SessionPromptCache {
            version: candidate.version,
            binding: candidate.binding.clone(),
            strategy: candidate.strategy.clone(),
            usage: None,
        }
    }

    fn affinity(body: &Value) -> &str {
        body["prompt_cache_key"]
            .as_str()
            .expect("OpenAI affinity key")
    }

    #[test]
    fn prompt_cache_key_is_model_neutral_and_preserves_the_serialized_body() {
        let provider = provider(
            ResponsesDialect::Openai,
            "https://api.openai.com/v1",
            Some(false),
        );
        let req = request(
            "future-model-with-no-local-capability-entry",
            vec![
                DialogMessage::user("first", 1),
                DialogMessage::assistant("reply", Vec::new(), 2),
                DialogMessage::user("current", 3),
            ],
        );
        let native = native_capability(&provider);
        let ordinary = provider
            .prepare_request(&req, false, None, &native)
            .expect("serialize ordinary Responses request");
        let prepared = provider
            .prepare_request(
                &req,
                false,
                Some(&PromptCacheContext::new(Vec::new(), [1; 32])),
                &native,
            )
            .expect("serialize affinity-enabled Responses request");

        let key = affinity(&prepared.body);
        assert_eq!(key.len(), 64);
        assert!(key.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
        assert!(!key.contains(&req.model));
        assert_eq!(prepared.body["store"], json!(false));
        assert!(prepared.body.get("previous_response_id").is_none());
        assert!(prepared.body.get("conversation").is_none());
        assert!(prepared.body.get("prompt_cache_options").is_none());
        assert!(!prepared.body.to_string().contains("prompt_cache_breakpoint"));
        assert_eq!(prepared.body["input"][0]["content"], json!("first"));
        assert_eq!(prepared.body["input"][2]["content"], json!("current"));
        assert!(matches!(prepared.redirect_mode, RedirectMode::Disabled));
        assert!(matches!(
            prepared
                .candidate
                .expect("arbitrary model on verified route yields a candidate")
                .strategy,
            PromptCacheStrategy::OpenaiResponses { .. }
        ));

        let mut cache_free = prepared.body;
        cache_free
            .as_object_mut()
            .expect("Responses body object")
            .remove("prompt_cache_key");
        assert_eq!(cache_free.to_string(), ordinary.body.to_string());
    }

    #[test]
    fn openai_explicit_write_policy_adds_no_breakpoint_or_ttl_controls() {
        let provider = provider(
            ResponsesDialect::Openai,
            "https://api.openai.com/v1",
            Some(true),
        );
        let req = request("future-model", vec![DialogMessage::user("question", 1)]);
        let native = native_capability(&provider);
        let ordinary = provider
            .prepare_request(&req, false, None, &native)
            .expect("serialize ordinary request");
        let prepared = provider
            .prepare_request(
                &req,
                false,
                Some(&PromptCacheContext::new(Vec::new(), [10; 32])),
                &native,
            )
            .expect("serialize affinity-enabled request");
        assert!(prepared.body.get("prompt_cache_options").is_none());
        assert!(!prepared.body.to_string().contains("prompt_cache_breakpoint"));
        let mut cache_free = prepared.body;
        cache_free
            .as_object_mut()
            .expect("Responses body object")
            .remove("prompt_cache_key");
        assert_eq!(cache_free.to_string(), ordinary.body.to_string());
    }

    #[test]
    fn prompt_cache_affinity_reuses_only_a_valid_matching_binding() {
        let provider = provider(
            ResponsesDialect::Openai,
            "https://api.openai.com/v1",
            Some(false),
        );
        let req = request(
            "future-model-a",
            vec![DialogMessage::user("question", 1)],
        );
        let native = native_capability(&provider);
        let first = provider
            .prepare_request(
                &req,
                false,
                Some(&PromptCacheContext::new(Vec::new(), [2; 32])),
                &native,
            )
            .expect("serialize initial request");
        let first_candidate = first.candidate.expect("initial candidate");
        let persisted = record(&first_candidate);
        let first_key = affinity(&first.body).to_owned();

        let matching = provider
            .prepare_request(
                &req,
                false,
                Some(&PromptCacheContext::new(vec![persisted.clone()], [3; 32])),
                &native,
            )
            .expect("reuse matching record");
        assert_eq!(affinity(&matching.body), first_key);

        let mut wrong_binding = persisted.clone();
        wrong_binding.binding.digest = "f".repeat(64);
        wrong_binding.strategy = PromptCacheStrategy::OpenaiResponses {
            affinity: "a".repeat(64),
        };
        let mismatched = provider
            .prepare_request(
                &req,
                false,
                Some(&PromptCacheContext::new(vec![wrong_binding], [4; 32])),
                &native,
            )
            .expect("ignore mismatched record");
        assert_ne!(affinity(&mismatched.body), "a".repeat(64));
        assert_ne!(affinity(&mismatched.body), first_key);

        let changed_model = request(
            "future-model-b",
            vec![DialogMessage::user("question", 1)],
        );
        let changed_model_same_seed = provider
            .prepare_request(
                &changed_model,
                false,
                Some(&PromptCacheContext::new(Vec::new(), [2; 32])),
                &native,
            )
            .expect("derive model-neutral affinity with the same seed");
        assert_eq!(affinity(&changed_model_same_seed.body), first_key);

        let changed_model_fresh = provider
            .prepare_request(
                &changed_model,
                false,
                Some(&PromptCacheContext::new(Vec::new(), [4; 32])),
                &native,
            )
            .expect("derive a fresh affinity for the changed model");
        let changed_model_fresh_key = affinity(&changed_model_fresh.body).to_owned();
        let changed_model_with_old_record = provider
            .prepare_request(
                &changed_model,
                false,
                Some(&PromptCacheContext::new(vec![persisted], [4; 32])),
                &native,
            )
            .expect("reject a record bound to the previous model");
        assert_eq!(
            affinity(&changed_model_with_old_record.body),
            changed_model_fresh_key
        );
        assert_ne!(changed_model_fresh_key, first_key);
        assert_ne!(
            changed_model_with_old_record
                .candidate
                .expect("changed model remains eligible")
                .binding
                .digest,
            first_candidate.binding.digest
        );
    }

    #[test]
    fn prompt_cache_is_suppressed_for_unverified_openai_routes() {
        let context = PromptCacheContext::new(Vec::new(), [5; 32]);
        for endpoint in ["https://proxy.example/v1", "https://api.openai.com/v1?key=x"] {
            let provider = provider(ResponsesDialect::Openai, endpoint, Some(false));
            let req = request("future-model", vec![DialogMessage::user("question", 1)]);
            let native = native_capability(&provider);
            let ordinary = provider
                .prepare_request(&req, false, None, &native)
                .expect("serialize ordinary request");
            let prepared = provider
                .prepare_request(&req, false, Some(&context), &native)
                .expect("serialize request for unsupported route");
            assert!(prepared.candidate.is_none());
            assert!(prepared.body.get("prompt_cache_key").is_none());
            assert!(matches!(prepared.redirect_mode, RedirectMode::Normal));
            assert_eq!(prepared.body, ordinary.body);
        }
    }

    #[test]
    fn prompt_cache_deepseek_observation_never_adds_openai_controls() {
        let provider = provider(
            ResponsesDialect::Deepseek,
            "https://api.deepseek.com",
            Some(true),
        );
        let req = request(
            "deepseek-chat",
            vec![DialogMessage::user("question", 1)],
        );
        let native = native_capability(&provider);
        let prepared = provider
            .prepare_request(
                &req,
                false,
                Some(&PromptCacheContext::new(Vec::new(), [6; 32])),
                &native,
            )
            .expect("serialize DeepSeek request");
        assert!(matches!(
            prepared.candidate.expect("implicit observation candidate").strategy,
            PromptCacheStrategy::Implicit
        ));
        assert!(prepared.body.get("prompt_cache_key").is_none());
        assert!(prepared.body.get("prompt_cache_options").is_none());
        assert!(!prepared.body.to_string().contains("prompt_cache_breakpoint"));
        assert!(prepared.body.get("store").is_none());
        assert!(prepared.body.get("previous_response_id").is_none());
        assert!(matches!(prepared.redirect_mode, RedirectMode::Normal));
    }

    fn stream_candidate(dialect: ResponsesDialect) -> PromptCacheCandidate {
        PromptCacheCandidate {
            version: PROMPT_CACHE_VERSION,
            binding: PromptCacheBinding {
                version: PROMPT_CACHE_VERSION,
                digest: "b".repeat(64),
            },
            strategy: match dialect {
                ResponsesDialect::Openai => PromptCacheStrategy::OpenaiResponses {
                    affinity: "a".repeat(64),
                },
                ResponsesDialect::Deepseek => PromptCacheStrategy::Implicit,
            },
        }
    }

    fn terminal_fixture() -> Value {
        json!({
            "id": "resp_fixture",
            "object": "response",
            "status": "completed",
            "model": "gpt-test",
            "output": [{
                "id": "msg_fixture",
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "Fixture answer."}],
            }],
            "usage": {"input_tokens": 12, "output_tokens": 3},
        })
    }

    fn response_event(kind: &str, response: Value) -> SseEvent {
        let mut value = json!({"response": response});
        value["type"] = json!(kind);
        SseEvent {
            event: Some(kind.to_string()),
            data: value.to_string(),
        }
    }

    fn created_event() -> SseEvent {
        response_event(
            "response.created",
            json!({
                "id": "resp_fixture",
                "model": "gpt-test",
                "status": "in_progress",
                "output": [],
            }),
        )
    }

    fn completed_event() -> SseEvent {
        response_event("response.completed", terminal_fixture())
    }

    fn done_event() -> SseEvent {
        SseEvent {
            event: None,
            data: "[DONE]".to_string(),
        }
    }

    fn wire_frame(kind: &str, mut payload: Value) -> String {
        payload["type"] = json!(kind);
        format!("event: {kind}\ndata: {payload}\n\n")
    }

    fn assembler(
        dialect: ResponsesDialect,
        approval: Option<PromptCacheStreamApproval>,
    ) -> ResponsesAssembler {
        ResponsesAssembler::new(
            PROVIDER_ID.to_string(),
            dialect,
            crate::ThinkingSource::LiveFirst,
            test_dispatch_credential(PROVIDER_ID),
            None,
            approval,
        )
    }

    #[test]
    fn openai_first_party_fixture_defers_completion_and_approves_only_at_eof() {
        for include_done in [false, true] {
            let (candidate, approval) =
                PromptCacheStreamCandidate::deferred(stream_candidate(ResponsesDialect::Openai));
            let mut assembler = assembler(ResponsesDialect::Openai, Some(approval));
            let mut decoder = SseDecoder::new();
            let mut body = format!(
                "{}{}",
                wire_frame(
                    "response.created",
                    json!({"response": {
                        "id": "resp_fixture",
                        "model": "gpt-test",
                        "status": "in_progress",
                        "output": [],
                    }}),
                ),
                wire_frame(
                    "response.completed",
                    json!({"response": terminal_fixture()}),
                ),
            );
            if include_done {
                body.push_str("data: [DONE]\n\n");
            }
            for chunk in body.as_bytes().chunks(17) {
                for event in decoder.push(chunk).expect("decode fixture chunk") {
                    let assembled = assembler.handle(event).expect("assemble fixture event");
                    assert!(assembled.completed.is_none());
                }
            }
            decoder.finish().expect("fixture reaches clean HTTP EOF");
            let assembled = assembler.on_eof().expect("validate fixture at EOF");
            assert_eq!(
                assembled.completed.expect("terminal response").message.content,
                "Fixture answer."
            );
            assert!(candidate.into_approved().is_some());
        }
    }

    #[test]
    fn deepseek_responses_approve_implicit_candidates_only_after_clean_eof() {
        let (candidate, approval) =
            PromptCacheStreamCandidate::deferred(stream_candidate(ResponsesDialect::Deepseek));
        let mut assembler = assembler(ResponsesDialect::Deepseek, Some(approval));
        let mut decoder = SseDecoder::new();
        let body = format!(
            "{}{}",
            wire_frame(
                "response.created",
                json!({"response": {
                    "id": "resp_fixture",
                    "model": "gpt-test",
                    "status": "in_progress",
                    "output": [],
                }}),
            ),
            wire_frame(
                "response.completed",
                json!({"response": terminal_fixture()}),
            ),
        );
        for chunk in body.as_bytes().chunks(11) {
            for event in decoder.push(chunk).expect("decode DeepSeek fixture chunk") {
                assert!(assembler
                    .handle(event)
                    .expect("assemble DeepSeek fixture event")
                    .completed
                    .is_none());
            }
        }
        decoder.finish().expect("DeepSeek fixture reaches clean EOF");
        let assembled = assembler.on_eof().expect("approve after valid EOF");
        assert_eq!(
            assembled.completed.expect("terminal response").message.content,
            "Fixture answer."
        );
        assert!(matches!(
            candidate.into_approved().expect("approved DeepSeek candidate").strategy,
            PromptCacheStrategy::Implicit
        ));
    }

    #[test]
    fn incomplete_max_tokens_streams_complete_without_approving_candidates() {
        for dialect in [ResponsesDialect::Openai, ResponsesDialect::Deepseek] {
            let (candidate, approval) =
                PromptCacheStreamCandidate::deferred(stream_candidate(dialect));
            let mut response = terminal_fixture();
            response["status"] = json!("incomplete");
            response["incomplete_details"] = json!({"reason": "max_output_tokens"});
            let mut assembler = assembler(dialect, Some(approval));
            let mut decoder = SseDecoder::new();
            let frame = wire_frame(
                "response.incomplete",
                json!({"response": response}),
            );
            for event in decoder.push(frame.as_bytes()).expect("decode incomplete fixture") {
                assert!(assembler
                    .handle(event)
                    .expect("accept max-token incomplete terminal")
                    .completed
                    .is_none());
            }
            decoder.finish().expect("incomplete fixture reaches clean EOF");
            let assembled = assembler.on_eof().expect("finish incomplete response");
            assert_eq!(
                assembled.completed.expect("incomplete response").finish_reason,
                rcode_protocol::FinishReason::MaxTokens
            );
            assert!(candidate.into_approved().is_none());
        }
    }


    #[test]
    fn responses_reject_preterminal_duplicate_and_cross_dialect_sentinels() {
        let invalid_sequences = [
            (
                ResponsesDialect::Openai,
                vec![done_event()],
            ),
            (
                ResponsesDialect::Openai,
                vec![completed_event(), done_event(), done_event()],
            ),
            (
                ResponsesDialect::Openai,
                vec![completed_event(), created_event()],
            ),
            (
                ResponsesDialect::Deepseek,
                vec![completed_event(), done_event()],
            ),
        ];
        for (dialect, events) in invalid_sequences {
            let (candidate, approval) =
                PromptCacheStreamCandidate::deferred(stream_candidate(dialect));
            let mut assembler = assembler(dialect, Some(approval));
            let mut rejected = false;
            for event in events {
                if assembler.handle(event).is_err() {
                    rejected = true;
                    break;
                }
            }
            assert!(rejected, "invalid {dialect:?} sentinel sequence was accepted");
            assert!(candidate.into_approved().is_none());
        }
    }

    #[test]
    fn duplicate_terminal_events_fail_in_same_and_later_chunks() {
        let terminal = wire_frame(
            "response.completed",
            json!({"response": terminal_fixture()}),
        );
        for same_chunk in [false, true] {
            let chunks = if same_chunk {
                vec![format!("{terminal}{terminal}")]
            } else {
                vec![terminal.clone(), terminal.clone()]
            };
            let mut decoder = SseDecoder::new();
            let mut assembler = assembler(ResponsesDialect::Openai, None);
            let mut rejected = false;
            for chunk in chunks {
                for event in decoder.push(chunk.as_bytes()).expect("decode terminal chunk") {
                    if assembler.handle(event).is_err() {
                        rejected = true;
                        break;
                    }
                }
                if rejected {
                    break;
                }
            }
            assert!(rejected, "duplicate terminal was accepted: same_chunk={same_chunk}");
        }
    }

    #[test]
    fn malformed_partial_tail_preserves_progress_and_withholds_approval() {
        let (candidate, approval) =
            PromptCacheStreamCandidate::deferred(stream_candidate(ResponsesDialect::Openai));
        let mut assembler = assembler(ResponsesDialect::Openai, Some(approval));
        let mut decoder = SseDecoder::new();
        let head = format!(
            "{}{}{}",
            wire_frame(
                "response.created",
                json!({"response": {
                    "id": "resp_fixture",
                    "model": "gpt-test",
                    "status": "in_progress",
                    "output": [],
                }}),
            ),
            wire_frame(
                "response.output_item.added",
                json!({"output_index": 0, "item": {
                    "id": "msg_fixture",
                    "type": "message",
                    "status": "in_progress",
                    "role": "assistant",
                    "content": [],
                }}),
            ),
            wire_frame(
                "response.output_text.delta",
                json!({
                    "item_id": "msg_fixture",
                    "output_index": 0,
                    "content_index": 0,
                    "delta": "Fixture answer.",
                }),
            ),
        );
        let mut progress = Vec::new();
        for event in decoder.push(head.as_bytes()).expect("decode progress chunk") {
            progress.extend(assembler.handle(event).expect("assemble progress").deltas);
        }
        assert_eq!(progress.len(), 1);
        assert!(matches!(
            progress.pop().expect("text progress"),
            AssembledDelta::Text(text) if text == "Fixture answer."
        ));

        let terminal = wire_frame(
            "response.completed",
            json!({"response": terminal_fixture()}),
        );
        for event in decoder
            .push(terminal.as_bytes())
            .expect("decode later terminal chunk")
        {
            assert!(assembler.handle(event).expect("assemble terminal").completed.is_none());
        }
        assert!(decoder.push(b"data: [DONE").expect("buffer partial tail").is_empty());
        assert!(decoder.finish().is_err());
        assert!(candidate.into_approved().is_none());
    }

    #[test]
    fn invalid_utf8_comment_after_terminal_withholds_approval() {
        let (candidate, approval) =
            PromptCacheStreamCandidate::deferred(stream_candidate(ResponsesDialect::Openai));
        let mut assembler = assembler(ResponsesDialect::Openai, Some(approval));
        let mut decoder = SseDecoder::new();
        let mut body = wire_frame(
            "response.completed",
            json!({"response": terminal_fixture()}),
        )
        .into_bytes();
        body.extend_from_slice(b":\xff\n");

        let (events, error) = decoder.push_preserving_complete_frames(&body);
        assert_eq!(events.len(), 1);
        assert!(error.is_some());
        for event in events {
            assert!(assembler
                .handle(event)
                .expect("assemble valid terminal before invalid comment")
                .completed
                .is_none());
        }
        decoder.finish().expect("comment line ends cleanly at EOF");
        assert!(candidate.into_approved().is_none());
    }
}
#[cfg(test)]
mod indexed_state_tests {
    use super::*;

    const PROVIDER_ID: &str = "responses-indexed-state-test";

    fn assembler() -> ResponsesAssembler {
        ResponsesAssembler::new(
            PROVIDER_ID.to_string(),
            ResponsesDialect::Openai,
            crate::ThinkingSource::LiveFirst,
            test_dispatch_credential(PROVIDER_ID),
            None,
            None,
        )
    }

    fn handle(
        assembler: &mut ResponsesAssembler,
        kind: &str,
        mut payload: Value,
    ) -> Assembled {
        payload["type"] = json!(kind);
        assembler
            .handle(SseEvent {
                event: Some(kind.to_string()),
                data: payload.to_string(),
            })
            .expect("assemble Responses event")
    }

    #[test]
    fn validated_terminal_frame_is_the_only_deferred_terminal_marker() {
        let mut assembler = assembler();
        let progress = handle(
            &mut assembler,
            "response.created",
            json!({"response": {
                "id": "resp",
                "status": "in_progress",
                "output": [],
            }}),
        );
        assert!(!progress.terminal_received);

        let terminal = handle(
            &mut assembler,
            "response.completed",
            json!({"response": {
                "id": "resp",
                "status": "completed",
                "output": [],
            }}),
        );
        assert!(terminal.terminal_received);

        let sentinel = assembler
            .handle(SseEvent {
                event: None,
                data: "[DONE]".to_string(),
            })
            .expect("accept optional OpenAI sentinel");
        assert!(!sentinel.terminal_received);

        let completed = assembler.on_eof().expect("complete after clean EOF");
        assert!(!completed.terminal_received);
        assert!(completed.completed.is_some());
    }

    #[test]
    fn indexed_initial_content_and_deltas_match_the_terminal_snapshot() {
        let mut assembler = assembler();
        let initial_item = json!({
            "id": "msg",
            "type": "message",
            "status": "in_progress",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "initial"}],
        });
        handle(
            &mut assembler,
            "response.output_item.added",
            json!({"output_index": 0, "item": initial_item.clone()}),
        );
        handle(
            &mut assembler,
            "response.content_part.added",
            json!({
                "item_id": "msg",
                "output_index": 0,
                "content_index": 0,
                "part": {"type": "output_text", "text": "initial"},
            }),
        );
        handle(
            &mut assembler,
            "response.output_item.added",
            json!({"output_index": 0, "item": initial_item}),
        );
        handle(
            &mut assembler,
            "response.output_text.delta",
            json!({
                "item_id": "msg",
                "output_index": 0,
                "content_index": 0,
                "delta": " append",
            }),
        );

        let final_item = json!({
            "id": "msg",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "initial append"}],
        });
        handle(
            &mut assembler,
            "response.output_text.done",
            json!({
                "item_id": "msg",
                "output_index": 0,
                "content_index": 0,
                "text": "initial append",
            }),
        );
        handle(
            &mut assembler,
            "response.content_part.done",
            json!({
                "item_id": "msg",
                "output_index": 0,
                "content_index": 0,
                "part": {"type": "output_text", "text": "initial append"},
            }),
        );
        handle(
            &mut assembler,
            "response.output_item.done",
            json!({"output_index": 0, "item": final_item.clone()}),
        );
        handle(
            &mut assembler,
            "response.completed",
            json!({"response": {
                "id": "resp",
                "status": "completed",
                "output": [final_item],
            }}),
        );
        assert_eq!(
            assembler
                .on_eof()
                .expect("validate terminal output")
                .completed
                .expect("completed response")
                .message
                .content,
            "initial append"
        );
    }

    #[test]
    fn parent_item_snapshot_does_not_constrain_terminal_content() {
        let mut assembler = assembler();
        handle(
            &mut assembler,
            "response.output_item.added",
            json!({
                "output_index": 0,
                "item": {
                    "id": "msg",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "x"}],
                },
            }),
        );
        handle(
            &mut assembler,
            "response.completed",
            json!({
                "response": {
                    "id": "resp",
                    "status": "completed",
                    "output": [{
                        "id": "msg",
                        "type": "message",
                        "status": "completed",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "xy"}],
                    }],
                },
            }),
        );
        assert_eq!(
            assembler
                .on_eof()
                .expect("parent snapshot is not indexed output")
                .completed
                .expect("completed response")
                .message
                .content,
            "xy"
        );
    }

    #[test]
    fn repeated_parent_item_after_done_remains_valid() {
        let mut assembler = assembler();
        let item = json!({
            "id": "msg",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "snapshot"}],
        });
        handle(
            &mut assembler,
            "response.output_item.added",
            json!({"output_index": 0, "item": item.clone()}),
        );
        handle(
            &mut assembler,
            "response.output_item.done",
            json!({"output_index": 0, "item": item.clone()}),
        );
        handle(
            &mut assembler,
            "response.output_item.added",
            json!({"output_index": 0, "item": item.clone()}),
        );
        handle(
            &mut assembler,
            "response.completed",
            json!({
                "response": {
                    "id": "resp",
                    "status": "completed",
                    "output": [item],
                },
            }),
        );
        assert_eq!(
            assembler
                .on_eof()
                .expect("validate repeated parent item")
                .completed
                .expect("completed response")
                .message
                .content,
            "snapshot"
        );
    }

    #[test]
    fn accepts_identity_only_announcement_then_validates_real_delta() {
        let mut assembler = assembler();
        handle(
            &mut assembler,
            "response.output_item.added",
            json!({
                "output_index": 0,
                "item": {
                    "id": "msg",
                    "type": "message",
                    "status": "in_progress",
                    "role": "assistant",
                },
            }),
        );
        handle(
            &mut assembler,
            "response.output_text.delta",
            json!({
                "item_id": "msg",
                "output_index": 0,
                "content_index": 0,
                "delta": "genuine output",
            }),
        );

        let terminal_item = json!({
            "id": "msg",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "genuine output"}],
        });
        handle(
            &mut assembler,
            "response.output_text.done",
            json!({
                "item_id": "msg",
                "output_index": 0,
                "content_index": 0,
                "text": "genuine output",
            }),
        );
        handle(
            &mut assembler,
            "response.output_item.done",
            json!({"output_index": 0, "item": terminal_item.clone()}),
        );
        handle(
            &mut assembler,
            "response.completed",
            json!({
                "response": {
                    "id": "resp",
                    "status": "completed",
                    "output": [terminal_item],
                },
            }),
        );
        assert_eq!(
            assembler
                .on_eof()
                .expect("validate identity-only item continuation")
                .completed
                .expect("completed response")
                .message
                .content,
            "genuine output"
        );
    }

    #[test]
    fn content_part_replay_after_text_done_preserves_indexed_output() {
        let mut assembler = assembler();
        handle(
            &mut assembler,
            "response.output_text.done",
            json!({
                "item_id": "msg",
                "output_index": 0,
                "content_index": 1,
                "text": "B",
            }),
        );
        handle(
            &mut assembler,
            "response.output_text.delta",
            json!({
                "item_id": "msg",
                "output_index": 0,
                "content_index": 0,
                "delta": "A",
            }),
        );
        handle(
            &mut assembler,
            "response.content_part.added",
            json!({
                "item_id": "msg",
                "output_index": 0,
                "content_index": 1,
                "part": {"type": "output_text", "text": "B"},
            }),
        );
        handle(
            &mut assembler,
            "response.completed",
            json!({
                "response": {
                    "id": "resp",
                    "status": "completed",
                    "output": [{
                        "id": "msg",
                        "type": "message",
                        "status": "completed",
                        "role": "assistant",
                        "content": [
                            {"type": "output_text", "text": "A"},
                            {"type": "output_text", "text": "B"},
                        ],
                    }],
                },
            }),
        );
        assert_eq!(
            assembler
                .on_eof()
                .expect("validate indexed done-part replay")
                .completed
                .expect("completed response")
                .message
                .content,
            "AB"
        );
    }

    #[test]
    fn output_item_done_ignores_benign_wire_shape_differences_against_terminal() {
        // Spec: LLM-API-03
        let mut assembler = assembler();
        handle(
            &mut assembler,
            "response.reasoning_text.delta",
            json!({
                "item_id": "rs_1",
                "output_index": 0,
                "content_index": 0,
                "delta": "Let's read mcp://index.",
            }),
        );
        handle(
            &mut assembler,
            "response.output_item.done",
            json!({
                "output_index": 0,
                "item": {
                    "id": "rs_1",
                    "type": "reasoning",
                    "status": "in_progress",
                    "content": [{"type": "reasoning_text", "text": "Let's read mcp://index."}],
                    "encrypted_content": null,
                },
            }),
        );
        handle(
            &mut assembler,
            "response.output_item.done",
            json!({
                "output_index": 1,
                "item": {
                    "id": "msg_1",
                    "type": "message",
                    "role": "assistant",
                    "status": "in_progress",
                    "content": [{"type": "output_text", "text": "Checking MCP."}],
                },
            }),
        );
        handle(
            &mut assembler,
            "response.completed",
            json!({
                "response": {
                    "id": "resp",
                    "status": "completed",
                    "output": [
                        {
                            "id": "rs_1",
                            "type": "reasoning",
                            "status": "completed",
                            "summary": [],
                            "content": [{"type": "reasoning_text", "text": "Let's read mcp://index."}],
                            "encrypted_content": "opaque-terminal-token",
                        },
                        {
                            "id": "msg_1",
                            "type": "message",
                            "role": "assistant",
                            "status": "completed",
                            "phase": "commentary",
                            "content": [{
                                "type": "output_text",
                                "text": "Checking MCP.",
                                "annotations": [],
                                "logprobs": [],
                            }],
                        },
                    ],
                },
            }),
        );
        let response = assembler
            .on_eof()
            .expect("benign wire differences must not fail terminal validation")
            .completed
            .expect("completed response");
        assert_eq!(response.message.content, "Checking MCP.");
        assert_eq!(
            response.extra.get("thinking").and_then(Value::as_str),
            Some("Let's read mcp://index.")
        );
    }

    #[test]
    fn output_item_done_rejects_semantic_disagreements_with_specific_reason() {
        // Spec: LLM-API-03
        let cases = [
            (
                "reasoning summary",
                json!({
                    "id": "rs_1",
                    "type": "reasoning",
                    "summary": [{"type": "summary_text", "text": "plan A"}],
                }),
                json!({
                    "id": "rs_1",
                    "type": "reasoning",
                    "summary": [{"type": "summary_text", "text": "plan B"}],
                }),
            ),
            (
                "reasoning text",
                json!({
                    "id": "rs_1",
                    "type": "reasoning",
                    "content": [{"type": "reasoning_text", "text": "thought A"}],
                }),
                json!({
                    "id": "rs_1",
                    "type": "reasoning",
                    "content": [{"type": "reasoning_text", "text": "thought B"}],
                }),
            ),
            (
                "encrypted_content",
                json!({
                    "id": "rs_1",
                    "type": "reasoning",
                    "encrypted_content": "secret-blob-A",
                }),
                json!({
                    "id": "rs_1",
                    "type": "reasoning",
                    "encrypted_content": "secret-blob-B",
                }),
            ),
            (
                "message content",
                json!({
                    "id": "msg_1",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "hello"}],
                }),
                json!({
                    "id": "msg_1",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "goodbye"}],
                }),
            ),
            (
                "message content part types",
                json!({
                    "id": "msg_1",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "same"}],
                }),
                json!({
                    "id": "msg_1",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "refusal", "refusal": "same"}],
                }),
            ),
        ];

        for (expected_reason, done_item, terminal_item) in cases {
            let mut assembler = assembler();
            handle(
                &mut assembler,
                "response.output_item.done",
                json!({"output_index": 0, "item": done_item}),
            );
            let error = assembler
                .handle(SseEvent {
                    event: Some("response.completed".to_string()),
                    data: json!({
                        "response": {
                            "id": "resp",
                            "status": "completed",
                            "output": [terminal_item],
                        },
                    })
                    .to_string(),
                })
                .err()
                .expect("semantic mismatch must fail")
                .to_string();
            assert!(
                error.contains(expected_reason),
                "expected '{expected_reason}' in error: {error}"
            );
            assert!(
                !error.contains("secret-blob-A") && !error.contains("secret-blob-B"),
                "error must not echo encrypted_content: {error}"
            );
        }
    }

    #[test]
    fn deepseek_output_item_done_accepts_empty_forms_and_rejects_text_conflict() {
        let mut ok_assembler = ResponsesAssembler::new(
            "deepseek".to_string(),
            ResponsesDialect::Deepseek,
            ThinkingSource::LiveFirst,
            test_dispatch_credential("deepseek"),
            None,
            None,
        );
        handle(
            &mut ok_assembler,
            "response.output_item.done",
            json!({
                "output_index": 0,
                "item": {"id": "rs_1", "type": "reasoning", "content": null},
            }),
        );
        handle(
            &mut ok_assembler,
            "response.completed",
            json!({
                "response": {
                    "id": "resp",
                    "status": "completed",
                    "output": [{"id": "rs_1", "type": "reasoning", "status": "completed", "content": ""}],
                },
            }),
        );
        assert!(ok_assembler.on_eof().expect("empty reasoning forms match").completed.is_some());

        let mut bad_assembler = ResponsesAssembler::new(
            "deepseek".to_string(),
            ResponsesDialect::Deepseek,
            ThinkingSource::LiveFirst,
            test_dispatch_credential("deepseek"),
            None,
            None,
        );
        handle(
            &mut bad_assembler,
            "response.output_item.done",
            json!({
                "output_index": 0,
                "item": {"id": "rs_1", "type": "reasoning", "content": "thought 1"},
            }),
        );
        let error = bad_assembler
            .handle(SseEvent {
                event: Some("response.completed".to_string()),
                data: json!({
                    "response": {
                        "id": "resp",
                        "status": "completed",
                        "output": [{"id": "rs_1", "type": "reasoning", "content": "thought 2"}],
                    },
                })
                .to_string(),
            })
            .err()
            .expect("conflicting DeepSeek reasoning must fail")
            .to_string();
        assert!(error.contains("reasoning content"), "unexpected error: {error}");
    }
}
#[cfg(test)]
mod model_listing_tests {
    use super::*;
    use crate::config::ApiKeySource;
    use crate::transport::model_listing_test_support;
    use rcode_core::ConfigDocument;
    use rcode_protocol::LlmProvider;
    use std::sync::Arc;

    #[tokio::test]
    async fn responses_dialects_list_models_without_inferred_capabilities() {
        for (provider_id, dialect) in [
            ("openai", ResponsesDialect::Openai),
            ("deepseek_responses", ResponsesDialect::Deepseek),
        ] {
            let (base_url, server) = model_listing_test_support::model_server(vec![
                r#"{"object":"list","data":[{"id":"responses-model","created":123,"owned_by":"vendor"}]}"#
                    .to_string(),
            ])
            .await;
            let provider = ResponsesProvider::with_client(
                ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
                provider_id,
                ProviderSettings {
                    base_url: format!("{base_url}?tenant=responses"),
                    api_key: Some(ApiKeySource::Secret(secrecy::SecretString::from(
                        "local-responses-key".to_string(),
                    ))),
                    default_timeout_ms: Some(1_000),
                    default_max_retries: Some(0),
                    native_tool_append: false,
                    ..ProviderSettings::default()
                },
                dialect,
                Arc::new(crate::config::SystemEnv),
                None,
                None,
            )
            .expect("build Responses provider");
            let scope = Scope::new_root(ConfigDocument::new());
            let models = provider
                .list_models(&scope)
                .await
                .expect("list Responses models")
                .expect("listing is supported");

            assert_eq!(models.len(), 1);
            assert_eq!(models[0].id, "responses-model");
            assert_eq!(models[0].context_window, None);
            assert_eq!(models[0].max_output_tokens, None);
            assert_eq!(models[0].thinking_levels, None);
            assert_eq!(models[0].vision, None);
            assert_eq!(models[0].tool_calling, None);

            let requests = server.await.expect("join local model server");
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].method, "GET");
            assert_eq!(requests[0].target, "/v1/models?tenant=responses");
            assert_eq!(
                requests[0].headers.get("authorization").map(String::as_str),
                Some("Bearer local-responses-key")
            );
        }
    }
}

#[cfg(test)]
mod native_tool_append_tests {
    use super::*;
    use crate::config::ThinkingSource;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{NativeToolAppend, ToolDefinition};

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

    fn provider(base_url: &str, dialect: ResponsesDialect, opted_in: bool) -> ResponsesProvider {
        let settings = ProviderSettings {
            base_url: base_url.to_string(),
            thinking_source: ThinkingSource::LiveFirst,
            native_tool_append: opted_in,
            native_context_scope: Some("responses-append-scope".to_string()),
            ..ProviderSettings::default()
        };
        ResponsesProvider::new("openai", settings, dialect, Arc::new(crate::config::SystemEnv))
            .expect("build Responses provider")
    }

    fn fixture_request() -> LlmRequest {
        let call = ToolCallRequest {
            id: "c1".to_string(),
            name: "base_tool".to_string(),
            arguments: Map::new(),
        };
        let result = rcode_protocol::ToolCallResult {
            call_id: "c1".to_string(),
            name: "base_tool".to_string(),
            output: "done".to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        };
        LlmRequest {
            provider: "openai".to_string(),
            model: "future-arbitrary-model".to_string(),
            system_prompt: Some("instructions".to_string()),
            messages: vec![
                DialogMessage::user("start", 1),
                DialogMessage::assistant("", vec![call], 2),
                DialogMessage::tool_result(&result, 3),
                DialogMessage::user("continue", 4),
            ],
            tools: vec![tool("base_tool")],
            native_tool_appends: vec![append(3, &["mcp_tool"], &[])],
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: None,
            extra: Map::new(),
        }
    }

    // Spec: LLM-ACC-19(b), LLM-ACC-19(d)
    #[test]
    fn openai_additional_tools_placement_and_replay() {
        let opted = provider("http://127.0.0.1:18091/custom", ResponsesDialect::Openai, true);
        for model in ["", "unknown-future-model"] {
            let cap = opted.native_tool_append_capability(model).expect("Some capability");
            assert_eq!(cap.dialect, NativeContinuationDialect::OpenaiResponses);
            assert_eq!(cap.endpoint, opted.wire.endpoint_str());
            assert!(!cap.supports_replace && !cap.supports_remove);
        }

        let req = fixture_request();
        let cap = opted.native_tool_append_capability(&req.model);
        let (body, _) = request_body(
            "openai",
            ResponsesDialect::Openai,
            &req,
            false,
            None,
            cap.as_ref(),
            opted.wire.endpoint_str(),
        )
        .expect("valid OpenAI append body");
        assert_eq!(body["store"], json!(false));
        assert!(body.get("previous_response_id").is_none());
        assert_eq!(body["tools"].as_array().unwrap().len(), 1);
        let input = body["input"].as_array().unwrap();
        let append_pos = input
            .iter()
            .position(|item| item["type"] == json!("additional_tools"))
            .expect("additional_tools item");
        assert_eq!(input[append_pos]["role"], json!("developer"));
        assert_eq!(input[append_pos - 1]["type"], json!("function_call_output"));
        assert_eq!(input[append_pos + 1]["role"], json!("user"));
        assert_eq!(input[append_pos]["tools"][0]["type"], json!("function"));
        assert_eq!(input[append_pos]["tools"][0]["name"], json!("mcp_tool"));
        assert_eq!(input[append_pos]["tools"][0]["strict"], json!(false));
        assert!(opted.preflight_native_tool_appends(&req));

        // Historical entries stay at unchanged relative positions when later entries append.
        let mut two_entries = req.clone();
        two_entries.messages.push(DialogMessage::assistant("later", Vec::new(), 5));
        two_entries.messages.push(DialogMessage::user("again", 6));
        two_entries.native_tool_appends.push(append(5, &["mcp_second"], &[]));
        assert!(opted.preflight_native_tool_appends(&two_entries));
        let (body2, _) = request_body(
            "openai",
            ResponsesDialect::Openai,
            &two_entries,
            false,
            None,
            cap.as_ref(),
            opted.wire.endpoint_str(),
        )
        .unwrap();
        let input2 = body2["input"].as_array().unwrap();
        let positions: Vec<usize> = input2
            .iter()
            .enumerate()
            .filter(|(_, item)| item["type"] == json!("additional_tools"))
            .map(|(idx, _)| idx)
            .collect();
        assert_eq!(positions.len(), 2);
        assert_eq!(positions[0], append_pos);
        assert!(positions[1] > positions[0]);
        assert_eq!(input2[positions[1] + 1]["role"], json!("user"));
    }

    // Spec: LLM-ACC-19(e): additive-only flags, unsupported dialects and local fail-closed checks.
    #[tokio::test]
    async fn openai_and_deepseek_fail_closed_append_rejection() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let scope = Scope::new_root(ConfigDocument::new());
        let req = fixture_request();

        let non_opted = provider(&base_url, ResponsesDialect::Openai, false);
        assert!(non_opted.native_tool_append_capability(&req.model).is_none());
        assert!(!non_opted.preflight_native_tool_appends(&req));
        assert!(non_opted.complete(&scope, &req).await.is_err());
        assert!(non_opted.stream(&scope, &req).await.is_err());

        // deepseek_responses dialect never exposes capability even if settings flag were set.
        let deepseek = provider(&base_url, ResponsesDialect::Deepseek, true);
        assert!(deepseek.native_tool_append_capability(&req.model).is_none());
        assert!(!deepseek.preflight_native_tool_appends(&req));
        assert!(deepseek.complete(&scope, &req).await.is_err());
        assert!(deepseek.stream(&scope, &req).await.is_err());

        let opted = provider(&base_url, ResponsesDialect::Openai, true);
        let mut removal = req.clone();
        removal.native_tool_appends = vec![append(3, &[], &["base_tool"])];
        assert!(!opted.preflight_native_tool_appends(&removal));
        assert!(opted.complete(&scope, &removal).await.is_err());

        let mut replacement = req.clone();
        replacement.native_tool_appends = vec![append(3, &["dup"], &[]), append(4, &["dup"], &[])];
        assert!(!opted.preflight_native_tool_appends(&replacement));

        let mut compacted = req.clone();
        compacted.extra.insert(NATIVE_COMPACTION_KEY.to_string(), json!({}));
        assert!(!opted.preflight_native_tool_appends(&compacted));

        match listener.accept() {
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            other => panic!("expected zero HTTP connections, got {other:?}"),
        }
    }

    #[test]
    fn responses_native_tool_appends_compatible_with_valid_native_compaction() {
        let opted = provider("http://127.0.0.1:18080/v1", ResponsesDialect::Openai, true);
        let credential = opted.wire.resolve_dispatch().expect("dispatch credential");
        let capability = opted.binding.capability(&opted.wire, &credential);

        let mut req = fixture_request();
        req.messages = vec![
            DialogMessage::user("first", 1),
            DialogMessage::assistant("reply", Vec::new(), 2),
            DialogMessage::user("second", 3),
        ];
        req.native_tool_appends.clear();
        // Compaction covers the first 2 canonical messages.
        let source_prefix = native_prefix_hash("openai", &req, 2).expect("prefix hash");
        let native = NativeCompaction {
            version: 1,
            provider: "openai".to_string(),
            model: req.model.clone(),
            dialect: capability.dialect,
            scope: capability.scope.clone(),
            source_prefix,
            payload: json!([
                {"type": "compaction", "encrypted_content": "enc_compacted_blob"}
            ]),
        };
        req.extra.insert(
            NATIVE_COMPACTION_KEY.to_string(),
            serde_json::to_value(&native).unwrap(),
        );
        // Append a new tool at the post-compaction tail (before_message = 3 > boundary 2).
        req.native_tool_appends = vec![append(3, &["mcp_after_compact"], &[])];
        assert!(opted.preflight_native_tool_appends(&req));

        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        scope
            .register_service(Arc::new(rcode_protocol::NativeCompactionBinding(native)))
            .unwrap();
        let append_cap = opted.native_tool_append_capability(&req.model);
        let (mut body, _) = request_body(
            "openai",
            ResponsesDialect::Openai,
            &req,
            false,
            Some(&capability),
            append_cap.as_ref(),
            opted.wire.endpoint_str(),
        )
        .expect("build body with compaction + append");
        apply_native_compaction(
            &scope,
            "openai",
            ResponsesDialect::Openai,
            &req,
            &capability,
            &credential,
            &mut body,
        )
        .expect("apply compaction preserving post-compaction additional_tools");
        let input = body["input"].as_array().expect("input array");
        assert_eq!(input[0]["type"], "compaction");
        assert_eq!(input[1]["role"], "user");
        assert_eq!(input[1]["content"], "second");
        assert_eq!(input[2]["type"], "additional_tools");
        assert_eq!(input[2]["tools"][0]["name"], "mcp_after_compact");
    }
}

#[cfg(test)]
mod failure_detail_tests {
    use super::*;
    use crate::config::ApiKeySource;
    use rcode_protocol::ProviderFailure;
    use secrecy::SecretString;

    const KEY: &str = "sk-test-canary-credential-1234567890";
    const NATIVE_OPAQUE: &str = "opaque-encrypted-native-payload-abcdef";

    fn keyed_credential() -> DispatchCredential {
        let client = ObservedHttpClient::build(crate::USER_AGENT).expect("build test client");
        WireClient::new(
            client,
            "openai".to_string(),
            ProviderSettings {
                base_url: "https://example.test/v1".to_string(),
                api_key: Some(ApiKeySource::Secret(SecretString::from(KEY.to_string()))),
                native_tool_append: false,
                ..ProviderSettings::default()
            },
            &["responses"],
            &[],
            AuthStyle::Bearer,
            Arc::new(crate::config::SystemEnv),
        )
        .expect("build keyed wire")
        .resolve_dispatch()
        .expect("resolve keyed credential")
    }

    fn assembler(dialect: ResponsesDialect) -> ResponsesAssembler {
        ResponsesAssembler::new(
            "openai".to_string(),
            dialect,
            crate::ThinkingSource::LiveFirst,
            keyed_credential(),
            None,
            None,
        )
    }

    fn external_message(error: rcode_core::CoreError) -> String {
        match error {
            rcode_core::CoreError::External { message, .. } => message,
            other => panic!("expected External error, got {other}"),
        }
    }

    #[test]
    fn failed_terminal_detail_redacts_credential_and_preserves_ids() {
        for dialect in [ResponsesDialect::Openai, ResponsesDialect::Deepseek] {
            let response = json!({
                "id": "resp_req_42",
                "model": "gpt-test-model",
                "status": "failed",
                "output": [],
                "error": {
                    "code": "server_error",
                    "message": format!("quota denied for {KEY}; request req_trace_99 at https://api.example.test/v1 model gpt-test-model"),
                },
            });
            let error = parse_terminal_response(
                "openai",
                dialect,
                &keyed_credential(),
                Some(&[]),
                None,
                response,
                Some("failed"),
                None,
            )
            .err().expect("failed terminal returns error");
            let message = external_message(error);
            assert!(message.starts_with("openai Responses response failed: "), "{message}");
            assert!(!message.contains(KEY), "{message}");
            assert!(message.contains("[REDACTED]"), "{message}");
            assert!(message.contains("req_trace_99"), "{message}");
            assert!(message.contains("https://api.example.test/v1"), "{message}");
            assert!(message.contains("gpt-test-model"), "{message}");

            let blank = parse_terminal_response(
                "openai",
                dialect,
                &keyed_credential(),
                Some(&[]),
                None,
                json!({"id": "resp_1", "status": "failed", "output": [], "error": {"message": "  "}}),
                Some("failed"),
                None,
            )
            .err().expect("blank failed message falls back");
            assert_eq!(
                external_message(blank),
                "openai Responses response failed"
            );
        }
    }

    #[test]
    fn sse_error_frames_redact_native_and_preserve_overflow_and_fallbacks() {
        let mut openai = assembler(ResponsesDialect::Openai);
        let frame = json!({
            "type": "error",
            "error": {
                "message": format!("upstream failed for {KEY} with native {NATIVE_OPAQUE}"),
                "encrypted_content": NATIVE_OPAQUE,
            },
        });
        let error = openai
            .handle(SseEvent {
                event: Some("error".to_string()),
                data: frame.to_string(),
            })
            .err().expect("sse error frame fails");
        let message = external_message(error);
        assert!(message.starts_with("openai returned a Responses stream error: "), "{message}");
        assert!(!message.contains(KEY) && !message.contains(NATIVE_OPAQUE), "{message}");
        assert!(message.contains("[REDACTED]"), "{message}");
        assert_eq!(openai.failure(), None);

        // kind == "error" without a nested error object still carries top-level message detail.
        let mut typed = assembler(ResponsesDialect::Deepseek);
        let error = typed
            .handle(SseEvent {
                event: None,
                data: json!({"type": "error", "message": format!("deepseek quota {KEY}")}).to_string(),
            })
            .err().expect("typed error frame fails");
        let message = external_message(error);
        assert!(message.starts_with("openai returned a Responses stream error: "), "{message}");
        assert!(message.contains("deepseek quota") && !message.contains(KEY), "{message}");

        // Overflow classification survives alongside redacted detail.
        let mut overflow = assembler(ResponsesDialect::Openai);
        let error = overflow
            .handle(SseEvent {
                event: Some("error".to_string()),
                data: json!({"type": "error", "error": {
                    "code": "context_length_exceeded",
                    "message": format!("context window exceeded; token {KEY}"),
                }}).to_string(),
            })
            .err().expect("overflow frame fails");
        let message = external_message(error);
        assert_eq!(overflow.failure(), Some(ProviderFailure::ContextOverflow));
        assert!(message.contains("context window exceeded"), "{message}");
        assert!(!message.contains(KEY), "{message}");

        // Oversized SSE data never emits upstream detail.
        let mut oversized = assembler(ResponsesDialect::Openai);
        let padding = "x".repeat(8 * 1024);
        let error = oversized
            .handle(SseEvent {
                event: Some("error".to_string()),
                data: json!({"type": "error", "message": format!("{KEY} {padding}")}).to_string(),
            })
            .err().expect("oversized error frame fails");
        assert_eq!(
            external_message(error),
            "openai returned a Responses stream error"
        );
        assert_eq!(oversized.failure(), None);
    }
}

