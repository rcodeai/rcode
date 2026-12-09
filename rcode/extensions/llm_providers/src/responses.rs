//! OpenAI and DeepSeek Responses API adapters.
//!
//! Native response output is retained as an opaque, ordered continuation payload. The two
//! dialects share the Responses envelope shape but keep their request fields and SSE events
//! explicitly separated.
//!
//! Spec: LLM-API-03, LLM-ACC-02

use crate::config::{EnvSource, ProviderSettings};
use crate::schema::{
    arguments_from_value, parse_arguments_json, tool_json_schema, validate_tool_call_ids,
};
use crate::sse::{stream_response, Assembled, AssembledDelta, SseAssembler, SseEvent};
use crate::transport::{AuthStyle, DiagnosticPolicy, WireClient};
use crate::{external, now_ms};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    native_continuation_prefix_bytes, DialogMessage, LlmEventStream, LlmProvider, LlmRequest,
    LlmResponse, NativeContinuationCapability, NativeContinuationDialect, ProviderContinuation,
    Role, ThinkingLevel, TokenMeasurements, TokenUsage, ToolCallRequest, PROVIDER_CONTINUATION_KEY,
    TOOL_RESULT_IS_ERROR_KEY,
};
use reqwest::Client;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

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
    continuation: Option<NativeContinuationCapability>,
}

impl ResponsesProvider {
    /// Builds a provider with its own HTTP client and an injectable environment source.
    pub fn new(
        provider_id: impl Into<String>,
        settings: ProviderSettings,
        dialect: ResponsesDialect,
        env: Arc<dyn EnvSource>,
    ) -> CoreResult<Self> {
        let client = Client::builder()
            .user_agent(crate::USER_AGENT)
            .build()
            .map_err(|error| {
                external(format!(
                    "failed to build HTTP client: {}",
                    error.without_url()
                ))
            })?;
        Self::with_client(client, provider_id, settings, dialect, env)
    }

    /// Builds a provider over the extension's shared HTTP client.
    pub(crate) fn with_client(
        client: Client,
        provider_id: impl Into<String>,
        settings: ProviderSettings,
        dialect: ResponsesDialect,
        env: Arc<dyn EnvSource>,
    ) -> CoreResult<Self> {
        let provider_id = provider_id.into();
        let continuation = match settings.native_context_scope.as_deref() {
            Some(scope) if scope.trim().is_empty() => {
                return Err(external(format!(
                    "provider '{provider_id}': native_context_scope must not be empty"
                )));
            }
            Some(scope) => Some(NativeContinuationCapability {
                dialect: dialect.native_continuation_dialect(),
                scope: scope.to_string(),
            }),
            None => None,
        };
        let diagnostic_policy = match dialect {
            ResponsesDialect::Openai => DiagnosticPolicy::OpenaiResponses,
            ResponsesDialect::Deepseek => DiagnosticPolicy::StatusOnly,
        };
        let wire = WireClient::with_diagnostic_policy(
            client,
            provider_id,
            settings,
            &["responses"],
            &[],
            AuthStyle::Bearer,
            diagnostic_policy,
            env,
        )?;
        Ok(Self {
            wire,
            dialect,
            continuation,
        })
    }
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

    fn native_continuation(&self) -> Option<&NativeContinuationCapability> {
        self.continuation.as_ref()
    }

    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse> {
        let (body, continuation) = request_body(
            self.wire.provider_id(),
            self.dialect,
            req,
            false,
            self.continuation.as_ref(),
        )?;
        let provider_id = self.wire.provider_id();
        let dialect = self.dialect;
        self.wire
            .send_json(scope, req, &body, "Responses", |bytes| {
                let response: Value = serde_json::from_slice(bytes).map_err(|_| {
                    external(format!("{provider_id} returned invalid Responses JSON"))
                })?;
                parse_terminal_response(
                    provider_id,
                    dialect,
                    continuation.as_ref(),
                    response,
                    None,
                )
                .map(|parsed| parsed.response)
            })
            .await
    }

    async fn stream(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream> {
        let (body, continuation) = request_body(
            self.wire.provider_id(),
            self.dialect,
            req,
            true,
            self.continuation.as_ref(),
        )?;
        let idle_timeout_ms = self.wire.effective_timeout_ms(req);
        let response = self
            .wire
            .send_stream(scope, req, &body, "Responses")
            .await?;
        Ok(stream_response(
            scope.clone(),
            self.wire.provider_id().to_string(),
            response,
            idle_timeout_ms,
            ResponsesAssembler::new(
                self.wire.provider_id().to_string(),
                self.dialect,
                continuation,
            ),
        ))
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

fn request_body(
    provider_id: &str,
    dialect: ResponsesDialect,
    req: &LlmRequest,
    stream: bool,
    capability: Option<&NativeContinuationCapability>,
) -> CoreResult<(Value, Option<ContinuationContext>)> {
    let input = build_input(provider_id, dialect, req, capability)?;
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
    if let Some(level) = req.thinking_level {
        let reasoning = match dialect {
            // LLM-API-03: enable a readable summary for explicitly enabled OpenAI thinking
            // levels; `ThinkingLevel::None` sends effort only.
            ResponsesDialect::Openai if level != ThinkingLevel::None => {
                json!({"effort": level.as_str(), "summary": "auto"})
            }
            ResponsesDialect::Openai => json!({"effort": level.as_str()}),
            ResponsesDialect::Deepseek => {
                let effort = match level {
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
                prefix: native_prefix_hash(provider_id, req, req.messages.len())?,
            })
        }
        None => None,
    };
    Ok((Value::Object(body), continuation))
}

fn build_input(
    provider_id: &str,
    dialect: ResponsesDialect,
    req: &LlmRequest,
    capability: Option<&NativeContinuationCapability>,
) -> CoreResult<Vec<Value>> {
    let mut input = Vec::with_capacity(req.messages.len());
    let mut pending_calls: HashMap<String, ()> = HashMap::new();
    let mut seen_call_ids = HashSet::new();

    for (message_index, message) in req.messages.iter().enumerate() {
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
                input.push(json!({
                    "role": role_name(message.role),
                    "content": message.content,
                }));
            }
            Role::Assistant => {
                if message.tool_call_id.is_some() {
                    return Err(external(format!(
                        "{provider_id} received tool_call_id on an assistant message"
                    )));
                }
                let native_items = if message.extra.contains_key(PROVIDER_CONTINUATION_KEY) {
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
            }
        }
    }
    if !pending_calls.is_empty() {
        return Err(external(format!(
            "{provider_id} received assistant tool calls without matching tool results"
        )));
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
            "{provider_id} cannot replay native continuation without a configured native_context_scope"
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
    let expected_prefix = native_prefix_hash(provider_id, req, message_index)?;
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
    let projection = project_output(provider_id, dialect, items, true, true)?;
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

fn sha256_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(bytes);
    let mut encoded = String::with_capacity(64);
    for &byte in digest.iter() {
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

#[derive(Default)]
struct OutputItemProjection {
    id: Option<String>,
    kind: String,
    call_id: Option<String>,
    name: Option<String>,
    text: String,
    thinking: String,
    text_parts: Vec<Range<usize>>,
    thinking_parts: Vec<Range<usize>>,
    arguments: Option<String>,
}

fn project_output(
    provider_id: &str,
    dialect: ResponsesDialect,
    items: &[Value],
    parse_calls: bool,
    completed: bool,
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
        output.text.push_str(&projection.text);
        output.thinking.push_str(&projection.thinking);
        output.items.push(projection);
    }
    if parse_calls {
        validate_tool_call_ids(provider_id, &output.tool_calls)?;
    }
    Ok(output)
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
                    let start = projection.thinking.len();
                    projection.thinking.push_str(text);
                    projection.thinking_parts.push(start..projection.thinking.len());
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

fn parse_terminal_response(
    provider_id: &str,
    dialect: ResponsesDialect,
    continuation: Option<&ContinuationContext>,
    response: Value,
    expected_status: Option<&str>,
) -> CoreResult<ParsedResponse> {
    if !response.is_object() {
        return Err(external(format!(
            "{provider_id} returned a non-object Responses terminal payload"
        )));
    }
    let status = required_string(provider_id, &response, "status", "Responses terminal payload")?;
    if let Some(expected) = expected_status {
        if status != expected {
            return Err(external(format!(
                "{provider_id} returned response status '{status}' for {expected} terminal"
            )));
        }
    }
    let output = response
        .get("output")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            external(format!(
                "{provider_id} returned a Responses terminal payload without an output array"
            ))
        })?;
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
            return Err(external(format!("{provider_id} Responses response failed")));
        }
        _ => {
            return Err(external(format!(
                "{provider_id} returned an unsupported Responses terminal status"
            )));
        }
    };

    let mut projection = project_output(provider_id, dialect, output, parse_calls, status == "completed")?;
    if status == "completed"
        && continuation.is_none()
        && !projection.tool_calls.is_empty()
        && projection.items.iter().any(|item| item.kind == "reasoning")
    {
        return Err(external(format!(
            "{provider_id} cannot return Responses reasoning with tool calls without native_context_scope"
        )));
    }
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
            extra,
        },
        output_items: std::mem::take(&mut projection.items),
    })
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

struct StreamItem {
    id: Option<String>,
    kind: Option<String>,
    call_id: Option<String>,
    name: Option<String>,
    text_parts: BTreeMap<u64, String>,
    thinking_parts: BTreeMap<u64, String>,
    arguments: String,
    text_done: BTreeMap<u64, String>,
    thinking_done: BTreeMap<u64, String>,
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
            arguments: String::new(),
            text_done: BTreeMap::new(),
            thinking_done: BTreeMap::new(),
            arguments_done: None,
            complete_item: None,
        }
    }
}

struct ResponsesAssembler {
    provider_id: String,
    dialect: ResponsesDialect,
    continuation: Option<ContinuationContext>,
    items: BTreeMap<u64, StreamItem>,
    item_indices: HashMap<String, u64>,
    next_index: u64,
    response_id: Option<String>,
    model: Option<String>,
    last_sequence_number: Option<u64>,
    terminal_seen: bool,
}

impl ResponsesAssembler {
    fn new(
        provider_id: String,
        dialect: ResponsesDialect,
        continuation: Option<ContinuationContext>,
    ) -> Self {
        Self {
            provider_id,
            dialect,
            continuation,
            items: BTreeMap::new(),
            item_indices: HashMap::new(),
            next_index: 0,
            response_id: None,
            model: None,
            last_sequence_number: None,
            terminal_seen: false,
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

    fn text_part_index(&self, value: &Value, thinking: bool) -> CoreResult<u64> {
        let field = if thinking && self.dialect.is_openai() {
            "summary_index"
        } else {
            "content_index"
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
                project_output(&self.provider_id, self.dialect, &[item.clone()], false, false)?;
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
        thinking: bool,
    ) -> CoreResult<Assembled> {
        let item_id = required_nonempty_string(
            &self.provider_id,
            value,
            "item_id",
            "Responses text delta",
        )?;
        let output_index = self.output_index(value, self.dialect.is_openai())?;
        let part_index = self.text_part_index(value, thinking)?;
        let item_kind = if thinking { "reasoning" } else { "message" };
        let output_index = self.ensure_item(Some(item_id), output_index, Some(item_kind))?;
        let delta = required_string(&self.provider_id, value, "delta", kind)?;
        let state = self.items.get_mut(&output_index).expect("inserted Responses item");
        if thinking {
            state.thinking_parts.entry(part_index).or_default().push_str(delta);
            Ok(Assembled {
                deltas: if delta.is_empty() {
                    Vec::new()
                } else {
                    vec![AssembledDelta::Thinking(delta.to_string())]
                },
                completed: None,
            })
        } else {
            state.text_parts.entry(part_index).or_default().push_str(delta);
            Ok(Assembled {
                deltas: if delta.is_empty() {
                    Vec::new()
                } else {
                    vec![AssembledDelta::Text(delta.to_string())]
                },
                completed: None,
            })
        }
    }

    fn text_done(
        &mut self,
        value: &Value,
        kind: &str,
        thinking: bool,
        field: &str,
    ) -> CoreResult<Assembled> {
        let item_id = required_nonempty_string(
            &self.provider_id,
            value,
            "item_id",
            "Responses text-done event",
        )?;
        let output_index = self.output_index(value, self.dialect.is_openai())?;
        let part_index = self.text_part_index(value, thinking)?;
        let item_kind = if thinking { "reasoning" } else { "message" };
        let output_index = self.ensure_item(Some(item_id), output_index, Some(item_kind))?;
        let text = required_string(&self.provider_id, value, field, kind)?.to_string();
        let state = self.items.get_mut(&output_index).expect("inserted Responses item");
        let (fragments, done) = if thinking {
            (&state.thinking_parts, &mut state.thinking_done)
        } else {
            (&state.text_parts, &mut state.text_done)
        };
        if let Some(fragments) = fragments.get(&part_index) {
            if fragments != &text {
                return Err(external(format!(
                    "{} Responses done event disagrees with its indexed text fragments",
                    self.provider_id
                )));
            }
        }
        if let Some(previous) = done.get(&part_index) {
            if previous != &text {
                return Err(external(format!(
                    "{} Responses emitted conflicting text-done events",
                    self.provider_id
                )));
            }
        }
        done.insert(part_index, text);
        Ok(Assembled::default())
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
        let part_index = self.text_part_index(value, false)?;
        let output_index = self.ensure_item(Some(item_id), index, Some("message"))?;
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
        let text = match kind {
            "output_text" => match optional_text(
                &self.provider_id,
                part,
                "text",
                "Responses output_text part",
            )? {
                Some(text) => text.to_string(),
                None if !done => String::new(),
                None => {
                    return Err(external(format!(
                        "{} returned a completed output_text part without text",
                        self.provider_id
                    )))
                }
            },
            "refusal" if self.dialect.is_openai() => required_string(
                &self.provider_id,
                part,
                "refusal",
                "Responses refusal part",
            )?
            .to_string(),
            other => {
                return Err(external(format!(
                    "{} returned unsupported Responses content-part type '{other}'",
                    self.provider_id
                )))
            }
        };
        let state = self.items.get_mut(&output_index).expect("inserted Responses item");
        if done {
            if let Some(fragments) = state.text_parts.get(&part_index) {
                if fragments != &text {
                    return Err(external(format!(
                        "{} Responses content_part.done disagrees with indexed text fragments",
                        self.provider_id
                    )));
                }
            }
            if let Some(previous) = state.text_done.get(&part_index) {
                if previous != &text {
                    return Err(external(format!(
                        "{} Responses emitted conflicting content_part.done events",
                        self.provider_id
                    )));
                }
            }
            state.text_done.insert(part_index, text);
            return Ok(Assembled::default());
        }
        if !text.is_empty() {
            state
                .text_parts
                .entry(part_index)
                .or_default()
                .push_str(&text);
        }
        Ok(Assembled {
            deltas: if text.is_empty() {
                Vec::new()
            } else {
                vec![AssembledDelta::Text(text)]
            },
            completed: None,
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
        let part_index = self.text_part_index(value, true)?;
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
        let state = self.items.get_mut(&output_index).expect("inserted Responses item");
        if done {
            if let Some(fragments) = state.thinking_parts.get(&part_index) {
                if fragments != &text {
                    return Err(external(format!(
                        "{} reasoning_summary_part.done disagrees with indexed fragments",
                        self.provider_id
                    )));
                }
            }
            if let Some(previous) = state.thinking_done.get(&part_index) {
                if previous != &text {
                    return Err(external(format!(
                        "{} Responses emitted conflicting reasoning-summary done events",
                        self.provider_id
                    )));
                }
            }
            state.thinking_done.insert(part_index, text);
            return Ok(Assembled::default());
        }
        if !text.is_empty() {
            state
                .thinking_parts
                .entry(part_index)
                .or_default()
                .push_str(&text);
        }
        Ok(Assembled {
            deltas: if text.is_empty() {
                Vec::new()
            } else {
                vec![AssembledDelta::Thinking(text)]
            },
            completed: None,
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
            if state.kind.as_deref() != Some("function_call") {
                if let Some(item) = &state.complete_item {
                    if item != terminal_item {
                        return Err(external(format!(
                            "{} Responses output_item.done disagrees with terminal output_index {index}",
                            self.provider_id
                        )));
                    }
                }
            }
            Self::verify_indexed_parts(
                &self.provider_id,
                *index,
                &state.text_parts,
                &projection.text,
                &projection.text_parts,
                "text fragment",
            )?;
            Self::verify_indexed_parts(
                &self.provider_id,
                *index,
                &state.thinking_parts,
                &projection.thinking,
                &projection.thinking_parts,
                "reasoning fragment",
            )?;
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
            Self::verify_indexed_parts(
                &self.provider_id,
                *index,
                &state.thinking_done,
                &projection.thinking,
                &projection.thinking_parts,
                "reasoning-done",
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
    fn handle(&mut self, event: SseEvent) -> CoreResult<Assembled> {
        let data = event.data.trim();
        if self.terminal_seen {
            return Err(external(format!(
                "{} returned data after a Responses terminal event",
                self.provider_id
            )));
        }
        if data.is_empty() {
            return Ok(Assembled::default());
        }
        if data == "[DONE]" {
            return Err(external(format!(
                "{} returned a Chat Completions [DONE] marker on a Responses stream",
                self.provider_id
            )));
        }
        let value: Value = serde_json::from_str(data).map_err(|_| {
            external(format!(
                "{} returned invalid Responses SSE JSON",
                self.provider_id
            ))
        })?;
        if value.get("error").is_some() {
            return Err(external(format!(
                "{} returned a Responses stream error",
                self.provider_id
            )));
        }
        let kind = self.event_kind(&event, &value)?;
        if kind == "error" {
            return Err(external(format!(
                "{} returned a Responses stream error",
                self.provider_id
            )));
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
            "response.output_text.delta" => self.text_delta(&value, &kind, false),
            "response.output_text.done" => self.text_done(&value, &kind, false, "text"),
            "response.refusal.delta" if self.dialect.is_openai() => {
                self.text_delta(&value, &kind, false)
            }
            "response.refusal.done" if self.dialect.is_openai() => {
                self.text_done(&value, &kind, false, "refusal")
            }
            "response.reasoning_summary_text.delta" if self.dialect.is_openai() => {
                self.text_delta(&value, &kind, true)
            }
            "response.reasoning_summary_text.done" if self.dialect.is_openai() => {
                self.text_done(&value, &kind, true, "text")
            }
            "response.reasoning_summary_part.added" if self.dialect.is_openai() => {
                self.reasoning_summary_part(&value, false)
            }
            "response.reasoning_summary_part.done" if self.dialect.is_openai() => {
                self.reasoning_summary_part(&value, true)
            }
            "response.reasoning_text.delta" if self.dialect == ResponsesDialect::Deepseek => {
                self.text_delta(&value, &kind, true)
            }
            "response.reasoning_text.done" if self.dialect == ResponsesDialect::Deepseek => {
                self.text_done(&value, &kind, true, "text")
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
                self.terminal_seen = true;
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
                let mut parsed = parse_terminal_response(
                    &self.provider_id,
                    self.dialect,
                    self.continuation.as_ref(),
                    response.clone(),
                    Some(expected_status),
                )?;
                self.verify_stream_items(
                    &response,
                    &parsed.output_items,
                    expected_status == "completed",
                )?;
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
                Ok(Assembled::completed(parsed.response))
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
