//! OpenAI Chat Completions adapter (also backing `openai_compat` endpoints).
//!
//! Spec: LLM-API-01, LLM-API-03, LLM-ACC-02, LLM-ACC-03

use crate::config::{EnvSource, ProviderSettings};
use crate::schema::{
    arguments_from_value, map_finish_reason, parse_arguments_json, tool_json_schema,
    validate_tool_call_ids,
};
use crate::sse::{stream_response, Assembled, AssembledDelta, SseAssembler, SseEvent};
use crate::transport::{AuthStyle, WireClient};
use crate::{external, now_ms};
use reqwest::Client;
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    DialogMessage, LlmEventStream, LlmProvider, LlmRequest, LlmResponse, Role, ThinkingLevel,
    TokenUsage, ToolCallRequest,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// OpenAI Chat Completions provider (`LLM-API-01`).
///
/// With the `openai-compat` feature this same adapter serves user-configured compatible
/// endpoints; the distinction is only in configuration defaults.
pub struct OpenAiProvider {
    wire: WireClient,
}

impl OpenAiProvider {
    /// Builds a provider with its own `reqwest` client (loopback-testable, injectable env).
    pub fn new(
        provider_id: impl Into<String>,
        settings: ProviderSettings,
        env: Arc<dyn EnvSource>,
    ) -> CoreResult<Self> {
        let client = Client::builder()
            .user_agent(crate::USER_AGENT)
            .build()
            .map_err(|error| external(format!("failed to build HTTP client: {}", error.without_url())))?;
        Self::with_client(client, provider_id, settings, env)
    }

    /// Builds a provider over an existing shared client (used by the extension).
    pub(crate) fn with_client(
        client: Client,
        provider_id: impl Into<String>,
        settings: ProviderSettings,
        env: Arc<dyn EnvSource>,
    ) -> CoreResult<Self> {
        let wire = WireClient::new(
            client,
            provider_id.into(),
            settings,
            &["chat", "completions"],
            &[],
            AuthStyle::Bearer,
            env,
        )?;
        Ok(Self { wire })
    }
}

impl fmt::Debug for OpenAiProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // `WireClient` redacts the credential, header values, and URL query (`LLM-ACC-01`).
        f.debug_struct("OpenAiProvider")
            .field("wire", &self.wire)
            .finish()
    }
}

#[async_trait::async_trait]
impl LlmProvider for OpenAiProvider {
    fn id(&self) -> &str {
        self.wire.provider_id()
    }

    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse> {
        let body = request_body(req, false)?;
        let provider_id = self.wire.provider_id();
        self.wire
            .send_json(scope, req, &body, |bytes| {
                let value: Value = serde_json::from_slice(bytes).map_err(|error| {
                    external(format!("{provider_id} returned invalid JSON: {error}"))
                })?;
                parse_completion(provider_id, value)
            })
            .await
    }

    async fn stream(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream> {
        let body = request_body(req, true)?;
        let idle_timeout_ms = self.wire.effective_timeout_ms(req);
        let response = self.wire.send_stream(scope, req, &body).await?;
        Ok(stream_response(
            scope.clone(),
            self.wire.provider_id().to_string(),
            response,
            idle_timeout_ms,
            OpenAiAssembler::new(self.wire.provider_id().to_string()),
        ))
    }
}

/// Serializes one `LlmRequest` into an OpenAI Chat Completions wire body.
fn request_body(req: &LlmRequest, stream: bool) -> CoreResult<Value> {
    let mut messages =
        Vec::with_capacity(req.messages.len() + req.system_prompt.is_some() as usize);
    if let Some(system_prompt) = &req.system_prompt {
        messages.push(json!({"role": "system", "content": system_prompt}));
    }
    for message in &req.messages {
        messages.push(message_body(message)?);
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
                },
            }));
        }
        body.insert("tools".to_string(), Value::Array(tools));
    }
    Ok(Value::Object(body))
}

fn message_body(message: &DialogMessage) -> CoreResult<Value> {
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
    message: Option<CompletionMessage>,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Deserialize, Default)]
struct CompletionMessage {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    reasoning_content: Option<String>,
    #[serde(default)]
    tool_calls: Vec<CompletionToolCall>,
}

#[derive(Deserialize)]
struct CompletionToolCall {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    function: Option<CompletionFunction>,
}

#[derive(Deserialize)]
struct CompletionFunction {
    #[serde(default)]
    name: String,
    #[serde(default, deserialize_with = "deserialize_present_value")]
    arguments: Option<Value>,
}

/// Distinguishes a missing field (`None`) from a field explicitly set to JSON `null`
/// (`Some(Value::Null)`), which `Option<Value>` alone would collapse to `None`.
fn deserialize_present_value<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

#[derive(Deserialize, Default, Clone, Copy)]
struct ChatUsage {
    #[serde(default)]
    prompt_tokens: u64,
    #[serde(default)]
    completion_tokens: u64,
}

impl ChatUsage {
    fn to_usage(self) -> TokenUsage {
        TokenUsage {
            input_tokens: self.prompt_tokens,
            output_tokens: self.completion_tokens,
        }
    }
}

fn parse_completion(provider_id: &str, value: Value) -> CoreResult<LlmResponse> {
    let completion: ChatCompletion = serde_json::from_value(value).map_err(|error| {
        external(format!("{provider_id} returned an invalid completion payload: {error}"))
    })?;
    let choice = completion.choices.into_iter().next().ok_or_else(|| {
        external(format!("{provider_id} returned no completion choices"))
    })?;
    let message = choice.message.unwrap_or_default();
    let mut tool_calls = Vec::with_capacity(message.tool_calls.len());
    for (index, call) in message.tool_calls.into_iter().enumerate() {
        tool_calls.push(parse_tool_call(provider_id, index, call)?);
    }
    validate_tool_call_ids(provider_id, &tool_calls)?;
    let finish_reason = map_finish_reason(choice.finish_reason.as_deref(), !tool_calls.is_empty());
    let mut extra = Map::new();
    if let Some(id) = completion.id {
        extra.insert("id".to_string(), Value::String(id));
    }
    if let Some(model) = completion.model {
        extra.insert("model".to_string(), Value::String(model));
    }
    if let Some(thinking) = message.reasoning_content {
        if !thinking.is_empty() {
            extra.insert("thinking".to_string(), Value::String(thinking));
        }
    }
    let usage = completion.usage.unwrap_or_default().to_usage();
    Ok(LlmResponse {
        message: DialogMessage::assistant(message.content.unwrap_or_default(), tool_calls, now_ms()),
        finish_reason,
        usage,
        extra,
    })
}

fn parse_tool_call(
    provider_id: &str,
    index: usize,
    call: CompletionToolCall,
) -> CoreResult<ToolCallRequest> {
    let function = call.function.ok_or_else(|| {
        external(format!(
            "{provider_id} returned tool call #{index} without a function payload"
        ))
    })?;
    if function.name.is_empty() {
        return Err(external(format!(
            "{provider_id} returned tool call #{index} without a function name"
        )));
    }
    let id = call
        .id
        .filter(|id| !id.is_empty())
        .ok_or_else(|| {
            external(format!(
                "{provider_id} returned tool call #{index} without a non-empty id"
            ))
        })?;
    let arguments = match function.arguments {
        None => Map::new(),
        Some(Value::String(raw)) => parse_arguments_json(provider_id, &function.name, &raw)?,
        Some(other) => arguments_from_value(provider_id, &function.name, other)?,
    };
    Ok(ToolCallRequest { id, name: function.name, arguments })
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
    content: Option<String>,
    #[serde(default)]
    reasoning_content: Option<String>,
    #[serde(default)]
    tool_calls: Vec<ChunkToolCall>,
}

#[derive(Deserialize)]
struct ChunkToolCall {
    #[serde(default)]
    index: u32,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    function: Option<ChunkFunction>,
}

#[derive(Deserialize, Default)]
struct ChunkFunction {
    #[serde(default)]
    name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present_value")]
    arguments: Option<Value>,
}

#[derive(Default)]
struct ToolCallAccumulator {
    id: Option<String>,
    name: String,
    arguments: String,
    explicit_null_argument: bool,
}

struct OpenAiAssembler {
    provider_id: String,
    text: String,
    thinking: String,
    calls: BTreeMap<u32, ToolCallAccumulator>,
    finish_reason: Option<String>,
    usage: TokenUsage,
    extra: Map<String, Value>,
    completed: bool,
}

impl OpenAiAssembler {
    fn new(provider_id: String) -> Self {
        Self {
            provider_id,
            text: String::new(),
            thinking: String::new(),
            calls: BTreeMap::new(),
            finish_reason: None,
            usage: TokenUsage::default(),
            extra: Map::new(),
            completed: false,
        }
    }

    fn finish(&mut self) -> CoreResult<LlmResponse> {
        let calls = std::mem::take(&mut self.calls);
        let mut tool_calls = Vec::with_capacity(calls.len());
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
            let arguments = parse_arguments_json(&self.provider_id, &call.name, &call.arguments)?;
            tool_calls.push(ToolCallRequest { id, name: call.name, arguments });
        }
        validate_tool_call_ids(&self.provider_id, &tool_calls)?;
        let finish_reason = map_finish_reason(self.finish_reason.as_deref(), !tool_calls.is_empty());
        let mut extra = std::mem::take(&mut self.extra);
        if !self.thinking.is_empty() {
            extra.insert(
                "thinking".to_string(),
                Value::String(std::mem::take(&mut self.thinking)),
            );
        }
        Ok(LlmResponse {
            message: DialogMessage::assistant(
                std::mem::take(&mut self.text),
                tool_calls,
                now_ms(),
            ),
            finish_reason,
            usage: self.usage,
            extra,
        })
    }
}

impl SseAssembler for OpenAiAssembler {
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
        if let Some(error) = value.get("error") {
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("provider stream error");
            return Err(external(format!("{} stream error: {message}", self.provider_id)));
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
            self.usage = usage.to_usage();
        }

        let mut deltas = Vec::new();
        if let Some(choice) = chunk.choices.into_iter().next() {
            if let Some(reasoning) = choice.delta.reasoning_content {
                if !reasoning.is_empty() {
                    self.thinking.push_str(&reasoning);
                    deltas.push(AssembledDelta::Thinking(reasoning));
                }
            }
            if let Some(content) = choice.delta.content {
                if !content.is_empty() {
                    self.text.push_str(&content);
                    deltas.push(AssembledDelta::Text(content));
                }
            }
            let provider_id = self.provider_id.as_str();
            for call in choice.delta.tool_calls {
                let accumulator = self.calls.entry(call.index).or_default();
                if let Some(id) = call.id {
                    if !id.is_empty() {
                        accumulator.id = Some(id);
                    }
                }
                if let Some(function) = call.function {
                    if let Some(name) = function.name {
                        accumulator.name.push_str(&name);
                    }
                    if let Some(arguments) = function.arguments {
                        match arguments {
                            Value::String(fragment) => {
                                accumulator.arguments.push_str(&fragment);
                            }
                            Value::Null => {
                                accumulator.explicit_null_argument = true;
                            }
                            other => {
                                accumulator.arguments = serde_json::to_string(&other)
                                    .map_err(|error| {
                                        external(format!(
                                            "{} returned unserializable tool arguments: {error}",
                                            provider_id
                                        ))
                                    })?;
                            }
                        }
                    }
                }
            }
            if let Some(reason) = choice.finish_reason {
                self.finish_reason = Some(reason);
            }
        }
        Ok(Assembled { deltas, completed: None })
    }
}
