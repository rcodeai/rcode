//! Anthropic Messages API adapter with top-level `system` mapping.
//!
//! Spec: LLM-API-01, LLM-API-03, LLM-ACC-02, LLM-ACC-03

use crate::config::{EnvSource, ProviderSettings};
use crate::schema::{
    arguments_from_value, json_kind, map_finish_reason, parse_arguments_json, tool_json_schema,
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

/// Anthropic's Messages API requires an explicit output cap; this is used only when the request
/// leaves `max_tokens` unset.
const DEFAULT_MAX_TOKENS: u32 = 4096;

/// Anthropic Messages API provider (`LLM-API-01`).
pub struct AnthropicProvider {
    wire: WireClient,
}

impl AnthropicProvider {
    /// Builds a provider with its own `reqwest` client (loopback-testable, injectable env).
    pub fn new(
        provider_id: impl Into<String>,
        settings: ProviderSettings,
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
            &["messages"],
            &[("anthropic-version", "2023-06-01")],
            AuthStyle::XApiKey,
            env,
        )?;
        Ok(Self { wire })
    }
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

    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse> {
        let body = request_body(req, false)?;
        let provider_id = self.wire.provider_id();
        self.wire
            .send_json(scope, req, &body, |bytes| {
                let value: Value = serde_json::from_slice(bytes).map_err(|error| {
                    external(format!("{provider_id} returned invalid JSON: {error}"))
                })?;
                parse_message(provider_id, value)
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
            AnthropicAssembler::new(self.wire.provider_id().to_string()),
        ))
    }
}

/// Serializes one `LlmRequest` into an Anthropic Messages wire body.
fn request_body(req: &LlmRequest, stream: bool) -> CoreResult<Value> {
    let (system, messages) = build_messages(req)?;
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
        };
        if let Some(effort) = effort {
            body.insert("thinking".to_string(), json!({ "type": "adaptive" }));
            body.insert("output_config".to_string(), json!({ "effort": effort }));
        }
    }
    body.insert("stream".to_string(), Value::Bool(stream));
    if !req.tools.is_empty() {
        let mut tools = Vec::with_capacity(req.tools.len());
        for tool in &req.tools {
            tools.push(json!({
                "name": tool.name,
                "description": tool.description,
                "input_schema": tool_json_schema(tool),
            }));
        }
        body.insert("tools".to_string(), Value::Array(tools));
    }
    Ok(Value::Object(body))
}

fn build_messages(req: &LlmRequest) -> CoreResult<(Option<String>, Vec<Value>)> {
    let mut system_parts: Vec<&str> = Vec::new();
    if let Some(system) = &req.system_prompt {
        if !system.is_empty() {
            system_parts.push(system.as_str());
        }
    }

    let mut messages: Vec<(bool, Vec<Value>)> = Vec::new();
    for message in &req.messages {
        let assistant = match message.role {
            Role::System => {
                if !message.content.is_empty() {
                    system_parts.push(message.content.as_str());
                }
                continue;
            }
            Role::User => false,
            Role::Assistant => true,
            Role::Tool => false,
        };
        let mut blocks = Vec::new();
        match message.role {
            Role::User => push_text_block(&mut blocks, &message.content),
            Role::Assistant => {
                push_text_block(&mut blocks, &message.content);
                for call in &message.tool_calls {
                    blocks.push(json!({
                        "type": "tool_use",
                        "id": call.id,
                        "name": call.name,
                        "input": call.arguments,
                    }));
                }
            }
            Role::Tool => {
                let tool_use_id = message.tool_call_id.as_deref().ok_or_else(|| {
                    external("anthropic request contains a tool result without tool_call_id")
                })?;
                blocks.push(json!({
                    "type": "tool_result",
                    "tool_use_id": tool_use_id,
                    "content": message.content,
                }));
            }
            Role::System => unreachable!("system messages are folded into the top-level system"),
        }
        if blocks.is_empty() {
            continue;
        }
        match messages.last_mut() {
            Some((last_assistant, last_blocks)) if *last_assistant == assistant => {
                last_blocks.extend(blocks);
            }
            _ => messages.push((assistant, blocks)),
        }
    }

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
    let messages = messages
        .into_iter()
        .map(|(assistant, blocks)| {
            let role = if assistant { "assistant" } else { "user" };
            json!({
                "role": role,
                "content": blocks,
            })
        })
        .collect();
    Ok((system, messages))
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

#[derive(Deserialize, Default, Clone, Copy)]
struct AnthropicUsage {
    #[serde(default)]
    input_tokens: u64,
    #[serde(default)]
    output_tokens: u64,
}

fn parse_message(provider_id: &str, value: Value) -> CoreResult<LlmResponse> {
    let message: AnthropicMessage = serde_json::from_value(value).map_err(|error| {
        external(format!("{provider_id} returned an invalid message payload: {error}"))
    })?;
    let mut text = String::new();
    let mut thinking = String::new();
    let mut tool_calls = Vec::new();
    for (index, block) in message.content.into_iter().enumerate() {
        let kind = block.get("type").and_then(Value::as_str).unwrap_or("");
        match kind {
            "text" => {
                if let Some(chunk) = block.get("text").and_then(Value::as_str) {
                    text.push_str(chunk);
                }
            }
            "thinking" => {
                if let Some(chunk) = block.get("thinking").and_then(Value::as_str) {
                    thinking.push_str(chunk);
                }
            }
            "tool_use" => {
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
                let arguments = match block.get("input").cloned() {
                    Some(input) => arguments_from_value(provider_id, name, input)?,
                    None => Map::new(),
                };
                tool_calls.push(ToolCallRequest { id, name: name.to_string(), arguments });
            }
            _ => {}
        }
    }
    validate_tool_call_ids(provider_id, &tool_calls)?;
    let finish_reason = map_finish_reason(message.stop_reason.as_deref(), !tool_calls.is_empty());
    let usage = message
        .usage
        .map_or_else(TokenUsage::default, |usage| TokenUsage {
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
        });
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
    Ok(LlmResponse {
        message: DialogMessage::assistant(text, tool_calls, now_ms()),
        finish_reason,
        usage,
        extra,
    })
}

#[derive(Default)]
struct ToolBlock {
    id: Option<String>,
    name: String,
    initial_input: Option<Map<String, Value>>,
    initial_input_kind: Option<&'static str>,
    input_json: String,
    explicit_null_input: bool,
}

struct AnthropicAssembler {
    provider_id: String,
    text: String,
    thinking: String,
    blocks: BTreeMap<u32, ToolBlock>,
    stop_reason: Option<String>,
    usage: TokenUsage,
    extra: Map<String, Value>,
    completed: bool,
}

impl AnthropicAssembler {
    fn new(provider_id: String) -> Self {
        Self {
            provider_id,
            text: String::new(),
            thinking: String::new(),
            blocks: BTreeMap::new(),
            stop_reason: None,
            usage: TokenUsage::default(),
            extra: Map::new(),
            completed: false,
        }
    }

    fn update_usage(&mut self, usage: Option<&Value>) {
        let usage = match usage {
            Some(usage) => usage,
            None => return,
        };
        if let Some(input_tokens) = usage.get("input_tokens").and_then(Value::as_u64) {
            self.usage.input_tokens = input_tokens;
        }
        if let Some(output_tokens) = usage.get("output_tokens").and_then(Value::as_u64) {
            self.usage.output_tokens = output_tokens;
        }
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

    fn finish(&mut self) -> CoreResult<LlmResponse> {
        let blocks = std::mem::take(&mut self.blocks);
        let mut tool_calls = Vec::with_capacity(blocks.len());
        for (index, block) in blocks {
            if block.name.is_empty() {
                return Err(external(format!(
                    "{} returned tool block #{index} without a name",
                    self.provider_id
                )));
            }
            if block.explicit_null_input {
                return Err(external(format!(
                    "{} returned non-object JSON arguments for tool '{}': got null",
                    self.provider_id, block.name
                )));
            }
            if let Some(kind) = block.initial_input_kind {
                return Err(external(format!(
                    "{} returned non-object JSON arguments for tool '{}': got {kind}",
                    self.provider_id, block.name
                )));
            }
            let id = block
                .id
                .filter(|id| !id.is_empty())
                .ok_or_else(|| {
                    external(format!(
                        "{} returned tool block #{index} without a non-empty id",
                        self.provider_id
                    ))
                })?;
            let arguments = if block.input_json.trim().is_empty() {
                block.initial_input.unwrap_or_default()
            } else {
                parse_arguments_json(&self.provider_id, &block.name, &block.input_json)?
            };
            tool_calls.push(ToolCallRequest { id, name: block.name, arguments });
        }
        validate_tool_call_ids(&self.provider_id, &tool_calls)?;
        let finish_reason = map_finish_reason(self.stop_reason.as_deref(), !tool_calls.is_empty());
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

impl SseAssembler for AnthropicAssembler {
    fn handle(&mut self, event: SseEvent) -> CoreResult<Assembled> {
        let data = event.data.trim();
        if data.is_empty() {
            return Ok(Assembled::default());
        }
        let value: Value = serde_json::from_str(data).map_err(|error| {
            external(format!(
                "{} returned invalid SSE JSON: {error}",
                self.provider_id
            ))
        })?;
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
                let index = value.get("index").and_then(Value::as_u64).unwrap_or(0) as u32;
                if let Some(block) = value.get("content_block") {
                    match block.get("type").and_then(Value::as_str) {
                        Some("thinking") => {
                            if let Some(text) = block.get("thinking").and_then(Value::as_str) {
                                if !text.is_empty() {
                                    self.thinking.push_str(text);
                                    deltas.push(AssembledDelta::Thinking(text.to_string()));
                                }
                            }
                        }
                        Some("tool_use") => {
                            let entry = self.blocks.entry(index).or_default();
                            if let Some(id) = block.get("id").and_then(Value::as_str) {
                                if !id.is_empty() {
                                    entry.id = Some(id.to_string());
                                }
                            }
                            if let Some(name) = block.get("name").and_then(Value::as_str) {
                                entry.name.push_str(name);
                            }
                            if let Some(input) = block.get("input") {
                                match input {
                                    Value::Null => entry.explicit_null_input = true,
                                    Value::Object(arguments) => {
                                        if !arguments.is_empty() {
                                            entry.initial_input = Some(arguments.clone());
                                        }
                                    }
                                    other => {
                                        entry.initial_input_kind = Some(json_kind(other));
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            "content_block_delta" => {
                let index = value.get("index").and_then(Value::as_u64).unwrap_or(0) as u32;
                if let Some(delta) = value.get("delta") {
                    match delta.get("type").and_then(Value::as_str).unwrap_or("") {
                        "text_delta" => {
                            if let Some(text) = delta.get("text").and_then(Value::as_str) {
                                if !text.is_empty() {
                                    self.text.push_str(text);
                                    deltas.push(AssembledDelta::Text(text.to_string()));
                                }
                            }
                        }
                        "thinking_delta" => {
                            if let Some(chunk) = delta.get("thinking").and_then(Value::as_str) {
                                if !chunk.is_empty() {
                                    self.thinking.push_str(chunk);
                                    deltas.push(AssembledDelta::Thinking(chunk.to_string()));
                                }
                            }
                        }
                        "input_json_delta" => {
                            if let Some(partial) = delta.get("partial_json").and_then(Value::as_str)
                            {
                                self.blocks.entry(index).or_default().input_json.push_str(partial);
                            }
                        }
                        _ => {}
                    }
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
                let message = value
                    .get("error")
                    .and_then(|error| error.get("message"))
                    .and_then(Value::as_str)
                    .unwrap_or("provider stream error");
                return Err(external(format!("{} stream error: {message}", self.provider_id)));
            }
            _ => {}
        }
        Ok(Assembled { deltas, completed: None })
    }
}
