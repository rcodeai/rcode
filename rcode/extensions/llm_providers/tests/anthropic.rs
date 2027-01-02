//! Real-protocol Anthropic adapter tests against an ephemeral loopback HTTP/SSE server.
//!
//! Spec: LLM-ACC-01, LLM-ACC-02, LLM-ACC-03

#![cfg(feature = "anthropic")]

mod common;

use common::{initialize_llm_providers, MapEnv, MockServer, Reply};
use futures_util::StreamExt;
use rcode_core::{ConfigDocument, CoreError, Extension, Scope};
use rcode_llm_providers::{
    AnthropicProvider, ApiKeySource, EnvSource, LlmProvidersExtension, ProviderSettings,
};
use rcode_protocol::{
    native_continuation_replay_prefix_bytes, DialogMessage, FinishReason, LlmProvider, LlmRequest,
    LlmStreamEvent, NativeContinuationDialect, NativeToolAppend, ParamType, ParameterSpec,
    PromptCacheContext,
    ProviderContinuation, ProviderRegistry, Role, ThinkingLevel, ToolCallRequest, ToolCallResult,
    ToolDefinition, PROVIDER_CONTINUATION_KEY, THINKING_DISPLAY_KEY, TOOL_RESULT_IS_ERROR_KEY,
};
use secrecy::SecretString;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;

fn frame(event: &str, value: Value) -> String {
    format!("event: {event}\ndata: {value}\n\n")
}

fn data_frame(value: Value) -> String {
    format!("data: {value}\n\n")
}

fn block_start(index: u32, block: Value) -> String {
    frame(
        "content_block_start",
        json!({"type": "content_block_start", "index": index, "content_block": block}),
    )
}

fn block_delta(index: u32, delta: Value) -> String {
    frame(
        "content_block_delta",
        json!({"type": "content_block_delta", "index": index, "delta": delta}),
    )
}

fn block_stop(index: u32) -> String {
    frame("content_block_stop", json!({"type": "content_block_stop", "index": index}))
}

fn settings(base_url: &str) -> ProviderSettings {
    ProviderSettings {
        base_url: base_url.to_string(),
        chat_protocol: None,
        thinking_source: rcode_llm_providers::ThinkingSource::LiveFirst,
        native_context_scope: None,
        api_key: Some(ApiKeySource::Env("MOCK_ANTHROPIC_KEY".to_string())),
        default_timeout_ms: None,
        default_max_retries: None,
        extra_headers: HashMap::from([("x-test-header".to_string(), "configured".to_string())]),
        native_tool_append: false,
    }
}

fn settings_with_scope(base_url: &str, scope: &str) -> ProviderSettings {
    let mut settings = settings(base_url);
    settings.native_context_scope = Some(scope.to_string());
    settings
}

fn provider(server: &MockServer, env: &Arc<MapEnv>) -> AnthropicProvider {
    AnthropicProvider::new(
        "anthropic",
        settings(&format!("{}/v1", server.base_url())),
        env.clone(),
    )
    .expect("build Anthropic provider")
}

fn provider_with_scope(
    server: &MockServer,
    env: &Arc<MapEnv>,
    scope: &str,
) -> AnthropicProvider {
    AnthropicProvider::new(
        "anthropic",
        settings_with_scope(&format!("{}/v1", server.base_url()), scope),
        env.clone(),
    )
    .expect("build scoped Anthropic provider")
}

async fn configured_api_key(
    api_key: &str,
    api_key_env: Option<&str>,
    env: Arc<dyn EnvSource>,
) -> String {
    let server = MockServer::start(vec![Reply::json(json!({
        "id": "msg-configured",
        "type": "message",
        "role": "assistant",
        "model": "claude-test",
        "content": [{"type": "text", "text": "configured"}],
        "stop_reason": "end_turn",
        "stop_sequence": null,
        "usage": {"input_tokens": 1, "output_tokens": 1},
    }))])
    .await;
    let extension = LlmProvidersExtension::with_env(env).expect("build extension");
    let mut document = ConfigDocument::new();
    document.insert(
        rcode_llm_providers::CONFIG_NAMESPACE.to_string(),
        json!({
            "providers": {
                "configured": {
                    "kind": "anthropic",
                    "base_url": format!("{}/v1", server.base_url()),
                    "api_key": api_key,
                    "api_key_env": api_key_env,
                }
            }
        }),
    );
    let scope = Scope::new_root(document);
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize extension");
    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry service");
    let provider = registry.get("configured").expect("configured provider");
    let mut request = request(0);
    request.provider = "configured".to_string();
    provider
        .complete(&scope, &request)
        .await
        .expect("complete configured request");

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let api_key = requests[0]
        .header("x-api-key")
        .expect("x-api-key header")
        .to_string();
    extension.shutdown(&scope).await.expect("shutdown extension");
    api_key
}

#[tokio::test]
async fn configured_anthropic_key_prefers_environment_and_falls_back_to_inline() {
    let inline = "inline-anthropic-key";
    assert_eq!(
        configured_api_key(inline, None, Arc::new(MapEnv::default())).await,
        inline
    );
    assert_eq!(
        configured_api_key(
            inline,
            None,
            Arc::new(MapEnv::new(&[("ANTHROPIC_API_KEY", "environment-anthropic-key")])),
        )
        .await,
        "environment-anthropic-key"
    );
    assert_eq!(
        configured_api_key(
            inline,
            Some("CUSTOM_ANTHROPIC_KEY"),
            Arc::new(MapEnv::new(&[
                ("ANTHROPIC_API_KEY", "default-anthropic-key"),
                ("CUSTOM_ANTHROPIC_KEY", "custom-anthropic-key"),
            ])),
        )
        .await,
        "custom-anthropic-key"
    );
    assert_eq!(
        configured_api_key(
            inline,
            Some("CUSTOM_ANTHROPIC_KEY"),
            Arc::new(MapEnv::new(&[("ANTHROPIC_API_KEY", "default-anthropic-key")])),
        )
        .await,
        inline
    );
}

fn tools() -> Vec<ToolDefinition> {
    vec![ToolDefinition {
        name: "shell".to_string(),
        description: "Run a shell command".to_string(),
        parameters: vec![
            ParameterSpec {
                name: "cmd".to_string(),
                description: "Command line".to_string(),
                param_type: ParamType::String,
                required: true,
                default: None,
            },
            ParameterSpec {
                name: "stdin".to_string(),
                description: "Optional standard input".to_string(),
                param_type: ParamType::String,
                required: false,
                default: None,
            },
        ],
        raw_json_schema: None,
    }]
}

fn expected_bgtask_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "id": {"type": "string", "minLength": 1, "pattern": "\\S"},
            "mode": {
                "type": "string",
                "enum": ["auto", "foreground", "background"],
                "default": "auto",
            },
            "policy": {
                "type": "string",
                "enum": ["always", "on_failure", "never"],
                "default": "always",
            },
        },
        "additionalProperties": false,
    })
}

fn expected_tool_description_schema() -> Value {
    json!({
        "type": "string",
        "description": "Very short single-line phrase stating intent, without explanation or repeating the command (max 32 characters).",
        "minLength": 1,
        "maxLength": 32,
        "pattern": "\\S",
    })
}

fn expected_shell_input_schema() -> Value {
    let bgtask = expected_bgtask_schema();
    json!({
        "type": "object",
        "properties": {
            "cmd": {
                "type": "string",
                "description": "Command line",
            },
            "stdin": {
                "type": "string",
                "description": "Optional standard input",
            },
            "description": expected_tool_description_schema(),
            "bgtask": bgtask,
        },
        "required": ["cmd"],
    })
}

fn assert_shell_tool_definition(body: &Value) {
    let tools = body["tools"].as_array().expect("tools array");
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["name"], json!("shell"));
    assert_eq!(tools[0]["description"], json!("Run a shell command"));
    assert_eq!(tools[0]["input_schema"], expected_shell_input_schema());
    assert_eq!(tools[0]["strict"], json!(false));
}

fn history() -> Vec<DialogMessage> {
    vec![
        DialogMessage::user("read the file", 1),
        DialogMessage::system("extra system instructions", 2),
    ]
}

fn request(max_retries: u32) -> LlmRequest {
    LlmRequest {
        provider: "anthropic".to_string(),
        model: "claude-test".to_string(),
        system_prompt: Some("You are rcode.".to_string()),
        thinking_level: None,
        messages: history(),
        tools: tools(),
        temperature: Some(0.1),
        max_tokens: Some(64),
        timeout_ms: Some(5_000),
        streaming_timeout_ms: None,
        max_retries: Some(max_retries),
        extra: Map::new(),
        native_tool_appends: Vec::new(),
    }
}

fn request_with_prior_tool_exchange(max_retries: u32, native_scope: &str) -> LlmRequest {
    let mut request = request(max_retries);
    let call = ToolCallRequest {
        id: "call_prev".to_string(),
        name: "shell".to_string(),
        arguments: Map::from_iter([("path".to_string(), json!("prior.txt"))]),
    };
    let payload = json!([{
        "type": "tool_use",
        "id": "call_prev",
        "name": "shell",
        "input": {"path": "prior.txt"},
    }]);
    let mut assistant = DialogMessage::assistant("", vec![call], 3);
    let continuation = ProviderContinuation {
        version: 1,
        provider: request.provider.clone(),
        model: request.model.clone(),
        dialect: NativeContinuationDialect::AnthropicMessages,
        scope: native_scope.to_string(),
        payload,
        prefix: prefix_fingerprint(&request, request.messages.len()),
    };
    assistant.extra.insert(
        PROVIDER_CONTINUATION_KEY.to_string(),
        serde_json::to_value(continuation).expect("serialize scoped tool history"),
    );
    request.messages.push(assistant);
    request.messages.push(DialogMessage::tool_result(
        &ToolCallResult {
            call_id: "call_prev".to_string(),
            name: "shell".to_string(),
            output: "prior contents".to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        },
        4,
    ));
    request
}

fn prefix_fingerprint(request: &LlmRequest, prefix_len: usize) -> String {
    let bytes = native_continuation_replay_prefix_bytes(request, prefix_len)
        .expect("serialize continuation request prefix");
    let digest = Sha256::digest(bytes);
    let mut prefix = String::with_capacity(64);
    for byte in digest {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        prefix.push(HEX[(byte >> 4) as usize] as char);
        prefix.push(HEX[(byte & 0x0f) as usize] as char);
    }
    prefix
}

fn followup_request(
    mut request: LlmRequest,
    assistant: DialogMessage,
    is_error: bool,
) -> LlmRequest {
    let call = assistant
        .tool_calls
        .first()
        .expect("fixture assistant contains a tool call");
    let next_timestamp = assistant.timestamp_ms + 1;
    let result = DialogMessage::tool_result(
        &ToolCallResult {
            call_id: call.id.clone(),
            name: call.name.clone(),
            output: "tool output".to_string(),
            is_error,
            truncated: false,
            images: Vec::new(),
        },
        next_timestamp,
    );
    request.messages.push(assistant);
    request.messages.push(result);
    request
        .messages
        .push(DialogMessage::user("continue", next_timestamp + 1));
    request
}

fn native_assistant(request: &LlmRequest, scope: &str) -> DialogMessage {
    let tool_call = ToolCallRequest {
        id: "toolu-validation".to_string(),
        name: "shell".to_string(),
        arguments: Map::from_iter([("cmd".to_string(), json!("ls"))]),
    };
    let payload = json!([
        {
            "type": "thinking",
            "thinking": "private-thought",
            "signature": "sig-private",
            "provider_meta": {"sequence": [1, {"sealed": true}]},
        },
        {
            "type": "text",
            "text": "native answer",
            "cache_control": {"type": "ephemeral"},
        },
        {
            "type": "redacted_thinking",
            "data": "redacted-private",
            "opaque": {"nonce": 17},
        },
        {
            "type": "tool_use",
            "id": "toolu-validation",
            "name": "shell",
            "input": {"cmd": "ls"},
            "caller": {"type": "direct"},
        },
    ]);
    let mut assistant = DialogMessage::assistant("native answer", vec![tool_call], 5);
    let continuation = ProviderContinuation {
        version: 1,
        provider: request.provider.clone(),
        model: request.model.clone(),
        dialect: NativeContinuationDialect::AnthropicMessages,
        scope: scope.to_string(),
        payload,
        prefix: prefix_fingerprint(request, request.messages.len()),
    };
    assistant.extra.insert(
        PROVIDER_CONTINUATION_KEY.to_string(),
        serde_json::to_value(continuation).expect("serialize Anthropic continuation fixture"),
    );
    assistant
}

fn env() -> Arc<MapEnv> {
    Arc::new(MapEnv::new(&[(
        "MOCK_ANTHROPIC_KEY",
        "sk-ant-loopback",
    )]))
}

fn assert_null_arguments_error(error: CoreError) {
    match error {
        CoreError::External { message, .. } => {
            assert!(message.contains("non-object"), "unexpected message: {message}");
            assert!(message.contains("null"), "unexpected message: {message}");
        }
        other => panic!("expected CoreError::External, got {other:?}"),
    }
}

fn assert_id_error(error: CoreError) {
    match error {
        CoreError::External { message, .. } => {
            assert!(message.contains("id"), "unexpected message: {message}");
        }
        other => panic!("expected CoreError::External, got {other:?}"),
    }
}

fn assert_arguments_error(error: CoreError) {
    match error {
        CoreError::External { message, .. } => {
            assert!(
                message.contains("arguments") || message.contains("non-object"),
                "unexpected message: {message}"
            );
        }
        other => panic!("expected CoreError::External, got {other:?}"),
    }
}

fn assert_external_error_contains(error: &CoreError, expected: &str) {
    match error {
        CoreError::External { message, .. } => {
            assert!(message.contains(expected), "unexpected diagnostic: {message}");
        }
        other => panic!("expected CoreError::External, got {other:?}"),
    }
}

#[tokio::test]
async fn streams_text_then_completed_with_tool_use_and_usage() {
    let first_input = "{\"cmd\":\"".to_string();
    let second_input = "ls\"}".to_string();
    let frames = vec![
        frame(
            "message_start",
            json!({
                "type": "message_start",
                "message": {
                    "id": "msg_1",
                    "type": "message",
                    "role": "assistant",
                    "model": "claude-test",
                    "content": [],
                    "stop_reason": null,
                    "usage": {
                        "input_tokens": 9,
                        "output_tokens": 1,
                        "cache_read_input_tokens": 2,
                        "cache_creation_input_tokens": 3,
                    },
                },
            }),
        ),
        frame(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "text", "text": ""},
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": "Anth"},
            }),
        ),
        data_frame(json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "ropic"},
        })),
        data_frame(json!({"type": "content_block_stop", "index": 0})),
        frame(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 1,
                "content_block": {
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "shell",
                    "input": {},
                },
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 1,
                "delta": {"type": "input_json_delta", "partial_json": first_input},
            }),
        ),
        data_frame(json!({
            "type": "content_block_delta",
            "index": 1,
            "delta": {"type": "input_json_delta", "partial_json": second_input},
        })),
        data_frame(json!({"type": "content_block_stop", "index": 1})),
        frame(
            "message_delta",
            json!({
                "type": "message_delta",
                "delta": {"stop_reason": "tool_use", "stop_sequence": null},
                "usage": {
                    "output_tokens": 6,
                    "cache_read_input_tokens": 2,
                    "cache_creation_input_tokens": 3,
                },
            }),
        ),
        frame("message_stop", json!({"type": "message_stop"})),
    ];
    let server = MockServer::start(vec![Reply::sse(frames)]).await;
    let env = env();
    let provider = provider_with_scope(&server, &env, "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());

    let mut stream = provider
        .stream(
            &scope,
            &request_with_prior_tool_exchange(0, "anthropic-account-a"),
        )
        .await
        .expect("start Anthropic stream");
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("stream event"));
    }
    assert_eq!(events.len(), 3);
    assert_eq!(events[0], LlmStreamEvent::TextDelta("Anth".to_string()));
    assert_eq!(events[1], LlmStreamEvent::TextDelta("ropic".to_string()));
    let LlmStreamEvent::Completed(response) = &events[2] else {
        panic!("expected terminal Completed event, got {:?}", events[2]);
    };
    assert_eq!(response.message.role, Role::Assistant);
    assert_eq!(response.message.content, "Anthropic");
    assert_eq!(response.message.tool_calls.len(), 1);
    let call = &response.message.tool_calls[0];
    assert_eq!(call.id, "toolu_1");
    assert_eq!(call.name, "shell");
    assert_eq!(call.arguments["cmd"], json!("ls"));
    assert_eq!(response.finish_reason, FinishReason::ToolCalls);
    assert_eq!(response.usage.input_tokens, 9);
    assert_eq!(response.usage.output_tokens, 6);
    assert_eq!(response.usage.measured.input_tokens, Some(14));
    assert_eq!(response.usage.measured.output_tokens, Some(6));
    assert_eq!(response.usage.measured.cache_read_input_tokens, Some(2));
    assert_eq!(response.usage.measured.cache_write_input_tokens, Some(3));
    assert_eq!(response.extra["id"], json!("msg_1"));
    assert_eq!(response.extra["model"], json!("claude-test"));

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let recorded = &requests[0];
    assert_eq!(recorded.method, "POST");
    assert_eq!(recorded.path, "/v1/messages");
    assert_eq!(recorded.header("x-api-key"), Some("sk-ant-loopback"));
    assert_eq!(recorded.header("anthropic-version"), Some("2023-06-01"));
    assert_eq!(recorded.header("x-test-header"), Some("configured"));
    assert!(recorded.header("authorization").is_none());
    let body = recorded.json();
    assert_eq!(body["model"], json!("claude-test"));
    assert!(body.get("thinking").is_none());
    assert!(body.get("output_config").is_none());
    assert_eq!(body["stream"], json!(true));
    assert_eq!(body["max_tokens"], json!(64));
    assert_eq!(
        body["system"],
        json!("You are rcode.\n\nextra system instructions")
    );
    assert_eq!(body["messages"][0]["role"], json!("user"));
    assert_eq!(
        body["messages"][0]["content"][0],
        json!({"type": "text", "text": "read the file"})
    );
    assert_eq!(body["messages"][1]["role"], json!("assistant"));
    assert_eq!(
        body["messages"][1]["content"][0],
        json!({
            "type": "tool_use",
            "id": "call_prev",
            "name": "shell",
            "input": {"path": "prior.txt"},
        })
    );
    assert_eq!(body["messages"][2]["role"], json!("user"));
    assert_eq!(
        body["messages"][2]["content"][0],
        json!({
            "type": "tool_result",
            "tool_use_id": "call_prev",
            "content": "prior contents",
            "is_error": false,
        })
    );
    assert_shell_tool_definition(&body);
}

#[tokio::test]
async fn complete_decodes_thinking_blocks_without_answer_or_signature_leakage() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "id": "msg-thinking",
            "model": "claude-test",
            "content": [
                {"type": "thinking", "thinking": "plan", "signature": "sig-1"},
                {"type": "text", "text": "answer"},
                {"type": "thinking", "thinking": "", "signature": "sig-empty"},
                {"type": "redacted_thinking", "data": "opaque-secret"},
                {"type": "thinking", "thinking": " more", "signature": "sig-2"},
            ],
            "stop_reason": "end_turn",
            "usage": {
                "input_tokens": 4,
                "output_tokens": 5,
                "cache_read_input_tokens": 2,
                "cache_creation_input_tokens": 3,
            },
        })),
        Reply::json(json!({
            "content": [{"type": "text", "text": "plain"}],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })),
        Reply::json(json!({
            "content": [{"type": "redacted_thinking", "data": "opaque-secret"}],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("complete with thinking blocks");
    assert_eq!(response.message.content, "answer");
    assert_eq!(response.extra["thinking"], json!("plan more"));
    assert_eq!(response.usage.input_tokens, 4);
    assert_eq!(response.usage.output_tokens, 5);
    assert_eq!(response.usage.measured.input_tokens, Some(9));
    assert_eq!(response.usage.measured.output_tokens, Some(5));
    assert_eq!(response.usage.measured.cache_read_input_tokens, Some(2));
    assert_eq!(response.usage.measured.cache_write_input_tokens, Some(3));
    assert!(!response.message.content.contains("sig-1"));
    assert!(!response.message.content.contains("opaque-secret"));

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("complete without thinking blocks");
    assert_eq!(response.message.content, "plain");
    assert!(response.extra.get("thinking").is_none());

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("complete with only redacted thinking");
    assert_eq!(response.message.content, "");
    assert!(response.extra.get("thinking").is_none());
    assert_eq!(server.request_count(), 3);
}
#[tokio::test]
async fn malformed_anthropic_cache_usage_stays_unknown_and_inclusive_input_is_checked() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "content": [{"type": "text", "text": "answer"}],
            "stop_reason": "end_turn",
            "usage": {
                "input_tokens": 4,
                "output_tokens": 0,
                "cache_read_input_tokens": "malformed",
                "cache_creation_input_tokens": 0,
            },
        })),
        Reply::json(json!({
            "content": [{"type": "text", "text": "answer"}],
            "stop_reason": "end_turn",
            "usage": {
                "input_tokens": 4,
                "output_tokens": 0,
                "cache_creation_input_tokens": 0,
            },
        })),
        Reply::json(json!({
            "content": [{"type": "text", "text": "answer"}],
            "stop_reason": "end_turn",
            "usage": {
                "input_tokens": u64::MAX,
                "output_tokens": 0,
                "cache_read_input_tokens": 1,
                "cache_creation_input_tokens": 0,
            },
        })),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let malformed = provider
        .complete(&scope, &request(0))
        .await
        .expect("malformed optional cache usage does not fail completion");
    assert_eq!(malformed.usage.input_tokens, 4);
    assert_eq!(malformed.usage.output_tokens, 0);
    assert_eq!(malformed.usage.measured.input_tokens, None);
    assert_eq!(malformed.usage.measured.output_tokens, Some(0));
    assert_eq!(malformed.usage.measured.cache_read_input_tokens, None);
    assert_eq!(malformed.usage.measured.cache_write_input_tokens, Some(0));

    let missing = provider
        .complete(&scope, &request(0))
        .await
        .expect("missing optional cache usage does not fail completion");
    assert_eq!(missing.usage.measured.input_tokens, None);
    assert_eq!(missing.usage.measured.cache_read_input_tokens, None);
    assert_eq!(missing.usage.measured.cache_write_input_tokens, Some(0));

    let overflow = provider
        .complete(&scope, &request(0))
        .await
        .expect("overflowing inclusive input does not fail completion");
    assert_eq!(overflow.usage.input_tokens, u64::MAX);
    assert_eq!(overflow.usage.measured.input_tokens, None);
    assert_eq!(overflow.usage.measured.cache_read_input_tokens, Some(1));
    assert_eq!(overflow.usage.measured.cache_write_input_tokens, Some(0));
}

#[tokio::test]
async fn streams_initial_thinking_text_and_thinking_deltas_in_order() {
    let frames = vec![
        frame(
            "message_start",
            json!({
                "type": "message_start",
                "message": {
                    "id": "msg-stream-thinking",
                    "model": "claude-test",
                    "usage": {"input_tokens": 7, "output_tokens": 1},
                },
            }),
        ),
        frame(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 0,
                "content_block": {
                    "type": "thinking",
                    "thinking": "plan",
                    "signature": "sig-1",
                },
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "thinking_delta", "thinking": " more"},
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "signature_delta", "signature": "sig-2"},
            }),
        ),
        frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
        frame(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 1,
                "content_block": {"type": "redacted_thinking", "data": "opaque-secret"},
            }),
        ),
        frame("content_block_stop", json!({"type": "content_block_stop", "index": 1})),
        frame(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 2,
                "content_block": {"type": "text", "text": ""},
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 2,
                "delta": {"type": "text_delta", "text": "Ans"},
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 2,
                "delta": {"type": "text_delta", "text": "wer"},
            }),
        ),
        frame("content_block_stop", json!({"type": "content_block_stop", "index": 2})),
        frame(
            "message_delta",
            json!({
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn"},
                "usage": {"output_tokens": 5},
            }),
        ),
        frame("message_stop", json!({"type": "message_stop"})),
    ];
    let server = MockServer::start(vec![Reply::sse(frames)]).await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start Anthropic stream");
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("stream event"));
    }
    assert_eq!(events.len(), 5);
    assert_eq!(events[0], LlmStreamEvent::ThinkingDelta("plan".to_string()));
    assert_eq!(events[1], LlmStreamEvent::ThinkingDelta(" more".to_string()));
    assert_eq!(events[2], LlmStreamEvent::TextDelta("Ans".to_string()));
    assert_eq!(events[3], LlmStreamEvent::TextDelta("wer".to_string()));
    let LlmStreamEvent::Completed(response) = &events[4] else {
        panic!("expected terminal Completed event, got {:?}", events[4]);
    };
    assert_eq!(response.message.content, "Answer");
    assert_eq!(response.extra["thinking"], json!("plan more"));
    assert_eq!(response.extra["id"], json!("msg-stream-thinking"));
    assert_eq!(response.usage.input_tokens, 7);
    assert_eq!(response.usage.output_tokens, 5);
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn stream_records_request_span_for_buffered_metadata_and_terminal() {
    let response_body = [
        frame(
            "message_start",
            json!({
                "type": "message_start",
                "message": {
                    "id": "msg-buffered",
                    "model": "claude-test",
                    "role": "assistant",
                    "usage": {"input_tokens": 1, "output_tokens": 0},
                },
            }),
        ),
        block_start(0, json!({"type": "text", "text": "Hello"})),
        block_stop(0),
        frame(
            "message_delta",
            json!({
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn"},
                "usage": {"output_tokens": 4},
            }),
        ),
        frame("message_stop", json!({"type": "message_stop"})),
    ]
    .concat();
    let server = MockServer::start(vec![Reply::sse(vec![response_body])]).await;
    let env = env();
    let provider = provider_with_scope(&server, &env, "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start Anthropic stream");
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("stream event"));
    }
    assert_eq!(events.len(), 2);
    assert_eq!(events[0], LlmStreamEvent::TextDelta("Hello".to_string()));
    let LlmStreamEvent::Completed(response) = &events[1] else {
        panic!("expected terminal Completed event, got {:?}", events[1]);
    };

    assert_eq!(response.message.content, "Hello");
    assert_eq!(response.finish_reason, FinishReason::Stop);
    assert_eq!(response.usage.output_tokens, 4);
    assert!(response.request_output_duration_ns.is_some());
    assert_eq!(server.request_count(), 1);
}


#[tokio::test]
async fn complete_parses_text_and_tool_use_blocks() {
    let server = MockServer::start(vec![Reply::json(json!({
        "id": "msg_2",
        "type": "message",
        "role": "assistant",
        "model": "claude-test",
        "content": [
            {"type": "text", "text": "done"},
            {"type": "tool_use", "id": "toolu_2", "name": "shell", "input": {"cmd": "pwd"}},
        ],
        "stop_reason": "tool_use",
        "usage": {"input_tokens": 3, "output_tokens": 4},
    }))])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("complete Anthropic request");
    assert_eq!(response.message.content, "done");
    assert_eq!(response.finish_reason, FinishReason::ToolCalls);
    assert_eq!(response.message.tool_calls[0].id, "toolu_2");
    assert_eq!(response.message.tool_calls[0].name, "shell");
    assert_eq!(response.message.tool_calls[0].arguments["cmd"], json!("pwd"));
    let continuation = response
        .message
        .extra
        .get(PROVIDER_CONTINUATION_KEY)
        .expect("automatic native identity captures tool-use continuation");
    assert_eq!(continuation["version"], json!(1));
    assert_eq!(continuation["dialect"], json!("anthropic_messages"));
    assert_eq!(
        continuation["payload"],
        json!([
            {"type": "text", "text": "done"},
            {"type": "tool_use", "id": "toolu_2", "name": "shell", "input": {"cmd": "pwd"}},
        ])
    );
    assert_eq!(response.usage.input_tokens, 3);
    assert_eq!(response.usage.output_tokens, 4);

    let body = server.requests()[0].json();
    assert_eq!(body["stream"], json!(false));
    assert_shell_tool_definition(&body);
}

#[tokio::test]
async fn complete_round_trips_full_native_content_blocks() {
    let expected_blocks = vec![
        json!({
            "type": "text",
            "text": "The ",
            "vendor_text": {"spans": [1, 2]},
        }),
        json!({
            "type": "thinking",
            "thinking": "plan",
            "signature": "private-signature",
            "vendor_thinking": {"version": 3},
        }),
        json!({
            "type": "redacted_thinking",
            "data": "private-redacted-payload",
            "vendor_redacted": [false, {"opaque": "value"}],
        }),
        json!({
            "type": "text",
            "text": "answer",
            "cache_control": {"type": "ephemeral"},
        }),
        json!({
            "type": "tool_use",
            "id": "toolu_native_complete",
            "name": "shell",
            "input": {"cmd": "pwd"},
            "caller": {"type": "direct"},
        }),
        json!({
            "type": "future_native_block",
            "payload": {"items": ["keep", 7, true]},
        }),
    ];
    let server = MockServer::start(vec![
        Reply::json(json!({
            "id": "msg-native-complete",
            "model": "claude-test",
            "content": expected_blocks.clone(),
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 8, "output_tokens": 9},
        })),
        Reply::json(json!({
            "content": [{"type": "text", "text": "continued"}],
            "stop_reason": "end_turn",
        })),
    ])
    .await;
    let env = env();
    let provider = provider_with_scope(&server, &env, "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let request = request(0);

    let response = provider
        .complete(&scope, &request)
        .await
        .expect("complete with full Anthropic continuation");
    assert_eq!(response.message.content, "The answer");
    assert_eq!(response.extra["thinking"], json!("plan"));
    assert!(!response.message.content.contains("private-signature"));
    assert!(!response.message.content.contains("private-redacted-payload"));
    assert_eq!(response.message.tool_calls.len(), 1);
    assert_eq!(response.message.tool_calls[0].id, "toolu_native_complete");
    assert_eq!(response.message.tool_calls[0].arguments["cmd"], json!("pwd"));

    let continuation: ProviderContinuation = serde_json::from_value(
        response.message.extra[PROVIDER_CONTINUATION_KEY].clone(),
    )
    .expect("versioned Anthropic continuation");
    assert_eq!(continuation.version, 1);
    assert_eq!(continuation.provider, "anthropic");
    assert_eq!(continuation.model, "claude-test");
    assert_eq!(continuation.dialect, NativeContinuationDialect::AnthropicMessages);
    assert_eq!(continuation.scope, "anthropic-account-a");
    assert_eq!(continuation.payload, json!(expected_blocks));
    assert_eq!(
        continuation.prefix,
        prefix_fingerprint(&request, request.messages.len())
    );

    let followup = followup_request(request, response.message.clone(), true);
    provider
        .complete(&scope, &followup)
        .await
        .expect("replay exact Anthropic content blocks");
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    let body = requests[1].json();
    assert_eq!(body["messages"][1]["role"], json!("assistant"));
    assert_eq!(body["messages"][1]["content"], json!(expected_blocks));
    assert_eq!(
        body["messages"][2]["content"][0],
        json!({
            "type": "tool_result",
            "tool_use_id": "toolu_native_complete",
            "content": "tool output",
            "is_error": true,
        })
    );
}

#[test]
fn native_continuation_capability_uses_automatic_or_explicit_scope() {
    let provider = AnthropicProvider::new(
        "anthropic",
        settings("https://example.invalid/v1"),
        env(),
    )
    .expect("build automatic-scope Anthropic provider");
    let automatic = provider
        .native_continuation()
        .expect("automatic Anthropic continuation capability");
    assert_eq!(automatic.dialect, NativeContinuationDialect::AnthropicMessages);
    assert!(!automatic.scope.is_empty());
    assert_ne!(automatic.scope, "anthropic-account-a");

    let provider = AnthropicProvider::new(
        "anthropic",
        settings_with_scope("https://example.invalid/v1", "anthropic-account-a"),
        env(),
    )
    .expect("build explicitly scoped Anthropic provider");
    let explicit = provider
        .native_continuation()
        .expect("explicit Anthropic continuation capability");
    assert_eq!(explicit.dialect, NativeContinuationDialect::AnthropicMessages);
    assert_eq!(explicit.scope, "anthropic-account-a");
}

#[tokio::test]
async fn streams_round_trip_full_native_content_and_citations_in_index_order() {
    let frames = vec![
        frame(
            "message_start",
            json!({
                "type": "message_start",
                "message": {
                    "id": "msg-native-stream",
                    "model": "claude-test",
                    "usage": {"input_tokens": 5, "output_tokens": 1},
                },
            }),
        ),
        frame(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 0,
                "content_block": {
                    "type": "text",
                    "text": "",
                    "vendor_text": {"segment": 0},
                    "citations": null,
                },
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": "Stream"},
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {
                    "type": "citations_delta",
                    "citation": {
                        "type": "char_location",
                        "cited_text": "Stream",
                        "document_index": 0,
                        "start_char_index": 0,
                        "end_char_index": 6,
                    },
                },
            }),
        ),
        frame(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 1,
                "content_block": {
                    "type": "thinking",
                    "thinking": "plan",
                    "signature": "private-signature-start",
                    "vendor_thinking": {"mode": "extended"},
                },
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 1,
                "delta": {"type": "thinking_delta", "thinking": " more"},
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 1,
                "delta": {"type": "signature_delta", "signature": "-private-signature-end"},
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {
                    "type": "citations_delta",
                    "citation": {
                        "type": "page_location",
                        "cited_text": "answer",
                        "document_index": 1,
                        "start_page_number": 2,
                        "end_page_number": 3,
                    },
                },
            }),
        ),
        frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
        frame("content_block_stop", json!({"type": "content_block_stop", "index": 1})),
        frame(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 2,
                "content_block": {
                    "type": "redacted_thinking",
                    "data": "private-redacted-stream",
                    "vendor_redacted": {"opaque": [4, 8]},
                },
            }),
        ),
        frame("content_block_stop", json!({"type": "content_block_stop", "index": 2})),
        frame(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 3,
                "content_block": {
                    "type": "text",
                    "text": "",
                    "cache_control": {"type": "ephemeral"},
                },
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 3,
                "delta": {"type": "text_delta", "text": " answer"},
            }),
        ),
        frame("content_block_stop", json!({"type": "content_block_stop", "index": 3})),
        frame(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 4,
                "content_block": {
                    "type": "tool_use",
                    "id": "toolu_native_stream",
                    "name": "shell",
                    "input": {},
                    "caller": {"type": "direct", "tool_id": "caller-4"},
                },
            }),
        ),
        frame(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 4,
                "delta": {"type": "input_json_delta", "partial_json": "{\"cmd\":\"pwd\"}"},
            }),
        ),
        frame("content_block_stop", json!({"type": "content_block_stop", "index": 4})),
        frame(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 5,
                "content_block": {
                    "type": "future_native_block",
                    "payload": {"ordered": ["unknown", 12, false]},
                },
            }),
        ),
        frame("content_block_stop", json!({"type": "content_block_stop", "index": 5})),
        frame(
            "message_delta",
            json!({
                "type": "message_delta",
                "delta": {"stop_reason": "tool_use"},
                "usage": {"output_tokens": 7},
            }),
        ),
        frame("message_stop", json!({"type": "message_stop"})),
    ];
    let expected_blocks = json!([
        {
            "type": "text",
            "text": "Stream",
            "vendor_text": {"segment": 0},
            "citations": [
                {
                    "type": "char_location",
                    "cited_text": "Stream",
                    "document_index": 0,
                    "start_char_index": 0,
                    "end_char_index": 6,
                },
                {
                    "type": "page_location",
                    "cited_text": "answer",
                    "document_index": 1,
                    "start_page_number": 2,
                    "end_page_number": 3,
                },
            ],
        },
        {
            "type": "thinking",
            "thinking": "plan more",
            "signature": "private-signature-start-private-signature-end",
            "vendor_thinking": {"mode": "extended"},
        },
        {
            "type": "redacted_thinking",
            "data": "private-redacted-stream",
            "vendor_redacted": {"opaque": [4, 8]},
        },
        {
            "type": "text",
            "text": " answer",
            "cache_control": {"type": "ephemeral"},
        },
        {
            "type": "tool_use",
            "id": "toolu_native_stream",
            "name": "shell",
            "input": {"cmd": "pwd"},
            "caller": {"type": "direct", "tool_id": "caller-4"},
        },
        {"type": "future_native_block", "payload": {"ordered": ["unknown", 12, false]}},
    ]);
    let server = MockServer::start(vec![
        Reply::sse(frames),
        Reply::json(json!({
            "content": [{"type": "text", "text": "continued"}],
            "stop_reason": "end_turn",
        })),
    ])
    .await;
    let env = env();
    let provider = provider_with_scope(&server, &env, "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let request = request(0);
    let mut stream = provider
        .stream(&scope, &request)
        .await
        .expect("start scoped Anthropic stream");
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("Anthropic stream event"));
    }
    assert_eq!(events.len(), 5);
    assert_eq!(events[0], LlmStreamEvent::TextDelta("Stream".to_string()));
    assert_eq!(events[1], LlmStreamEvent::ThinkingDelta("plan".to_string()));
    assert_eq!(events[2], LlmStreamEvent::ThinkingDelta(" more".to_string()));
    assert_eq!(events[3], LlmStreamEvent::TextDelta(" answer".to_string()));
    let LlmStreamEvent::Completed(response) = events.pop().expect("terminal event") else {
        panic!("expected terminal Completed event");
    };
    assert_eq!(response.message.content, "Stream answer");
    assert_eq!(response.extra["thinking"], json!("plan more"));
    assert_eq!(response.message.tool_calls.len(), 1);
    assert_eq!(response.message.tool_calls[0].arguments["cmd"], json!("pwd"));
    assert!(!response.extra["thinking"].as_str().unwrap().contains("private-signature"));
    assert!(!response.extra["thinking"].as_str().unwrap().contains("private-redacted-stream"));
    let continuation: ProviderContinuation = serde_json::from_value(
        response.message.extra[PROVIDER_CONTINUATION_KEY].clone(),
    )
    .expect("streamed Anthropic continuation");
    assert_eq!(continuation.payload, expected_blocks);
    assert_eq!(continuation.provider, "anthropic");
    assert_eq!(continuation.model, "claude-test");
    assert_eq!(continuation.dialect, NativeContinuationDialect::AnthropicMessages);
    assert_eq!(continuation.scope, "anthropic-account-a");
    assert_eq!(
        continuation.prefix,
        prefix_fingerprint(&request, request.messages.len())
    );

    let followup = followup_request(request, response.message.clone(), false);
    provider
        .complete(&scope, &followup)
        .await
        .expect("replay streamed native content blocks");
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    let body = requests[1].json();
    assert_eq!(body["messages"][1]["content"], expected_blocks);
    assert_eq!(
        body["messages"][2]["content"][0]["is_error"],
        json!(false)
    );
}

#[tokio::test]
async fn native_replay_rejects_folded_system_suffix_before_http() {
    let server = MockServer::start(vec![Reply::json(json!({
        "content": [{"type": "text", "text": "ok"}],
        "stop_reason": "end_turn",
    }))])
    .await;
    let provider = provider_with_scope(&server, &env(), "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let mut valid = request_with_prior_tool_exchange(0, "anthropic-account-a");
    valid.messages.push(DialogMessage::system("", 5));
    let mut invalid = valid.clone();
    invalid.messages.push(DialogMessage::system(
        "change the global system prompt",
        6,
    ));
    let mut malformed_mailbox = valid.clone();
    let mut malformed_notice = DialogMessage::system("not a valid mailbox notice", 6);
    malformed_notice
        .extra
        .insert("mailbox_from".to_string(), json!(42));
    malformed_mailbox.messages.push(malformed_notice);

    for invalid in [&invalid, &malformed_mailbox] {
        let error = provider
            .complete(&scope, invalid)
            .await
            .expect_err("reject suffix");
        assert_external_error_contains(&error, "changes the system prompt");
        let error = match provider.stream(&scope, invalid).await {
            Err(error) => error,
            Ok(_) => panic!("stream dispatched with a changed system suffix"),
        };
        assert_external_error_contains(&error, "changes the system prompt");
    }
    assert_eq!(server.request_count(), 0);

    provider.complete(&scope, &valid).await.expect("empty system suffix is not folded");
    assert_eq!(
        server.requests()[0].json()["system"],
        json!("You are rcode.\n\nextra system instructions"),
    );
}

#[tokio::test]
async fn native_thinking_requires_nonempty_signature_for_capture_and_replay() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "content": [{"type": "thinking", "thinking": "unsigned"}],
            "stop_reason": "end_turn",
        })),
        Reply::sse(vec![
            block_start(0, json!({"type": "thinking", "thinking": "", "signature": ""})),
            block_stop(0),
            data_frame(json!({"type": "message_stop"})),
        ]),
    ])
    .await;
    let provider = provider_with_scope(&server, &env(), "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let base = request(0);

    let error = provider.complete(&scope, &base).await.expect_err("missing signature");
    assert_external_error_contains(&error, "nonempty signature");
    let mut stream = provider.stream(&scope, &base).await.expect("start stream");
    let error = stream.next().await.expect("terminal error").expect_err("empty signature");
    assert_external_error_contains(&error, "nonempty signature");
    assert!(stream.next().await.is_none());

    let mut assistant = native_assistant(&base, "anthropic-account-a");
    assistant.extra.get_mut(PROVIDER_CONTINUATION_KEY).unwrap()["payload"][0]["signature"] =
        json!("");
    let replay = followup_request(base, assistant, false);
    let error = provider.complete(&scope, &replay).await.expect_err("unsigned replay");
    assert_external_error_contains(&error, "nonempty signature");
    assert_eq!(server.request_count(), 2);
}

#[tokio::test]
async fn successful_native_stream_requires_a_stop_for_each_started_block() {
    let frames = vec![
        block_start(0, json!({"type": "text", "text": ""})),
        block_start(1, json!({"type": "tool_use", "id": "call-open", "name": "shell", "input": {}})),
        block_stop(0),
        data_frame(json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}})),
        data_frame(json!({"type": "message_stop"})),
    ];
    let server = MockServer::start(vec![Reply::sse(frames)]).await;
    let provider = provider_with_scope(&server, &env(), "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let mut stream = provider.stream(&scope, &request(0)).await.expect("start stream");
    let error = stream.next().await.expect("terminal error").expect_err("unclosed tool block");
    assert_external_error_contains(&error, "unclosed content block");
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn max_tokens_preserves_partial_answer_without_tool_calls_or_native_state() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "content": [
                {"type": "text", "text": "partial answer"},
                {"type": "tool_use", "id": "call-closed", "name": "shell", "input": {}},
                {"type": "tool_use", "id": "call-open", "name": "shell", "input": "unfinished"},
            ],
            "stop_reason": "max_tokens",
            "usage": {"output_tokens": 9},
        })),
        Reply::sse(vec![
            block_start(0, json!({"type": "text", "text": ""})),
            block_delta(0, json!({"type": "text_delta", "text": "partial answer"})),
            block_stop(0),
            block_start(1, json!({"type": "tool_use", "id": "call-closed", "name": "shell", "input": {}})),
            block_stop(1),
            block_start(2, json!({"type": "tool_use", "id": "call-open", "name": "shell", "input": {}})),
            block_delta(2, json!({"type": "input_json_delta", "partial_json": "{\"cmd\":"})),
            data_frame(json!({
                "type": "message_delta",
                "delta": {"stop_reason": "max_tokens"},
                "usage": {"output_tokens": 9},
            })),
            data_frame(json!({"type": "message_stop"})),
        ]),
    ])
    .await;
    let provider = provider_with_scope(&server, &env(), "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let request = request(0);
    let complete = provider.complete(&scope, &request).await.expect("truncated response");

    let mut stream = provider.stream(&scope, &request).await.expect("start stream");
    assert_eq!(
        stream.next().await.expect("text event").expect("readable text"),
        LlmStreamEvent::TextDelta("partial answer".to_string()),
    );
    let LlmStreamEvent::Completed(streamed) =
        stream.next().await.expect("terminal event").expect("truncated response")
    else {
        panic!("expected Completed");
    };
    assert!(stream.next().await.is_none());

    for response in [complete, streamed] {
        assert_eq!(response.finish_reason, FinishReason::MaxTokens);
        assert_eq!(response.message.content, "partial answer");
        assert_eq!(response.usage.output_tokens, 9);
        assert!(response.message.tool_calls.is_empty());
        assert!(!response.message.extra.contains_key(PROVIDER_CONTINUATION_KEY));
    }
}

#[tokio::test]
async fn native_stream_rejects_unknown_content_block_mutations_for_automatic_identity() {
    let with_mutation = |mutation| {
        vec![
            block_start(0, json!({"type": "text", "text": ""})),
            mutation,
            block_stop(0),
            data_frame(json!({"type": "message_stop"})),
        ]
    };
    let unknown = block_delta(0, json!({"type": "future_delta", "value": "opaque"}));
    let extra_field = block_delta(0, json!({"type": "text_delta", "text": "", "extra": "opaque"}));
    let automatic_mutation = with_mutation(unknown.clone());
    let server = MockServer::start(vec![
        Reply::sse(with_mutation(unknown)),
        Reply::sse(with_mutation(extra_field)),
        Reply::sse(automatic_mutation),
    ])
    .await;
    let env = env();
    let scoped = provider_with_scope(&server, &env, "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let request = request(0);
    for _ in 0..2 {
        let mut stream = scoped.stream(&scope, &request).await.expect("start stream");
        let error = stream.next().await.expect("terminal error").expect_err("unknown mutation");
        assert_external_error_contains(&error, "unsupported native content-block mutation");
        assert!(stream.next().await.is_none());
    }

    let automatic = provider(&server, &env);
    let mut stream = automatic
        .stream(&scope, &request)
        .await
        .expect("start automatic native stream");
    let error = stream
        .next()
        .await
        .expect("terminal error")
        .expect_err("automatic identity rejects unknown mutation");
    assert_external_error_contains(&error, "unsupported native content-block mutation");
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn native_responses_reject_credential_echoes_in_extension_fields() {
    let echoed_secret = "sk-ant-loopback";
    let response_content = json!([{
        "type": "text",
        "text": "safe answer",
        "vendor_extension": {"nested": [echoed_secret]},
    }]);
    let server = MockServer::start(vec![
        Reply::json(json!({
            "content": response_content.clone(),
            "stop_reason": "end_turn",
        })),
        Reply::sse(vec![
            block_start(0, response_content[0].clone()),
            block_stop(0),
            data_frame(json!({"type": "message_stop"})),
        ]),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let complete_error = provider
        .complete(&scope, &request(0))
        .await
        .expect_err("native complete must reject echoed dispatch credentials");
    match complete_error {
        CoreError::External { message, .. } => {
            assert!(!message.contains(echoed_secret));
        }
        other => panic!("expected a credential-echo rejection, got {other:?}"),
    }

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start stream");
    let mut stream_error = None;
    while let Some(event) = stream.next().await {
        match event {
            Err(error) => {
                stream_error = Some(error);
                break;
            }
            Ok(LlmStreamEvent::Completed(_)) => {
                panic!("native stream exposed an echoed dispatch credential")
            }
            Ok(_) => {}
        }
    }
    let stream_error = stream_error.expect("native stream rejects echoed dispatch credentials");
    match stream_error {
        CoreError::External { message, .. } => {
            assert!(!message.contains(echoed_secret));
        }
        other => panic!("expected a credential-echo rejection, got {other:?}"),
    }
    assert!(stream.next().await.is_none());
    assert_eq!(server.request_count(), 2);
}

#[tokio::test]
async fn invalid_native_continuations_and_tool_pairs_fail_before_http() {
    let server = MockServer::start(vec![]).await;
    let env = env();
    let scoped_provider = provider_with_scope(&server, &env, "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let base_request = request(0);
    let assistant = native_assistant(&base_request, "anthropic-account-a");
    let assistant_index = base_request.messages.len();
    let valid = followup_request(base_request.clone(), assistant, false);

    let mut malformed = valid.clone();
    malformed.messages[assistant_index].extra.insert(
        PROVIDER_CONTINUATION_KEY.to_string(),
        json!({"version": 1}),
    );

    let mut missing_active_continuation = valid.clone();
    missing_active_continuation.messages.pop();
    missing_active_continuation.messages[assistant_index]
        .extra
        .remove(PROVIDER_CONTINUATION_KEY);
    let mut wrong_source = valid.clone();
    wrong_source.messages[assistant_index].extra[PROVIDER_CONTINUATION_KEY]["provider"] =
        json!("other-provider");

    let mut wrong_model = valid.clone();
    wrong_model.messages[assistant_index].extra[PROVIDER_CONTINUATION_KEY]["model"] =
        json!("other-model");

    let mut wrong_dialect = valid.clone();
    wrong_dialect.messages[assistant_index].extra[PROVIDER_CONTINUATION_KEY]["dialect"] =
        json!("openai_responses");

    let mut wrong_scope = valid.clone();
    wrong_scope.messages[assistant_index].extra[PROVIDER_CONTINUATION_KEY]["scope"] =
        json!("other-account");

    let mut wrong_version = valid.clone();
    wrong_version.messages[assistant_index].extra[PROVIDER_CONTINUATION_KEY]["version"] =
        json!(2);

    let mut stale_prefix = valid.clone();
    stale_prefix.messages[0].content.push('!');

    let mut malformed_payload = valid.clone();
    malformed_payload.messages[assistant_index].extra[PROVIDER_CONTINUATION_KEY]["payload"] =
        json!("not-an-array");

    let mut tampered_projection = valid.clone();
    tampered_projection.messages[assistant_index].extra[PROVIDER_CONTINUATION_KEY]["payload"][1]
        ["text"] = json!("different answer");

    let mut mismatched_tool_result = valid.clone();
    mismatched_tool_result.messages[assistant_index + 1].tool_call_id =
        Some("wrong-tool-call".to_string());

    let mut incomplete_tool_pair = valid.clone();
    incomplete_tool_pair.messages.truncate(assistant_index + 1);
    let mut malformed_error_bit = valid.clone();
    malformed_error_bit.messages[assistant_index + 1]
        .extra
        .insert(TOOL_RESULT_IS_ERROR_KEY.to_string(), json!("true"));

    let invalid_requests = [
        ("missing active continuation", missing_active_continuation),
        ("malformed envelope", malformed),
        ("wrong source", wrong_source),
        ("wrong model", wrong_model),
        ("wrong dialect", wrong_dialect),
        ("wrong scope", wrong_scope),
        ("wrong version", wrong_version),
        ("stale prefix", stale_prefix),
        ("malformed payload", malformed_payload),
        ("tampered projection", tampered_projection),
        ("mismatched tool result", mismatched_tool_result),
        ("incomplete tool pair", incomplete_tool_pair),
        ("malformed error marker", malformed_error_bit),
    ];
    for (label, invalid) in invalid_requests {
        let error = scoped_provider
            .complete(&scope, &invalid)
            .await
            .expect_err("invalid continuation must be rejected before dispatch");
        let message = match error {
            CoreError::External { message, .. } => message,
            other => panic!("{label}: expected CoreError::External, got {other:?}"),
        };
        assert!(!message.contains("sig-private"), "{label}: signature leaked");
        assert!(
            !message.contains("redacted-private"),
            "{label}: redacted payload leaked"
        );
        let stream_error = match scoped_provider.stream(&scope, &invalid).await {
            Err(error) => error,
            Ok(_) => panic!("{label}: invalid continuation dispatched a stream"),
        };
        assert!(
            matches!(stream_error, CoreError::External { .. }),
            "{label}: expected CoreError::External, got {stream_error:?}"
        );
        assert_eq!(server.request_count(), 0, "{label}: dispatched HTTP request");
    }
    let automatic_provider = provider(&server, &env);
    let error = automatic_provider
        .complete(&scope, &valid)
        .await
        .expect_err("a foreign native scope must fail closed");
    assert!(matches!(error, CoreError::External { .. }));
    assert_eq!(server.request_count(), 0);
}

#[tokio::test]
async fn legacy_tool_result_without_error_marker_replays_as_success() {
    let server = MockServer::start(vec![Reply::json(json!({
        "content": [{"type": "text", "text": "ok"}],
        "stop_reason": "end_turn",
    }))])
    .await;
    let env = env();
    let provider = provider_with_scope(&server, &env, "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let mut request = request_with_prior_tool_exchange(0, "anthropic-account-a");
    request.messages[3].extra.remove(TOOL_RESULT_IS_ERROR_KEY);

    provider
        .complete(&scope, &request)
        .await
        .expect("legacy history without error marker remains valid");
    let body = server.requests()[0].json();
    assert_eq!(body["messages"][2]["content"][0]["is_error"], json!(false));
}
#[tokio::test]
async fn settled_ordinary_tool_history_replays_without_native_metadata() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "content": [{"type": "text", "text": "complete"}],
            "stop_reason": "end_turn",
        })),
        Reply::sse(vec![
            block_start(0, json!({"type": "text", "text": ""})),
            block_delta(0, json!({"type": "text_delta", "text": "stream"})),
            block_stop(0),
            data_frame(json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}})),
            data_frame(json!({"type": "message_stop"})),
        ]),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut request = request(0);
    let call = ToolCallRequest {
        id: "call_ordinary".to_string(),
        name: "shell".to_string(),
        arguments: Map::from_iter([("cmd".to_string(), json!("ls"))]),
    };
    let mut assistant =
        DialogMessage::assistant("ordinary assistant answer", vec![call], 3);
    assistant
        .extra
        .insert(THINKING_DISPLAY_KEY.to_string(), json!("display-only reasoning"));
    request.messages.push(assistant);
    request.messages.push(DialogMessage::tool_result(
        &ToolCallResult {
            call_id: "call_ordinary".to_string(),
            name: "shell".to_string(),
            output: "ordinary tool output".to_string(),
            is_error: true,
            truncated: false,
            images: Vec::new(),
        },
        4,
    ));
    request
        .messages
        .push(DialogMessage::user("continue after the settled exchange", 5));

    provider
        .complete(&scope, &request)
        .await
        .expect("complete with settled ordinary tool history");
    let mut stream = provider
        .stream(&scope, &request)
        .await
        .expect("stream with settled ordinary tool history");
    while let Some(event) = stream.next().await {
        event.expect("stream settled ordinary tool history");
    }

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    for recorded in requests {
        let body = recorded.json();
        let messages = body["messages"].as_array().expect("wire messages");
        let assistant = messages
            .iter()
            .find(|message| message["role"] == "assistant")
            .expect("reconstructed assistant message");
        assert_eq!(
            assistant["content"][0],
            json!({"type": "text", "text": "ordinary assistant answer"})
        );
        assert_eq!(
            assistant["content"][1],
            json!({
                "type": "tool_use",
                "id": "call_ordinary",
                "name": "shell",
                "input": {"cmd": "ls"},
            })
        );
        let blocks: Vec<_> = messages
            .iter()
            .flat_map(|message| message["content"].as_array().into_iter().flatten())
            .collect();
        assert!(blocks.iter().any(|block| {
            block["type"] == "tool_result"
                && block["tool_use_id"] == "call_ordinary"
                && block["content"] == "ordinary tool output"
                && block["is_error"] == true
        }));
        assert!(blocks.iter().all(|block| block["type"] != "thinking"));
        assert!(!body.to_string().contains("display-only reasoning"));
    }
}

#[tokio::test]
async fn mailbox_notices_keep_position_in_native_and_settled_tool_history() {
    let response = || {
        Reply::json(json!({
            "content": [{"type": "text", "text": "continued turn"}],
            "stop_reason": "end_turn",
        }))
    };
    let stream_response = || {
        Reply::sse(vec![
            block_start(0, json!({"type": "text", "text": ""})),
            block_delta(0, json!({"type": "text_delta", "text": "continued turn"})),
            block_stop(0),
            data_frame(json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}})),
            data_frame(json!({"type": "message_stop"})),
        ])
    };
    let server = MockServer::start(vec![
        response(),
        stream_response(),
        response(),
        stream_response(),
    ])
    .await;
    let env = env();
    let provider = provider_with_scope(&server, &env, "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let mailbox_notice = || {
        let mut notice = DialogMessage::system("mailbox payload", 7);
        notice
            .extra
            .insert("mailbox_from".to_string(), json!("session.agent-peer"));
        notice.extra.insert(
            "mailbox_kind".to_string(),
            json!("agent.mailbox.message"),
        );
        notice
            .extra
            .insert("mailbox_to".to_string(), json!("session.agent-0"));
        notice
    };

    let mut native_request = request(0);
    let native_assistant = native_assistant(&native_request, "anthropic-account-a");
    let native_payload = native_assistant.extra[PROVIDER_CONTINUATION_KEY]["payload"].clone();
    native_request.messages.push(native_assistant);
    native_request.messages.push(DialogMessage::tool_result(
        &ToolCallResult {
            call_id: "toolu-validation".to_string(),
            name: "shell".to_string(),
            output: "native tool output".to_string(),
            is_error: true,
            truncated: false,
            images: Vec::new(),
        },
        6,
    ));
    native_request.messages.push(mailbox_notice());
    native_request.messages.push(DialogMessage::assistant(
        "assistant after mailbox",
        Vec::new(),
        8,
    ));
    native_request
        .messages
        .push(DialogMessage::user("continue after mailbox", 9));

    let mut ordinary_request = request(0);
    ordinary_request.messages.push(DialogMessage::assistant(
        "ordinary assistant answer",
        vec![ToolCallRequest {
            id: "call_ordinary_mailbox".to_string(),
            name: "shell".to_string(),
            arguments: Map::from_iter([("cmd".to_string(), json!("pwd"))]),
        }],
        5,
    ));
    ordinary_request.messages.push(DialogMessage::tool_result(
        &ToolCallResult {
            call_id: "call_ordinary_mailbox".to_string(),
            name: "shell".to_string(),
            output: "ordinary tool output".to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        },
        6,
    ));
    ordinary_request.messages.push(mailbox_notice());
    ordinary_request.messages.push(DialogMessage::assistant(
        "assistant after mailbox",
        Vec::new(),
        8,
    ));
    ordinary_request
        .messages
        .push(DialogMessage::user("continue after mailbox", 9));

    let complete = provider
        .complete(&scope, &native_request)
        .await
        .expect("complete with native mailbox history");
    assert_eq!(complete.message.content, "continued turn");
    let mut native_stream = provider
        .stream(&scope, &native_request)
        .await
        .expect("stream with native mailbox history");
    let mut native_streamed = None;
    while let Some(event) = native_stream.next().await {
        if let LlmStreamEvent::Completed(response) = event.expect("native mailbox stream") {
            native_streamed = Some(response);
        }
    }
    assert_eq!(
        native_streamed
            .expect("native mailbox stream completed")
            .message
            .content,
        "continued turn"
    );

    let complete = provider
        .complete(&scope, &ordinary_request)
        .await
        .expect("complete with settled ordinary mailbox history");
    assert_eq!(complete.message.content, "continued turn");
    let mut ordinary_stream = provider
        .stream(&scope, &ordinary_request)
        .await
        .expect("stream with settled ordinary mailbox history");
    let mut ordinary_streamed = None;
    while let Some(event) = ordinary_stream.next().await {
        if let LlmStreamEvent::Completed(response) = event.expect("ordinary mailbox stream") {
            ordinary_streamed = Some(response);
        }
    }
    assert_eq!(
        ordinary_streamed
            .expect("ordinary mailbox stream completed")
            .message
            .content,
        "continued turn"
    );

    let expected_mailbox_block = json!({
        "type": "text",
        "text": "[Mailbox from session.agent-peer]\nmailbox payload",
    });
    let expected_tool_results = [
        json!({
            "type": "tool_result",
            "tool_use_id": "toolu-validation",
            "content": "native tool output",
            "is_error": true,
        }),
        json!({
            "type": "tool_result",
            "tool_use_id": "call_ordinary_mailbox",
            "content": "ordinary tool output",
            "is_error": false,
        }),
    ];
    let requests = server.requests();
    assert_eq!(requests.len(), 4);
    for (index, recorded) in requests.iter().enumerate() {
        let body = recorded.json();
        assert_eq!(
            body["system"],
            json!("You are rcode.\n\nextra system instructions")
        );
        let messages = body["messages"].as_array().expect("wire messages");
        assert_eq!(messages.len(), 5);
        assert_eq!(messages[0]["role"], json!("user"));
        assert_eq!(messages[0]["content"][0]["text"], json!("read the file"));
        assert_eq!(messages[1]["role"], json!("assistant"));
        if index < 2 {
            assert_eq!(messages[1]["content"], native_payload);
        } else {
            assert_eq!(
                messages[1]["content"],
                json!([
                    {"type": "text", "text": "ordinary assistant answer"},
                    {
                        "type": "tool_use",
                        "id": "call_ordinary_mailbox",
                        "name": "shell",
                        "input": {"cmd": "pwd"},
                    },
                ])
            );
        }
        assert_eq!(messages[2]["role"], json!("user"));
        let result_index = if index < 2 { 0 } else { 1 };
        assert_eq!(
            messages[2]["content"],
            json!([
                expected_tool_results[result_index].clone(),
                expected_mailbox_block.clone(),
            ])
        );
        assert_eq!(messages[2]["content"][1], expected_mailbox_block);
        assert_eq!(messages[3]["role"], json!("assistant"));
        assert_eq!(
            messages[3]["content"],
            json!([{"type": "text", "text": "assistant after mailbox"}])
        );
        assert_eq!(messages[4]["role"], json!("user"));
        assert_eq!(
            messages[4]["content"],
            json!([{"type": "text", "text": "continue after mailbox"}])
        );
    }
    for request in [&native_request, &ordinary_request] {
        let notice = request
            .messages
            .iter()
            .find(|message| message.extra.contains_key("mailbox_from"))
            .expect("stored mailbox notice");
        assert_eq!(notice.role, Role::System);
        assert_eq!(notice.content, "mailbox payload");
        assert_eq!(notice.extra["mailbox_from"], json!("session.agent-peer"));
        assert_eq!(notice.extra["mailbox_kind"], json!("agent.mailbox.message"));
        assert_eq!(notice.extra["mailbox_to"], json!("session.agent-0"));
    }
}

#[tokio::test]
async fn prior_tool_call_history_requires_matching_native_envelope_complete() {
    let server = MockServer::start(vec![]).await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());
    let mismatched_scope = request_with_prior_tool_exchange(0, "anthropic-account-a");
    let mut missing_active_continuation = mismatched_scope.clone();
    missing_active_continuation.messages[2]
        .extra
        .remove(PROVIDER_CONTINUATION_KEY);
    missing_active_continuation.messages[2]
        .extra
        .insert(THINKING_DISPLAY_KEY.to_string(), json!("display only"));

    for (label, request) in [
        ("mismatched native scope", mismatched_scope),
        ("missing active continuation", missing_active_continuation),
    ] {
        let error = provider
            .complete(&scope, &request)
            .await
            .expect_err("an active tool call without a matching envelope must fail closed");
        match error {
            CoreError::External { .. } => {}
            other => panic!("{label}: expected CoreError::External, got {other:?}"),
        }
        assert_eq!(server.request_count(), 0, "{label}: dispatched HTTP request");
    }
}

#[tokio::test]
async fn prior_tool_call_history_requires_matching_native_envelope_stream() {
    let server = MockServer::start(vec![]).await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());
    let mismatched_scope = request_with_prior_tool_exchange(0, "anthropic-account-a");
    let mut missing_active_continuation = mismatched_scope.clone();
    missing_active_continuation.messages[2]
        .extra
        .remove(PROVIDER_CONTINUATION_KEY);
    missing_active_continuation.messages[2]
        .extra
        .insert(THINKING_DISPLAY_KEY.to_string(), json!("display only"));

    for (label, request) in [
        ("mismatched native scope", mismatched_scope),
        ("missing active continuation", missing_active_continuation),
    ] {
        let error = match provider.stream(&scope, &request).await {
            Err(error) => error,
            Ok(_) => panic!("{label}: dispatched stream without a matching native envelope"),
        };
        match error {
            CoreError::External { .. } => {}
            other => panic!("{label}: expected CoreError::External, got {other:?}"),
        }
        assert_eq!(server.request_count(), 0, "{label}: dispatched HTTP request");
    }
}

#[tokio::test]
async fn signed_tool_exchange_uses_automatic_native_identity_in_complete() {
    let server = MockServer::start(vec![Reply::json(json!({
        "content": [
            {"type": "thinking", "thinking": "private thought", "signature": "private signature"},
            {"type": "tool_use", "id": "toolu_signed", "name": "shell", "input": {"cmd": "ls"}},
        ],
        "stop_reason": "tool_use",
    }))])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("automatic identity captures signed native tool exchange");
    assert_eq!(response.message.tool_calls[0].id, "toolu_signed");
    assert!(response
        .message
        .extra
        .contains_key(PROVIDER_CONTINUATION_KEY));
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn signed_tool_exchange_uses_automatic_native_identity_in_stream() {
    let server = MockServer::start(vec![Reply::sse(vec![
        block_start(
            0,
            json!({
                "type": "thinking",
                "thinking": "private thought",
                "signature": "private signature",
            }),
        ),
        block_start(
            1,
            json!({
                "type": "tool_use",
                "id": "toolu_signed",
                "name": "shell",
                "input": {"cmd": "ls"},
            }),
        ),
        block_stop(0),
        block_stop(1),
        data_frame(json!({"type": "message_stop"})),
    ])])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start Anthropic stream");
    match stream.next().await {
        Some(Ok(LlmStreamEvent::ThinkingDelta(text))) => assert_eq!(text, "private thought"),
        other => panic!("expected readable thinking delta, got {other:?}"),
    }
    let Some(Ok(LlmStreamEvent::Completed(response))) = stream.next().await else {
        panic!("expected completed signed native tool exchange");
    };
    assert_eq!(response.message.tool_calls[0].id, "toolu_signed");
    assert!(response
        .message
        .extra
        .contains_key(PROVIDER_CONTINUATION_KEY));
    assert!(stream.next().await.is_none());
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn thinking_level_maps_to_adaptive_effort() {
    let response = json!({
        "id": "msg-thinking",
        "type": "message",
        "role": "assistant",
        "model": "claude-test",
        "content": [{"type": "text", "text": "ok"}],
        "stop_reason": "end_turn",
        "usage": {"input_tokens": 1, "output_tokens": 1},
    });
    let server = MockServer::start(
        (0..7)
            .map(|_| Reply::json(response.clone()))
            .collect(),
    )
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());
    let levels = [
        (ThinkingLevel::None, None),
        (ThinkingLevel::Minimal, Some("low")),
        (ThinkingLevel::Low, Some("low")),
        (ThinkingLevel::Medium, Some("medium")),
        (ThinkingLevel::High, Some("high")),
        (ThinkingLevel::Xhigh, Some("max")),
        (ThinkingLevel::Max, Some("max")),
    ];
    let mut expected_efforts = Vec::with_capacity(levels.len());

    for (level, effort) in levels {
        let mut llm_request = request(0);
        llm_request.thinking_level = Some(level);
        provider
            .complete(&scope, &llm_request)
            .await
            .expect("complete Anthropic thinking-level request");
        expected_efforts.push(effort);
    }

    let requests = server.requests();
    assert_eq!(requests.len(), expected_efforts.len());
    for (recorded, effort) in requests.iter().zip(expected_efforts) {
        let body = recorded.json();
        if let Some(effort) = effort {
            assert_eq!(body["thinking"], json!({"type": "adaptive"}));
            assert_eq!(body["output_config"]["effort"], json!(effort));
        } else {
            assert!(body.get("thinking").is_none());
            assert!(body.get("output_config").is_none());
        }
    }
}

#[tokio::test]
async fn custom_thinking_effort_is_preserved_for_complete_and_stream() {
    const EFFORT: &str = "Provider-X";

    let response = json!({
        "id": "msg-custom-thinking",
        "type": "message",
        "role": "assistant",
        "model": "claude-test",
        "content": [{"type": "text", "text": "ok"}],
        "stop_reason": "end_turn",
        "usage": {"input_tokens": 1, "output_tokens": 1},
    });
    let server = MockServer::start(vec![
        Reply::json(response),
        Reply::sse(vec![
            frame(
                "message_start",
                json!({
                    "type": "message_start",
                    "message": {
                        "id": "msg-custom-thinking-stream",
                        "model": "claude-test",
                        "usage": {"input_tokens": 1, "output_tokens": 1},
                    },
                }),
            ),
            block_start(0, json!({"type": "text", "text": ""})),
            block_delta(0, json!({"type": "text_delta", "text": "ok"})),
            block_stop(0),
            frame(
                "message_delta",
                json!({
                    "type": "message_delta",
                    "delta": {"stop_reason": "end_turn"},
                    "usage": {"output_tokens": 1},
                }),
            ),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
    ])
    .await;
    let provider = provider(&server, &env());
    let scope = Scope::new_root(ConfigDocument::new());

    let mut complete_request = request(0);
    complete_request.thinking_level = Some(ThinkingLevel::Custom(EFFORT.to_string()));
    let complete = provider
        .complete(&scope, &complete_request)
        .await
        .expect("complete custom-effort Anthropic request");
    assert_eq!(complete.message.content, "ok");

    let mut stream_request = request(0);
    stream_request.thinking_level = Some(ThinkingLevel::Custom(EFFORT.to_string()));
    let mut stream = provider
        .stream(&scope, &stream_request)
        .await
        .expect("start custom-effort Anthropic stream");
    let mut completed = false;
    while let Some(event) = stream.next().await {
        if let LlmStreamEvent::Completed(response) = event.expect("Anthropic stream event") {
            assert_eq!(response.message.content, "ok");
            completed = true;
        }
    }
    assert!(completed, "Anthropic stream must complete");

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    for (recorded, streaming) in requests.iter().zip([false, true]) {
        let body = recorded.json();
        assert_eq!(body["thinking"], json!({"type": "adaptive"}));
        assert_eq!(body["output_config"]["effort"], json!(EFFORT));
        assert_eq!(body["stream"], json!(streaming));
    }
}

#[tokio::test]
async fn stream_error_events_redact_credentials_and_keep_reason() {
    let frames = vec![
        frame(
            "message_start",
            json!({
                "type": "message_start",
                "message": {
                    "id": "msg_3",
                    "model": "claude-test",
                    "usage": {"input_tokens": 1, "output_tokens": 1},
                },
            }),
        ),
        frame(
            "error",
            json!({
                "type": "error",
                "error": {
                    "type": "overloaded_error",
                    "message": "Overloaded for claude-test; echoed-native-signature; key sk-ant-loopback",
                },
            }),
        ),
    ];
    let server = MockServer::start(vec![Reply::sse(frames)]).await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start Anthropic stream");
    let error = stream
        .next()
        .await
        .expect("error event")
        .expect_err("stream error");
    assert_external_error_contains(&error, "anthropic returned an upstream stream error: ");
    assert_external_error_contains(&error, "Overloaded for claude-test; echoed-native-signature");
    assert_external_error_contains(&error, "[REDACTED]");
    assert!(!error.to_string().contains("sk-ant-loopback"));
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn decode_and_tool_argument_diagnostics_omit_upstream_values() {
    const OPAQUE: &str = "opaque-native-payload";
    let server = MockServer::start(vec![
        Reply::json(json!({"usage": {"input_tokens": OPAQUE}})),
        Reply::sse(vec![
            block_start(0, json!({"type": "tool_use", "id": "call-0", "name": OPAQUE, "input": {}})),
            block_delta(0, json!({"type": "input_json_delta", "partial_json": format!("{{\"key\":\"{OPAQUE}")})),
            block_stop(0),
            data_frame(json!({"type": "message_stop"})),
        ]),
    ])
    .await;
    let provider = provider_with_scope(&server, &env(), "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let request = request(0);

    let error = provider.complete(&scope, &request).await.expect_err("malformed response");
    assert_external_error_contains(&error, "invalid message payload");
    assert!(!format!("{error:?}").contains(OPAQUE));

    let mut stream = provider.stream(&scope, &request).await.expect("start stream");
    let error = stream.next().await.expect("terminal error").expect_err("invalid arguments");
    assert_external_error_contains(&error, "invalid JSON tool arguments");
    assert!(!format!("{error:?}").contains(OPAQUE));
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn non_object_tool_input_is_rejected() {
    let server = MockServer::start(vec![Reply::json(json!({
        "content": [{"type": "tool_use", "id": "toolu_bad", "name": "shell", "input": [1, 2]}],
        "stop_reason": "tool_use",
        "usage": {"input_tokens": 1, "output_tokens": 1},
    }))])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let error = match provider.complete(&scope, &request(0)).await {
        Ok(_) => panic!("non-object tool input must fail"),
        Err(error) => error,
    };
    match error {
        CoreError::External { message, .. } => assert!(message.contains("non-object")),
        other => panic!("expected CoreError::External, got {other:?}"),
    }
}

#[tokio::test]
async fn complete_distinguishes_explicit_null_from_missing_tool_input() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "content": [{"type": "tool_use", "id": "toolu_null", "name": "shell", "input": null}],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })),
        Reply::json(json!({
            "content": [{"type": "tool_use", "id": "toolu_missing", "name": "shell"}],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let error = match provider.complete(&scope, &request(0)).await {
        Ok(_) => panic!("explicit null input must fail"),
        Err(error) => error,
    };
    assert_null_arguments_error(error);

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("missing input remains valid");
    assert_eq!(response.message.tool_calls.len(), 1);
    assert_eq!(response.message.tool_calls[0].id, "toolu_missing");
    assert!(response.message.tool_calls[0].arguments.is_empty());
    assert_eq!(server.request_count(), 2);
}

#[tokio::test]
async fn stream_distinguishes_explicit_null_from_missing_tool_input() {
    let server = MockServer::start(vec![
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_null",
                        "name": "shell",
                        "input": null,
                    },
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_text_null",
                        "name": "shell",
                        "input": {},
                    },
                }),
            ),
            frame(
                "content_block_delta",
                json!({
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "input_json_delta", "partial_json": "null"},
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_missing",
                        "name": "shell",
                    },
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    for label in ["native null", "JSON-text null"] {
        let mut stream = provider
            .stream(&scope, &request(0))
            .await
            .expect("start stream");
        let error = match stream.next().await {
            Some(Err(error)) => error,
            Some(Ok(event)) => panic!("expected error for {label}, got {event:?}"),
            None => panic!("stream ended before {label} error"),
        };
        assert_null_arguments_error(error);
        assert!(stream.next().await.is_none());
    }

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start stream");
    let response = match stream.next().await.expect("completed event").expect("valid stream") {
        LlmStreamEvent::Completed(response) => response,
        other => panic!("expected Completed event, got {other:?}"),
    };
    assert_eq!(response.message.tool_calls.len(), 1);
    assert_eq!(response.message.tool_calls[0].id, "toolu_missing");
    assert!(response.message.tool_calls[0].arguments.is_empty());
    assert!(stream.next().await.is_none());
    assert_eq!(server.request_count(), 3);
}

#[tokio::test]
async fn completed_tool_calls_require_nonempty_unique_ids() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "content": [{"type": "tool_use", "name": "shell", "input": {}}],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })),
        Reply::json(json!({
            "content": [{"type": "tool_use", "id": "", "name": "shell", "input": {}}],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })),
        Reply::json(json!({
            "content": [
                {"type": "tool_use", "id": "toolu_dup", "name": "shell", "input": {}},
                {"type": "tool_use", "id": "toolu_dup", "name": "shell", "input": {}},
            ],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })),
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {"type": "tool_use", "name": "shell", "input": {}},
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {"type": "tool_use", "id": "", "name": "shell", "input": {}},
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_dup",
                        "name": "shell",
                        "input": {},
                    },
                }),
            ),
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 1,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_dup",
                        "name": "shell",
                        "input": {},
                    },
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 1})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    for label in ["missing complete id", "empty complete id", "duplicate complete id"] {
        let error = match provider.complete(&scope, &request(0)).await {
            Ok(_) => panic!("{label} must fail"),
            Err(error) => error,
        };
        assert_id_error(error);
    }

    for label in ["missing stream id", "empty stream id", "duplicate stream id"] {
        let mut stream = provider
            .stream(&scope, &request(0))
            .await
            .expect("start stream");
        let error = match stream.next().await {
            Some(Err(error)) => error,
            Some(Ok(event)) => panic!("expected {label} error, got {event:?}"),
            None => panic!("stream ended before {label} error"),
        };
        assert_id_error(error);
        assert!(stream.next().await.is_none());
    }
    assert_eq!(server.request_count(), 6);
}

#[tokio::test]
async fn complete_rejects_non_object_tool_input_kinds() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "content": [{"type": "tool_use", "id": "toolu_string", "name": "shell", "input": ""}],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })),
        Reply::json(json!({
            "content": [{"type": "tool_use", "id": "toolu_number", "name": "shell", "input": 42}],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })),
        Reply::json(json!({
            "content": [{"type": "tool_use", "id": "toolu_boolean", "name": "shell", "input": true}],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    for label in ["string", "number", "boolean"] {
        let error = match provider.complete(&scope, &request(0)).await {
            Ok(_) => panic!("{label} tool input must fail"),
            Err(error) => error,
        };
        assert_arguments_error(error);
    }
    assert_eq!(server.request_count(), 3);
}

#[tokio::test]
async fn stream_argument_payload_edges() {
    let server = MockServer::start(vec![
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_empty",
                        "name": "shell",
                        "input": {},
                    },
                }),
            ),
            frame(
                "content_block_delta",
                json!({
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "input_json_delta", "partial_json": ""},
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_whitespace",
                        "name": "shell",
                        "input": {},
                    },
                }),
            ),
            frame(
                "content_block_delta",
                json!({
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "input_json_delta", "partial_json": " \t\n"},
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_malformed",
                        "name": "shell",
                        "input": {},
                    },
                }),
            ),
            frame(
                "content_block_delta",
                json!({
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "input_json_delta", "partial_json": "{\"cmd\":"},
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_initial_object",
                        "name": "shell",
                        "input": {"cmd": "pwd"},
                    },
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_initial_array",
                        "name": "shell",
                        "input": [1, 2],
                    },
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_initial_string",
                        "name": "shell",
                        "input": "",
                    },
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_initial_number",
                        "name": "shell",
                        "input": 42,
                    },
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
        Reply::sse(vec![
            frame(
                "content_block_start",
                json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {
                        "type": "tool_use",
                        "id": "toolu_initial_boolean",
                        "name": "shell",
                        "input": true,
                    },
                }),
            ),
            frame("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    for expected_id in ["toolu_empty", "toolu_whitespace"] {
        let mut stream = provider
            .stream(&scope, &request(0))
            .await
            .expect("start stream");
        let response = match stream.next().await.expect("completed event").expect("valid stream") {
            LlmStreamEvent::Completed(response) => response,
            other => panic!("expected Completed event, got {other:?}"),
        };
        assert_eq!(response.message.tool_calls[0].id, expected_id);
        assert!(response.message.tool_calls[0].arguments.is_empty());
        assert!(stream.next().await.is_none());
    }

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start stream");
    let error = match stream.next().await {
        Some(Err(error)) => error,
        Some(Ok(event)) => panic!("expected malformed input error, got {event:?}"),
        None => panic!("stream ended before malformed input error"),
    };
    assert_arguments_error(error);
    assert!(stream.next().await.is_none());

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start stream");
    let response = match stream.next().await.expect("completed event").expect("valid stream") {
        LlmStreamEvent::Completed(response) => response,
        other => panic!("expected Completed event, got {other:?}"),
    };
    assert_eq!(response.message.tool_calls[0].id, "toolu_initial_object");
    assert_eq!(response.message.tool_calls[0].arguments["cmd"], json!("pwd"));
    assert!(stream.next().await.is_none());

    for label in ["array", "string", "number", "boolean"] {
        let mut stream = provider
            .stream(&scope, &request(0))
            .await
            .expect("start stream");
        let error = match stream.next().await {
            Some(Err(error)) => error,
            Some(Ok(event)) => panic!("expected {label} initial input error, got {event:?}"),
            None => panic!("stream ended before {label} initial input error"),
        };
        assert_arguments_error(error);
        assert!(stream.next().await.is_none());
    }
    assert_eq!(server.request_count(), 8);
}

#[tokio::test]
async fn debug_redacts_secrets_and_header_values() {
    let provider = AnthropicProvider::new(
        "anthropic-secret",
        ProviderSettings {
            base_url: "https://example.invalid/v1?token=query-secret".to_string(),
            chat_protocol: None,
            thinking_source: rcode_llm_providers::ThinkingSource::LiveFirst,
            native_context_scope: None,
            api_key: Some(ApiKeySource::Secret(SecretString::from(
                "sk-ant-inline-secret".to_string(),
            ))),
            default_timeout_ms: Some(1_000),
            default_max_retries: Some(2),
            extra_headers: HashMap::from([(
                "x-extra".to_string(),
                "header-value-secret".to_string(),
            )]),
            native_tool_append: false,
        },
        Arc::new(MapEnv::default()),
    )
    .expect("build provider with secret");
    let debug = format!("{provider:?}");
    assert!(debug.contains("[REDACTED]"));
    assert!(!debug.contains("sk-ant-inline-secret"));
    assert!(!debug.contains("header-value-secret"));
    assert!(!debug.contains("query-secret"));
    assert!(debug.contains("anthropic-version"));
}
#[tokio::test]
async fn prompt_cache_unknown_origin_keeps_reported_usage_observation_only() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "id": "msg-cache-observation",
            "type": "message",
            "role": "assistant",
            "model": "claude-opus-5-5",
            "content": [{"type": "text", "text": "complete"}],
            "stop_reason": "end_turn",
            "stop_sequence": null,
            "usage": {
                "input_tokens": 9,
                "output_tokens": 6,
                "cache_read_input_tokens": 2,
                "cache_creation_input_tokens": 3,
            },
        })),
        Reply::sse(vec![
            frame(
                "message_start",
                json!({
                    "type": "message_start",
                    "message": {
                        "id": "msg-cache-stream",
                        "type": "message",
                        "role": "assistant",
                        "model": "claude-opus-5-5",
                        "content": [],
                        "stop_reason": null,
                        "usage": {
                            "input_tokens": 9,
                            "output_tokens": 1,
                            "cache_read_input_tokens": 2,
                            "cache_creation_input_tokens": 3,
                        },
                    },
                }),
            ),
            block_start(0, json!({"type": "text", "text": ""})),
            block_delta(0, json!({"type": "text_delta", "text": "streamed"})),
            block_stop(0),
            frame(
                "message_delta",
                json!({
                    "type": "message_delta",
                    "delta": {"stop_reason": "end_turn", "stop_sequence": null},
                    "usage": {
                        "output_tokens": 6,
                        "cache_read_input_tokens": 2,
                        "cache_creation_input_tokens": 3,
                    },
                }),
            ),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
    ])
    .await;
    let env = env();
    let extension = LlmProvidersExtension::with_env(env).expect("build extension");
    let mut document = ConfigDocument::new();
    document.insert(
        rcode_llm_providers::CONFIG_NAMESPACE.to_string(),
        json!({
            "providers": {
                "configured": {
                    "kind": "anthropic",
                    "base_url": format!("{}/v1", server.base_url()),
                    "api_key_env": "MOCK_ANTHROPIC_KEY",
                    "prompt_cache": {
                        "scope": "anthropic-account",
                        "explicit_writes": true,
                    },
                }
            }
        }),
    );
    let scope = Scope::new_root(document);
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize extension");
    let provider = scope
        .service::<ProviderRegistry>()
        .expect("provider registry service")
        .get("configured")
        .expect("configured Anthropic provider");
    let mut request = request(0);
    request.provider = "configured".to_string();
    request.model = "claude-opus-5-5".to_string();
    let cache = PromptCacheContext::new(Vec::new(), [3; 32]);

    let complete = provider
        .complete_with_cache(&scope, &request, &cache)
        .await
        .expect("complete cache-observation request");
    assert!(complete.candidate.is_none());
    assert_eq!(complete.response.usage.measured.input_tokens, Some(14));
    assert_eq!(
        complete.response.usage.measured.cache_read_input_tokens,
        Some(2)
    );
    assert_eq!(
        complete.response.usage.measured.cache_write_input_tokens,
        Some(3)
    );

    let streamed = provider
        .stream_with_cache(&scope, &request, &cache)
        .await
        .expect("start cache-observation stream");
    assert!(streamed.candidate.is_none());
    let mut stream = streamed.stream;
    let mut completed = None;
    while let Some(event) = stream.next().await {
        if let LlmStreamEvent::Completed(response) = event.expect("valid Anthropic stream event") {
            completed = Some(response);
        }
    }
    let streamed = completed.expect("completed Anthropic response");
    assert_eq!(streamed.usage.measured.input_tokens, Some(14));
    assert_eq!(streamed.usage.measured.cache_read_input_tokens, Some(2));
    assert_eq!(streamed.usage.measured.cache_write_input_tokens, Some(3));

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|request| {
        request.json().get("cache_control").is_none()
    }));
    extension.shutdown(&scope).await.expect("shutdown extension");
}

#[tokio::test]
async fn prompt_cache_anthropic_redirect_keeps_normal_response_and_usage() {
    let redirected_server = MockServer::start(vec![Reply::json(json!({
        "id": "msg-cache-redirect",
        "type": "message",
        "role": "assistant",
        "model": "claude-opus-5-5",
        "content": [{"type": "text", "text": "redirected response"}],
        "stop_reason": "end_turn",
        "stop_sequence": null,
        "usage": {
            "input_tokens": 9,
            "output_tokens": 6,
            "cache_read_input_tokens": 2,
            "cache_creation_input_tokens": 3,
        },
    }))])
    .await;
    let redirect_target = format!("{}/v1/messages", redirected_server.base_url());
    let server = MockServer::start(vec![Reply::json_with_headers(
        307,
        json!({}),
        vec![("location".to_string(), redirect_target)],
    )])
    .await;
    let env = env();
    let extension = LlmProvidersExtension::with_env(env.clone()).expect("build extension");
    let mut document = ConfigDocument::new();
    document.insert(
        rcode_llm_providers::CONFIG_NAMESPACE.to_string(),
        json!({
            "providers": {
                "configured": {
                    "kind": "anthropic",
                    "base_url": format!("{}/v1", server.base_url()),
                    "api_key_env": "MOCK_ANTHROPIC_KEY",
                    "native_context_scope": "anthropic-explicit-account",
                    "prompt_cache": {
                        "scope": "anthropic-account",
                        "explicit_writes": true,
                    },
                }
            }
        }),
    );
    let scope = Scope::new_root(document);
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize extension");
    let provider = scope
        .service::<ProviderRegistry>()
        .expect("provider registry service")
        .get("configured")
        .expect("configured Anthropic provider");
    let mut request = request(0);
    request.provider = "configured".to_string();
    request.model = "claude-opus-5-5".to_string();
    let cache = PromptCacheContext::new(Vec::new(), [5; 32]);

    let result = provider
        .complete_with_cache(&scope, &request, &cache)
        .await
        .expect("complete redirected Anthropic request");
    assert!(result.candidate.is_none());
    assert_eq!(result.response.message.content, "redirected response");
    assert_eq!(result.response.usage.measured.input_tokens, Some(14));
    assert_eq!(result.response.usage.measured.cache_read_input_tokens, Some(2));
    assert_eq!(result.response.usage.measured.cache_write_input_tokens, Some(3));

    let original_requests = server.requests();
    let redirected_requests = redirected_server.requests();
    assert_eq!(original_requests.len(), 1);
    assert_eq!(redirected_requests.len(), 1);
    assert_eq!(
        original_requests[0].json(),
        redirected_requests[0].json()
    );
    assert!(original_requests[0].json().get("cache_control").is_none());
    let automatic_target = MockServer::start(vec![Reply::json(json!({
        "content": [{"type": "text", "text": "must not follow redirect"}],
        "stop_reason": "end_turn",
    }))])
    .await;
    let automatic_redirect = MockServer::start(vec![Reply::json_with_headers(
        307,
        json!({}),
        vec![(
            "location".to_string(),
            format!("{}/v1/messages", automatic_target.base_url()),
        )],
    )])
    .await;
    let automatic_provider = AnthropicProvider::new(
        "anthropic",
        settings(&format!("{}/v1", automatic_redirect.base_url())),
        env.clone(),
    )
    .expect("build automatic-scope redirect provider");
    let mut automatic_request = request.clone();
    automatic_request.provider = "anthropic".to_string();
    let error = automatic_provider
        .complete(
            &Scope::new_root(ConfigDocument::new()),
            &automatic_request,
        )
        .await
        .expect_err("automatic native identity disables redirects");
    assert_external_error_contains(&error, "307");
    assert_eq!(automatic_redirect.request_count(), 1);
    assert_eq!(automatic_target.request_count(), 0);
    extension.shutdown(&scope).await.expect("shutdown extension");
}

async fn anthropic_http_failure(
    provider: &AnthropicProvider,
    scope: &Scope,
    req: &LlmRequest,
    streaming: bool,
) -> CoreError {
    if streaming {
        match provider.stream(scope, req).await {
            Ok(_) => panic!("HTTP failure must prevent opening a stream"),
            Err(error) => error,
        }
    } else {
        match provider.complete(scope, req).await {
            Ok(_) => panic!("HTTP failure must prevent completion"),
            Err(error) => error,
        }
    }
}

#[tokio::test]
async fn anthropic_http_failure_diagnostics_include_safe_details_complete_and_stream() {
    let safe_tail = "final safe Anthropic diagnostic tail";
    let safe_context = "Additional non-sensitive Anthropic diagnostic context. ".repeat(6);
    let message = format!("Safe Anthropic explanation begins. {safe_context}{safe_tail}");
    assert!(message.len() > 256);
    let cases = [
        (
            401u16,
            "authentication_error",
            Some("upstream reports invalid or missing credentials"),
            true,
        ),
        (
            403u16,
            "permission_error",
            Some("upstream reports insufficient permissions"),
            true,
        ),
        (400u16, "invalid_request_error", None, false),
    ];

    for streaming in [false, true] {
        for (status, error_type, hint, allowlisted_type) in cases {
            let server = MockServer::start(vec![Reply::json_with_headers(
                status,
                json!({
                    "type": "error",
                    "error": {
                        "type": error_type,
                        "message": message,
                        "request_id": "anthropic-body-request-id",
                    },
                }),
                Vec::new(),
            )])
            .await;
            let provider = provider(&server, &env());
            let scope = Scope::new_root(ConfigDocument::new());
            let req = request(0);
            let error = anthropic_http_failure(&provider, &scope, &req, streaming).await;
            let text = error.to_string();

            assert!(text.contains(&format!("HTTP {status}")));
            assert!(text.contains("for Messages"));
            assert!(text.contains(&format!("upstream message: {message}")));
            if let Some(hint) = hint {
                assert!(text.contains(hint));
            } else {
                assert!(!text.contains("upstream reports"));
            }
            if allowlisted_type {
                assert!(text.contains(&format!("upstream type: {error_type}")));
            } else {
                assert!(!text.contains("upstream type:"));
            }
            assert!(!text.contains("upstream code:"));
            assert!(!text.contains("anthropic-body-request-id"));
            assert_eq!(server.request_count(), 1);
        }
    }
}

#[tokio::test]
async fn anthropic_http_failure_diagnostics_redact_safe_long_context_and_fail_closed() {
    const PROMPT_ECHO_CANARY: &str = "anthropic-long-context-echo-91be42";
    const CONFIGURED_HEADER_CANARY: &str = "anthropic-configured-header-canary";
    const RESPONSE_HEADER_CANARY: &str = "anthropic-response-header-canary";
    const BODY_REQUEST_ID_CANARY: &str = "anthropic-body-request-id-canary";
    const ENDPOINT_PATH_CANARY: &str = "anthropic-endpoint-path-canary";
    const ENDPOINT_QUERY_NAME_CANARY: &str = "anthropic-query-name-canary";
    const ENDPOINT_QUERY_VALUE_CANARY: &str = "anthropic-query-value-canary";
    let long_context = format!(
        "Ordinary request preamble. {} Context tail identifier: {PROMPT_ECHO_CANARY} end.",
        "Long non-sensitive Anthropic context prose for diagnostic verification. ".repeat(160)
    );
    assert!(long_context.len() > 8 * 1024);
    let safe_tail = "final-safe-anthropic-long-context-tail";
    let safe_context = "Non-sensitive Anthropic context retained verbatim. ".repeat(10);
    let message = format!(
        "Safe Anthropic long-context diagnostic begins. key=sk-ant-loopback; base64=c2stYW50LWxvb3BiYWNr; percent=%73%6b%2d%61%6e%74%2d%6c%6f%6f%70%62%61%63%6b; hex=736b2d616e742d6c6f6f706261636b; header={CONFIGURED_HEADER_CANARY}; response-header={RESPONSE_HEADER_CANARY}; endpoint={ENDPOINT_PATH_CANARY}; query={ENDPOINT_QUERY_NAME_CANARY}={ENDPOINT_QUERY_VALUE_CANARY}; prompt echo {PROMPT_ECHO_CANARY}; body request id {BODY_REQUEST_ID_CANARY}; ANSI \u{001b}[31mANSI text\u{001b}[0m; bidi \u{202e}bidi control\u{202e}; line\nbreak {safe_context}{safe_tail}"
    );
    let response_body = json!({
        "type": "error",
        "error": {
            "type": "permission_error",
            "message": message,
            "request_id": BODY_REQUEST_ID_CANARY,
        },
    });
    assert!(
        serde_json::to_vec(&response_body)
            .expect("serialize bounded Anthropic diagnostic fixture")
            .len()
            <= 8 * 1024
    );

    for streaming in [false, true] {
        let server = MockServer::start(vec![Reply::json_with_headers(
            403,
            response_body.clone(),
            vec![("x-request-id".to_string(), RESPONSE_HEADER_CANARY.to_string())],
        )])
        .await;
        let mut provider_settings = settings(&format!(
            "{}/{ENDPOINT_PATH_CANARY}/v1?{ENDPOINT_QUERY_NAME_CANARY}={ENDPOINT_QUERY_VALUE_CANARY}",
            server.base_url()
        ));
        provider_settings.extra_headers.insert(
            "x-configured-diagnostic".to_string(),
            CONFIGURED_HEADER_CANARY.to_string(),
        );
        let provider = AnthropicProvider::new("anthropic", provider_settings, env())
            .expect("build diagnostic Anthropic provider");
        let scope = Scope::new_root(ConfigDocument::new());
        let mut req = request(0);
        req.messages = vec![DialogMessage::user(long_context.clone(), 1)];
        let error = anthropic_http_failure(&provider, &scope, &req, streaming).await;
        let text = error.to_string();

        assert!(text.contains("HTTP 403"));
        assert!(text.contains("upstream reports insufficient permissions"));
        assert!(text.contains("upstream type: permission_error"));
        assert!(text.contains("upstream message: "));
        for redacted in [
            "sk-ant-loopback",
            "c2stYW50LWxvb3BiYWNr",
            "%73%6b%2d%61%6e%74%2d%6c%6f%6f%70%62%61%63%6b",
            "736b2d616e742d6c6f6f706261636b",
        ] {
            assert!(
                !text.contains(redacted),
                "streaming {streaming}: leaked {redacted}: {text}"
            );
        }
        let retained = [
            "Safe Anthropic long-context diagnostic begins.".to_string(),
            "key=[REDACTED]".to_string(),
            "base64=[REDACTED]".to_string(),
            "percent=[REDACTED]".to_string(),
            "hex=[REDACTED]".to_string(),
            format!("header={CONFIGURED_HEADER_CANARY}"),
            format!("response-header={RESPONSE_HEADER_CANARY}"),
            format!("endpoint={ENDPOINT_PATH_CANARY}"),
            format!("query={ENDPOINT_QUERY_NAME_CANARY}={ENDPOINT_QUERY_VALUE_CANARY}"),
            format!("prompt echo {PROMPT_ECHO_CANARY}"),
            format!("body request id {BODY_REQUEST_ID_CANARY}"),
            "ANSI text".to_string(),
            "bidi control".to_string(),
            "line\\nbreak".to_string(),
            safe_tail.to_string(),
        ];
        for retained in &retained {
            assert!(
                text.contains(retained.as_str()),
                "streaming {streaming}: missing {retained}: {text}"
            );
        }
        assert!(!text.contains('\u{001b}'));
        assert!(!text.contains('\u{202e}'));
        assert!(!text.contains('\n'));
        assert!(!text.contains('\r'));
        assert_eq!(server.request_count(), 1);
    }

    let unsafe_message = "api_key=unexpected value with words";
    for streaming in [false, true] {
        let server = MockServer::start(vec![Reply::json_with_headers(
            401,
            json!({
                "type": "error",
                "error": {
                    "type": "authentication_error",
                    "message": unsafe_message,
                },
            }),
            Vec::new(),
        )])
        .await;
        let provider = provider(&server, &env());
        let scope = Scope::new_root(ConfigDocument::new());
        let req = request(0);
        let error = anthropic_http_failure(&provider, &scope, &req, streaming).await;
        let text = error.to_string();
        assert!(text.contains("HTTP 401"));
        assert!(text.contains("upstream reports invalid or missing credentials"));
        assert!(text.contains("upstream message: api_key=[REDACTED] value with words"));
        assert!(!text.contains("unexpected"));
        assert_eq!(server.request_count(), 1);
    }
}

fn anthropic_stream_diag_detail() -> String {
    concat!(
        "Anthropic overload on model claude-test; literal sk-ant-loopback, ",
        "base64 c2stYW50LWxvb3BiYWNr, ",
        "percent %73%6b%2d%61%6e%74%2d%6c%6f%6f%70%62%61%63%6b, ",
        "hex 736b2d616e742d6c6f6f706261636b; token=anth-stream-inline-31; ",
        "login https://carol:anth-userinfo-88@example.invalid/auth; ",
        "see https://docs.example.invalid/anthropic and /v1/messages; ",
        "request ID req-anth-5555; trace trace-anth-6666; ",
        "prompt echo \"review this diff\"; ",
        "first\nsecond \u{001b}[33mwarn\u{001b}[0m \u{2028}last"
    )
    .to_string()
}

async fn anthropic_stream_failure(provider: &AnthropicProvider, scope: &Scope, req: &LlmRequest) -> String {
    let mut stream = provider.stream(scope, req).await.expect("open Anthropic stream");
    while let Some(event) = stream.next().await {
        match event {
            Ok(LlmStreamEvent::Completed(_)) => panic!("Completed before stream failure"),
            Ok(_) => {}
            Err(error) => {
                let CoreError::External { message, .. } = &error else {
                    panic!("expected CoreError::External, got {error:?}");
                };
                let message = message.clone();
                while let Some(event) = stream.next().await {
                    assert!(
                        !matches!(event, Ok(LlmStreamEvent::Completed(_))),
                        "Completed after stream error"
                    );
                }
                return message;
            }
        }
    }
    panic!("Anthropic stream ended without error");
}

#[tokio::test]
async fn anthropic_error_events_keep_reason_and_redact_credentials() {
    // Spec: LLM-API-03, LLM-ACC-03
    let detail = anthropic_stream_diag_detail();
    let fixed_prefix = "anthropic returned an upstream stream error";
    let server = MockServer::start(vec![Reply::sse(vec![frame(
        "error",
        json!({"type": "error", "error": {"type": "api_error", "message": detail}}),
    )])])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());
    let message = anthropic_stream_failure(&provider, &scope, &request(0)).await;
    let detail_out = message
        .strip_prefix(&format!("{fixed_prefix}: "))
        .unwrap_or_else(|| panic!("expected detail after fixed prefix, got {message:?}"));
    for retained in [
        "Anthropic overload on model claude-test",
        "https://[REDACTED]@example.invalid/auth",
        "token=[REDACTED];",
        "https://docs.example.invalid/anthropic",
        "/v1/messages",
        "request ID req-anth-5555",
        "trace trace-anth-6666",
        "prompt echo \"review this diff\"",
        "first\\nsecond",
        "\\u{001b}",
        "\\u{2028}",
    ] {
        assert!(detail_out.contains(retained), "missing {retained:?} in {detail_out}");
    }
    for leaked in [
        "sk-ant-loopback",
        "c2stYW50LWxvb3BiYWNr",
        "%73%6b%2d%61%6e%74%2d%6c%6f%6f%70%62%61%63%6b",
        "736b2d616e742d6c6f6f706261636b",
        "anth-stream-inline-31",
        "anth-userinfo-88",
        "carol:",
    ] {
        assert!(!detail_out.contains(leaked), "leaked {leaked} in {detail_out}");
    }
    for control in ['\n', '\r', '\u{001b}', '\u{2028}'] {
        assert!(!detail_out.contains(control));
    }
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn anthropic_error_events_without_safe_detail_keep_fixed_message() {
    // Spec: LLM-API-03, LLM-ACC-03
    let fixed = "anthropic returned an upstream stream error";
    let oversized = format!("{} sk-ant-loopback", "q".repeat(9 * 1024));
    for payload in [
        json!({"type": "error", "error": {"type": "api_error", "message": ""}}),
        json!({"type": "error", "error": {"type": "api_error", "message": 17}}),
        json!({"type": "error", "error": {"type": "api_error", "message": oversized}}),
    ] {
        let server = MockServer::start(vec![Reply::sse(vec![frame("error", payload)])]).await;
        let env = env();
        let provider = provider(&server, &env);
        let scope = Scope::new_root(ConfigDocument::new());
        let message = anthropic_stream_failure(&provider, &scope, &request(0)).await;
        assert_eq!(message, fixed);
        assert!(!message.contains("sk-ant-loopback"));
    }
}

#[tokio::test]
async fn anthropic_error_detail_preserves_overflow_and_avoids_completed() {
    // Spec: LLM-API-03, LLM-ACC-03, PROTO-API-05
    use rcode_protocol::{InvocationFailureFeedback, ProviderFailure};
    let server = MockServer::start(vec![Reply::sse(vec![frame(
        "error",
        json!({
            "type": "error",
            "error": {
                "type": "invalid_request_error",
                "message": "prompt is too long: 210000 tokens > 200000 maximum; sk-ant-loopback",
            },
        }),
    )])])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());
    let feedback = Arc::new(InvocationFailureFeedback::default());
    scope.register_service(Arc::clone(&feedback)).unwrap();
    let message = anthropic_stream_failure(&provider, &scope, &request(0)).await;
    assert_eq!(feedback.take(), Some(ProviderFailure::ContextOverflow));
    assert!(message.starts_with(
        "anthropic returned an upstream stream error: prompt is too long: 210000 tokens"
    ));
    assert!(message.contains("[REDACTED]"));
    assert!(!message.contains("sk-ant-loopback"));
    assert_eq!(server.request_count(), 1);
}

fn marked_system_injection(id: &str, source_id: &str, content: &str, timestamp_ms: u64) -> DialogMessage {
    let mut message = DialogMessage::system(content, timestamp_ms);
    message.extra.insert(
        "turn_injection".to_string(),
        json!({"id": id, "source_id": source_id}),
    );
    message
}

#[tokio::test]
async fn injection_anthropic_labelled_notice_keeps_position_and_canonical_prefix_complete_and_stream() {
    let response = || {
        Reply::json(json!({
            "id": "msg-injection",
            "type": "message",
            "role": "assistant",
            "model": "claude-test",
            "content": [{"type": "text", "text": "ok"}],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        }))
    };
    let stream_response = || {
        Reply::sse(vec![
            block_start(0, json!({"type": "text", "text": ""})),
            block_delta(0, json!({"type": "text_delta", "text": "ok"})),
            block_stop(0),
            data_frame(json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}})),
            data_frame(json!({"type": "message_stop"})),
        ])
    };
    let server = MockServer::start(vec![
        response(),
        stream_response(),
        response(),
        stream_response(),
    ])
    .await;
    let env = env();
    let provider = provider_with_scope(&server, &env, "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let mut canonical = request(0);
    canonical.messages = vec![
        DialogMessage::user("read the file", 1),
        marked_system_injection("injection-1", "cli", "injected system instruction", 2),
        DialogMessage::assistant("prior answer", Vec::new(), 3),
        DialogMessage::user("follow up", 4),
    ];
    let expected_prefix = prefix_fingerprint(&canonical, canonical.messages.len());
    let mut projected = canonical.clone();
    projected.messages[1].role = Role::User;
    projected.messages[1].content =
        "[Turn injection injection-1 from cli]\ninjected system instruction".to_string();
    projected.messages[1].extra.insert(
        "turn_injection_projected".to_string(),
        json!("system"),
    );

    let response = provider
        .complete(&scope, &projected)
        .await
        .expect("complete projected injection request");
    assert_eq!(
        response.message.extra[PROVIDER_CONTINUATION_KEY]["prefix"],
        json!(expected_prefix.clone())
    );
    let mut stream = provider
        .stream(&scope, &projected)
        .await
        .expect("stream projected injection request");
    let mut streamed = None;
    while let Some(event) = stream.next().await {
        if let LlmStreamEvent::Completed(response) = event.expect("projected injection stream")
        {
            streamed = Some(response);
        }
    }
    assert_eq!(
        streamed
            .expect("projected injection stream completed")
            .message
            .extra[PROVIDER_CONTINUATION_KEY]["prefix"],
        json!(expected_prefix)
    );

    provider
        .complete(&scope, &canonical)
        .await
        .expect("complete canonical injection request");
    let mut stream = provider
        .stream(&scope, &canonical)
        .await
        .expect("stream canonical injection request");
    while let Some(event) = stream.next().await {
        event.expect("canonical injection stream");
    }

    let requests = server.requests();
    assert_eq!(requests.len(), 4);
    for recorded in requests {
        let body = recorded.json();
        assert_eq!(body["system"], json!("You are rcode."));
        let messages = body["messages"].as_array().expect("wire messages");
        let texts: Vec<String> = messages
            .iter()
            .flat_map(|message| message["content"].as_array().into_iter().flatten())
            .filter_map(|block| block["text"].as_str())
            .map(str::to_owned)
            .collect();
        let read = texts
            .iter()
            .position(|text| text == "read the file")
            .expect("user input");
        let injection = texts
            .iter()
            .position(|text| {
                text == "[Turn injection injection-1 from cli]\ninjected system instruction"
            })
            .expect("labelled injection notice");
        let prior = texts
            .iter()
            .position(|text| text == "prior answer")
            .expect("prior assistant");
        let follow = texts
            .iter()
            .position(|text| text == "follow up")
            .expect("follow-up input");
        assert!(read < injection && injection < prior && prior < follow);
        assert!(!body.to_string().contains("turn_injection"));
    }
}

#[tokio::test]
async fn injection_anthropic_system_notice_does_not_close_active_native_suffix() {
    let server = MockServer::start(vec![]).await;
    let env = env();
    let provider = provider_with_scope(&server, &env, "anthropic-account-a");
    let scope = Scope::new_root(ConfigDocument::new());
    let mut canonical = request(0);
    canonical.messages = vec![
        DialogMessage::user("read the file", 1),
        DialogMessage::assistant(
            "",
            vec![ToolCallRequest {
                id: "call_active".to_string(),
                name: "shell".to_string(),
                arguments: Map::from_iter([("cmd".to_string(), json!("ls"))]),
            }],
            2,
        ),
        DialogMessage::tool_result(
            &ToolCallResult {
                call_id: "call_active".to_string(),
                name: "shell".to_string(),
                output: "tool output".to_string(),
                is_error: false,
                truncated: false,
                images: Vec::new(),
            },
            3,
        ),
        marked_system_injection("injection-active", "cli", "late system injection", 4),
    ];
    let mut projected = canonical.clone();
    let last = projected.messages.last_mut().expect("trailing injection");
    last.role = Role::User;
    last.content = "[Turn injection injection-active from cli]\nlate system injection".to_string();
    last.extra.insert(
        "turn_injection_projected".to_string(),
        json!("system"),
    );

    for (label, request) in [("canonical", canonical), ("projected", projected)] {
        let error = provider
            .complete(&scope, &request)
            .await
            .expect_err("active assistant tool call requires native continuation");
        assert!(
            matches!(error, CoreError::External { .. }),
            "{label}: expected CoreError::External, got {error:?}"
        );
        match provider.stream(&scope, &request).await {
            Err(CoreError::External { .. }) => {}
            Err(other) => panic!("{label}: expected CoreError::External, got {other:?}"),
            Ok(_) => panic!("{label}: invalid active history dispatched a stream"),
        }
    }
    assert_eq!(server.request_count(), 0);
}

fn volatile_tail_message(role: Role, content: &str, timestamp_ms: u64) -> DialogMessage {
    let mut message = match role {
        Role::System => DialogMessage::system(content, timestamp_ms),
        Role::User => DialogMessage::user(content, timestamp_ms),
        other => panic!("unsupported volatile tail test role: {other:?}"),
    };
    message.id = None;
    message.extra.insert(
        rcode_protocol::VOLATILE_TAIL_KEY.to_string(),
        json!(true),
    );
    message
}

#[tokio::test]
async fn volatile_tail_keeps_native_suffix_and_projects_labelled_notice_at_tail() {
    let response = || {
        Reply::json(json!({
            "id": "msg-volatile",
            "type": "message",
            "role": "assistant",
            "model": "claude-test",
            "content": [{"type": "text", "text": "ok"}],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        }))
    };
    let stream_response = || {
        Reply::sse(vec![
            block_start(0, json!({"type": "text", "text": ""})),
            block_delta(0, json!({"type": "text_delta", "text": "ok"})),
            block_stop(0),
            data_frame(json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}})),
            data_frame(json!({"type": "message_stop"})),
        ])
    };
    let server = MockServer::start(vec![response(), stream_response()]).await;
    let env = env();
    let scope_name = "anthropic-volatile-account";
    let provider = provider_with_scope(&server, &env, scope_name);
    let scope = Scope::new_root(ConfigDocument::new());

    let mut canonical = request(0);
    canonical.messages = vec![DialogMessage::user("read the file", 1)];
    let prior_prefix = prefix_fingerprint(&canonical, 1);
    let call = ToolCallRequest {
        id: "call_active".to_string(),
        name: "shell".to_string(),
        arguments: Map::from_iter([("cmd".to_string(), json!("ls"))]),
    };
    let payload = json!([{
        "type": "tool_use",
        "id": "call_active",
        "name": "shell",
        "input": {"cmd": "ls"},
    }]);
    let mut assistant = DialogMessage::assistant("", vec![call], 2);
    let continuation = ProviderContinuation {
        version: 1,
        provider: canonical.provider.clone(),
        model: canonical.model.clone(),
        dialect: NativeContinuationDialect::AnthropicMessages,
        scope: scope_name.to_string(),
        payload,
        prefix: prior_prefix,
    };
    assistant.extra.insert(
        PROVIDER_CONTINUATION_KEY.to_string(),
        serde_json::to_value(continuation).expect("serialize continuation"),
    );
    canonical.messages.push(assistant);
    canonical.messages.push(DialogMessage::tool_result(
        &ToolCallResult {
            call_id: "call_active".to_string(),
            name: "shell".to_string(),
            output: "tool output".to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        },
        3,
    ));
    let canonical_prefix = prefix_fingerprint(&canonical, canonical.messages.len());
    let mut request_with_tail = canonical.clone();
    request_with_tail
        .messages
        .push(volatile_tail_message(Role::System, "ephemeral schema notice", 4));
    request_with_tail
        .messages
        .push(volatile_tail_message(Role::User, "ephemeral user reminder", 5));

    let response = provider
        .complete(&scope, &request_with_tail)
        .await
        .expect("complete request with volatile tail");
    assert_eq!(
        response.message.extra[PROVIDER_CONTINUATION_KEY]["prefix"],
        json!(canonical_prefix.clone())
    );
    let mut stream = provider
        .stream(&scope, &request_with_tail)
        .await
        .expect("stream request with volatile tail");
    let mut streamed = None;
    while let Some(event) = stream.next().await {
        if let LlmStreamEvent::Completed(response) = event.expect("volatile tail stream") {
            streamed = Some(response);
        }
    }
    assert_eq!(
        streamed
            .expect("volatile tail stream completed")
            .message
            .extra[PROVIDER_CONTINUATION_KEY]["prefix"],
        json!(canonical_prefix)
    );

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    for recorded in requests {
        let body = recorded.json();
        assert_eq!(body["system"], json!("You are rcode."));
        assert_eq!(
            body["messages"][0],
            json!({"role": "user", "content": [{"type": "text", "text": "read the file"}]})
        );
        assert_eq!(body["messages"][1]["role"], json!("assistant"));
        assert_eq!(
            body["messages"][1]["content"][0],
            json!({"type": "tool_use", "id": "call_active", "name": "shell", "input": {"cmd": "ls"}})
        );
        assert_eq!(body["messages"][2]["role"], json!("user"));
        assert_eq!(body["messages"][2]["content"][0]["type"], json!("tool_result"));
        assert_eq!(
            body["messages"][2]["content"][0]["tool_use_id"],
            json!("call_active")
        );
        assert_eq!(
            body["messages"][2]["content"][1],
            json!({"type": "text", "text": "[Volatile runtime notice]\nephemeral schema notice"})
        );
        assert_eq!(
            body["messages"][2]["content"][2],
            json!({"type": "text", "text": "ephemeral user reminder"})
        );
        let serialized = body.to_string();
        assert!(!serialized.contains("volatile_tail_v1"));
        assert!(!serialized.contains("turn_injection"));
        assert!(!serialized.contains("provider_continuation"));
    }
}

#[tokio::test]
async fn anthropic_overflow_feedback_covers_http_stream_and_visible_progress() {
    use rcode_protocol::{InvocationFailureFeedback, ProviderFailure};
    let stream_error = frame("error", json!({"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 210000 tokens > 200000 maximum"}}));
    let server = MockServer::start(vec![
        Reply::json_with_headers(400, json!({"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 210000 tokens > 200000 maximum"}}), Vec::new()),
        Reply::json_with_headers(400, json!({"type":"error","error":{"type":"invalid_request_error","message":"prompt is too longish"}}), Vec::new()),
        Reply::sse(vec![
            block_start(0, json!({"type":"text","text":"shown"})),
            block_delta(0, json!({"type":"text_delta","text":" shown"})),
            stream_error,
        ]),
    ]).await;
    let env = env();
    let provider = provider(&server, &env);
    for expected in [true, false] {
        let scope = Scope::new_root(ConfigDocument::new());
        let feedback = Arc::new(InvocationFailureFeedback::default());
        scope.register_service(Arc::clone(&feedback)).unwrap();
        assert!(provider.complete(&scope, &request(0)).await.is_err());
        assert_eq!(feedback.take() == Some(ProviderFailure::ContextOverflow), expected);
    }
    let scope = Scope::new_root(ConfigDocument::new());
    let feedback = Arc::new(InvocationFailureFeedback::default());
    scope.register_service(Arc::clone(&feedback)).unwrap();
    let mut stream = provider.stream(&scope, &request(0)).await.unwrap();
    let mut visible = false;
    while let Some(event) = stream.next().await {
        match event {
            Ok(LlmStreamEvent::TextDelta(text)) => visible |= text.contains("shown"),
            Ok(_) => {}
            Err(_) => break,
        }
    }
    assert!(visible);
    assert_eq!(feedback.take(), Some(ProviderFailure::ContextOverflow));
}

#[tokio::test]
async fn injection_anthropic_does_not_advertise_positional_system_injection() {
    let server = MockServer::start(vec![]).await;
    let env = env();
    assert!(!provider(&server, &env).positional_system_injection());
}

fn continuation_scope(response: &rcode_protocol::LlmResponse) -> String {
    response.message.extra[PROVIDER_CONTINUATION_KEY]
        .get("scope")
        .and_then(Value::as_str)
        .expect("native continuation scope")
        .to_string()
}

// Spec: LLM-API-03, LLM-ACC-19(c): one canonical pinned lineage scope is used by advertisement,
// preflight, complete and stream for an empty ledger, an append delta and native replay.
#[tokio::test]
async fn anthropic_automatic_scope_is_canonical_for_empty_append_and_replay() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "id": "msg-empty",
            "model": "claude-test",
            "content": [{"type": "text", "text": "empty"}],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })),
        Reply::sse(vec![
            frame(
                "message_start",
                json!({
                    "type": "message_start",
                    "message": {"id": "msg-append", "model": "claude-test"},
                }),
            ),
            block_start(0, json!({"type": "text", "text": ""})),
            block_delta(0, json!({"type": "text_delta", "text": "append"})),
            block_stop(0),
            frame(
                "message_delta",
                json!({
                    "type": "message_delta",
                    "delta": {"stop_reason": "end_turn"},
                    "usage": {"output_tokens": 1},
                }),
            ),
            frame("message_stop", json!({"type": "message_stop"})),
        ]),
        Reply::json(json!({
            "id": "msg-replay",
            "model": "claude-test",
            "content": [{"type": "text", "text": "replayed"}],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })),
    ])
    .await;
    let mut settings = settings(&format!("{}/v1", server.base_url()));
    settings.native_tool_append = true;
    settings
        .extra_headers
        .insert("anthropic-beta".to_string(), "existing-beta".to_string());
    let provider = AnthropicProvider::new("anthropic", settings, env())
        .expect("build opted-in automatic-scope Anthropic provider");
    let advertised = provider
        .native_continuation()
        .expect("automatic Anthropic continuation capability")
        .scope;

    let scope = Scope::new_root(ConfigDocument::new());
    let empty_request = request(0);
    assert!(provider.preflight_native_tool_appends(&empty_request));
    let empty_response = provider
        .complete(&scope, &empty_request)
        .await
        .expect("complete with empty append ledger");
    assert_eq!(continuation_scope(&empty_response), advertised);

    let mut append_request = request(0);
    append_request.native_tool_appends = vec![NativeToolAppend {
        before_message: 1,
        add: vec![ToolDefinition {
            name: "mcp_read".to_string(),
            description: "read a resource".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }],
        remove: Vec::new(),
    }];
    assert!(provider.preflight_native_tool_appends(&append_request));
    let mut stream = provider
        .stream(&scope, &append_request)
        .await
        .expect("stream with append ledger");
    let mut appended = None;
    while let Some(event) = stream.next().await {
        if let LlmStreamEvent::Completed(response) = event.expect("stream event") {
            appended = Some(response);
        }
    }
    let append_response = appended.expect("terminal streamed response");
    assert_eq!(continuation_scope(&append_response), advertised);

    let mut replay_request = append_request.clone();
    replay_request
        .messages
        .push(append_response.message.clone());
    replay_request
        .messages
        .push(DialogMessage::user("continue", 5));
    assert!(provider.preflight_native_tool_appends(&replay_request));
    let replay_response = provider
        .complete(&scope, &replay_request)
        .await
        .expect("complete replay on the pinned lineage");
    assert_eq!(continuation_scope(&replay_response), advertised);

    let requests = server.requests();
    assert_eq!(requests.len(), 3);
    for recorded in &requests {
        assert_eq!(recorded.header("anthropic-version"), Some("2026-10-21"));
    }
    assert_eq!(requests[0].header("anthropic-beta"), Some("existing-beta"));
    assert_eq!(
        requests[1].header("anthropic-beta"),
        Some("existing-beta,inline-tools-2026-09-15")
    );
    assert_eq!(
        requests[2].header("anthropic-beta"),
        Some("existing-beta,inline-tools-2026-09-15")
    );
}
