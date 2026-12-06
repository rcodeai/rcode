//! Real-protocol Anthropic adapter tests against an ephemeral loopback HTTP/SSE server.
//!
//! Spec: LLM-ACC-01, LLM-ACC-02, LLM-ACC-03

#![cfg(feature = "anthropic")]

mod common;

use common::{MapEnv, MockServer, Reply};
use futures_util::StreamExt;
use rcode_core::{ConfigDocument, CoreError, Extension, Scope};
use rcode_llm_providers::{
    AnthropicProvider, ApiKeySource, EnvSource, LlmProvidersExtension, ProviderSettings,
};
use rcode_protocol::{
    DialogMessage, FinishReason, LlmProvider, LlmRequest, LlmStreamEvent, ParamType, ParameterSpec,
    Role, ThinkingLevel, ToolCallRequest, ToolCallResult, ToolDefinition,
    ProviderRegistry,
};
use secrecy::SecretString;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::Arc;

fn frame(event: &str, value: Value) -> String {
    format!("event: {event}\ndata: {value}\n\n")
}

fn data_frame(value: Value) -> String {
    format!("data: {value}\n\n")
}

fn settings(base_url: &str) -> ProviderSettings {
    ProviderSettings {
        base_url: base_url.to_string(),
        api_key: Some(ApiKeySource::Env("MOCK_ANTHROPIC_KEY".to_string())),
        default_timeout_ms: None,
        default_max_retries: None,
        extra_headers: HashMap::from([("x-test-header".to_string(), "configured".to_string())]),
    }
}

fn provider(server: &MockServer, env: &Arc<MapEnv>) -> AnthropicProvider {
    AnthropicProvider::new(
        "anthropic",
        settings(&format!("{}/v1", server.base_url())),
        env.clone(),
    )
    .expect("build Anthropic provider")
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
    extension.init(&scope).await.expect("initialize extension");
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
        parameters: vec![ParameterSpec {
            name: "cmd".to_string(),
            description: "Command line".to_string(),
            param_type: ParamType::String,
            required: true,
            default: None,
        }],
        raw_json_schema: None,
    }]
}

fn history() -> Vec<DialogMessage> {
    vec![
        DialogMessage::user("read the file", 1),
        DialogMessage::system("extra system instructions", 2),
        DialogMessage::assistant(
            "",
            vec![ToolCallRequest {
                id: "call_prev".to_string(),
                name: "shell".to_string(),
                arguments: Map::from_iter([("path".to_string(), json!("prior.txt"))]),
            }],
            3,
        ),
        DialogMessage::tool_result(
            &ToolCallResult {
                call_id: "call_prev".to_string(),
                name: "shell".to_string(),
                output: "prior contents".to_string(),
                is_error: false,
                truncated: false,
            },
            4,
        ),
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
        max_retries: Some(max_retries),
        extra: Map::new(),
    }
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
                    "usage": {"input_tokens": 9, "output_tokens": 1},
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
                "usage": {"output_tokens": 6},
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
        })
    );
    assert_eq!(body["tools"][0]["name"], json!("shell"));
    assert_eq!(
        body["tools"][0]["input_schema"]["properties"]["cmd"]["type"],
        json!("string")
    );
    assert_eq!(
        body["tools"][0]["input_schema"]["required"],
        json!(["cmd"])
    );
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
            "usage": {"input_tokens": 4, "output_tokens": 5},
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
        frame(
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 1,
                "content_block": {"type": "redacted_thinking", "data": "opaque-secret"},
            }),
        ),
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
    assert_eq!(response.usage.input_tokens, 3);
    assert_eq!(response.usage.output_tokens, 4);

    let body = server.requests()[0].json();
    assert_eq!(body["stream"], json!(false));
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
async fn stream_error_events_surface_as_provider_errors() {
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
                "error": {"type": "overloaded_error", "message": "try later"},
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
    match error {
        CoreError::External { message, .. } => assert!(message.contains("try later")),
        other => panic!("expected CoreError::External, got {other:?}"),
    }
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
            api_key: Some(ApiKeySource::Secret(SecretString::from(
                "sk-ant-inline-secret".to_string(),
            ))),
            default_timeout_ms: Some(1_000),
            default_max_retries: Some(2),
            extra_headers: HashMap::from([(
                "x-extra".to_string(),
                "header-value-secret".to_string(),
            )]),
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
