//! Real-protocol OpenAI-compatible Chat tests against an ephemeral loopback HTTP/SSE server.
//!
//! Spec: LLM-ACC-01, LLM-ACC-02, LLM-ACC-03, LLM-ACC-07

#![cfg(feature = "openai-compat")]

mod common;

use common::{initialize_llm_providers, MapEnv, MockServer, Reply};
use futures_util::StreamExt;
use rcode_core::{ConfigDocument, CoreError, Extension, QuiescePhase, Scope};
use rcode_llm_providers::{
    ApiKeySource, EnvSource, LlmProvidersExtension, OpenAiCompatProvider, ProviderSettings,
};
use rcode_protocol::{
    DialogMessage, FinishReason, LlmProvider, LlmRequest, LlmStreamEvent,
    NativeContinuationDialect, ParamType, ParameterSpec, PromptCacheCandidate, PromptCacheContext,
    PromptCacheStreamCandidate, PromptCacheStrategy, ProviderContinuation, ProviderRegistry, Role,
    ThinkingLevel, ToolCallRequest, ToolCallResult, ToolDefinition, PROVIDER_CONTINUATION_KEY,
};
use secrecy::SecretString;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

fn frame(value: Value) -> String {
    format!("data: {value}\n\n")
}

fn settings(base_url: &str) -> ProviderSettings {
    ProviderSettings {
        base_url: base_url.to_string(),
        chat_protocol: None,
        thinking_source: rcode_llm_providers::ThinkingSource::LiveFirst,
        native_context_scope: None,
        api_key: Some(ApiKeySource::Env("MOCK_OPENAI_KEY".to_string())),
        default_timeout_ms: None,
        default_max_retries: None,
        extra_headers: HashMap::from([("x-test-header".to_string(), "configured".to_string())]),
        native_tool_append: false,
    }
}

fn provider(server: &MockServer, env: &Arc<MapEnv>) -> OpenAiCompatProvider {
    OpenAiCompatProvider::new(
        "openai_compat",
        settings(&format!("{}/v1", server.base_url())),
        env.clone(),
    )
    .expect("build OpenAI-compatible provider")
}

fn provider_with_chat(
    server: &MockServer,
    env: &Arc<MapEnv>,
    chat_protocol: Option<&str>,
    native_context_scope: Option<&str>,
) -> OpenAiCompatProvider {
    let mut settings = settings(&format!("{}/v1", server.base_url()));
    settings.chat_protocol = chat_protocol.map(str::to_string);
    settings.native_context_scope = native_context_scope.map(str::to_string);
    OpenAiCompatProvider::new("openai_compat", settings, env.clone())
        .expect("build dialect-specific Chat provider")
}

async fn configured_authorization(
    kind: &str,
    api_key: &str,
    api_key_env: Option<&str>,
    env: Arc<dyn EnvSource>,
) -> String {
    let server = MockServer::start(vec![Reply::json(json!({
        "id": "chatcmpl-configured",
        "model": "gpt-test",
        "choices": [{
            "message": {
                "role": "assistant",
                "content": "configured",
                "tool_calls": [],
            },
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1},
    }))])
    .await;
    let extension = LlmProvidersExtension::with_env(env).expect("build extension");
    let mut document = ConfigDocument::new();
    document.insert(
        rcode_llm_providers::CONFIG_NAMESPACE.to_string(),
        json!({
            "providers": {
                "configured": {
                    "kind": kind,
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
    let authorization = requests[0]
        .header("authorization")
        .expect("authorization header")
        .to_string();
    extension.shutdown(&scope).await.expect("shutdown extension");
    authorization
}


#[cfg(feature = "openai-compat")]
#[tokio::test]
async fn configured_openai_compat_key_uses_inline_without_default_and_prefers_custom_env() {
    let inline = "inline-compat-key";
    assert_eq!(
        configured_authorization(
            "openai_compat",
            inline,
            None,
            Arc::new(MapEnv::new(&[("OPENAI_API_KEY", "default-openai-key")])),
        )
        .await,
        format!("Bearer {inline}")
    );
    assert_eq!(
        configured_authorization(
            "openai_compat",
            inline,
            Some("CUSTOM_COMPAT_KEY"),
            Arc::new(MapEnv::new(&[
                ("OPENAI_API_KEY", "default-openai-key"),
                ("CUSTOM_COMPAT_KEY", "custom-compat-key"),
            ])),
        )
        .await,
        "Bearer custom-compat-key"
    );
    assert_eq!(
        configured_authorization(
            "openai_compat",
            inline,
            Some("CUSTOM_COMPAT_KEY"),
            Arc::new(MapEnv::new(&[("OPENAI_API_KEY", "default-openai-key")])),
        )
        .await,
        format!("Bearer {inline}")
    );
}

fn tools() -> Vec<ToolDefinition> {
    vec![
        ToolDefinition {
            name: "fs_read".to_string(),
            description: "Read a file from disk".to_string(),
            parameters: vec![
                ParameterSpec {
                    name: "path".to_string(),
                    description: "File path".to_string(),
                    param_type: ParamType::String,
                    required: true,
                    default: None,
                },
                ParameterSpec {
                    name: "limit".to_string(),
                    description: "Maximum lines".to_string(),
                    param_type: ParamType::Integer,
                    required: false,
                    default: Some(json!(10)),
                },
            ],
            raw_json_schema: None,
        },
        ToolDefinition {
            name: "nested_tool".to_string(),
            description: "Complex nested schema".to_string(),
            parameters: Vec::new(),
            raw_json_schema: Some(json!({
                "type": "object",
                "properties": {
                    "nested": {
                        "type": "object",
                        "properties": { "x": { "type": "integer" } },
                    }
                },
                "required": ["nested"],
            })),
        },
    ]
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

fn history() -> Vec<DialogMessage> {
    vec![
        DialogMessage::user("read the file", 1),
        DialogMessage::assistant(
            "",
            vec![ToolCallRequest {
                id: "call_prev".to_string(),
                name: "fs_read".to_string(),
                arguments: Map::from_iter([("path".to_string(), json!("prior.txt"))]),
            }],
            2,
        ),
        DialogMessage::tool_result(
            &ToolCallResult {
                call_id: "call_prev".to_string(),
                name: "fs_read".to_string(),
                output: "prior contents".to_string(),
                is_error: false,
                truncated: false,
                images: Vec::new(),
            },
            3,
        ),
    ]
}

fn request(max_retries: u32) -> LlmRequest {
    LlmRequest {
        provider: "openai_compat".to_string(),
        model: "gpt-test".to_string(),
        thinking_level: None,
        system_prompt: Some("You are rcode.".to_string()),
        messages: history(),
        tools: tools(),
        temperature: Some(0.2),
        max_tokens: Some(64),
        timeout_ms: Some(5_000),
        streaming_timeout_ms: None,
        max_retries: Some(max_retries),
        extra: Map::new(),
        native_tool_appends: Vec::new(),
    }
}

fn env() -> Arc<MapEnv> {
    Arc::new(MapEnv::new(&[("MOCK_OPENAI_KEY", "sk-loopback")]))
}

#[derive(Default)]
struct RotatingEnv {
    reads: AtomicUsize,
}

impl EnvSource for RotatingEnv {
    fn get(&self, name: &str) -> Option<String> {
        if name != "MOCK_OPENAI_KEY" {
            return None;
        }
        let version = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        Some(format!("request-key-{version}"))
    }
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
async fn streams_text_then_completed_with_tool_calls_and_usage() {
    let first_arguments = "{\"path\":\"".to_string();
    let second_arguments = "a.txt\"}".to_string();
    let frames = vec![
        frame(json!({"choices": [{"index": 0, "delta": {"content": "Hel"}}]})),
        frame(json!({"choices": [{"index": 0, "delta": {"content": "lo"}}]})),
        frame(json!({
            "id": "chatcmpl-1",
            "model": "gpt-test",
            "choices": [{
                "index": 0,
                "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "call_abc",
                    "function": {"name": "fs_read", "arguments": first_arguments},
                }]},
            }],
        })),
        frame(json!({
            "choices": [{
                "index": 0,
                "delta": {"tool_calls": [{
                    "index": 0,
                    "function": {"arguments": second_arguments},
                }]},
                "finish_reason": "tool_calls",
            }],
        })),
        frame(json!({
            "choices": [],
            "usage": {
                "prompt_tokens": 12,
                "completion_tokens": 7,
                "prompt_tokens_details": {"cached_tokens": 2},
            },
        })),
        frame(json!({
            "choices": [],
            "usage": {"completion_tokens": 9},
        })),
        "data: [DONE]\n\n".to_string(),
    ];
    let server = MockServer::start(vec![Reply::sse(frames)]).await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start OpenAI stream");
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("stream event"));
    }
    assert_eq!(events.len(), 3);
    assert_eq!(events[0], LlmStreamEvent::TextDelta("Hel".to_string()));
    assert_eq!(events[1], LlmStreamEvent::TextDelta("lo".to_string()));
    let LlmStreamEvent::Completed(response) = &events[2] else {
        panic!("expected terminal Completed event, got {:?}", events[2]);
    };
    assert_eq!(response.message.role, Role::Assistant);
    assert_eq!(response.message.content, "Hello");
    assert_eq!(response.message.tool_calls.len(), 1);
    let call = &response.message.tool_calls[0];
    assert_eq!(call.id, "call_abc");
    assert_eq!(call.name, "fs_read");
    assert_eq!(call.arguments["path"], json!("a.txt"));
    assert_eq!(response.finish_reason, FinishReason::ToolCalls);
    assert_eq!(response.usage.input_tokens, 0);
    assert_eq!(response.usage.output_tokens, 9);
    assert_eq!(response.usage.measured.input_tokens, Some(12));
    assert_eq!(response.usage.measured.output_tokens, Some(9));
    assert_eq!(response.usage.measured.cache_read_input_tokens, Some(2));
    assert_eq!(response.usage.measured.cache_write_input_tokens, None);
    assert_eq!(response.extra["id"], json!("chatcmpl-1"));
    assert_eq!(response.extra["model"], json!("gpt-test"));

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let recorded = &requests[0];
    assert_eq!(recorded.method, "POST");
    assert_eq!(recorded.path, "/v1/chat/completions");
    assert_eq!(recorded.header("authorization"), Some("Bearer sk-loopback"));
    assert_eq!(recorded.header("x-test-header"), Some("configured"));
    let body = recorded.json();
    assert_eq!(body["model"], json!("gpt-test"));
    assert!(body.get("reasoning_effort").is_none());
    assert_eq!(body["stream"], json!(true));
    assert_eq!(body["stream_options"]["include_usage"], json!(true));
    assert_eq!(body["messages"][0]["role"], json!("system"));
    assert_eq!(body["messages"][0]["content"], json!("You are rcode."));
    assert_eq!(body["messages"][1]["role"], json!("user"));
    assert_eq!(body["messages"][2]["role"], json!("assistant"));
    let serialized_arguments = body["messages"][2]["tool_calls"][0]["function"]["arguments"]
        .as_str()
        .expect("assistant tool arguments are a JSON-encoded string");
    assert_eq!(
        serde_json::from_str::<Value>(serialized_arguments).expect("valid tool arguments JSON"),
        json!({"path": "prior.txt"})
    );
    assert_eq!(body["messages"][3]["role"], json!("tool"));
    assert_eq!(body["messages"][3]["tool_call_id"], json!("call_prev"));

    let tools = body["tools"].as_array().expect("tools array");
    assert_eq!(tools.len(), 2);
    assert_eq!(tools[0]["type"], json!("function"));
    assert_eq!(tools[0]["function"]["name"], json!("fs_read"));
    assert_eq!(tools[0]["function"]["strict"], json!(false));
    assert_eq!(
        tools[0]["function"]["parameters"]["properties"]["path"]["type"],
        json!("string")
    );
    assert_eq!(
        tools[0]["function"]["parameters"]["properties"]["limit"]["default"],
        json!(10)
    );
    assert_eq!(
        tools[0]["function"]["parameters"]["required"],
        json!(["path"])
    );
    assert_eq!(tools[1]["function"]["strict"], json!(false));
    assert_eq!(
        tools[1]["function"]["parameters"],
        json!({
            "type": "object",
            "properties": {
                "nested": {
                    "type": "object",
                    "properties": { "x": { "type": "integer" } },
                },
                "description": expected_tool_description_schema(),
                "bgtask": expected_bgtask_schema(),
            },
            "required": ["nested"],
        })
    );
}

#[tokio::test]
async fn chat_function_tools_send_strict_false_with_unmodified_optional_schema_in_each_dialect() {
    let description = expected_tool_description_schema();
    let bgtask = expected_bgtask_schema();
    let expected_tools = json!([
        {
            "type": "function",
            "function": {
                "name": "fs_read",
                "description": "Read a file from disk",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {"type": "string", "description": "File path"},
                        "limit": {
                            "type": "integer",
                            "description": "Maximum lines",
                            "default": 10,
                        },
                        "description": description.clone(),
                        "bgtask": bgtask.clone(),
                    },
                    "required": ["path"],
                },
                "strict": false,
            },
        },
        {
            "type": "function",
            "function": {
                "name": "nested_tool",
                "description": "Complex nested schema",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "nested": {
                            "type": "object",
                            "properties": {"x": {"type": "integer"}},
                        },
                        "description": description,
                        "bgtask": bgtask,
                    },
                    "required": ["nested"],
                },
                "strict": false,
            },
        },
    ]);
    let complete_response = json!({
        "id": "chatcmpl-tool-strict",
        "model": "gpt-test",
        "choices": [{
            "message": {"role": "assistant", "content": "ok", "tool_calls": []},
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1},
    });
    let stream_reply = || {
        Reply::sse(vec![
            frame(json!({
                "choices": [{
                    "index": 0,
                    "delta": {"content": "ok"},
                    "finish_reason": "stop",
                }],
            })),
            "data: [DONE]\n\n".to_string(),
        ])
    };

    for chat_protocol in [None, Some("deepseek"), Some("kimi")] {
        let server = MockServer::start(vec![
            Reply::json(complete_response.clone()),
            stream_reply(),
        ])
        .await;
        let env = env();
        let provider = provider_with_chat(&server, &env, chat_protocol, None);
        let scope = Scope::new_root(ConfigDocument::new());

        provider
            .complete(&scope, &request(0))
            .await
            .expect("complete Chat request with function tools");
        let mut stream = provider
            .stream(&scope, &request(0))
            .await
            .expect("start Chat stream with function tools");
        let mut completed = false;
        while let Some(event) = stream.next().await {
            if let LlmStreamEvent::Completed(_) = event.expect("Chat stream event") {
                completed = true;
            }
        }
        assert!(completed, "Chat stream must complete");

        let requests = server.requests();
        assert_eq!(requests.len(), 2);
        for (recorded, streaming) in requests.iter().zip([false, true]) {
            let body = recorded.json();
            assert_eq!(body["stream"], json!(streaming));
            assert_eq!(body["tools"], expected_tools);
            let parameters = &body["tools"][0]["function"]["parameters"];
            assert_eq!(parameters["required"], json!(["path"]));
            assert!(parameters["properties"].get("limit").is_some());
        }
    }
}

#[tokio::test]
async fn complete_decodes_reasoning_content_into_extra_without_answer_text() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "id": "chatcmpl-reasoning",
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "answer",
                    "reasoning_content": "deliberation",
                    "tool_calls": [],
                },
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 2, "completion_tokens": 3},
        })),
        Reply::json(json!({
            "choices": [{
                "message": {"role": "assistant", "content": "plain", "tool_calls": []},
                "finish_reason": "stop",
            }],
        })),
        Reply::json(json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "empty",
                    "reasoning_content": "",
                    "tool_calls": [],
                },
                "finish_reason": "stop",
            }],
        })),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("complete with reasoning_content");
    assert_eq!(response.message.content, "answer");
    assert_eq!(response.extra["thinking"], json!("deliberation"));

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("complete without reasoning_content");
    assert_eq!(response.message.content, "plain");
    assert!(response.extra.get("thinking").is_none());

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("complete with empty reasoning_content");
    assert_eq!(response.message.content, "empty");
    assert!(response.extra.get("thinking").is_none());
    assert_eq!(server.request_count(), 3);
}

#[tokio::test]
async fn streams_reasoning_and_answer_deltas_in_provider_order() {
    let frames = vec![
        frame(json!({"choices": [{"index": 0, "delta": {"reasoning_content": "think "}}]})),
        frame(json!({"choices": [{"index": 0, "delta": {"content": "Hel"}}]})),
        frame(json!({"choices": [{"index": 0, "delta": {"reasoning_content": "more"}}]})),
        frame(json!({
            "id": "chatcmpl-stream-thinking",
            "model": "gpt-test",
            "choices": [{
                "index": 0,
                "delta": {"content": "lo"},
                "finish_reason": "stop",
            }],
        })),
        "data: [DONE]\n\n".to_string(),
    ];
    let server = MockServer::start(vec![Reply::sse(frames)]).await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start OpenAI stream");
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("stream event"));
    }
    assert_eq!(events.len(), 5);
    assert_eq!(events[0], LlmStreamEvent::ThinkingDelta("think ".to_string()));
    assert_eq!(events[1], LlmStreamEvent::TextDelta("Hel".to_string()));
    assert_eq!(events[2], LlmStreamEvent::ThinkingDelta("more".to_string()));
    assert_eq!(events[3], LlmStreamEvent::TextDelta("lo".to_string()));
    let LlmStreamEvent::Completed(response) = &events[4] else {
        panic!("expected terminal Completed event, got {:?}", events[4]);
    };
    assert_eq!(response.message.content, "Hello");
    assert_eq!(response.extra["thinking"], json!("think more"));
    assert_eq!(response.extra["id"], json!("chatcmpl-stream-thinking"));
    assert_eq!(response.finish_reason, FinishReason::Stop);
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn chat_done_without_finish_reason_records_request_timing() {
    let (terminal_gate_tx, terminal_gate_rx) = tokio::sync::oneshot::channel();
    let server = MockServer::start(vec![Reply::sse_staged(
        vec![frame(json!({
            "choices": [{"index": 0, "delta": {"content": "first"}}]
        }))],
        vec![(
            terminal_gate_rx,
            vec![
                frame(json!({
                    "choices": [{"index": 0, "delta": {"content": "second"}}]
                })),
                frame(json!({
                    "choices": [],
                    "usage": {"prompt_tokens": 1, "completion_tokens": 2}
                })),
                "data: [DONE]\n\n".to_string(),
            ],
        )],
    )])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start staged Chat stream");
    assert_eq!(
        stream
            .next()
            .await
            .expect("first generated event")
            .expect("first generated delta"),
        LlmStreamEvent::TextDelta("first".to_string())
    );
    terminal_gate_tx
        .send(())
        .expect("release stream through terminal frame");
    assert_eq!(
        stream
            .next()
            .await
            .expect("second generated event")
            .expect("second generated delta"),
        LlmStreamEvent::TextDelta("second".to_string())
    );
    let LlmStreamEvent::Completed(response) = stream
        .next()
        .await
        .expect("completed Chat event")
        .expect("valid Chat completion")
    else {
        panic!("expected terminal Completed event");
    };

    assert_eq!(response.message.content, "firstsecond");
    assert_eq!(response.finish_reason, FinishReason::Stop);
    assert_eq!(response.usage.measured.output_tokens, Some(2));
    assert!(response.request_output_duration_ns.is_some());
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn chat_stream_without_done_remains_unterminated_without_finish_reason() {
    let server = MockServer::start(vec![Reply::sse(vec![frame(json!({
        "choices": [{"index": 0, "delta": {"content": "partial"}}]
    }))])])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start unterminated Chat stream");
    assert_eq!(
        stream
            .next()
            .await
            .expect("partial generated event")
            .expect("partial generated delta"),
        LlmStreamEvent::TextDelta("partial".to_string())
    );
    let error = stream
        .next()
        .await
        .expect("EOF error")
        .expect_err("Chat EOF without [DONE] must fail");
    assert!(matches!(error, CoreError::External { .. }));
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn complete_parses_non_streaming_tool_calls() {
    let server = MockServer::start(vec![Reply::json(json!({
        "id": "chatcmpl-2",
        "model": "gpt-test",
        "choices": [{
            "message": {
                "role": "assistant",
                "content": "complete answer",
                "tool_calls": [{
                    "id": "call_done",
                    "type": "function",
                    "function": {
                        "name": "fs_read",
                        "arguments": "{\"path\":\"done.txt\"}",
                    },
                }],
            },
            "finish_reason": "tool_calls",
        }],
        "usage": {
            "prompt_tokens": 5,
            "completion_tokens": 6,
            "prompt_tokens_details": {"cached_tokens": 0},
        },
    }))])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("complete OpenAI request");
    assert_eq!(response.message.content, "complete answer");
    assert_eq!(response.finish_reason, FinishReason::ToolCalls);
    assert_eq!(response.message.tool_calls[0].id, "call_done");
    assert_eq!(
        response.message.tool_calls[0].arguments["path"],
        json!("done.txt")
    );
    assert_eq!(response.usage.input_tokens, 5);
    assert_eq!(response.usage.output_tokens, 6);
    assert_eq!(response.usage.measured.input_tokens, Some(5));
    assert_eq!(response.usage.measured.output_tokens, Some(6));
    assert_eq!(response.usage.measured.cache_read_input_tokens, Some(0));
    assert_eq!(response.usage.measured.cache_write_input_tokens, None);

    let body = server.requests()[0].json();
    assert_eq!(body["stream"], json!(false));
    assert!(body.get("stream_options").is_none());
}
#[tokio::test]
async fn malformed_chat_measurements_are_unknown_without_failing_completion() {
    let server = MockServer::start(vec![Reply::json(json!({
        "choices": [{
            "message": {"role": "assistant", "content": "answer"},
            "finish_reason": "stop",
        }],
        "usage": {
            "prompt_tokens": 5,
            "completion_tokens": 0,
            "prompt_tokens_details": {"cached_tokens": "malformed"},
        },
    }))])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("malformed optional cache usage does not fail completion");
    assert_eq!(response.usage.input_tokens, 5);
    assert_eq!(response.usage.output_tokens, 0);
    assert_eq!(response.usage.measured.input_tokens, Some(5));
    assert_eq!(response.usage.measured.output_tokens, Some(0));
    assert_eq!(response.usage.measured.cache_read_input_tokens, None);
    assert_eq!(response.usage.measured.cache_write_input_tokens, None);
}

#[tokio::test]
async fn reasoning_effort_maps_thinking_levels() {
    let response = json!({
        "id": "chatcmpl-thinking",
        "model": "gpt-test",
        "choices": [{
            "message": {"role": "assistant", "content": "ok", "tool_calls": []},
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1},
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
        (ThinkingLevel::None, "none"),
        (ThinkingLevel::Minimal, "minimal"),
        (ThinkingLevel::Low, "low"),
        (ThinkingLevel::Medium, "medium"),
        (ThinkingLevel::High, "high"),
        (ThinkingLevel::Xhigh, "xhigh"),
        (ThinkingLevel::Max, "max"),
    ];
    let mut expected_efforts = Vec::with_capacity(levels.len());

    for (level, effort) in levels {
        let mut llm_request = request(0);
        llm_request.thinking_level = Some(level);
        provider
            .complete(&scope, &llm_request)
            .await
            .expect("complete OpenAI thinking-level request");
        expected_efforts.push(effort);
    }

    let requests = server.requests();
    assert_eq!(requests.len(), expected_efforts.len());
    for (recorded, effort) in requests.iter().zip(expected_efforts) {
        assert_eq!(recorded.json()["reasoning_effort"], json!(effort));
    }
}

#[tokio::test]
async fn custom_thinking_effort_is_preserved_for_complete_and_stream_in_each_chat_dialect() {
    const EFFORT: &str = "Provider-X";

    let response = json!({
        "id": "chatcmpl-custom-thinking",
        "model": "gpt-test",
        "choices": [{
            "message": {"role": "assistant", "content": "ok", "tool_calls": []},
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1},
    });
    let mut replies = Vec::with_capacity(6);
    for _ in 0..3 {
        replies.push(Reply::json(response.clone()));
        replies.push(Reply::sse(vec![
            frame(json!({
                "choices": [{
                    "index": 0,
                    "delta": {"content": "ok"},
                    "finish_reason": "stop",
                }],
            })),
            "data: [DONE]\n\n".to_string(),
        ]));
    }
    let server = MockServer::start(replies).await;
    let env = env();
    let scope = Scope::new_root(ConfigDocument::new());

    for chat_protocol in [None, Some("deepseek"), Some("kimi")] {
        let provider = provider_with_chat(&server, &env, chat_protocol, None);
        let mut complete_request = request(0);
        complete_request.thinking_level =
            Some(ThinkingLevel::Custom(EFFORT.to_string()));
        let complete = provider
            .complete(&scope, &complete_request)
            .await
            .expect("complete custom-effort Chat request");
        assert_eq!(complete.message.content, "ok");

        let mut stream_request = request(0);
        stream_request.thinking_level =
            Some(ThinkingLevel::Custom(EFFORT.to_string()));
        let mut stream = provider
            .stream(&scope, &stream_request)
            .await
            .expect("start custom-effort Chat stream");
        let mut completed = false;
        while let Some(event) = stream.next().await {
            if let LlmStreamEvent::Completed(response) = event.expect("Chat stream event") {
                assert_eq!(response.message.content, "ok");
                completed = true;
            }
        }
        assert!(completed, "Chat stream must complete");
    }

    let requests = server.requests();
    assert_eq!(requests.len(), 6);
    for (index, recorded) in requests.iter().enumerate() {
        assert_eq!(recorded.json()["reasoning_effort"], json!(EFFORT));
        assert_eq!(recorded.json()["stream"], json!(index % 2 == 1));
    }
}

#[tokio::test]
async fn transient_failures_retry_until_success() {
    let server = MockServer::start(vec![
        Reply::status(408),
        Reply::status(429),
        Reply::sse(vec![
            frame(json!({"choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": "stop"}]})),
            "data: [DONE]\n\n".to_string(),
        ]),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let mut stream = provider
        .stream(&scope, &request(2))
        .await
        .expect("retrying stream succeeds");
    let mut text = String::new();
    while let Some(event) = stream.next().await {
        match event.expect("stream event") {
            LlmStreamEvent::TextDelta(delta) => text.push_str(&delta),
            LlmStreamEvent::ThinkingDelta(delta) => {
                panic!("unexpected thinking delta: {delta}")
            }
            LlmStreamEvent::Completed(response) => {
                assert_eq!(response.finish_reason, FinishReason::Stop);
            }
        }
    }
    assert_eq!(text, "ok");
    assert_eq!(server.request_count(), 3);
}

#[tokio::test]
async fn complete_resolves_one_credential_for_scope_and_all_retries() {
    let server = MockServer::start(vec![
        Reply::status(500),
        Reply::json(json!({
            "choices": [{
                "message": {"role": "assistant", "content": "answer"},
                "finish_reason": "stop",
            }],
        })),
    ])
    .await;
    let env = Arc::new(RotatingEnv::default());
    let mut settings = settings(&format!("{}/v1", server.base_url()));
    settings.chat_protocol = Some("deepseek".to_string());
    let provider = OpenAiCompatProvider::new("openai_compat", settings, env.clone())
        .expect("build DeepSeek Chat provider");
    env.reads.store(0, Ordering::SeqCst);
    let scope = Scope::new_root(ConfigDocument::new());

    let response = provider
        .complete(&scope, &request(1))
        .await
        .expect("retry with one pinned credential");
    let continuation = native_payload(&response);

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(env.reads.load(Ordering::SeqCst), 1);
    assert_eq!(
        requests[0].header("authorization"),
        Some("Bearer request-key-1")
    );
    assert_eq!(
        requests[1].header("authorization"),
        Some("Bearer request-key-1")
    );
    let current_capability = provider
        .native_continuation()
        .expect("automatic DeepSeek Chat capability");
    assert_ne!(continuation.scope, current_capability.scope);
    assert_eq!(env.reads.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn unauthorized_failure_is_not_retried() {
    let server = MockServer::start(vec![Reply::status(401)]).await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let error = match provider.stream(&scope, &request(5)).await {
        Ok(_) => panic!("401 must fail immediately"),
        Err(error) => error,
    };
    match error {
        CoreError::External { message, .. } => assert!(message.contains("401")),
        other => panic!("expected CoreError::External, got {other:?}"),
    }
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn cancellation_aborts_an_in_flight_stream() {
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel();
    let head = vec![frame(json!({
        "choices": [{"index": 0, "delta": {"content": "first"}}]
    }))];
    let tail = vec![
        frame(json!({
            "choices": [{"index": 0, "delta": {"content": "second"}, "finish_reason": "stop"}]
        })),
        "data: [DONE]\n\n".to_string(),
    ];
    let server = MockServer::start(vec![Reply::sse_gated(head, gate_rx, tail)]).await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start stream");
    let first = stream.next().await.expect("first event").expect("delta");
    assert_eq!(first, LlmStreamEvent::TextDelta("first".to_string()));
    scope.cancel();
    let cancelled = stream.next().await.expect("cancellation event").unwrap_err();
    assert!(matches!(cancelled, CoreError::Cancelled));
    assert!(stream.next().await.is_none());
    drop(gate_tx);
}

#[tokio::test]
async fn non_object_tool_arguments_are_rejected() {
    let server = MockServer::start(vec![Reply::sse(vec![
        frame(json!({"choices": [{"index": 0, "delta": {"content": "hi"}}]})),
        frame(json!({
            "choices": [{
                "index": 0,
                "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "call_bad",
                    "function": {"name": "fs_read", "arguments": "[1,2]"},
                }]},
                "finish_reason": "tool_calls",
            }],
        })),
        "data: [DONE]\n\n".to_string(),
    ])])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start stream");
    assert_eq!(
        stream.next().await.expect("delta event").expect("delta"),
        LlmStreamEvent::TextDelta("hi".to_string())
    );
    let error = stream
        .next()
        .await
        .expect("error event")
        .expect_err("non-object arguments must fail");
    match error {
        CoreError::External { message, .. } => assert!(message.contains("non-object")),
        other => panic!("expected CoreError::External, got {other:?}"),
    }
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn complete_rejects_non_object_tool_arguments() {
    let server = MockServer::start(vec![Reply::json(json!({
        "choices": [{
            "message": {
                "content": "",
                "tool_calls": [{
                    "id": "call_bad",
                    "function": {"name": "fs_read", "arguments": "\"just-a-string\""},
                }],
            },
            "finish_reason": "tool_calls",
        }],
    }))])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let error = match provider.complete(&scope, &request(0)).await {
        Ok(_) => panic!("non-object arguments must fail"),
        Err(error) => error,
    };
    match error {
        CoreError::External { message, .. } => assert!(message.contains("non-object")),
        other => panic!("expected CoreError::External, got {other:?}"),
    }
}

#[tokio::test]
async fn complete_distinguishes_explicit_null_from_missing_tool_arguments() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "choices": [{
                "message": {
                    "content": "",
                    "tool_calls": [{
                        "id": "call_native_null",
                        "function": {"name": "fs_read", "arguments": null},
                    }],
                },
                "finish_reason": "tool_calls",
            }],
        })),
        Reply::json(json!({
            "choices": [{
                "message": {
                    "content": "",
                    "tool_calls": [{
                        "id": "call_text_null",
                        "function": {"name": "fs_read", "arguments": "null"},
                    }],
                },
                "finish_reason": "tool_calls",
            }],
        })),
        Reply::json(json!({
            "choices": [{
                "message": {
                    "content": "",
                    "tool_calls": [{
                        "id": "call_missing",
                        "function": {"name": "fs_read"},
                    }],
                },
                "finish_reason": "tool_calls",
            }],
        })),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    for label in ["native null", "JSON-text null"] {
        let error = match provider.complete(&scope, &request(0)).await {
            Ok(_) => panic!("{label} arguments must fail"),
            Err(error) => error,
        };
        assert_null_arguments_error(error);
    }

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("missing arguments remain valid");
    assert_eq!(response.message.tool_calls.len(), 1);
    assert_eq!(response.message.tool_calls[0].id, "call_missing");
    assert!(response.message.tool_calls[0].arguments.is_empty());
    assert_eq!(server.request_count(), 3);
}

#[tokio::test]
async fn stream_distinguishes_explicit_null_from_missing_tool_arguments() {
    let server = MockServer::start(vec![
        Reply::sse(vec![
            frame(json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "call_native_null",
                    "function": {"name": "fs_read", "arguments": null},
                }]}}]
            })),
            "data: [DONE]\n\n".to_string(),
        ]),
        Reply::sse(vec![
            frame(json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "call_text_null",
                    "function": {"name": "fs_read", "arguments": "null"},
                }]}}]
            })),
            "data: [DONE]\n\n".to_string(),
        ]),
        Reply::sse(vec![
            frame(json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "call_missing",
                    "function": {"name": "fs_read"},
                }]}}]
            })),
            "data: [DONE]\n\n".to_string(),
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
    assert_eq!(response.message.tool_calls[0].id, "call_missing");
    assert!(response.message.tool_calls[0].arguments.is_empty());
    assert!(stream.next().await.is_none());
    assert_eq!(server.request_count(), 3);
}

#[tokio::test]
async fn completed_tool_calls_require_nonempty_unique_ids() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "choices": [{
                "message": {
                    "content": "",
                    "tool_calls": [{
                        "function": {"name": "fs_read", "arguments": "{}"},
                    }],
                },
                "finish_reason": "tool_calls",
            }],
        })),
        Reply::json(json!({
            "choices": [{
                "message": {
                    "content": "",
                    "tool_calls": [{
                        "id": "",
                        "function": {"name": "fs_read", "arguments": "{}"},
                    }],
                },
                "finish_reason": "tool_calls",
            }],
        })),
        Reply::json(json!({
            "choices": [{
                "message": {
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call_dup",
                            "function": {"name": "fs_read", "arguments": "{}"},
                        },
                        {
                            "id": "call_dup",
                            "function": {"name": "fs_read", "arguments": "{}"},
                        },
                    ],
                },
                "finish_reason": "tool_calls",
            }],
        })),
        Reply::sse(vec![
            frame(json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "function": {"name": "fs_read", "arguments": "{}"},
                }]}}]
            })),
            "data: [DONE]\n\n".to_string(),
        ]),
        Reply::sse(vec![
            frame(json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "",
                    "function": {"name": "fs_read", "arguments": "{}"},
                }]}}]
            })),
            "data: [DONE]\n\n".to_string(),
        ]),
        Reply::sse(vec![
            frame(json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [
                    {
                        "index": 0,
                        "id": "call_dup",
                        "function": {"name": "fs_read", "arguments": "{}"},
                    },
                    {
                        "index": 1,
                        "id": "call_dup",
                        "function": {"name": "fs_read", "arguments": "{}"},
                    },
                ]}}]
            })),
            "data: [DONE]\n\n".to_string(),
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
async fn empty_whitespace_and_invalid_tool_arguments_are_handled() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "choices": [{
                "message": {
                    "content": "",
                    "tool_calls": [{
                        "id": "call_empty",
                        "function": {"name": "fs_read", "arguments": ""},
                    }],
                },
                "finish_reason": "tool_calls",
            }],
        })),
        Reply::json(json!({
            "choices": [{
                "message": {
                    "content": "",
                    "tool_calls": [{
                        "id": "call_whitespace",
                        "function": {"name": "fs_read", "arguments": " \t\n"},
                    }],
                },
                "finish_reason": "tool_calls",
            }],
        })),
        Reply::json(json!({
            "choices": [{
                "message": {
                    "content": "",
                    "tool_calls": [{
                        "id": "call_malformed",
                        "function": {"name": "fs_read", "arguments": "{\"path\":"},
                    }],
                },
                "finish_reason": "tool_calls",
            }],
        })),
        Reply::json(json!({
            "choices": [{
                "message": {
                    "content": "",
                    "tool_calls": [{
                        "id": "call_number",
                        "function": {"name": "fs_read", "arguments": 42},
                    }],
                },
                "finish_reason": "tool_calls",
            }],
        })),
        Reply::json(json!({
            "choices": [{
                "message": {
                    "content": "",
                    "tool_calls": [{
                        "id": "call_boolean",
                        "function": {"name": "fs_read", "arguments": true},
                    }],
                },
                "finish_reason": "tool_calls",
            }],
        })),
        Reply::sse(vec![
            frame(json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "call_empty_stream",
                    "function": {"name": "fs_read", "arguments": ""},
                }]}}]
            })),
            "data: [DONE]\n\n".to_string(),
        ]),
        Reply::sse(vec![
            frame(json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "call_whitespace_stream",
                    "function": {"name": "fs_read", "arguments": " \t\n"},
                }]}}]
            })),
            "data: [DONE]\n\n".to_string(),
        ]),
        Reply::sse(vec![
            frame(json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "call_malformed_stream",
                    "function": {"name": "fs_read", "arguments": "{\"path\":"},
                }]}}]
            })),
            "data: [DONE]\n\n".to_string(),
        ]),
        Reply::sse(vec![
            frame(json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "call_number_stream",
                    "function": {"name": "fs_read", "arguments": 42},
                }]}}]
            })),
            "data: [DONE]\n\n".to_string(),
        ]),
        Reply::sse(vec![
            frame(json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "call_boolean_stream",
                    "function": {"name": "fs_read", "arguments": true},
                }]}}]
            })),
            "data: [DONE]\n\n".to_string(),
        ]),
    ])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    for expected_id in ["call_empty", "call_whitespace"] {
        let response = provider
            .complete(&scope, &request(0))
            .await
            .expect("empty or whitespace complete arguments are valid");
        assert_eq!(response.message.tool_calls[0].id, expected_id);
        assert!(response.message.tool_calls[0].arguments.is_empty());
    }

    for label in ["malformed", "number", "boolean"] {
        let error = match provider.complete(&scope, &request(0)).await {
            Ok(_) => panic!("{label} complete arguments must fail"),
            Err(error) => error,
        };
        assert_arguments_error(error);
    }

    for expected_id in ["call_empty_stream", "call_whitespace_stream"] {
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

    for label in ["malformed", "number", "boolean"] {
        let mut stream = provider
            .stream(&scope, &request(0))
            .await
            .expect("start stream");
        let error = match stream.next().await {
            Some(Err(error)) => error,
            Some(Ok(event)) => panic!("expected {label} stream error, got {event:?}"),
            None => panic!("stream ended before {label} stream error"),
        };
        assert_arguments_error(error);
        assert!(stream.next().await.is_none());
    }
    assert_eq!(server.request_count(), 10);
}

#[tokio::test]
async fn secret_credentials_are_sent_but_never_debugged() {
    let server = MockServer::start(vec![Reply::json(json!({
        "choices": [{
            "message": {"content": "secret path", "tool_calls": []},
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 2},
    }))])
    .await;
    let env = Arc::new(MapEnv::default());
    let provider = OpenAiCompatProvider::new(
        "openai-secret",
        ProviderSettings {
            base_url: format!("{}/v1?token=query-secret", server.base_url()),
            chat_protocol: None,
            thinking_source: rcode_llm_providers::ThinkingSource::LiveFirst,
            native_context_scope: None,
            api_key: Some(ApiKeySource::Secret(SecretString::from(
                "sk-inline-secret".to_string(),
            ))),
            default_timeout_ms: None,
            default_max_retries: None,
            extra_headers: HashMap::from([(
                "x-extra".to_string(),
                "header-value-secret".to_string(),
            )]),
            native_tool_append: false,
        },
        env,
    )
    .expect("build provider with secret");
    let debug = format!("{provider:?}");
    assert!(debug.contains("[REDACTED]"));
    assert!(!debug.contains("sk-inline-secret"));
    assert!(!debug.contains("header-value-secret"));
    assert!(!debug.contains("query-secret"));

    let scope = Scope::new_root(ConfigDocument::new());
    provider
        .complete(&scope, &request(0))
        .await
        .expect("complete with in-memory secret");
    let recorded = server.requests();
    let recorded = &recorded[0];
    assert_eq!(
        recorded.header("authorization"),
        Some("Bearer sk-inline-secret")
    );
    assert_eq!(recorded.header("x-extra"), Some("header-value-secret"));
}

#[tokio::test]
async fn missing_api_key_environment_variable_fails_without_network_access() {
    let server = MockServer::start(Vec::new()).await;
    let env = Arc::new(MapEnv::default());
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());

    let error = match provider.complete(&scope, &request(0)).await {
        Ok(_) => panic!("missing API key must fail"),
        Err(error) => error,
    };
    match error {
        CoreError::External { message, .. } => {
            assert!(message.contains("MOCK_OPENAI_KEY"));
            assert!(message.contains("openai"));
        }
        other => panic!("expected CoreError::External, got {other:?}"),
    }
    assert_eq!(server.request_count(), 0);
}

fn native_payload(response: &rcode_protocol::LlmResponse) -> ProviderContinuation {
    serde_json::from_value(response.message.extra[PROVIDER_CONTINUATION_KEY].clone())
        .expect("assistant response has a provider continuation")
}

async fn completed_stream(
    provider: &OpenAiCompatProvider,
    scope: &Scope,
    request: &LlmRequest,
) -> rcode_protocol::LlmResponse {
    let mut stream = provider.stream(scope, request).await.expect("start stream");
    while let Some(event) = stream.next().await {
        if let LlmStreamEvent::Completed(response) = event.expect("valid stream event") {
            return response;
        }
    }
    panic!("stream ended without a completed response")
}

#[tokio::test]
async fn generic_chat_has_no_native_capability_even_with_an_explicit_scope() {
    let server = MockServer::start(Vec::new()).await;
    let env = env();
    let provider = provider_with_chat(&server, &env, Some("generic"), Some("operator-scope"));

    assert!(provider.native_continuation().is_none());
}

#[tokio::test]
async fn deepseek_native_payloads_preserve_complete_and_sse_reasoning_and_tools() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "choices": [{
                "message": {"role": "assistant", "content": "answer", "reasoning_content": ""},
                "finish_reason": "stop",
            }],
        "usage": {
            "prompt_tokens": 10,
            "completion_tokens": 2,
            "prompt_cache_hit_tokens": 4,
            "prompt_cache_miss_tokens": 6,
            "prompt_tokens_details": {
                "cached_tokens": 99,
                "cache_write_tokens": 88,
            },
        },
        })),
        Reply::json(json!({
            "choices": [{
                "message": {
                    "role": "assistant", "content": "", "reasoning_content": "trace",
                    "tool_calls": [{"id": "deepseek-call", "type": "function", "function": {
                        "name": "fs_read", "arguments": "{\"path\":\"a.txt\"}"
                    }}]
                },
                "finish_reason": "tool_calls",
            }],
        })),
        Reply::sse(vec![
            frame(json!({"choices": [{"index": 0, "delta": {"reasoning_content": "stream trace"}}]})),
            frame(json!({"choices": [], "usage": {
                "prompt_tokens": 10,
                "completion_tokens": 2,
                "prompt_cache_hit_tokens": 4,
                "prompt_cache_miss_tokens": 6,
                "prompt_tokens_details": {"cached_tokens": 99, "cache_write_tokens": 88},
            }})),
            "data: [DONE]\n\n".to_string(),
        ]),
        Reply::sse(vec![
            frame(json!({"choices": [{"index": 0, "delta": {"reasoning_content": "tool trace", "tool_calls": [{
                "index": 0, "id": "deepseek-stream-call", "type": "function",
                "function": {"name": "fs_read", "arguments": "{\"path\":\"b.txt\"}"}
            }]}}]})),
            "data: [DONE]\n\n".to_string(),
        ]),
    ])
    .await;
    let env = env();
    let provider = provider_with_chat(&server, &env, Some("deepseek"), None);
    let capability = provider
        .native_continuation()
        .expect("DeepSeek Chat automatically advertises native continuation");
    assert_eq!(capability.dialect, NativeContinuationDialect::DeepseekChat);
    let scope = Scope::new_root(ConfigDocument::new());

    let mut no_tools = request(0);
    no_tools.tools.clear();
    let response = provider.complete(&scope, &no_tools).await.expect("complete without tools");
    let continuation = native_payload(&response);
    assert_eq!(continuation.scope, capability.scope);
    assert_eq!(continuation.dialect, NativeContinuationDialect::DeepseekChat);
    assert_eq!(continuation.payload["reasoning_content"], "");
    assert_eq!(response.usage.input_tokens, 10);
    assert_eq!(response.usage.output_tokens, 2);
    assert_eq!(response.usage.measured.input_tokens, Some(10));
    assert_eq!(response.usage.measured.output_tokens, Some(2));
    assert_eq!(response.usage.measured.cache_read_input_tokens, Some(4));
    assert_eq!(response.usage.measured.cache_write_input_tokens, None);

    let response = provider.complete(&scope, &request(0)).await.expect("complete with tools");
    let continuation = native_payload(&response);
    assert_eq!(continuation.payload["reasoning_content"], "trace");
    assert_eq!(continuation.payload["tool_calls"][0]["id"], "deepseek-call");

    let response = completed_stream(&provider, &scope, &no_tools).await;
    let continuation = native_payload(&response);
    assert_eq!(continuation.payload["reasoning_content"], "stream trace");
    assert_eq!(response.usage.measured.input_tokens, Some(10));
    assert_eq!(response.usage.measured.output_tokens, Some(2));
    assert_eq!(response.usage.measured.cache_read_input_tokens, Some(4));
    assert_eq!(response.usage.measured.cache_write_input_tokens, None);
    assert!(continuation.payload.get("tool_calls").is_none());

    let response = completed_stream(&provider, &scope, &request(0)).await;
    let continuation = native_payload(&response);
    assert_eq!(continuation.payload["reasoning_content"], "tool trace");
    assert_eq!(continuation.payload["tool_calls"][0]["id"], "deepseek-stream-call");
}

#[tokio::test]
async fn kimi_complete_message_is_preserved_and_replayed() {
    let original_message = json!({
        "role": "assistant",
        "content": "kimi answer",
        "reasoning_content": "kimi thought",
        "provider_marker": {"opaque": [1, 2, 3]},
        "tool_calls": [],
    });
    let server = MockServer::start(vec![
        Reply::json(json!({
            "choices": [{
                "message": original_message.clone(),
                "finish_reason": "stop",
            }],
            "usage": {
                "prompt_tokens": 309,
                "completion_tokens": 82,
                "prompt_tokens_details": {
                    "cached_tokens": 0,
                    "cache_write_tokens": 256,
                },
            },
        })),
        Reply::json(json!({"choices": [{"message": {"role": "assistant", "content": "continued"}, "finish_reason": "stop"}]})),
        Reply::sse(vec![
            frame(json!({"choices": [], "usage": {
                "prompt_tokens": 309,
                "completion_tokens": 82,
                "prompt_tokens_details": {
                    "cached_tokens": 8,
                    "cache_write_tokens": 0,
                },
            }})),
            "data: [DONE]\n\n".to_string(),
        ]),
    ])
    .await;
    let env = env();
    let provider = provider_with_chat(&server, &env, Some("kimi"), None);
    let capability = provider
        .native_continuation()
        .expect("Kimi Chat automatically advertises native continuation");
    assert_eq!(capability.dialect, NativeContinuationDialect::KimiChat);
    let scope = Scope::new_root(ConfigDocument::new());
    let first_request = request(0);
    let first_response = provider.complete(&scope, &first_request).await.expect("Kimi completion");
    let continuation = native_payload(&first_response);
    assert_eq!(continuation.dialect, NativeContinuationDialect::KimiChat);
    assert_eq!(continuation.scope, capability.scope);
    assert_eq!(continuation.payload, original_message);
    assert_eq!(first_response.usage.input_tokens, 309);
    assert_eq!(first_response.usage.output_tokens, 82);
    assert_eq!(first_response.usage.measured.input_tokens, Some(309));
    assert_eq!(first_response.usage.measured.output_tokens, Some(82));
    assert_eq!(first_response.usage.measured.cache_read_input_tokens, Some(0));
    assert_eq!(first_response.usage.measured.cache_write_input_tokens, Some(256));

    let mut followup = first_request;
    followup.messages.push(first_response.message);
    followup.messages.push(DialogMessage::user("continue", 4));
    provider.complete(&scope, &followup).await.expect("replay Kimi continuation");
    let stream_response = completed_stream(&provider, &scope, &request(0)).await;
    assert_eq!(stream_response.usage.measured.input_tokens, Some(309));
    assert_eq!(stream_response.usage.measured.output_tokens, Some(82));
    assert_eq!(stream_response.usage.measured.cache_read_input_tokens, Some(8));
    assert_eq!(stream_response.usage.measured.cache_write_input_tokens, Some(0));
    let body: Value = serde_json::from_slice(&server.requests()[1].body).expect("request JSON");
    assert_eq!(body["messages"][4], original_message);
}

#[tokio::test]
async fn deepseek_null_reasoning_is_absent_but_preserved_in_native_payloads() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "complete answer",
                    "reasoning_content": null,
                },
                "finish_reason": "stop",
            }],
        })),
        Reply::sse(vec![
            frame(json!({"choices": [{"index": 0, "delta": {
                "content": "stream answer",
                "reasoning_content": null,
            }}]})),
            "data: [DONE]\n\n".to_string(),
        ]),
        Reply::json(json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "invalid answer",
                    "reasoning_content": true,
                },
                "finish_reason": "stop",
            }],
        })),
        Reply::sse(vec![
            frame(json!({"choices": [{"index": 0, "delta": {
                "reasoning_content": true,
            }}]})),
            "data: [DONE]\n\n".to_string(),
        ]),
    ])
    .await;
    let env = env();
    let provider = provider_with_chat(&server, &env, Some("deepseek"), None);
    let scope = Scope::new_root(ConfigDocument::new());

    let response = provider
        .complete(&scope, &request(0))
        .await
        .expect("null reasoning is valid in complete responses");
    assert!(!response.message.extra.contains_key("thinking"));
    assert_eq!(
        native_payload(&response).payload["reasoning_content"],
        Value::Null
    );

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start null-reasoning stream");
    let streamed = loop {
        match stream.next().await {
            Some(Ok(LlmStreamEvent::Completed(response))) => break response,
            Some(Ok(LlmStreamEvent::ThinkingDelta(_))) => {
                panic!("null reasoning must not emit a thinking delta")
            }
            Some(Ok(_)) => {}
            Some(Err(error)) => panic!("null reasoning stream failed: {error}"),
            None => panic!("stream ended without a completed response"),
        }
    };
    assert!(!streamed.message.extra.contains_key("thinking"));
    assert_eq!(
        native_payload(&streamed).payload["reasoning_content"],
        Value::Null
    );

    assert!(provider.complete(&scope, &request(0)).await.is_err());
    let mut invalid_stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start invalid-reasoning stream");
    assert!(matches!(invalid_stream.next().await, Some(Err(_))));
    assert_eq!(server.request_count(), 4);
}

#[tokio::test]
async fn complete_rejects_credentials_echoed_in_unknown_native_fields() {
    let server = MockServer::start(vec![Reply::json(json!({
        "choices": [{
            "message": {
                "role": "assistant",
                "content": "answer",
                "reasoning_content": "trace",
                "vendor_extension": {"credential_echo": "sk-loopback"},
            },
            "finish_reason": "stop",
        }],
    }))])
    .await;
    let env = env();
    let provider = provider_with_chat(&server, &env, Some("deepseek"), None);
    let scope = Scope::new_root(ConfigDocument::new());

    let error = match provider.complete(&scope, &request(0)).await {
        Ok(_) => panic!("native payload credential echo must fail"),
        Err(error) => error,
    };
    assert!(!error.to_string().contains("sk-loopback"));
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn stream_rejects_credentials_echoed_in_unknown_native_fields() {
    let server = MockServer::start(vec![Reply::sse(vec![
        frame(json!({"choices": [{"index": 0, "delta": {
            "content": "answer",
            "vendor_extension": {"sk-loopback": "echo"},
        }}]})),
        "data: [DONE]\n\n".to_string(),
    ])])
    .await;
    let env = env();
    let provider = provider_with_chat(&server, &env, Some("deepseek"), None);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start native stream");

    let error = loop {
        match stream.next().await {
            Some(Err(error)) => break error,
            Some(Ok(LlmStreamEvent::Completed(_))) => {
                panic!("native payload credential echo must fail before completion")
            }
            Some(Ok(_)) => {}
            None => panic!("native stream ended without rejecting the credential echo"),
        }
    };
    assert!(!error.to_string().contains("sk-loopback"));
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn kimi_complete_and_stream_reject_native_credential_echoes() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "answer",
                    "vendor_extension": {"credential_echo": "sk-loopback"},
                },
                "finish_reason": "stop",
            }],
        })),
        Reply::sse(vec![
            frame(json!({"choices": [{"index": 0, "delta": {
                "content": "answer",
                "vendor_extension": {"credential_echo": "sk-loopback"},
            }}]})),
            "data: [DONE]\n\n".to_string(),
        ]),
    ])
    .await;
    let env = env();
    let provider = provider_with_chat(&server, &env, Some("kimi"), None);
    let scope = Scope::new_root(ConfigDocument::new());

    let complete_error = match provider.complete(&scope, &request(0)).await {
        Ok(_) => panic!("native payload credential echo must fail"),
        Err(error) => error,
    };
    assert!(!complete_error.to_string().contains("sk-loopback"));

    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start native Kimi stream");
    let stream_error = loop {
        match stream.next().await {
            Some(Err(error)) => break error,
            Some(Ok(LlmStreamEvent::Completed(_))) => {
                panic!("native payload credential echo must fail before completion")
            }
            Some(Ok(_)) => {}
            None => panic!("native stream ended without rejecting the credential echo"),
        }
    };
    assert!(!stream_error.to_string().contains("sk-loopback"));
    assert_eq!(server.request_count(), 2);
}



#[tokio::test]
async fn automatic_native_scope_changes_for_custom_provider_route_changes() {
    let first_server = MockServer::start(vec![Reply::json(json!({
        "choices": [{
            "message": {
                "role": "assistant",
                "content": "answer",
                "reasoning_content": "trace",
            },
            "finish_reason": "stop",
        }],
    }))])
    .await;
    let second_server = MockServer::start(vec![Reply::json(json!({
        "choices": [{
            "message": {"role": "assistant", "content": "unexpected"},
            "finish_reason": "stop",
        }],
    }))])
    .await;
    let provider_config = |base_url: &str| {
        let mut document = ConfigDocument::new();
        document.insert(
            rcode_llm_providers::CONFIG_NAMESPACE.to_string(),
            json!({
                "providers": {
                    "neneai": {
                        "kind": "openai_compat",
                        "chat_protocol": "deepseek",
                        "base_url": format!("{base_url}/v1"),
                        "api_key_env": "MOCK_OPENAI_KEY",
                    }
                }
            }),
        );
        document
    };
    let extension = LlmProvidersExtension::with_env(env()).expect("build extension");
    let (scope, authority) = Scope::new_root_with_config_source(provider_config(&first_server.base_url()));
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize extension");
    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry service");
    let original_provider = registry.get("neneai").expect("custom provider");
    let original_capability = original_provider
        .native_continuation()
        .expect("automatic custom-provider capability");
    let mut first_request = request(0);
    first_request.provider = "neneai".to_string();
    let first_response = original_provider
        .complete(&scope, &first_request)
        .await
        .expect("complete with custom provider");
    assert_eq!(
        native_payload(&first_response).scope,
        original_capability.scope
    );

    authority
        .propose_reload(&scope, provider_config(&second_server.base_url()))
        .await
        .expect("commit custom provider route change");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("apply committed provider route");
    let replacement_provider = registry.get("neneai").expect("replaced custom provider");
    let replacement_capability = replacement_provider
        .native_continuation()
        .expect("replacement automatic capability");
    assert_ne!(original_capability.scope, replacement_capability.scope);

    let mut followup = first_request;
    followup.messages.push(first_response.message);
    followup
        .messages
        .push(DialogMessage::user("continue", 5));
    assert!(replacement_provider.complete(&scope, &followup).await.is_err());
    assert_eq!(second_server.request_count(), 0);
    extension.shutdown(&scope).await.expect("shutdown extension");
}

#[tokio::test]
async fn upstream_sse_error_details_redact_credentials_and_keep_reason() {
    let detail = "native-state-canary overload for model gpt-test; key sk-loopback";
    let server = MockServer::start(vec![Reply::sse(vec![frame(json!({
        "error": {"message": detail},
    }))])])
    .await;
    let env = env();
    let provider = provider_with_chat(&server, &env, Some("deepseek"), Some("deepseek-test"));
    let scope = Scope::new_root(ConfigDocument::new());
    let mut stream = provider
        .stream(&scope, &request(0))
        .await
        .expect("start stream");
    let error = match stream.next().await {
        Some(Err(error)) => error,
        Some(Ok(event)) => panic!("expected stream error, got {event:?}"),
        None => panic!("stream ended before reporting the provider error"),
    };
    match error {
        CoreError::External { message, .. } => {
            assert!(message.starts_with("openai_compat reported an upstream stream error: "));
            assert!(message.contains("native-state-canary overload for model gpt-test"));
            assert!(message.contains("key [REDACTED]"));
            assert!(!message.contains("sk-loopback"));
        }
        other => panic!("expected CoreError::External, got {other:?}"),
    }
}
fn prompt_cache_chat_usage(protocol: &str) -> Value {
    match protocol {
        "deepseek" => json!({
            "prompt_tokens": 10,
            "completion_tokens": 2,
            "prompt_cache_hit_tokens": 4,
        }),
        "generic" => json!({
            "prompt_tokens": 10,
            "completion_tokens": 2,
            "prompt_tokens_details": {"cached_tokens": 4},
        }),
        "kimi" => json!({
            "prompt_tokens": 10,
            "completion_tokens": 2,
            "prompt_tokens_details": {
                "cached_tokens": 4,
                "cache_write_tokens": 5,
            },
        }),
        other => panic!("unexpected Chat protocol {other}"),
    }
}

fn prompt_cache_chat_complete(protocol: &str) -> Reply {
    Reply::json(json!({
        "id": "chatcmpl-prompt-cache",
        "model": "gpt-test",
        "choices": [{
            "message": {"role": "assistant", "content": "complete"},
            "finish_reason": "stop",
        }],
        "usage": prompt_cache_chat_usage(protocol),
    }))
}

fn prompt_cache_chat_stream(protocol: &str) -> Reply {
    Reply::sse(vec![
        frame(json!({"choices": [{"index": 0, "delta": {"content": "stream"}}]})),
        frame(json!({
            "choices": [{
                "index": 0,
                "delta": {},
                "finish_reason": "stop",
            }],
        })),
        frame(json!({
            "choices": [],
            "usage": prompt_cache_chat_usage(protocol),
        })),
        "data: [DONE]\n\n".to_string(),
    ])
}

fn assert_prompt_cache_implicit(candidate: Option<PromptCacheCandidate>) {
    let candidate = candidate.expect("configured Chat provider returns a cache candidate");
    assert_eq!(candidate.version, 1);
    assert_eq!(candidate.strategy, PromptCacheStrategy::Implicit);
    assert_eq!(candidate.binding.version, 1);
    assert_eq!(candidate.binding.digest.len(), 64);
    assert!(candidate
        .binding
        .digest
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
}
fn assert_prompt_cache_stream_implicit(
    candidate: Option<PromptCacheStreamCandidate>,
) {
    assert_prompt_cache_implicit(candidate.and_then(PromptCacheStreamCandidate::into_approved));
}


fn assert_prompt_cache_chat_usage(usage: &rcode_protocol::TokenUsage, protocol: &str) {
    assert_eq!(usage.measured.input_tokens, Some(10));
    assert_eq!(usage.measured.output_tokens, Some(2));
    assert_eq!(usage.measured.cache_read_input_tokens, Some(4));
    assert_eq!(
        usage.measured.cache_write_input_tokens,
        (protocol == "kimi").then_some(5)
    );
}

async fn prompt_cache_completed_stream(
    mut stream: rcode_protocol::LlmEventStream,
) -> rcode_protocol::LlmResponse {
    while let Some(event) = stream.next().await {
        if let LlmStreamEvent::Completed(response) = event.expect("valid Chat stream event") {
            return response;
        }
    }
    panic!("Chat stream ended without a completed response");
}

#[tokio::test]
async fn prompt_cache_chat_dialects_keep_wire_and_measurements_unchanged() {
    let protocols = [("generic", "generic"), ("deepseek", "deepseek"), ("kimi", "kimi")];
    let mut replies = Vec::new();
    for (_, protocol) in protocols {
        replies.push(prompt_cache_chat_complete(protocol));
        replies.push(prompt_cache_chat_stream(protocol));
        replies.push(prompt_cache_chat_complete(protocol));
        replies.push(prompt_cache_chat_stream(protocol));
    }
    let server = MockServer::start(replies).await;
    let env = env();
    let base_url = format!("{}/v1", server.base_url());
    let entries = protocols
        .iter()
        .map(|(provider_id, protocol)| {
            (
                (*provider_id).to_string(),
                json!({
                    "kind": "openai_compat",
                    "chat_protocol": protocol,
                    "base_url": base_url,
                    "api_key_env": "MOCK_OPENAI_KEY",
                    "prompt_cache": {
                        "scope": format!("account-{provider_id}"),
                        "explicit_writes": true,
                    },
                }),
            )
        })
        .collect::<Map<String, Value>>();
    let extension = LlmProvidersExtension::with_env(env.clone()).expect("build extension");
    let mut document = ConfigDocument::new();
    document.insert(
        rcode_llm_providers::CONFIG_NAMESPACE.to_string(),
        json!({"providers": entries}),
    );
    let scope = Scope::new_root(document);
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize extension");
    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry service");
    let cache = PromptCacheContext::new(Vec::new(), [7; 32]);

    for (index, (provider_id, protocol)) in protocols.iter().enumerate() {
        let cached_provider = registry.get(provider_id).expect("configured provider");
        let mut request = request(0);
        request.provider = (*provider_id).to_string();

        let complete = cached_provider
            .complete_with_cache(&scope, &request, &cache)
            .await
            .expect("complete Chat request with cache metadata");
        assert_prompt_cache_implicit(complete.candidate);
        assert_prompt_cache_chat_usage(&complete.response.usage, protocol);

        let stream = cached_provider
            .stream_with_cache(&scope, &request, &cache)
            .await
            .expect("start Chat stream with cache metadata");
        assert_prompt_cache_stream_implicit(stream.candidate);
        let streamed = prompt_cache_completed_stream(stream.stream).await;
        assert_prompt_cache_chat_usage(&streamed.usage, protocol);

        // The direct adapter has a separate automatic scope key; compare wire/cache behavior only.
        let mut plain_settings = settings(&base_url);
        plain_settings.chat_protocol = Some((*protocol).to_string());
        let plain_provider = OpenAiCompatProvider::new(
            (*provider_id).to_string(),
            plain_settings,
            env.clone(),
        )
        .expect("build provider without cache policy");
        let plain_complete = plain_provider
            .complete(&scope, &request)
            .await
            .expect("complete ordinary Chat request");
        assert_prompt_cache_chat_usage(&plain_complete.usage, protocol);
        let plain_stream = plain_provider
            .stream(&scope, &request)
            .await
            .expect("start ordinary Chat stream");
        let plain_streamed = prompt_cache_completed_stream(plain_stream).await;
        assert_prompt_cache_chat_usage(&plain_streamed.usage, protocol);

        let requests = server.requests();
        let offset = index * 4;
        assert_eq!(requests[offset].json(), requests[offset + 2].json());
        assert_eq!(requests[offset + 1].json(), requests[offset + 3].json());
        for request in &requests[offset..offset + 2] {
            let body = request.json();
            assert!(body.get("cache_control").is_none());
            assert!(body.get("prompt_cache_options").is_none());
            assert!(body.get("prompt_cache_key").is_none());
        }
    }

    extension.shutdown(&scope).await.expect("shutdown extension");
}
#[tokio::test]
async fn prompt_cache_chat_suppresses_redirect_observation_without_losing_usage() {
    let redirected_server = MockServer::start(vec![
        prompt_cache_chat_complete("generic"),
        prompt_cache_chat_stream("generic"),
    ])
    .await;
    let redirect_target = format!("{}/v1/chat/completions", redirected_server.base_url());
    let redirect_reply = || {
        Reply::json_with_headers(
            307,
            json!({}),
            vec![("location".to_string(), redirect_target.clone())],
        )
    };
    let server = MockServer::start(vec![
        redirect_reply(),
        prompt_cache_chat_complete("generic"),
        redirect_reply(),
        prompt_cache_chat_stream("generic"),
    ])
    .await;
    let env = env();
    let extension = LlmProvidersExtension::with_env(env.clone()).expect("build extension");
    let mut document = ConfigDocument::new();
    document.insert(
        rcode_llm_providers::CONFIG_NAMESPACE.to_string(),
        json!({
            "providers": {
                "configured": {
                    "kind": "openai_compat",
                    "base_url": format!("{}/v1", server.base_url()),
                    "api_key_env": "MOCK_OPENAI_KEY",
                    "prompt_cache": {
                        "scope": "chat-account",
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
        .expect("configured Chat provider");
    let mut request = request(0);
    request.provider = "configured".to_string();
    let cache = PromptCacheContext::new(Vec::new(), [11; 32]);

    let redirected_complete = provider
        .complete_with_cache(&scope, &request, &cache)
        .await
        .expect("complete redirected Chat request");
    assert!(redirected_complete.candidate.is_none());
    assert_eq!(redirected_complete.response.message.content, "complete");
    assert_prompt_cache_chat_usage(&redirected_complete.response.usage, "generic");

    let direct_complete = provider
        .complete_with_cache(&scope, &request, &cache)
        .await
        .expect("complete direct Chat request");
    assert_prompt_cache_implicit(direct_complete.candidate);
    assert_eq!(direct_complete.response.message.content, "complete");
    assert_prompt_cache_chat_usage(&direct_complete.response.usage, "generic");

    let redirected_stream = provider
        .stream_with_cache(&scope, &request, &cache)
        .await
        .expect("start redirected Chat stream");
    assert!(redirected_stream.candidate.is_none());
    let redirected_stream_response =
        prompt_cache_completed_stream(redirected_stream.stream).await;
    assert_prompt_cache_chat_usage(&redirected_stream_response.usage, "generic");

    let direct_stream = provider
        .stream_with_cache(&scope, &request, &cache)
        .await
        .expect("start direct Chat stream");
    assert_prompt_cache_stream_implicit(direct_stream.candidate);
    let direct_stream_response = prompt_cache_completed_stream(direct_stream.stream).await;
    assert_prompt_cache_chat_usage(&direct_stream_response.usage, "generic");

    let requests = server.requests();
    let redirected_requests = redirected_server.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(redirected_requests.len(), 2);
    assert!(requests
        .iter()
        .chain(redirected_requests.iter())
        .all(|recorded| {
            let body = recorded.json();
            body.get("cache_control").is_none()
                && body.get("prompt_cache_options").is_none()
                && body.get("prompt_cache_key").is_none()
        }));
    extension.shutdown(&scope).await.expect("shutdown extension");
}

#[tokio::test]
async fn prompt_cache_chat_keeps_native_continuation_validation() {
    let server = MockServer::start(vec![Reply::status(500), Reply::status(500)]).await;
    let env = env();
    let extension = LlmProvidersExtension::with_env(env).expect("build extension");
    let mut document = ConfigDocument::new();
    document.insert(
        rcode_llm_providers::CONFIG_NAMESPACE.to_string(),
        json!({
            "providers": {
                "deepseek": {
                    "kind": "openai_compat",
                    "chat_protocol": "deepseek",
                    "native_context_scope": "native-account",
                    "base_url": format!("{}/v1", server.base_url()),
                    "api_key_env": "MOCK_OPENAI_KEY",
                    "prompt_cache": {
                        "scope": "cache-account",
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
        .get("deepseek")
        .expect("configured provider");
    let mut request = request(0);
    request.provider = "deepseek".to_string();
    let capability = provider
        .native_continuation()
        .expect("explicitly scoped DeepSeek Chat capability");
    assert_eq!(capability.scope, "native-account");
    request.messages[1]
        .extra
        .insert(PROVIDER_CONTINUATION_KEY.to_string(), json!({}));
    let cache = PromptCacheContext::new(Vec::new(), [9; 32]);

    assert!(provider
        .complete_with_cache(&scope, &request, &cache)
        .await
        .is_err());
    assert!(provider
        .stream_with_cache(&scope, &request, &cache)
        .await
        .is_err());
    assert_eq!(server.request_count(), 0);
    extension.shutdown(&scope).await.expect("shutdown extension");
}

#[tokio::test]
async fn chat_overflow_feedback_is_preserved_after_visible_stream_progress() {
    use rcode_protocol::{InvocationFailureFeedback, ProviderFailure};
    for (chat_protocol, body) in [
        (Some("deepseek"), json!({"error": {"code": "context_length_exceeded"}})),
        (Some("kimi"), json!({"error": {"code": "context_length_exceeded"}})),
    ] {
        let server = MockServer::start(vec![Reply::sse(vec![
            frame(json!({"choices":[{"index":0,"delta":{"content":"shown"},"finish_reason":null}]})),
            frame(body),
        ])]).await;
        let env = env();
        let provider = provider_with_chat(&server, &env, chat_protocol, None);
        let scope = Scope::new_root(ConfigDocument::new());
        let feedback = Arc::new(InvocationFailureFeedback::default());
        scope.register_service(Arc::clone(&feedback)).unwrap();
        let mut stream = provider.stream(&scope, &request(0)).await.unwrap();
        let mut visible = false;
        while let Some(event) = stream.next().await {
            match event {
                Ok(LlmStreamEvent::TextDelta(text)) => visible |= text == "shown",
                Ok(_) => {}
                Err(_) => break,
            }
        }
        assert!(visible);
        assert_eq!(feedback.take(), Some(ProviderFailure::ContextOverflow), "{chat_protocol:?}");
    }
    for (body, expected) in [
        (json!({"error":{"code":"context_length_exceeded"}}), true),
        (json!({"error":{"message":"context_length_exceeded without code"}}), false),
        (json!({"error":{"code":"other","message":"context_length_exceeded"}}), false),
        (json!({"error":{"code":"context_length_exceeded","padding":"x".repeat(9000)}}), false),
    ] {
        let server = MockServer::start(vec![Reply::json_with_headers(400, body, Vec::new())]).await;
        let env = env();
        let provider = provider(&server, &env);
        let scope = Scope::new_root(ConfigDocument::new());
        let feedback = Arc::new(InvocationFailureFeedback::default());
        scope.register_service(Arc::clone(&feedback)).unwrap();
        assert!(provider.complete(&scope, &request(0)).await.is_err());
        assert_eq!(feedback.take() == Some(ProviderFailure::ContextOverflow), expected);
    }
}

#[tokio::test]
async fn chat_http_failures_include_safe_details_for_all_chat_protocols() {
    for chat_protocol in [None, Some("deepseek"), Some("kimi")] {
        for streaming in [false, true] {
            let server = MockServer::start(vec![Reply::json_with_headers(
                400,
                json!({
                    "message": "Chat protocol safe detail.",
                    "detail": "second detail must not be used",
                }),
                Vec::new(),
            )])
            .await;
            let env = env();
            let provider = provider_with_chat(&server, &env, chat_protocol, None);
            let scope = Scope::new_root(ConfigDocument::new());
            let error = if streaming {
                match provider.stream(&scope, &request(0)).await {
                    Ok(_) => panic!("HTTP failure must prevent opening a stream"),
                    Err(error) => error,
                }
            } else {
                match provider.complete(&scope, &request(0)).await {
                    Ok(_) => panic!("HTTP failure must prevent completion"),
                    Err(error) => error,
                }
            };
            let text = error.to_string();
            assert!(text.contains("HTTP 400"), "protocol {chat_protocol:?}: {text}");
            assert!(text.contains("for Chat Completions"), "protocol {chat_protocol:?}: {text}");
            assert!(
                text.contains("upstream message: Chat protocol safe detail."),
                "protocol {chat_protocol:?}, streaming {streaming}: {text}"
            );
            assert!(!text.contains("second detail must not be used"));
            assert_eq!(server.request_count(), 1);
        }
    }
}

#[tokio::test]
async fn injection_chat_preserves_positional_system_marker_and_capability() {
    let server = MockServer::start(vec![Reply::json(json!({
        "id": "chatcmpl-injection",
        "model": "gpt-test",
        "choices": [{
            "message": {
                "role": "assistant",
                "content": "ok",
                "tool_calls": [],
            },
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1},
    }))])
    .await;
    let env = env();
    let provider = provider(&server, &env);
    assert!(provider.positional_system_injection());
    let scope = Scope::new_root(ConfigDocument::new());
    let mut injection = DialogMessage::system("injected system instruction", 2);
    injection.extra.insert(
        "turn_injection".to_string(),
        json!({"id": "injection-1", "source_id": "cli"}),
    );
    let mut req = request(0);
    req.messages = vec![
        DialogMessage::user("read the file", 1),
        injection,
        DialogMessage::assistant("prior answer", Vec::new(), 3),
        DialogMessage::user("follow up", 4),
    ];
    provider
        .complete(&scope, &req)
        .await
        .expect("complete positional injection request");
    let body = server.requests()[0].json();
    let messages = body["messages"].as_array().expect("Chat messages");
    assert_eq!(messages[0], json!({"role": "system", "content": "You are rcode."}));
    assert_eq!(messages[1], json!({"role": "user", "content": "read the file"}));
    assert_eq!(
        messages[2],
        json!({"role": "system", "content": "injected system instruction"})
    );
    assert_eq!(
        messages[3],
        json!({"role": "assistant", "content": "prior answer"})
    );
    assert_eq!(messages[4], json!({"role": "user", "content": "follow up"}));
    assert!(!body.to_string().contains("turn_injection"));
}

fn continuation_prefix(request: &LlmRequest, prefix_len: usize) -> String {
    use sha2::{Digest, Sha256};
    let bytes = rcode_protocol::native_continuation_replay_prefix_bytes(request, prefix_len)
        .expect("serialize continuation prefix");
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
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
async fn volatile_tail_preserves_positional_system_and_isolates_deepseek_continuation_prefix() {
    let server = MockServer::start(vec![
        Reply::json(json!({
            "id": "chatcmpl-volatile",
            "model": "gpt-test",
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "ok",
                    "tool_calls": [],
                },
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1},
        })),
        Reply::sse(vec![
            frame(json!({
                "choices": [{
                    "index": 0,
                    "delta": {"role": "assistant", "content": "streamed"},
                }],
            })),
            frame(json!({
                "choices": [{
                    "index": 0,
                    "delta": {},
                    "finish_reason": "stop",
                }],
            })),
            "data: [DONE]\n\n".to_string(),
        ]),
    ])
    .await;
    let env = env();
    let provider = provider_with_chat(
        &server,
        &env,
        Some("deepseek"),
        Some("chat-volatile-account"),
    );
    let capability = provider
        .native_continuation()
        .expect("deepseek Chat advertises native continuation");
    assert_eq!(capability.dialect, NativeContinuationDialect::DeepseekChat);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut canonical = request(0);
    canonical.messages = vec![DialogMessage::user("hello", 1)];
    let expected_prefix = continuation_prefix(&canonical, 1);
    let mut request_with_tail = canonical.clone();
    request_with_tail
        .messages
        .push(volatile_tail_message(Role::System, "ephemeral schema notice", 2));
    request_with_tail
        .messages
        .push(volatile_tail_message(Role::User, "ephemeral user reminder", 3));

    let response = provider
        .complete(&scope, &request_with_tail)
        .await
        .expect("complete request with volatile tail");
    assert_eq!(native_payload(&response).prefix, expected_prefix);
    let streamed = completed_stream(&provider, &scope, &request_with_tail).await;
    assert_eq!(native_payload(&streamed).prefix, expected_prefix);

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    for recorded in requests {
        let body = recorded.json();
        let messages = body["messages"].as_array().expect("Chat messages");
        assert_eq!(messages.len(), 4);
        assert_eq!(
            messages[0],
            json!({"role": "system", "content": "You are rcode."})
        );
        assert_eq!(messages[1], json!({"role": "user", "content": "hello"}));
        assert_eq!(
            messages[2],
            json!({"role": "system", "content": "ephemeral schema notice"})
        );
        assert_eq!(
            messages[3],
            json!({"role": "user", "content": "ephemeral user reminder"})
        );
        let serialized = body.to_string();
        assert!(!serialized.contains("volatile_tail_v1"));
        assert!(!serialized.contains("provider_continuation"));
    }
}

#[tokio::test]
async fn volatile_tail_marker_before_canonical_history_fails_without_network() {
    let server = MockServer::start(Vec::new()).await;
    let env = env();
    let provider = provider(&server, &env);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut request = request(0);
    request.messages = vec![
        volatile_tail_message(Role::System, "early notice", 1),
        DialogMessage::user("later canonical", 2),
    ];
    let error = provider
        .complete(&scope, &request)
        .await
        .expect_err("marked volatile entry before canonical history must fail");
    assert!(matches!(error, CoreError::External { .. }));
    assert_eq!(server.request_count(), 0);
}

fn chat_stream_diag_detail() -> String {
    concat!(
        "Upstream rate limited model gpt-test; literal sk-loopback, ",
        "base64 c2stbG9vcGJhY2s=, url-base64 c2stbG9vcGJhY2s, ",
        "percent %73%6b%2d%6c%6f%6f%70%62%61%63%6b, hex 736b2d6c6f6f706261636b; ",
        "api_key=chat-inline-key-777; ",
        "login https://bob:chat-userinfo-pw-9@example.invalid/auth; ",
        "see https://docs.example.invalid/chat?tab=limits and /v1/chat/completions; ",
        "request ID req-chat-4321; trace trace-chat-8765; ",
        "prompt echo \"explain Rust lifetimes\"; ",
        "lineA\nlineB \u{001b}[31mansi\u{001b}[0m \u{2028}end"
    )
    .to_string()
}

fn assert_chat_stream_detail(message: &str, fixed_prefix: &str) {
    let detail = message
        .strip_prefix(&format!("{fixed_prefix}: "))
        .unwrap_or_else(|| panic!("expected {fixed_prefix:?} with detail, got {message:?}"));
    for retained in [
        "Upstream rate limited model gpt-test",
        "https://[REDACTED]@example.invalid/auth",
        "api_key=[REDACTED];",
        "https://docs.example.invalid/chat?tab=limits",
        "/v1/chat/completions",
        "request ID req-chat-4321",
        "trace trace-chat-8765",
        "prompt echo \"explain Rust lifetimes\"",
        "lineA\\nlineB",
        "\\u{001b}",
        "\\u{2028}",
    ] {
        assert!(detail.contains(retained), "missing {retained:?} in {detail}");
    }
    assert!(detail.contains("[REDACTED]"));
    for leaked in [
        "sk-loopback",
        "c2stbG9vcGJhY2s=",
        "c2stbG9vcGJhY2s",
        "%73%6b%2d%6c%6f%6f%70%62%61%63%6b",
        "736b2d6c6f6f706261636b",
        "chat-inline-key-777",
        "chat-userinfo-pw-9",
        "bob:",
    ] {
        assert!(!detail.contains(leaked), "leaked {leaked} in {detail}");
    }
    for control in ['\n', '\r', '\u{001b}', '\u{2028}'] {
        assert!(!detail.contains(control), "raw control {control:?} in {detail}");
    }
}

async fn chat_stream_error_message(
    provider: &OpenAiCompatProvider,
    scope: &Scope,
    req: &LlmRequest,
) -> String {
    let mut stream = provider.stream(scope, req).await.expect("open chat stream");
    while let Some(event) = stream.next().await {
        match event {
            Ok(LlmStreamEvent::Completed(_)) => panic!("Completed emitted before failure"),
            Ok(_) => {}
            Err(error) => {
                let CoreError::External { message, .. } = &error else {
                    panic!("expected CoreError::External, got {error:?}");
                };
                let message = message.clone();
                while let Some(event) = stream.next().await {
                    assert!(
                        !matches!(event, Ok(LlmStreamEvent::Completed(_))),
                        "Completed emitted after failure"
                    );
                }
                return message;
            }
        }
    }
    panic!("stream ended without reporting an error");
}

#[tokio::test]
async fn chat_sse_error_frames_keep_reason_and_redact_credentials_all_protocols() {
    // Spec: LLM-API-03, LLM-ACC-03
    let detail = chat_stream_diag_detail();
    let fixed_prefix = "openai_compat reported an upstream stream error";
    for chat_protocol in [None, Some("deepseek"), Some("kimi")] {
        let server = MockServer::start(vec![Reply::sse(vec![frame(json!({
            "error": {"code": "rate_limit_exceeded", "message": detail},
        }))])])
        .await;
        let env = env();
        let provider = provider_with_chat(&server, &env, chat_protocol, None);
        let scope = Scope::new_root(ConfigDocument::new());
        let message = chat_stream_error_message(&provider, &scope, &request(0)).await;
        assert_chat_stream_detail(&message, fixed_prefix);
        assert_eq!(server.request_count(), 1);
    }
}

#[tokio::test]
async fn chat_sse_error_frames_without_safe_detail_keep_fixed_message() {
    // Spec: LLM-API-03, LLM-ACC-03
    let fixed_prefix = "openai_compat reported an upstream stream error";
    let oversized = format!("{} sk-loopback", "p".repeat(9 * 1024));
    for chat_protocol in [None, Some("deepseek"), Some("kimi")] {
        for payload in [
            json!({"error": {"message": "   "}}),
            json!({"error": {"message": false}}),
            json!({"error": {"message": oversized}}),
        ] {
            let server = MockServer::start(vec![Reply::sse(vec![frame(payload)])]).await;
            let env = env();
            let provider = provider_with_chat(&server, &env, chat_protocol, None);
            let scope = Scope::new_root(ConfigDocument::new());
            let message = chat_stream_error_message(&provider, &scope, &request(0)).await;
            assert_eq!(message, fixed_prefix, "protocol {chat_protocol:?}");
            assert!(!message.contains("sk-loopback"));
        }
    }
}

#[tokio::test]
async fn chat_sse_error_detail_preserves_context_overflow_without_completed() {
    // Spec: LLM-API-03, LLM-ACC-03, PROTO-API-05
    use rcode_protocol::{InvocationFailureFeedback, ProviderFailure};
    let fixed_prefix = "openai_compat reported an upstream stream error";
    for chat_protocol in [None, Some("deepseek"), Some("kimi")] {
        let server = MockServer::start(vec![Reply::sse(vec![frame(json!({
            "error": {
                "code": "context_length_exceeded",
                "message": "Prompt exceeds context window for gpt-test; sk-loopback",
            },
        }))])])
        .await;
        let env = env();
        let provider = provider_with_chat(&server, &env, chat_protocol, None);
        let scope = Scope::new_root(ConfigDocument::new());
        let feedback = Arc::new(InvocationFailureFeedback::default());
        scope.register_service(Arc::clone(&feedback)).unwrap();
        let message = chat_stream_error_message(&provider, &scope, &request(0)).await;
        assert_eq!(feedback.take(), Some(ProviderFailure::ContextOverflow));
        assert!(message.starts_with(&format!(
            "{fixed_prefix}: Prompt exceeds context window for gpt-test; "
        )));
        assert!(message.contains("[REDACTED]"));
        assert!(!message.contains("sk-loopback"));
        assert_eq!(server.request_count(), 1);
    }
}

#[tokio::test]
async fn chat_http_diagnostics_redact_credentials_and_keep_trace_and_request_ids() {
    // Spec: LLM-API-03, LLM-ACC-03
    let message = concat!(
        "Denied for model gpt-test; key sk-loopback, b64 c2stbG9vcGJhY2s=, ",
        "hex 736b2d6c6f6f706261636b; token=inline-http-token-55; ",
        "URL https://docs.example.invalid/errors and /v1/chat/completions; ",
        "request ID req-http-1111; trace trace-http-2222; prompt echo \"list files\""
    );
    for chat_protocol in [None, Some("deepseek"), Some("kimi")] {
        for streaming in [false, true] {
            let server = MockServer::start(vec![Reply::json_with_headers(
                403,
                json!({"error": {"message": message}}),
                Vec::new(),
            )])
            .await;
            let env = env();
            let provider = provider_with_chat(&server, &env, chat_protocol, None);
            let scope = Scope::new_root(ConfigDocument::new());
            let req = request(0);
            let error = if streaming {
                match provider.stream(&scope, &req).await {
                    Ok(_) => panic!("HTTP 403 must prevent opening a stream"),
                    Err(error) => error,
                }
            } else {
                provider.complete(&scope, &req).await.expect_err("HTTP 403")
            };
            let text = error.to_string();
            assert!(text.contains("HTTP 403") && text.contains("for Chat Completions"));
            assert!(text.contains("Denied for model gpt-test"));
            assert!(text.contains("request ID req-http-1111"));
            assert!(text.contains("trace trace-http-2222"));
            assert!(text.contains("prompt echo \"list files\""));
            assert!(text.contains("https://docs.example.invalid/errors"));
            assert!(text.contains("token=[REDACTED];"));
            assert!(text.contains("[REDACTED]"));
            for leaked in [
                "sk-loopback",
                "c2stbG9vcGJhY2s=",
                "736b2d6c6f6f706261636b",
                "inline-http-token-55",
            ] {
                assert!(!text.contains(leaked), "protocol {chat_protocol:?}: {text}");
            }
            assert_eq!(server.request_count(), 1);
        }
    }
}
