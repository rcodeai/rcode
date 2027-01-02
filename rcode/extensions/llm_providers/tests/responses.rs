//! Real-protocol OpenAI and DeepSeek Responses adapter tests against an ephemeral loopback server.
//!
//! Spec: LLM-API-03, LLM-ACC-02

#![cfg(any(feature = "openai", feature = "openai-compat"))]

mod common;

use common::{initialize_llm_providers, MapEnv, MockServer, Reply};
use futures_util::StreamExt;
use rcode_core::{ConfigDocument, Scope};
use rcode_llm_providers::{
    ApiKeySource, ProviderSettings, ResponsesDialect, ResponsesProvider, ThinkingSource,
};
#[cfg(feature = "openai-compat")]
use rcode_llm_providers::{
    LlmProvidersConfig, LlmProvidersExtension, PromptCacheConfig, ProviderEntryConfig,
};
use rcode_protocol::{
    DialogMessage, FinishReason, LlmProvider, LlmRequest, LlmStreamEvent,
    NativeContinuationDialect, ParamType, ParameterSpec, ProviderContinuation, Role,
    ThinkingLevel, ToolCallResult, ToolDefinition, PROVIDER_CONTINUATION_KEY,
};
#[cfg(feature = "openai-compat")]
use rcode_protocol::{PromptCacheContext, PromptCacheStrategy, ProviderRegistry};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::oneshot;

fn frame(kind: &str, mut value: Value) -> String {
    value["type"] = json!(kind);
    format!("event: {kind}\ndata: {value}\n\n")
}

fn response_created(id: &str) -> String {
    frame(
        "response.created",
        json!({"response": {
            "id": id,
            "model": "gpt-test",
            "status": "in_progress",
            "output": [],
        }}),
    )
}

fn item_event(kind: &str, output_index: u64, item: Value) -> String {
    frame(kind, json!({"output_index": output_index, "item": item}))
}

fn reasoning_text_delta(
    item_id: &str,
    output_index: u64,
    content_index: u64,
    delta: &str,
) -> String {
    frame(
        "response.reasoning_text.delta",
        json!({
            "item_id": item_id,
            "output_index": output_index,
            "content_index": content_index,
            "delta": delta,
        }),
    )
}

fn reasoning_text_done(
    item_id: &str,
    output_index: u64,
    content_index: u64,
    text: &str,
) -> String {
    frame(
        "response.reasoning_text.done",
        json!({
            "item_id": item_id,
            "output_index": output_index,
            "content_index": content_index,
            "text": text,
        }),
    )
}

fn reasoning_summary_delta(
    item_id: &str,
    output_index: u64,
    summary_index: u64,
    delta: &str,
) -> String {
    frame(
        "response.reasoning_summary_text.delta",
        json!({
            "item_id": item_id,
            "output_index": output_index,
            "summary_index": summary_index,
            "delta": delta,
        }),
    )
}

fn reasoning_summary_done(
    item_id: &str,
    output_index: u64,
    summary_index: u64,
    text: &str,
) -> String {
    frame(
        "response.reasoning_summary_text.done",
        json!({
            "item_id": item_id,
            "output_index": output_index,
            "summary_index": summary_index,
            "text": text,
        }),
    )
}

fn joined_thinking_deltas(events: &[LlmStreamEvent]) -> String {
    let mut text = String::new();
    for event in events {
        if let LlmStreamEvent::ThinkingDelta(delta) = event {
            text.push_str(delta);
        }
    }
    text
}

fn joined_text_deltas(events: &[LlmStreamEvent]) -> String {
    let mut text = String::new();
    for event in events {
        if let LlmStreamEvent::TextDelta(delta) = event {
            text.push_str(delta);
        }
    }
    text
}

fn settings(base_url: &str) -> ProviderSettings {
    ProviderSettings {
        base_url: base_url.to_string(),
        api_key: Some(ApiKeySource::Secret(secrecy::SecretString::from(
            "responses-test-key".to_string(),
        ))),
        native_context_scope: Some("responses-test-account".to_string()),
        extra_headers: HashMap::from([("x-test-header".to_string(), "configured".to_string())]),
        native_tool_append: false,
        ..ProviderSettings::default()
    }
}

fn provider(
    server: &MockServer,
    provider_id: &str,
    dialect: ResponsesDialect,
) -> ResponsesProvider {
    ResponsesProvider::new(
        provider_id,
        settings(&match dialect {
            ResponsesDialect::Openai => format!("{}/v1", server.base_url()),
            ResponsesDialect::Deepseek => server.base_url(),
        }),
        dialect,
        Arc::new(MapEnv::default()),
    )
    .expect("build Responses provider")
}

fn provider_with_thinking_source(
    server: &MockServer,
    provider_id: &str,
    thinking_source: ThinkingSource,
) -> ResponsesProvider {
    let mut provider_settings = settings(&format!("{}/v1", server.base_url()));
    provider_settings.thinking_source = thinking_source;
    ResponsesProvider::new(
        provider_id,
        provider_settings,
        ResponsesDialect::Openai,
        Arc::new(MapEnv::default()),
    )
    .expect("build OpenAI Responses provider with selected thinking source")
}

fn tools() -> Vec<ToolDefinition> {
    vec![ToolDefinition {
        name: "read_file".to_string(),
        description: "Read a file".to_string(),
        parameters: Vec::new(),
        raw_json_schema: Some(json!({
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"],
        })),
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

fn request(provider: &str, messages: Vec<DialogMessage>, tools: Vec<ToolDefinition>) -> LlmRequest {
    LlmRequest {
        provider: provider.to_string(),
        model: "gpt-test".to_string(),
        system_prompt: Some("Follow the instructions.".to_string()),
        messages,
        tools,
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

// Spec: LLM-API-03, LLM-ACC-17, PROTO-API-14.
#[tokio::test]
async fn native_compaction_round_trips_through_complete_and_stream() {
    let compacted = json!([{"type":"compaction","id":"cmp_1","encrypted_content":"opaque"}]);
    let terminal = terminal_response("resp_done", "gpt-test", vec![json!({
        "id":"msg_done", "type":"message", "status":"completed", "role":"assistant",
        "content":[{"type":"output_text","text":"done"}]
    })]);
    let server = MockServer::start(vec![
        Reply::json(json!({"id":"cmp_response","object":"response.compaction","created_at":1,"output":compacted})),
        Reply::json(terminal.clone()),
        Reply::sse(vec![frame("response.completed", json!({"response":terminal}))]),
    ]).await;
    let provider = provider(&server, "openai-primary", ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut req = request("openai-primary", vec![DialogMessage::user("covered", 1)], Vec::new());
    req.messages.push(DialogMessage::assistant("", vec![rcode_protocol::ToolCallRequest {
        id: "call".into(), name: "read".into(), arguments: Map::new(),
    }], 2));
    req.messages.push(DialogMessage::tool_result(&ToolCallResult {
        call_id: "call".into(), name: "read".into(), output: "result".into(),
        is_error: false, truncated: false, images: Vec::new(),
    }, 3));
    let native = provider.compact_native(&scope, &req).await.unwrap().unwrap();
    assert_eq!(native.payload, compacted);
    req.messages[1].extra.insert(PROVIDER_CONTINUATION_KEY.into(), json!({"version":0}));
    req.messages.push(DialogMessage::user("suffix", 2));
    req.extra.insert(rcode_protocol::NATIVE_COMPACTION_KEY.into(), serde_json::to_value(&native).unwrap());
    assert!(provider.complete(&scope, &req).await.is_err());
    let dispatch = scope.fork();
    dispatch.register_service(Arc::new(rcode_protocol::NativeCompactionBinding(native.clone()))).unwrap();
    let mut forged = req.clone();
    forged.extra[rcode_protocol::NATIVE_COMPACTION_KEY]["payload"][0]["encrypted_content"] = json!("changed");
    assert!(provider.complete(&dispatch, &forged).await.is_err());
    let mut stale = req.clone();
    stale.messages[0].content = "changed".into();
    assert!(provider.stream(&dispatch, &stale).await.is_err());
    for mutate in 0..4 {
        let mut incompatible = native.clone();
        match mutate {
            0 => incompatible.provider = "other".into(),
            1 => incompatible.model = "other".into(),
            2 => incompatible.scope = "other".into(),
            _ => incompatible.dialect = NativeContinuationDialect::DeepseekResponses,
        }
        let bad_scope = scope.fork();
        bad_scope.register_service(Arc::new(rcode_protocol::NativeCompactionBinding(incompatible.clone()))).unwrap();
        let mut bad_request = req.clone();
        bad_request.extra.insert(rcode_protocol::NATIVE_COMPACTION_KEY.into(), serde_json::to_value(incompatible).unwrap());
        assert!(provider.complete(&bad_scope, &bad_request).await.is_err());
    }
    provider.complete(&dispatch, &req).await.unwrap();
    let mut stream = provider.stream(&dispatch, &req).await.unwrap();
    while let Some(event) = stream.next().await { event.unwrap(); }
    let requests = server.requests();
    assert_eq!(requests[0].path, "/v1/responses/compact");
    assert_eq!(requests[0].json()["input"][0]["content"], "covered");
    assert_eq!(requests[0].json()["input"][1]["type"], "function_call");
    assert_eq!(requests[0].json()["input"][2]["call_id"], "call");
    for recorded in &requests[1..] {
        let body = recorded.json();
        assert_eq!(body["input"][0], compacted[0]);
        assert_eq!(body["input"][1]["content"], "suffix");
        assert_eq!(body["store"], false);
        assert!(body.get("previous_response_id").is_none());
    }
}

#[tokio::test]
async fn native_compaction_rejects_incomplete_results() {
    let server = MockServer::start(vec![
        Reply::json(json!({"object":"response.compaction","id":"cmp","created_at":1,"output":[]})),
        Reply::status(400),
    ]).await;
    let openai = provider(&server, "openai-primary", ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let req = request("openai-primary", vec![DialogMessage::user("covered", 1)], Vec::new());
    assert!(openai.compact_native(&scope, &req).await.is_err());
    assert!(openai.compact_native(&scope, &req).await.is_err());
    let unsupported = provider(&server, "deepseek", ResponsesDialect::Deepseek);
    assert!(unsupported.compact_native(&scope, &request("deepseek", vec![], vec![])).await.unwrap().is_none());
}

#[tokio::test]
async fn native_compaction_cancellation_aborts_body_read() {
    let (release, gate) = oneshot::channel();
    let (reply, headers) = Reply::response_staged(200, "application/json", "{".into(), gate, "}".into());
    let server = MockServer::start(vec![reply]).await;
    let provider = provider(&server, "openai-primary", ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let task_scope = scope.clone();
    let req = request("openai-primary", vec![DialogMessage::user("covered", 1)], Vec::new());
    let task = tokio::spawn(async move { provider.compact_native(&task_scope, &req).await });
    headers.await.unwrap();
    scope.cancel();
    assert!(matches!(task.await.unwrap(), Err(rcode_core::CoreError::Cancelled)));
    drop(release);
}

// Spec: LLM-API-03, PROTO-API-05.
#[tokio::test]
async fn stream_overflow_feedback_requires_exact_code_before_visible_progress() {
    use rcode_protocol::{InvocationFailureFeedback, ProviderFailure};
    let failure = frame("response.failed", json!({"response": {
        "id":"resp_failed", "status":"failed", "output":[],
        "error":{"code":"context_length_exceeded"}
    }}));
    let visible = vec![
        frame("response.output_item.added", json!({"output_index":0,"item":{
            "id":"msg","type":"message","status":"in_progress","role":"assistant","content":[]
        }})),
        frame("response.content_part.added", json!({"item_id":"msg","output_index":0,"content_index":0,
            "part":{"type":"output_text","text":""}})),
        frame("response.output_text.delta", json!({"item_id":"msg","output_index":0,"content_index":0,"delta":"shown"})),
        failure.clone(),
    ];
    let replies = vec![
        Reply::sse(vec![frame("error", json!({"code":"context_length_exceeded"}))]),
        Reply::sse(vec![failure]),
        Reply::sse(vec![frame("error", json!({"code":"other","message":"context_length_exceeded"}))]),
        Reply::sse(vec![frame("error", json!({"code":"context_length_exceeded","padding":"x".repeat(9000)}))]),
        Reply::sse(vec!["event: error\ndata: {broken\n\n".into()]),
        Reply::sse(visible),
    ];
    let server = MockServer::start(replies).await;
    let provider = provider(&server, "openai-primary", ResponsesDialect::Openai);
    let root = Scope::new_root(ConfigDocument::new());
    let req = request("openai-primary", vec![DialogMessage::user("question", 1)], Vec::new());
    for expected in [true, true, false, false, false, true] {
        let scope = root.fork();
        let feedback = Arc::new(InvocationFailureFeedback::default());
        scope.register_service(Arc::clone(&feedback)).unwrap();
        let mut stream = provider.stream(&scope, &req).await.unwrap();
        while let Some(event) = stream.next().await { if event.is_err() { break; } }
        assert_eq!(feedback.take() == Some(ProviderFailure::ContextOverflow), expected);
    }
}

#[tokio::test]
async fn deepseek_stream_overflow_code_is_classified() {
    use rcode_protocol::{InvocationFailureFeedback, ProviderFailure};
    let server = MockServer::start(vec![Reply::sse(vec![
        frame("error", json!({"code":"context_length_exceeded"}))
    ])]).await;
    let provider = provider(&server, "deepseek", ResponsesDialect::Deepseek);
    let scope = Scope::new_root(ConfigDocument::new());
    let feedback = Arc::new(InvocationFailureFeedback::default());
    scope.register_service(Arc::clone(&feedback)).unwrap();
    let req = request("deepseek", vec![DialogMessage::user("question", 1)], Vec::new());
    let mut stream = provider.stream(&scope, &req).await.unwrap();
    while let Some(event) = stream.next().await { if event.is_err() { break; } }
    assert_eq!(feedback.take(), Some(ProviderFailure::ContextOverflow));
}

// Spec: LLM-API-03, PROTO-API-05, PROTO-API-14.
#[tokio::test]
async fn compacted_layer_binds_following_tool_continuations() {
    for streaming in [false, true] {
        let items = json!([{"type":"compaction","id":"cmp_1","encrypted_content":"opaque"}]);
        let compact_response = || json!({"object":"response.compaction","id":"cmp_response","created_at":1,"output":items});
        let tool_output = vec![json!({"id":"item_call","type":"function_call","status":"completed",
            "call_id":"call_layer","name":"read_file","arguments":"{}"})];
        let first = terminal_response("resp_tool", "gpt-test", tool_output);
        let reply = if streaming {
            Reply::sse(vec![frame("response.completed", json!({"response":first}))])
        } else { Reply::json(first) };
        let final_response = terminal_response("resp_done", "gpt-test", vec![json!({
            "id":"msg_done","type":"message","status":"completed","role":"assistant",
            "content":[{"type":"output_text","text":"done"}]
        })]);
        let server = MockServer::start(vec![
            Reply::json(compact_response()), reply, Reply::json(final_response), Reply::json(compact_response()),
        ]).await;
        let provider = provider(&server, "openai-primary", ResponsesDialect::Openai);
        let root = Scope::new_root(ConfigDocument::new());
        let mut req = request("openai-primary", vec![DialogMessage::user("covered", 1)], Vec::new());
        let native = provider.compact_native(&root, &req).await.unwrap().unwrap();
        req.messages.push(DialogMessage::user("follow-up", 2));
        req.extra.insert(rcode_protocol::NATIVE_COMPACTION_KEY.into(), serde_json::to_value(&native).unwrap());
        let scope = root.fork();
        scope.register_service(Arc::new(rcode_protocol::NativeCompactionBinding(native.clone()))).unwrap();
        let response = if streaming {
            let mut stream = provider.stream(&scope, &req).await.unwrap();
            let mut completed = None;
            while let Some(event) = stream.next().await {
                if let LlmStreamEvent::Completed(response) = event.unwrap() { completed = Some(response); }
            }
            completed.unwrap()
        } else { provider.complete(&scope, &req).await.unwrap() };
        req.messages.push(response.message);
        req.messages.push(DialogMessage::tool_result(&ToolCallResult {
            call_id:"call_layer".into(), name:"read_file".into(), output:"done".into(),
            is_error:false, truncated:false, images:Vec::new(),
        }, 4));
        let mut missing = req.clone();
        missing.extra.remove(rcode_protocol::NATIVE_COMPACTION_KEY);
        assert!(provider.complete(&root, &missing).await.is_err());
        let mut changed = native.clone();
        changed.payload[0]["encrypted_content"] = json!("different");
        let changed_scope = root.fork();
        changed_scope.register_service(Arc::new(rcode_protocol::NativeCompactionBinding(changed.clone()))).unwrap();
        let mut changed_request = req.clone();
        changed_request.extra.insert(rcode_protocol::NATIVE_COMPACTION_KEY.into(), serde_json::to_value(changed).unwrap());
        assert!(provider.complete(&changed_scope, &changed_request).await.is_err());
        provider.complete(&scope, &req).await.unwrap();
        provider.compact_native(&scope, &req).await.unwrap().unwrap();
        let requests = server.requests();
        for recorded in &requests[2..] {
            let body = recorded.json();
            assert_eq!(body["input"][0], items[0]);
            assert_eq!(body["input"][2]["type"], "function_call");
            assert_eq!(body["input"][3]["call_id"], "call_layer");
        }
        assert_eq!(requests[3].path, "/v1/responses/compact");
    }
}

fn terminal_response(id: &str, model: &str, output: Vec<Value>) -> Value {
    json!({
        "id": id,
        "object": "response",
        "status": "completed",
        "model": model,
        "output": output,
        "usage": {"input_tokens": 11, "output_tokens": 7},
    })
}

fn terminal_with_reasoning_summary(
    id: &str,
    model: &str,
    output: Vec<Value>,
    summary: &str,
) -> Value {
    let mut response = terminal_response(id, model, output);
    response["reasoning"] = json!({"summary": summary});
    response
}

fn response_output() -> Vec<Value> {
    vec![
        json!({
            "id": "rs_opaque",
            "type": "reasoning",
            "status": "completed",
            "summary": [{"type": "summary_text", "text": "Inspect the request."}],
            "content": [{
                "type": "reasoning_text",
                "text": "Readable text must not replace the explicit summary.",
            }],
            "encrypted_content": "encrypted-reasoning-token",
        }),
        json!({
            "id": "msg_opaque",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "phase": "final",
            "content": [{"type": "output_text", "text": "I will read the file."}],
        }),
        json!({
            "id": "fc_item_opaque",
            "type": "function_call",
            "status": "completed",
            "call_id": "call_canonical",
            "name": "read_file",
            "arguments": "{\"path\":\"notes.txt\"}",
        }),
    ]
}

fn function_call_item(
    item_id: &str,
    call_id: &str,
    name: &str,
    arguments: Option<&str>,
    status: &str,
) -> Value {
    let mut item = json!({
        "id": item_id,
        "type": "function_call",
        "status": status,
        "call_id": call_id,
        "name": name,
    });
    if let Some(arguments) = arguments {
        item["arguments"] = json!(arguments);
    }
    item
}

async fn stream_error_text(
    provider: &ResponsesProvider,
    scope: &Scope,
    request: &LlmRequest,
) -> String {
    let mut stream = provider
        .stream(scope, request)
        .await
        .expect("start error fixture stream");
    while let Some(event) = stream.next().await {
        match event {
            Err(error) => return error.to_string(),
            Ok(LlmStreamEvent::Completed(_)) => panic!("error fixture unexpectedly completed"),
            Ok(_) => {}
        }
    }
    panic!("error fixture stream ended without an error")
}

#[tokio::test]
async fn complete_replays_ordered_native_call_history_and_pairs_by_call_id() {
    let original_output = response_output();
    let mut initial_response = terminal_with_reasoning_summary(
        "resp_initial",
        "gpt-test",
        original_output.clone(),
        "Top-level summary must lose to the output item summary.",
    );
    initial_response["usage"] = json!({
        "input_tokens": 11,
        "output_tokens": 7,
        "input_tokens_details": {"cached_tokens": 3},
        "cache_write_tokens": 2,
    });
    let server = MockServer::start(vec![
        Reply::json(initial_response),
        Reply::json(terminal_response(
            "resp_followup",
            "gpt-test",
            vec![json!({
                "id": "msg_followup",
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "The file is ready."}],
            })],
        )),
    ])
    .await;
    let provider_id = "openai-primary";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let tool_defs = tools();

    let mut initial_request = request(
        provider_id,
        vec![DialogMessage::user("Read notes.txt", 1)],
        tool_defs.clone(),
    );
    initial_request.thinking_level = Some(ThinkingLevel::High);
    let first = provider
        .complete(&scope, &initial_request)
        .await
        .expect("complete OpenAI Responses request");
    assert_eq!(first.message.content, "I will read the file.");
    assert_eq!(first.message.tool_calls.len(), 1);
    assert_eq!(first.message.tool_calls[0].id, "call_canonical");
    assert_ne!(first.message.tool_calls[0].id, "fc_item_opaque");
    assert_eq!(first.message.tool_calls[0].name, "read_file");
    assert_eq!(first.message.tool_calls[0].arguments["path"], json!("notes.txt"));
    assert_eq!(first.finish_reason, FinishReason::ToolCalls);
    assert_eq!(first.usage.input_tokens, 11);
    assert_eq!(first.usage.output_tokens, 7);
    assert_eq!(first.usage.measured.input_tokens, Some(11));
    assert_eq!(first.usage.measured.output_tokens, Some(7));
    assert_eq!(first.usage.measured.cache_read_input_tokens, Some(3));
    assert_eq!(first.usage.measured.cache_write_input_tokens, Some(2));
    assert_eq!(first.extra["id"], json!("resp_initial"));
    assert_eq!(first.extra["model"], json!("gpt-test"));
    assert_eq!(first.extra["thinking"], json!("Inspect the request."));
    assert!(!first.extra["thinking"]
        .as_str()
        .expect("readable summary")
        .contains("encrypted-reasoning-token"));
    assert_eq!(
        first.message.extra[PROVIDER_CONTINUATION_KEY]["payload"],
        json!(original_output.clone())
    );
    let continuation: ProviderContinuation = serde_json::from_value(
        first.message.extra[PROVIDER_CONTINUATION_KEY].clone(),
    )
    .expect("decode continuation envelope");
    assert_eq!(continuation.version, 1);
    assert_eq!(continuation.provider, provider_id);
    assert_eq!(continuation.model, "gpt-test");
    assert_eq!(continuation.dialect, NativeContinuationDialect::OpenaiResponses);
    assert_eq!(continuation.scope, "responses-test-account");
    assert_eq!(continuation.prefix.len(), 64);

    let result = DialogMessage::tool_result(
        &ToolCallResult {
            call_id: "call_canonical".to_string(),
            name: "read_file".to_string(),
            output: "notes contents".to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        },
        3,
    );
    let mut followup_request = request(
        provider_id,
        vec![
            DialogMessage::user("Read notes.txt", 1),
            first.message.clone(),
            result,
            DialogMessage::user("Summarize it", 4),
        ],
        tool_defs,
    );
    followup_request.thinking_level = Some(ThinkingLevel::High);
    let followup = provider
        .complete(&scope, &followup_request)
        .await
        .expect("complete follow-up with native history");
    assert_eq!(followup.message.content, "The file is ready.");

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    for recorded in &requests {
        assert_eq!(recorded.method, "POST");
        assert_eq!(recorded.path, "/v1/responses");
        assert_eq!(recorded.header("authorization"), Some("Bearer responses-test-key"));
        assert_eq!(recorded.header("x-test-header"), Some("configured"));
        let body = recorded.json();
        assert_eq!(body["store"], json!(false));
        assert!(body.get("previous_response_id").is_none());
        assert!(body.get("conversation").is_none());
        assert_eq!(body["instructions"], json!("Follow the instructions."));
        assert_eq!(body["reasoning"], json!({"effort": "high", "summary": "auto"}));
        assert_eq!(body["tools"][0]["type"], json!("function"));
        assert_eq!(body["tools"][0]["name"], json!("read_file"));
        assert!(body["tools"][0].get("function").is_none());
        assert_eq!(
            body["tools"][0]["parameters"]["properties"]["path"]["type"],
            json!("string")
        );
    }
    let followup_input = requests[1].json()["input"].clone();
    assert_eq!(
        followup_input,
        json!([
            {"role": "user", "content": "Read notes.txt"},
            original_output[0].clone(),
            original_output[1].clone(),
            original_output[2].clone(),
            {
                "type": "function_call_output",
                "call_id": "call_canonical",
                "output": "notes contents",
            },
            {"role": "user", "content": "Summarize it"},
        ])
    );
}

#[tokio::test]
async fn rejects_stale_and_malformed_native_continuation_before_dispatch() {
    let server = MockServer::start(vec![Reply::json(terminal_response(
        "resp_initial",
        "gpt-test",
        response_output(),
    ))])
    .await;
    let provider_id = "openai-validation";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let tool_defs = tools();
    let first = provider
        .complete(
            &scope,
            &request(
                provider_id,
                vec![DialogMessage::user("Read notes.txt", 1)],
                tool_defs.clone(),
            ),
        )
        .await
        .expect("create native continuation");
    let result = DialogMessage::tool_result(
        &ToolCallResult {
            call_id: "call_canonical".to_string(),
            name: "read_file".to_string(),
            output: "notes contents".to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        },
        3,
    );

    let stale = provider
        .complete(
            &scope,
            &request(
                provider_id,
                vec![
                    DialogMessage::user("edited prefix", 1),
                    first.message.clone(),
                    result.clone(),
                ],
                tool_defs.clone(),
            ),
        )
        .await;
    assert!(stale.is_err());
    assert_eq!(server.request_count(), 1);

    let mut malformed_assistant = first.message;
    malformed_assistant.extra[PROVIDER_CONTINUATION_KEY]["payload"][2]["call_id"] =
        json!("wrong-call-id");
    let malformed = provider
        .complete(
            &scope,
            &request(
                provider_id,
                vec![
                    DialogMessage::user("Read notes.txt", 1),
                    malformed_assistant,
                    result,
                ],
                tool_defs,
            ),
        )
        .await;
    assert!(malformed.is_err());
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn openai_sse_assembles_indexed_items_and_completed_terminal() {
    let output = vec![
        json!({
            "id": "msg_stream",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [
                {"type": "output_text", "text": "Hello"},
                {"type": "output_text", "text": "."},
            ],
        }),
        json!({
            "id": "fc_item_stream",
            "type": "function_call",
            "status": "completed",
            "call_id": "call_stream",
            "name": "read_file",
            "arguments": "{\"path\":\"notes.txt\"}",
        }),
    ];
    let mut terminal = terminal_response("resp_openai_stream", "gpt-test", output.clone());
    terminal["usage"] = json!({
        "input_tokens": 11,
        "output_tokens": 7,
        "input_tokens_details": {"cached_tokens": 3},
        "cache_write_tokens": 2,
    });
    let frames = vec![
        frame(
            "response.created",
            json!({"response": {
                "id": "resp_openai_stream",
                "model": "gpt-test",
                "status": "in_progress",
                "output": [],
            }}),
        ),
        frame(
            "response.output_item.added",
            json!({
                "output_index": 0,
                "item": {
                    "id": "msg_stream",
                    "type": "message",
                    "status": "in_progress",
                    "role": "assistant",
                    "content": [],
                },
            }),
        ),
        frame(
            "response.content_part.added",
            json!({
                "item_id": "msg_stream",
                "output_index": 0,
                "content_index": 0,
                "part": {"type": "output_text", "text": ""},
            }),
        ),
        frame(
            "response.output_text.delta",
            json!({
                "item_id": "msg_stream",
                "output_index": 0,
                "content_index": 0,
                "delta": "Hello",
            }),
        ),
        frame(
            "response.output_text.done",
            json!({
                "item_id": "msg_stream",
                "output_index": 0,
                "content_index": 0,
                "text": "Hello",
            }),
        ),
        frame(
            "response.content_part.done",
            json!({
                "item_id": "msg_stream",
                "output_index": 0,
                "content_index": 0,
                "part": {"type": "output_text", "text": "Hello"},
            }),
        ),
        frame(
            "response.content_part.added",
            json!({
                "item_id": "msg_stream",
                "output_index": 0,
                "content_index": 1,
                "part": {"type": "output_text", "text": ""},
            }),
        ),
        frame(
            "response.output_text.delta",
            json!({
                "item_id": "msg_stream",
                "output_index": 0,
                "content_index": 1,
                "delta": ".",
            }),
        ),
        frame(
            "response.output_text.done",
            json!({
                "item_id": "msg_stream",
                "output_index": 0,
                "content_index": 1,
                "text": ".",
            }),
        ),
        frame(
            "response.content_part.done",
            json!({
                "item_id": "msg_stream",
                "output_index": 0,
                "content_index": 1,
                "part": {"type": "output_text", "text": "."},
            }),
        ),
        frame(
            "response.output_item.done",
            json!({"output_index": 0, "item": output[0].clone()}),
        ),
        frame(
            "response.output_item.added",
            json!({
                "output_index": 1,
                "item": {
                    "id": "fc_item_stream",
                    "type": "function_call",
                    "status": "in_progress",
                    "call_id": "call_stream",
                    "name": "read_file",
                    "arguments": "",
                },
            }),
        ),
        frame(
            "response.function_call_arguments.delta",
            json!({
                "item_id": "fc_item_stream",
                "output_index": 1,
                "delta": "{\"path\":",
            }),
        ),
        frame(
            "response.function_call_arguments.delta",
            json!({
                "item_id": "fc_item_stream",
                "output_index": 1,
                "delta": "\"notes.txt\"}",
            }),
        ),
        frame(
            "response.function_call_arguments.done",
            json!({
                "item_id": "fc_item_stream",
                "output_index": 1,
                "arguments": "{\"path\":\"notes.txt\"}",
            }),
        ),
        frame(
            "response.output_item.done",
            json!({"output_index": 1, "item": output[1].clone()}),
        ),
        frame(
            "response.completed",
            json!({"response": terminal}),
        ),
    ];
    let server = MockServer::start(vec![Reply::sse(frames)]).await;
    let provider_id = "openai-stream";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut stream_request = request(
        provider_id,
        vec![DialogMessage::user("Say hello", 1)],
        tools(),
    );
    stream_request.thinking_level = Some(ThinkingLevel::Max);
    let mut stream = provider
        .stream(&scope, &stream_request)
        .await
        .expect("start OpenAI Responses stream");

    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("OpenAI Responses stream event"));
    }
    assert_eq!(events.len(), 3);
    assert_eq!(events[0], LlmStreamEvent::TextDelta("Hello".to_string()));
    assert_eq!(events[1], LlmStreamEvent::TextDelta(".".to_string()));
    let LlmStreamEvent::Completed(response) = &events[2] else {
        panic!("expected OpenAI Responses terminal, got {:?}", events[2]);
    };
    assert_eq!(response.message.content, "Hello.");
    assert!(response.request_output_duration_ns.is_some());
    assert_eq!(response.finish_reason, FinishReason::ToolCalls);
    assert_eq!(response.message.tool_calls[0].id, "call_stream");
    assert_eq!(response.message.tool_calls[0].name, "read_file");
    assert_eq!(response.message.tool_calls[0].arguments["path"], json!("notes.txt"));
    assert_eq!(response.usage.input_tokens, 11);
    assert_eq!(response.usage.output_tokens, 7);
    assert_eq!(response.usage.measured.input_tokens, Some(11));
    assert_eq!(response.usage.measured.output_tokens, Some(7));
    assert_eq!(response.usage.measured.cache_read_input_tokens, Some(3));
    assert_eq!(response.usage.measured.cache_write_input_tokens, Some(2));
    assert_eq!(response.extra["id"], json!("resp_openai_stream"));
    assert!(response.message.extra.contains_key(PROVIDER_CONTINUATION_KEY));
    let body = server.requests()[0].json();
    assert_eq!(body["stream"], json!(true));
    assert_eq!(body["store"], json!(false));
    assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
    assert_eq!(body["reasoning"], json!({"effort": "max", "summary": "auto"}));
    assert!(body.get("previous_response_id").is_none());
}

#[tokio::test]
async fn custom_thinking_effort_is_preserved_for_complete_and_stream_in_each_responses_dialect() {
    const EFFORT: &str = "Provider-X";

    for (dialect, provider_id, model, openai_summary) in [
        (
            ResponsesDialect::Openai,
            "openai-custom-thinking",
            "gpt-test",
            true,
        ),
        (
            ResponsesDialect::Deepseek,
            "deepseek-custom-thinking",
            "deepseek-flash",
            false,
        ),
    ] {
        let complete_terminal = terminal_response("resp_complete_custom", model, Vec::new());
        let stream_terminal = terminal_response("resp_stream_custom", model, Vec::new());
        let server = MockServer::start(vec![
            Reply::json(complete_terminal),
            Reply::sse(vec![
                frame(
                    "response.created",
                    json!({
                        "sequence_number": 0,
                        "response": {
                            "id": "resp_stream_custom",
                            "model": model,
                            "status": "in_progress",
                            "output": [],
                        },
                    }),
                ),
                frame(
                    "response.completed",
                    json!({"sequence_number": 1, "response": stream_terminal}),
                ),
            ]),
        ])
        .await;
        let provider = provider(&server, provider_id, dialect);
        let scope = Scope::new_root(ConfigDocument::new());
        let mut llm_request = request(
            provider_id,
            vec![DialogMessage::user("Think carefully", 1)],
            tools(),
        );
        llm_request.model = model.to_string();
        llm_request.thinking_level = Some(ThinkingLevel::Custom(EFFORT.to_string()));

        provider
            .complete(&scope, &llm_request)
            .await
            .expect("complete custom-effort Responses request");
        let mut stream = provider
            .stream(&scope, &llm_request)
            .await
            .expect("start custom-effort Responses stream");
        let mut completed = false;
        while let Some(event) = stream.next().await {
            if let LlmStreamEvent::Completed(_) = event.expect("Responses stream event") {
                completed = true;
            }
        }
        assert!(completed, "Responses stream must complete");

        let expected_reasoning = if openai_summary {
            json!({"effort": EFFORT, "summary": "auto"})
        } else {
            json!({"effort": EFFORT})
        };
        let requests = server.requests();
        assert_eq!(requests.len(), 2);
        for (recorded, streaming) in requests.iter().zip([false, true]) {
            let body = recorded.json();
            assert_eq!(body["reasoning"], expected_reasoning);
            assert_eq!(body["stream"], json!(streaming));
        }
    }
}

#[tokio::test]
async fn responses_function_tools_send_strict_false_with_unmodified_optional_schema_in_each_dialect() {
    let schema = json!({
        "type": "object",
        "$defs": {"filePath": {"type": "string", "minLength": 1}},
        "properties": {
            "path": {"type": "string", "$ref": "#/$defs/filePath"},
            "encoding": {"type": "string", "enum": ["utf8", "hex"]},
        },
        "required": ["path"],
        "additionalProperties": false,
        "propertyNames": {"type": "string", "minLength": 1},
    });
    let description = expected_tool_description_schema();
    let bgtask = expected_bgtask_schema();
    let expected_raw_schema = json!({
        "type": "object",
        "$defs": {"filePath": {"type": "string", "minLength": 1}},
        "properties": {
            "path": {"type": "string", "$ref": "#/$defs/filePath"},
            "encoding": {"type": "string", "enum": ["utf8", "hex"]},
            "description": description.clone(),
            "bgtask": bgtask.clone(),
        },
        "required": ["path"],
        "additionalProperties": false,
        "propertyNames": {"type": "string", "minLength": 1},
    });
    let tool = ToolDefinition {
        name: "read_file".to_string(),
        description: "Read a file".to_string(),
        parameters: Vec::new(),
        raw_json_schema: Some(schema),
    };
    let generated_tool = ToolDefinition {
        name: "search".to_string(),
        description: "Search notes".to_string(),
        parameters: vec![ParameterSpec {
            name: "query".to_string(),
            description: "Search query".to_string(),
            param_type: ParamType::String,
            required: true,
            default: None,
        }],
        raw_json_schema: None,
    };

    for (dialect, provider_id, model, expected_path) in [
        (
            ResponsesDialect::Openai,
            "openai-tool-strict",
            "gpt-test",
            "/v1/responses",
        ),
        (
            ResponsesDialect::Deepseek,
            "deepseek-tool-strict",
            "deepseek-flash",
            "/responses",
        ),
    ] {
        let complete_terminal = terminal_response("resp_complete_tool_strict", model, Vec::new());
        let stream_terminal = terminal_response("resp_stream_tool_strict", model, Vec::new());
        let server = MockServer::start(vec![
            Reply::json(complete_terminal),
            Reply::sse(vec![
                frame(
                    "response.created",
                    json!({
                        "sequence_number": 0,
                        "response": {
                            "id": "resp_stream_tool_strict",
                            "model": model,
                            "status": "in_progress",
                            "output": [],
                        },
                    }),
                ),
                frame(
                    "response.completed",
                    json!({"sequence_number": 1, "response": stream_terminal}),
                ),
            ]),
        ])
        .await;
        let provider = provider(&server, provider_id, dialect);
        let scope = Scope::new_root(ConfigDocument::new());
        let mut llm_request = request(
            provider_id,
            vec![DialogMessage::user("Read a file", 1)],
            vec![tool.clone(), generated_tool.clone()],
        );
        llm_request.model = model.to_string();

        provider
            .complete(&scope, &llm_request)
            .await
            .expect("complete tool-schema Responses request");
        let mut stream = provider
            .stream(&scope, &llm_request)
            .await
            .expect("start tool-schema Responses stream");
        let mut completed = false;
        while let Some(event) = stream.next().await {
            if let LlmStreamEvent::Completed(_) = event.expect("Responses stream event") {
                completed = true;
            }
        }
        assert!(completed, "Responses stream must complete");

        let requests = server.requests();
        assert_eq!(requests.len(), 2);
        for (recorded, streaming) in requests.iter().zip([false, true]) {
            assert_eq!(recorded.path, expected_path);
            let body = recorded.json();
            assert_eq!(body["stream"], json!(streaming));
            assert_eq!(
                body["tools"],
                json!([
                    {
                        "type": "function",
                        "name": "read_file",
                        "description": "Read a file",
                        "parameters": expected_raw_schema.clone(),
                        "strict": false,
                    },
                    {
                        "type": "function",
                        "name": "search",
                        "description": "Search notes",
                        "parameters": {
                            "type": "object",
                            "properties": {
                                "query": {
                                    "type": "string",
                                    "description": "Search query",
                                },
                                "description": description.clone(),
                                "bgtask": bgtask.clone(),
                            },
                            "required": ["query"],
                        },
                        "strict": false,
                    },
                ])
            );
        }
    }
}

#[tokio::test]
async fn openai_sse_streams_captured_reasoning_text_before_item_done() {
    const REASONING: &str = "Synthetic captured reasoning text.";
    const ENCRYPTED: &str = "synthetic-encrypted-reasoning-sentinel";

    let reasoning = json!({
        "id": "reasoning_captured",
        "type": "reasoning",
        "status": "completed",
        "content": [{"type": "reasoning_text", "text": REASONING}],
        "encrypted_content": ENCRYPTED,
    });
    let answer = json!({
        "id": "message_captured",
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "Synthetic answer."}],
    });
    let empty_reasoning = json!({
        "id": "reasoning_empty",
        "type": "reasoning",
        "status": "completed",
        "content": [],
    });
    let output = vec![reasoning.clone(), answer.clone(), empty_reasoning.clone()];
    let mut head = vec![
        response_created("resp_captured_reasoning"),
        frame(
            "response.in_progress",
            json!({"response": {
                "id": "resp_captured_reasoning",
                "model": "gpt-test",
                "status": "in_progress",
                "output": [],
            }}),
        ),
        item_event(
            "response.output_item.added",
            0,
            json!({
                "id": "reasoning_captured",
                "type": "reasoning",
                "status": "in_progress",
                "content": [],
            }),
        ),
        frame(
            "response.content_part.added",
            json!({
                "item_id": "reasoning_captured",
                "output_index": 0,
                "content_index": 0,
                "part": {"type": "reasoning_text", "text": ""},
            }),
        ),
        reasoning_text_delta(
            "reasoning_captured",
            0,
            0,
            "Synthetic captured ",
        ),
    ];
    let mut tail = vec![
        reasoning_text_delta("reasoning_captured", 0, 0, "reasoning text."),
        reasoning_text_done("reasoning_captured", 0, 0, REASONING),
        frame(
            "response.content_part.done",
            json!({
                "item_id": "reasoning_captured",
                "output_index": 0,
                "content_index": 0,
                "part": {"type": "reasoning_text", "text": REASONING},
            }),
        ),
        item_event(
            "response.output_item.done",
            0,
            reasoning.clone(),
        ),
        item_event(
            "response.output_item.added",
            1,
            json!({
                "id": "message_captured",
                "type": "message",
                "status": "in_progress",
                "role": "assistant",
                "content": [],
            }),
        ),
        frame(
            "response.content_part.added",
            json!({
                "item_id": "message_captured",
                "output_index": 1,
                "content_index": 0,
                "part": {"type": "output_text", "text": ""},
            }),
        ),
        frame(
            "response.output_text.delta",
            json!({
                "item_id": "message_captured",
                "output_index": 1,
                "content_index": 0,
                "delta": "Synthetic answer.",
            }),
        ),
        frame(
            "response.output_text.done",
            json!({
                "item_id": "message_captured",
                "output_index": 1,
                "content_index": 0,
                "text": "Synthetic answer.",
            }),
        ),
        frame(
            "response.content_part.done",
            json!({
                "item_id": "message_captured",
                "output_index": 1,
                "content_index": 0,
                "part": {"type": "output_text", "text": "Synthetic answer."},
            }),
        ),
        item_event("response.output_item.done", 1, answer.clone()),
        item_event(
            "response.output_item.added",
            2,
            json!({
                "id": "reasoning_empty",
                "type": "reasoning",
                "status": "in_progress",
                "content": [],
            }),
        ),
        item_event(
            "response.output_item.done",
            2,
            empty_reasoning.clone(),
        ),
        frame(
            "response.completed",
            json!({"response": terminal_response(
                "resp_captured_reasoning",
                "gpt-test",
                output.clone(),
            )}),
        ),
    ];
    let (release_tail, tail_gate) = oneshot::channel();
    let server = MockServer::start(vec![Reply::sse_staged(
        std::mem::take(&mut head),
        vec![(tail_gate, std::mem::take(&mut tail))],
    )])
    .await;
    let provider_id = "openai-captured-reasoning";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut stream = provider
        .stream(
            &scope,
            &request(
                provider_id,
                vec![DialogMessage::user("Answer briefly", 1)],
                Vec::new(),
            ),
        )
        .await
        .expect("start OpenAI stream with captured reasoning-text sequence");

    let first = stream
        .next()
        .await
        .expect("reasoning progress before output_item.done")
        .expect("valid live reasoning progress");
    assert!(
        matches!(&first, LlmStreamEvent::ThinkingDelta(_)),
        "expected live reasoning before output_item.done, got {first:?}"
    );
    release_tail
        .send(())
        .expect("release output item completion and terminal");
    let mut events = vec![first];
    while let Some(event) = stream.next().await {
        events.push(event.expect("captured reasoning stream event"));
    }

    assert_eq!(joined_thinking_deltas(&events), REASONING);
    assert_eq!(joined_text_deltas(&events), "Synthetic answer.");
    assert!(!joined_thinking_deltas(&events).contains(ENCRYPTED));
    let LlmStreamEvent::Completed(response) = events.last().expect("completed stream") else {
        panic!("expected Completed after captured reasoning sequence");
    };
    assert_eq!(response.message.content, "Synthetic answer.");
    assert_eq!(response.extra["thinking"], json!(REASONING));
    assert_eq!(
        response.message.extra[PROVIDER_CONTINUATION_KEY]["payload"],
        json!(output),
        "readable reasoning must not replace the full native output payload",
    );
}

#[tokio::test]
async fn openai_sse_keeps_overlapping_reasoning_indexes_and_first_source_per_item() {
    for (case, summary_first) in [true, false].into_iter().enumerate() {
        let response_id = format!("resp_overlapping_reasoning_{case}");
        let item_id = format!("reasoning_overlapping_{case}");
        let summary = ["Summary zero.", "Summary one."];
        let live = ["Live zero.", "Live one."];
        let reasoning = json!({
            "id": item_id,
            "type": "reasoning",
            "status": "completed",
            "summary": [
                {"type": "summary_text", "text": summary[0]},
                {"type": "summary_text", "text": summary[1]},
            ],
            "content": [
                {"type": "reasoning_text", "text": live[0]},
                {"type": "reasoning_text", "text": live[1]},
            ],
        });
        let mut frames = vec![
            response_created(&response_id),
            item_event(
                "response.output_item.added",
                0,
                json!({
                    "id": item_id,
                    "type": "reasoning",
                    "status": "in_progress",
                    "summary": [],
                    "content": [],
                }),
            ),
        ];

        if summary_first {
            frames.push(reasoning_summary_delta(&item_id, 0, 0, summary[0]));
            frames.push(reasoning_summary_done(&item_id, 0, 0, summary[0]));
            frames.push(reasoning_text_delta(&item_id, 0, 0, live[0]));
            frames.push(reasoning_text_done(&item_id, 0, 0, live[0]));
            frames.push(reasoning_text_delta(&item_id, 0, 1, live[1]));
            frames.push(reasoning_text_done(&item_id, 0, 1, live[1]));
            frames.push(reasoning_summary_delta(&item_id, 0, 1, summary[1]));
            frames.push(reasoning_summary_done(&item_id, 0, 1, summary[1]));
        } else {
            frames.push(reasoning_text_delta(&item_id, 0, 0, live[0]));
            frames.push(reasoning_text_done(&item_id, 0, 0, live[0]));
            frames.push(reasoning_summary_delta(&item_id, 0, 0, summary[0]));
            frames.push(reasoning_summary_done(&item_id, 0, 0, summary[0]));
            frames.push(reasoning_summary_delta(&item_id, 0, 1, summary[1]));
            frames.push(reasoning_summary_done(&item_id, 0, 1, summary[1]));
            frames.push(reasoning_text_delta(&item_id, 0, 1, live[1]));
            frames.push(reasoning_text_done(&item_id, 0, 1, live[1]));
        }
        frames.push(item_event(
            "response.output_item.done",
            0,
            reasoning.clone(),
        ));
        frames.push(frame(
            "response.completed",
            json!({"response": terminal_response(
                &response_id,
                "gpt-test",
                vec![reasoning],
            )}),
        ));

        let server = MockServer::start(vec![Reply::sse(frames)]).await;
        let provider_id = format!("openai-overlapping-reasoning-{case}");
        let provider = provider(&server, &provider_id, ResponsesDialect::Openai);
        let scope = Scope::new_root(ConfigDocument::new());
        let mut stream = provider
            .stream(
                &scope,
                &request(
                    &provider_id,
                    vec![DialogMessage::user("Answer briefly", 1)],
                    Vec::new(),
                ),
            )
            .await
            .expect("start stream with overlapping summary and reasoning indices");
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event.expect("overlapping reasoning-index stream event"));
        }

        let expected = if summary_first {
            format!("{}{}", summary[0], summary[1])
        } else {
            format!("{}{}", live[0], live[1])
        };
        assert_eq!(joined_thinking_deltas(&events), expected);
        let LlmStreamEvent::Completed(response) = events.last().expect("completed stream") else {
            panic!("expected Completed after overlapping reasoning sources");
        };
        assert_eq!(response.extra["thinking"], json!(expected));
    }
}

#[tokio::test]
async fn openai_prefer_summary_defers_live_reasoning_and_releases_fallback_in_order() {
    for (case, has_summary) in [true, false].into_iter().enumerate() {
        let response_id = format!("resp_prefer_summary_{case}");
        let reasoning_id = format!("reasoning_prefer_summary_{case}");
        let summary = "Selected summary.";
        let live = "Deferred live reasoning.";
        let reasoning = json!({
            "id": reasoning_id,
            "type": "reasoning",
            "status": "completed",
            "summary": if has_summary {
                json!([{"type": "summary_text", "text": summary}])
            } else {
                json!([])
            },
            "content": [{"type": "reasoning_text", "text": live}],
        });
        let answer = json!({
            "id": format!("message_prefer_summary_{case}"),
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "Interleaved answer."}],
        });
        let mut frames = vec![
            response_created(&response_id),
            item_event(
                "response.output_item.added",
                0,
                json!({
                    "id": reasoning_id,
                    "type": "reasoning",
                    "status": "in_progress",
                    "summary": [],
                    "content": [],
                }),
            ),
            reasoning_text_delta(&reasoning_id, 0, 0, live),
            item_event(
                "response.output_item.added",
                1,
                json!({
                    "id": answer["id"],
                    "type": "message",
                    "status": "in_progress",
                    "role": "assistant",
                    "content": [],
                }),
            ),
            frame(
                "response.output_text.delta",
                json!({
                    "item_id": answer["id"],
                    "output_index": 1,
                    "content_index": 0,
                    "delta": "Interleaved answer.",
                }),
            ),
            frame(
                "response.output_text.done",
                json!({
                    "item_id": answer["id"],
                    "output_index": 1,
                    "content_index": 0,
                    "text": "Interleaved answer.",
                }),
            ),
            item_event("response.output_item.done", 1, answer.clone()),
        ];
        if has_summary {
            frames.push(reasoning_summary_delta(&reasoning_id, 0, 0, summary));
            frames.push(reasoning_summary_done(&reasoning_id, 0, 0, summary));
        }
        frames.push(reasoning_text_done(&reasoning_id, 0, 0, live));
        frames.push(item_event(
            "response.output_item.done",
            0,
            reasoning.clone(),
        ));
        frames.push(frame(
            "response.completed",
            json!({"response": terminal_response(
                &response_id,
                "gpt-test",
                vec![reasoning, answer],
            )}),
        ));

        let server = MockServer::start(vec![Reply::sse(frames)]).await;
        let provider_id = format!("openai-prefer-summary-{case}");
        let provider =
            provider_with_thinking_source(&server, &provider_id, ThinkingSource::PreferSummary);
        let scope = Scope::new_root(ConfigDocument::new());
        let mut stream = provider
            .stream(
                &scope,
                &request(
                    &provider_id,
                    vec![DialogMessage::user("Answer briefly", 1)],
                    Vec::new(),
                ),
            )
            .await
            .expect("start stream with prefer_summary source");
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event.expect("prefer_summary stream event"));
        }

        let expected_thinking = if has_summary { summary } else { live };
        assert_eq!(joined_thinking_deltas(&events), expected_thinking);
        assert_eq!(joined_text_deltas(&events), "Interleaved answer.");
        let thinking_position = events
            .iter()
            .position(|event| matches!(event, LlmStreamEvent::ThinkingDelta(_)))
            .expect("selected reasoning delta");
        let answer_position = events
            .iter()
            .position(|event| matches!(event, LlmStreamEvent::TextDelta(_)))
            .expect("answer delta");
        assert!(
            thinking_position < answer_position,
            "selected reasoning must be released before answer text held behind it"
        );
        let LlmStreamEvent::Completed(response) = events.last().expect("completed stream") else {
            panic!("expected Completed after prefer_summary selection");
        };
        assert_eq!(response.message.content, "Interleaved answer.");
        assert_eq!(response.extra["thinking"], json!(expected_thinking));
    }
}

#[tokio::test]
async fn openai_sse_terminal_only_projects_reasoning_text_without_exposing_encrypted_data() {
    const ENCRYPTED: &str = "terminal-encrypted-reasoning-sentinel";
    let output = vec![
        json!({
            "id": "reasoning_terminal_only",
            "type": "reasoning",
            "status": "completed",
            "content": [{
                "type": "reasoning_text",
                "text": "Terminal-only readable reasoning.",
            }],
            "encrypted_content": ENCRYPTED,
        }),
        json!({
            "id": "message_terminal_only",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "Terminal-only answer."}],
        }),
    ];
    let server = MockServer::start(vec![Reply::sse(vec![
        response_created("resp_terminal_only_reasoning"),
        frame(
            "response.completed",
            json!({"response": terminal_response(
                "resp_terminal_only_reasoning",
                "gpt-test",
                output.clone(),
            )}),
        ),
    ])])
    .await;
    let provider_id = "openai-terminal-only-reasoning";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut stream = provider
        .stream(
            &scope,
            &request(
                provider_id,
                vec![DialogMessage::user("Answer briefly", 1)],
                Vec::new(),
            ),
        )
        .await
        .expect("start terminal-only reasoning stream");
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("terminal-only reasoning stream event"));
    }

    assert_eq!(events.len(), 1);
    let LlmStreamEvent::Completed(response) = &events[0] else {
        panic!("expected terminal-only stream to emit only Completed");
    };
    assert_eq!(response.message.content, "Terminal-only answer.");
    assert_eq!(
        response.extra["thinking"],
        json!("Terminal-only readable reasoning.")
    );
    assert!(!response.extra["thinking"]
        .as_str()
        .expect("readable terminal reasoning")
        .contains(ENCRYPTED));
    assert_eq!(
        response.message.extra[PROVIDER_CONTINUATION_KEY]["payload"],
        json!(output),
    );
}

#[tokio::test]
async fn openai_rejects_conflicting_unselected_reasoning_identity_type_and_text() {
    let item_id = "reasoning_unselected_validation";
    let summary = "Selected summary.";
    let reasoning = json!({
        "id": item_id,
        "type": "reasoning",
        "status": "completed",
        "summary": [{"type": "summary_text", "text": summary}],
        "content": [{"type": "reasoning_text", "text": "unselected live text"}],
    });
    let terminal_wrong_type = json!({
        "id": item_id,
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [],
    });
    let scenarios = vec![
        (
            "reasoning delta with conflicting item id",
            vec![reasoning_text_delta(
                "different_reasoning_id",
                0,
                0,
                "unselected live text",
            )],
        ),
        (
            "output_item.done with conflicting item type",
            vec![item_event(
                "response.output_item.done",
                0,
                json!({
                    "id": item_id,
                    "type": "message",
                    "status": "completed",
                    "role": "assistant",
                    "content": [],
                }),
            )],
        ),
        (
            "reasoning_text.done disagrees with its delta",
            vec![
                reasoning_text_delta(item_id, 0, 0, "unselected live text"),
                reasoning_text_done(item_id, 0, 0, "different live text"),
            ],
        ),
        (
            "terminal item type conflicts with unselected reasoning",
            vec![
                reasoning_text_delta(item_id, 0, 0, "unselected live text"),
                reasoning_text_done(item_id, 0, 0, "unselected live text"),
                item_event("response.output_item.done", 0, reasoning.clone()),
                frame(
                    "response.completed",
                    json!({"response": terminal_response(
                        "resp_unselected_reasoning",
                        "gpt-test",
                        vec![terminal_wrong_type.clone()],
                    )}),
                ),
            ],
        ),
    ];

    for (case, tail) in scenarios {
        let mut frames = vec![
            response_created("resp_unselected_reasoning"),
            item_event(
                "response.output_item.added",
                0,
                json!({
                    "id": item_id,
                    "type": "reasoning",
                    "status": "in_progress",
                    "summary": [],
                    "content": [],
                }),
            ),
            reasoning_summary_delta(item_id, 0, 0, summary),
            reasoning_summary_done(item_id, 0, 0, summary),
        ];
        frames.extend(tail);
        let server = MockServer::start(vec![Reply::sse(frames)]).await;
        let provider_id = format!("openai-unselected-reasoning-{case}");
        let provider =
            provider_with_thinking_source(&server, &provider_id, ThinkingSource::PreferSummary);
        let scope = Scope::new_root(ConfigDocument::new());
        let error = stream_error_text(
            &provider,
            &scope,
            &request(
                &provider_id,
                vec![DialogMessage::user("Answer briefly", 1)],
                Vec::new(),
            ),
        )
        .await;
        assert!(!error.is_empty(), "{case} should reject the stream");
    }
}

#[tokio::test]
async fn openai_malformed_optional_usage_is_unknown_without_failing_completion() {
    let mut terminal = terminal_response(
        "resp-usage-malformed",
        "gpt-test",
        vec![json!({
            "id": "msg-malformed-usage",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "answer"}],
        })],
    );
    terminal["usage"] = json!({
        "input_tokens": 5,
        "output_tokens": 0,
        "input_tokens_details": {"cached_tokens": "malformed"},
        "cache_write_tokens": null,
    });
    let server = MockServer::start(vec![Reply::json(terminal)]).await;
    let provider_id = "openai-usage";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());

    let response = provider
        .complete(&scope, &request(provider_id, vec![DialogMessage::user("hi", 1)], tools()))
        .await
        .expect("malformed optional usage fields do not fail completion");
    assert_eq!(response.usage.input_tokens, 5);
    assert_eq!(response.usage.output_tokens, 0);
    assert_eq!(response.usage.measured.input_tokens, Some(5));
    assert_eq!(response.usage.measured.output_tokens, Some(0));
    assert_eq!(response.usage.measured.cache_read_input_tokens, None);
    assert_eq!(response.usage.measured.cache_write_input_tokens, None);
}

#[tokio::test]
async fn openai_complete_uses_completed_terminal_reasoning_summary_as_thinking() {
    let output = vec![json!({
        "id": "msg_summary_complete",
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "Complete answer."}],
    })];
    let server = MockServer::start(vec![Reply::json(terminal_with_reasoning_summary(
        "resp_summary_complete",
        "gpt-test",
        output,
        "Top-level complete summary.",
    ))])
    .await;
    let provider_id = "openai-summary-complete";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let response = provider
        .complete(
            &scope,
            &request(
                provider_id,
                vec![DialogMessage::user("Answer briefly", 1)],
                tools(),
            ),
        )
        .await
        .expect("complete OpenAI Responses request with a terminal reasoning summary");
    assert_eq!(response.message.content, "Complete answer.");
    assert!(response.message.tool_calls.is_empty());
    assert_eq!(response.finish_reason, FinishReason::Stop);
    assert_eq!(
        response.extra["thinking"],
        json!("Top-level complete summary.")
    );
    assert!(response.request_output_duration_ns.is_none());
}

#[tokio::test]
async fn openai_sse_completed_terminal_reasoning_summary_sets_thinking_without_delta() {
    let output = vec![json!({
        "id": "msg_summary_stream",
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "Stream answer."}],
    })];
    let frames = vec![
        frame(
            "response.created",
            json!({"response": {
                "id": "resp_summary_stream",
                "model": "gpt-test",
                "status": "in_progress",
                "output": [],
            }}),
        ),
        frame(
            "response.output_item.added",
            json!({
                "output_index": 0,
                "item": {
                    "id": "msg_summary_stream",
                    "type": "message",
                    "status": "in_progress",
                    "role": "assistant",
                    "content": [],
                },
            }),
        ),
        frame(
            "response.output_text.delta",
            json!({
                "item_id": "msg_summary_stream",
                "output_index": 0,
                "content_index": 0,
                "delta": "Stream answer.",
            }),
        ),
        frame(
            "response.output_text.done",
            json!({
                "item_id": "msg_summary_stream",
                "output_index": 0,
                "content_index": 0,
                "text": "Stream answer.",
            }),
        ),
        frame(
            "response.output_item.done",
            json!({"output_index": 0, "item": output[0].clone()}),
        ),
        frame(
            "response.completed",
            json!({"response": terminal_with_reasoning_summary(
                "resp_summary_stream",
                "gpt-test",
                output.clone(),
                "Top-level stream summary.",
            )}),
        ),
    ];
    let server = MockServer::start(vec![Reply::sse(frames)]).await;
    let provider_id = "openai-summary-stream";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut stream = provider
        .stream(
            &scope,
            &request(
                provider_id,
                vec![DialogMessage::user("Answer briefly", 1)],
                tools(),
            ),
        )
        .await
        .expect("start OpenAI Responses stream with a terminal reasoning summary");

    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("OpenAI summary stream event"));
    }
    assert_eq!(events.len(), 2);
    assert_eq!(
        events[0],
        LlmStreamEvent::TextDelta("Stream answer.".to_string())
    );
    assert!(!events
        .iter()
        .any(|event| matches!(event, LlmStreamEvent::ThinkingDelta(_))));
    let LlmStreamEvent::Completed(response) = &events[1] else {
        panic!("expected OpenAI Responses terminal, got {:?}", events[1]);
    };
    assert_eq!(response.message.content, "Stream answer.");
    assert_eq!(response.finish_reason, FinishReason::Stop);
    assert_eq!(
        response.extra["thinking"],
        json!("Top-level stream summary.")
    );
}

#[tokio::test]
async fn openai_complete_excludes_only_exact_terminal_reasoning_summary_modes() {
    let cases = [
        ("auto", None),
        ("concise", None),
        ("detailed", None),
        ("AUTO", Some("AUTO")),
        ("Detailed", Some("Detailed")),
        (" detailed", Some(" detailed")),
        ("auto ", Some("auto ")),
    ];
    let output = vec![json!({
        "id": "msg_summary_table",
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "Table answer."}],
    })];
    let replies = cases
        .iter()
        .enumerate()
        .map(|(index, (summary, _))| {
            Reply::json(terminal_with_reasoning_summary(
                &format!("resp_summary_case_{index}"),
                "gpt-test",
                output.clone(),
                summary,
            ))
        })
        .collect();
    let server = MockServer::start(replies).await;
    let provider_id = "openai-summary-modes";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    for (summary, expected) in cases {
        let response = provider
            .complete(
                &scope,
                &request(
                    provider_id,
                    vec![DialogMessage::user("Answer briefly", 1)],
                    tools(),
                ),
            )
            .await
            .expect("complete OpenAI Responses request for a summary-mode terminal");
        assert_eq!(response.message.content, "Table answer.");
        assert_eq!(response.finish_reason, FinishReason::Stop);
        match expected {
            Some(expected) => assert_eq!(
                response.extra["thinking"],
                json!(expected),
                "summary '{summary}' must relay unchanged"
            ),
            None => assert!(
                !response.extra.contains_key("thinking"),
                "summary mode '{summary}' must not relay as readable thinking"
            ),
        }
    }
    assert_eq!(server.request_count(), cases.len());
}

#[tokio::test]
async fn openai_complete_prefers_output_item_summary_text_over_terminal_fallback() {
    let modes = ["auto", "concise", "detailed"];
    let replies = modes
        .iter()
        .enumerate()
        .map(|(index, mode)| {
            let output = vec![
                json!({
                    "id": "rs_summary_literal",
                    "type": "reasoning",
                    "status": "completed",
                    "summary": [{"type": "summary_text", "text": mode}],
                }),
                json!({
                    "id": "msg_summary_literal",
                    "type": "message",
                    "status": "completed",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "Literal answer."}],
                }),
            ];
            Reply::json(terminal_with_reasoning_summary(
                &format!("resp_summary_literal_{index}"),
                "gpt-test",
                output,
                "Top-level fallback must lose.",
            ))
        })
        .collect();
    let server = MockServer::start(replies).await;
    let provider_id = "openai-summary-literal";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    for mode in modes {
        let response = provider
            .complete(
                &scope,
                &request(
                    provider_id,
                    vec![DialogMessage::user("Answer literally", 1)],
                    tools(),
                ),
            )
            .await
            .expect("complete OpenAI Responses request with an output-item summary");
        assert_eq!(response.message.content, "Literal answer.");
        assert_eq!(
            response.extra["thinking"],
            json!(mode),
            "explicit output-item summary text '{mode}' must relay unchanged"
        );
    }
    assert_eq!(server.request_count(), modes.len());
}

#[tokio::test]
async fn openai_sse_excludes_terminal_reasoning_summary_modes() {
    let output = vec![json!({
        "id": "msg_stream_mode",
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "Mode stream answer."}],
    })];
    for (index, mode) in ["auto", "concise", "detailed"].into_iter().enumerate() {
        let frames = vec![
            frame(
                "response.created",
                json!({"response": {
                    "id": format!("resp_summary_mode_stream_{index}"),
                    "model": "gpt-test",
                    "status": "in_progress",
                    "output": [],
                }}),
            ),
            frame(
                "response.output_item.added",
                json!({
                    "output_index": 0,
                    "item": {
                        "id": "msg_stream_mode",
                        "type": "message",
                        "status": "in_progress",
                        "role": "assistant",
                        "content": [],
                    },
                }),
            ),
            frame(
                "response.output_text.delta",
                json!({
                    "item_id": "msg_stream_mode",
                    "output_index": 0,
                    "content_index": 0,
                    "delta": "Mode stream answer.",
                }),
            ),
            frame(
                "response.output_text.done",
                json!({
                    "item_id": "msg_stream_mode",
                    "output_index": 0,
                    "content_index": 0,
                    "text": "Mode stream answer.",
                }),
            ),
            frame(
                "response.output_item.done",
                json!({"output_index": 0, "item": output[0].clone()}),
            ),
            frame(
                "response.completed",
                json!({"response": terminal_with_reasoning_summary(
                    &format!("resp_summary_mode_stream_{index}"),
                    "gpt-test",
                    output.clone(),
                    mode,
                )}),
            ),
        ];
        let server = MockServer::start(vec![Reply::sse(frames)]).await;
        let provider_id = format!("openai-summary-mode-stream-{index}");
        let provider = provider(&server, &provider_id, ResponsesDialect::Openai);
        let scope = Scope::new_root(ConfigDocument::new());
        let mut stream = provider
            .stream(
                &scope,
                &request(
                    &provider_id,
                    vec![DialogMessage::user("Answer briefly", 1)],
                    tools(),
                ),
            )
            .await
            .expect("start OpenAI Responses stream for a summary-mode terminal");
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event.expect("OpenAI summary-mode stream event"));
        }
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[0],
            LlmStreamEvent::TextDelta("Mode stream answer.".to_string())
        );
        let LlmStreamEvent::Completed(response) = &events[1] else {
            panic!("expected OpenAI Responses terminal, got {:?}", events[1]);
        };
        assert!(
            !response.extra.contains_key("thinking"),
            "summary mode '{mode}' must not relay as readable thinking"
        );
    }
}

#[tokio::test]
async fn openai_sse_preserves_literal_detailed_summary_deltas() {
    let reasoning_item = json!({
        "id": "rs_summary_delta",
        "type": "reasoning",
        "status": "completed",
        "summary": [{"type": "summary_text", "text": "detailed"}],
    });
    let message_item = json!({
        "id": "msg_summary_delta",
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "Literal answer."}],
    });
    let frames = vec![
        frame(
            "response.created",
            json!({"response": {
                "id": "resp_summary_delta",
                "model": "gpt-test",
                "status": "in_progress",
                "output": [],
            }}),
        ),
        frame(
            "response.output_item.added",
            json!({
                "output_index": 0,
                "item": {
                    "id": "rs_summary_delta",
                    "type": "reasoning",
                    "status": "in_progress",
                    "summary": [],
                },
            }),
        ),
        frame(
            "response.reasoning_summary_text.delta",
            json!({
                "item_id": "rs_summary_delta",
                "output_index": 0,
                "summary_index": 0,
                "delta": "detailed",
            }),
        ),
        frame(
            "response.reasoning_summary_text.done",
            json!({
                "item_id": "rs_summary_delta",
                "output_index": 0,
                "summary_index": 0,
                "text": "detailed",
            }),
        ),
        frame(
            "response.output_item.done",
            json!({"output_index": 0, "item": reasoning_item.clone()}),
        ),
        frame(
            "response.output_item.added",
            json!({
                "output_index": 1,
                "item": {
                    "id": "msg_summary_delta",
                    "type": "message",
                    "status": "in_progress",
                    "role": "assistant",
                    "content": [],
                },
            }),
        ),
        frame(
            "response.output_text.delta",
            json!({
                "item_id": "msg_summary_delta",
                "output_index": 1,
                "content_index": 0,
                "delta": "Literal answer.",
            }),
        ),
        frame(
            "response.output_text.done",
            json!({
                "item_id": "msg_summary_delta",
                "output_index": 1,
                "content_index": 0,
                "text": "Literal answer.",
            }),
        ),
        frame(
            "response.output_item.done",
            json!({"output_index": 1, "item": message_item.clone()}),
        ),
        frame(
            "response.completed",
            json!({"response": terminal_with_reasoning_summary(
                "resp_summary_delta",
                "gpt-test",
                vec![reasoning_item, message_item],
                "concise",
            )}),
        ),
    ];
    let server = MockServer::start(vec![Reply::sse(frames)]).await;
    let provider_id = "openai-summary-delta";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut stream = provider
        .stream(
            &scope,
            &request(
                provider_id,
                vec![DialogMessage::user("Answer literally", 1)],
                tools(),
            ),
        )
        .await
        .expect("start OpenAI Responses stream with literal summary deltas");
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("OpenAI literal summary stream event"));
    }
    assert_eq!(events.len(), 3);
    assert_eq!(events[0], LlmStreamEvent::ThinkingDelta("detailed".to_string()));
    assert_eq!(events[1], LlmStreamEvent::TextDelta("Literal answer.".to_string()));
    let LlmStreamEvent::Completed(response) = &events[2] else {
        panic!("expected OpenAI Responses terminal, got {:?}", events[2]);
    };
    assert_eq!(response.message.content, "Literal answer.");
    assert_eq!(response.extra["thinking"], json!("detailed"));
}

#[tokio::test]
async fn rejects_changed_function_identity_and_conflicting_done_items() {
    let original_added = function_call_item(
        "fc_identity",
        "call_identity",
        "read_file",
        Some(""),
        "in_progress",
    );
    let original_done = function_call_item(
        "fc_identity",
        "call_identity",
        "read_file",
        Some("{}"),
        "completed",
    );
    let changed_call_id = function_call_item(
        "fc_identity",
        "call_changed",
        "read_file",
        Some("{}"),
        "completed",
    );
    let changed_name = function_call_item(
        "fc_identity",
        "call_identity",
        "write_file",
        Some("{}"),
        "completed",
    );
    let changed_item_id = function_call_item(
        "fc_changed",
        "call_identity",
        "read_file",
        Some("{}"),
        "completed",
    );
    let first_done = function_call_item(
        "fc_identity",
        "call_identity",
        "read_file",
        Some("{\"path\":\"a\"}"),
        "completed",
    );
    let second_done = function_call_item(
        "fc_identity",
        "call_identity",
        "read_file",
        Some("{\"path\":\"b\"}"),
        "completed",
    );
    let scenarios = vec![
        (
            "call_id changed at done",
            original_added.clone(),
            vec![changed_call_id.clone()],
            changed_call_id.clone(),
        ),
        (
            "name changed at done",
            original_added.clone(),
            vec![changed_name.clone()],
            changed_name.clone(),
        ),
        (
            "item id changed at done",
            original_added.clone(),
            vec![changed_item_id.clone()],
            changed_item_id.clone(),
        ),
        (
            "call_id changed at terminal",
            original_added.clone(),
            vec![original_done.clone()],
            changed_call_id,
        ),
        (
            "name changed at terminal",
            original_added.clone(),
            vec![original_done.clone()],
            changed_name,
        ),
        (
            "item id changed at terminal",
            original_added.clone(),
            vec![original_done.clone()],
            changed_item_id,
        ),
        (
            "terminal arguments changed without argument events",
            original_added.clone(),
            vec![first_done.clone()],
            second_done.clone(),
        ),
        (
            "duplicate done conflicted",
            original_added,
            vec![first_done, second_done.clone()],
            second_done,
        ),
    ];

    for (case, added, done_items, terminal_item) in scenarios {
        let mut frames = vec![frame(
            "response.output_item.added",
            json!({"output_index": 0, "item": added}),
        )];
        frames.extend(done_items.into_iter().map(|item| {
            frame(
                "response.output_item.done",
                json!({"output_index": 0, "item": item}),
            )
        }));
        frames.push(frame(
            "response.completed",
            json!({"response": terminal_response("resp_identity", "gpt-test", vec![terminal_item])}),
        ));
        let server = MockServer::start(vec![Reply::sse(frames)]).await;
        let provider_id = "openai-identity";
        let provider = provider(&server, provider_id, ResponsesDialect::Openai);
        let scope = Scope::new_root(ConfigDocument::new());
        let mut stream = provider
            .stream(
                &scope,
                &request(
                    provider_id,
                    vec![DialogMessage::user("Read the file", 1)],
                    tools(),
                ),
            )
            .await
            .expect("start function identity stream");
        let mut saw_error = false;
        let mut saw_completed = false;
        while let Some(event) = stream.next().await {
            match event {
                Err(_) => saw_error = true,
                Ok(LlmStreamEvent::Completed(_)) => saw_completed = true,
                Ok(_) => {}
            }
        }
        assert!(saw_error, "case {case} should fail");
        assert!(!saw_completed, "case {case} must not commit a call");
    }
}

fn automatic_native_output(dialect: ResponsesDialect) -> Vec<Value> {
    let reasoning = match dialect {
        ResponsesDialect::Openai => json!({
            "id": "rs_auto",
            "type": "reasoning",
            "status": "completed",
            "summary": [{"type": "summary_text", "text": "Inspect the file."}],
            "content": [{"type": "reasoning_text", "text": "I should inspect it."}],
            "encrypted_content": "encrypted-native-canary",
        }),
        ResponsesDialect::Deepseek => json!({
            "id": "rs_auto",
            "type": "reasoning",
            "status": "completed",
            "content": [{"type": "reasoning_text", "text": "I should inspect it."}],
        }),
    };
    vec![
        reasoning,
        json!({
            "id": "msg_auto",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "I will inspect the file."}],
        }),
        function_call_item(
            "fc_auto",
            "call_auto",
            "read_file",
            Some("{\"path\":\"notes.txt\"}"),
            "completed",
        ),
    ]
}

fn automatic_native_sse_frames(
    dialect: ResponsesDialect,
    response_id: &str,
    model: &str,
    output: &[Value],
) -> Vec<String> {
    let reasoning_id = output[0]["id"].as_str().expect("reasoning item ID");
    let message_id = output[1]["id"].as_str().expect("message item ID");
    let function_id = output[2]["id"].as_str().expect("function item ID");
    let call_id = output[2]["call_id"].as_str().expect("function call ID");
    let function_name = output[2]["name"].as_str().expect("function name");
    let arguments = output[2]["arguments"]
        .as_str()
        .expect("function arguments");
    let mut sequence_number = 0;
    let mut event = |kind: &str, mut value: Value| {
        if dialect == ResponsesDialect::Deepseek {
            value["sequence_number"] = json!(sequence_number);
            sequence_number += 1;
        }
        frame(kind, value)
    };

    vec![
        event(
            "response.created",
            json!({"response": {
                "id": response_id,
                "model": model,
                "status": "in_progress",
                "output": [],
            }}),
        ),
        event(
            "response.output_item.added",
            json!({"output_index": 0, "item": {
                "id": reasoning_id,
                "type": "reasoning",
                "status": "in_progress",
            }}),
        ),
        event(
            "response.reasoning_text.delta",
            json!({
                "item_id": reasoning_id,
                "output_index": 0,
                "content_index": 0,
                "delta": "I should inspect it.",
            }),
        ),
        event(
            "response.reasoning_text.done",
            json!({
                "item_id": reasoning_id,
                "output_index": 0,
                "content_index": 0,
                "text": "I should inspect it.",
            }),
        ),
        event(
            "response.output_item.done",
            json!({"output_index": 0, "item": output[0].clone()}),
        ),
        event(
            "response.output_item.added",
            json!({"output_index": 1, "item": {
                "id": message_id,
                "type": "message",
                "status": "in_progress",
                "role": "assistant",
                "content": [],
            }}),
        ),
        event(
            "response.output_text.delta",
            json!({
                "item_id": message_id,
                "output_index": 1,
                "content_index": 0,
                "delta": "I will inspect the file.",
            }),
        ),
        event(
            "response.output_text.done",
            json!({
                "item_id": message_id,
                "output_index": 1,
                "content_index": 0,
                "text": "I will inspect the file.",
            }),
        ),
        event(
            "response.output_item.done",
            json!({"output_index": 1, "item": output[1].clone()}),
        ),
        event(
            "response.output_item.added",
            json!({"output_index": 2, "item": {
                "id": function_id,
                "type": "function_call",
                "status": "in_progress",
                "call_id": call_id,
                "name": function_name,
                "arguments": "",
            }}),
        ),
        event(
            "response.function_call_arguments.delta",
            json!({
                "item_id": function_id,
                "output_index": 2,
                "delta": "{\"path\":",
            }),
        ),
        event(
            "response.function_call_arguments.delta",
            json!({
                "item_id": function_id,
                "output_index": 2,
                "delta": "\"notes.txt\"}",
            }),
        ),
        event(
            "response.function_call_arguments.done",
            json!({
                "item_id": function_id,
                "output_index": 2,
                "arguments": arguments,
            }),
        ),
        event(
            "response.output_item.done",
            json!({"output_index": 2, "item": output[2].clone()}),
        ),
        event(
            "response.completed",
            json!({"response": terminal_response(response_id, model, output.to_vec())}),
        ),
    ]
}

#[tokio::test]
async fn automatically_scoped_responses_bind_and_replay_reasoning_tool_calls() {
    use sha2::{Digest, Sha256};

    const CREDENTIAL: &str = "automatic-native-scope-secret-canary";
    let direct_credential_hash = format!("{:x}", Sha256::digest(CREDENTIAL.as_bytes()));

    for (dialect, provider_id, model, expected_native_dialect) in [
        (
            ResponsesDialect::Openai,
            "neneai-custom",
            "neneai-reasoning-model",
            NativeContinuationDialect::OpenaiResponses,
        ),
        (
            ResponsesDialect::Deepseek,
            "deepseek-custom",
            "deepseek-reasoning-model",
            NativeContinuationDialect::DeepseekResponses,
        ),
    ] {
        for streaming in [false, true] {
            let response_id = "resp_auto_initial";
            let output = automatic_native_output(dialect);
            let plain_output = vec![function_call_item(
                "fc_plain_auto",
                "call_plain_auto",
                "read_file",
                None,
                "completed",
            )];
            let initial_reply = if streaming {
                Reply::sse(automatic_native_sse_frames(
                    dialect,
                    response_id,
                    model,
                    &output,
                ))
            } else {
                Reply::json(terminal_response(response_id, model, output.clone()))
            };
            let server = MockServer::start(vec![
                initial_reply,
                Reply::json(terminal_response(
                    "resp_auto_followup",
                    model,
                    vec![json!({
                        "id": "msg_auto_followup",
                        "type": "message",
                        "status": "completed",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "The file is ready."}],
                    })],
                )),
                Reply::json(terminal_response(
                    "resp_plain_auto",
                    model,
                    plain_output,
                )),
            ])
            .await;

            let base_url = match dialect {
                ResponsesDialect::Openai => format!("{}/v1", server.base_url()),
                ResponsesDialect::Deepseek => server.base_url(),
            };
            let mut provider_settings = settings(&base_url);
            provider_settings.native_context_scope = None;
            provider_settings.api_key = Some(ApiKeySource::Secret(
                secrecy::SecretString::from(CREDENTIAL.to_string()),
            ));
            let provider = ResponsesProvider::new(
                provider_id,
                provider_settings,
                dialect,
                Arc::new(MapEnv::default()),
            )
            .expect("build automatically scoped Responses provider");
            let capability = provider
                .native_continuation()
                .expect("supported Responses dialect advertises automatic continuation");
            assert_eq!(capability.dialect, expected_native_dialect);
            let scope = Scope::new_root(ConfigDocument::new());
            let mut initial_request = request(
                provider_id,
                vec![DialogMessage::user("Use a tool", 1)],
                tools(),
            );
            initial_request.model = model.to_string();

            let first = if streaming {
                let mut stream = provider
                    .stream(&scope, &initial_request)
                    .await
                    .expect("start automatically scoped Responses stream");
                let mut thinking = String::new();
                let mut text = String::new();
                let mut completed = None;
                while let Some(event) = stream.next().await {
                    match event.expect("automatic Responses stream event") {
                        LlmStreamEvent::ThinkingDelta(delta) => thinking.push_str(&delta),
                        LlmStreamEvent::TextDelta(delta) => text.push_str(&delta),
                        LlmStreamEvent::Completed(response) => {
                            assert!(completed.replace(response).is_none());
                        }
                    }
                }
                assert_eq!(thinking, "I should inspect it.");
                assert_eq!(text, "I will inspect the file.");
                completed.expect("automatic Responses stream completes")
            } else {
                provider
                    .complete(&scope, &initial_request)
                    .await
                    .expect("complete automatically scoped Responses request")
            };
            assert_eq!(first.message.content, "I will inspect the file.");
            assert_eq!(first.finish_reason, FinishReason::ToolCalls);
            assert_eq!(first.message.tool_calls.len(), 1);
            assert_eq!(first.message.tool_calls[0].id, "call_auto");
            assert_eq!(first.message.tool_calls[0].name, "read_file");
            assert_eq!(
                first.message.tool_calls[0].arguments["path"],
                json!("notes.txt")
            );

            let continuation: ProviderContinuation = serde_json::from_value(
                first.message.extra[PROVIDER_CONTINUATION_KEY].clone(),
            )
            .expect("automatic native continuation envelope");
            assert_eq!(continuation.version, 1);
            assert_eq!(continuation.provider, provider_id);
            assert_eq!(continuation.model, model);
            assert_eq!(continuation.dialect, expected_native_dialect);
            assert_eq!(continuation.scope, capability.scope);
            assert_eq!(continuation.payload, json!(output.clone()));
            assert!(!continuation.scope.contains(CREDENTIAL));
            assert!(!continuation.scope.contains(&direct_credential_hash));
            assert_ne!(continuation.scope, continuation.prefix);

            let tool_result = DialogMessage::tool_result(
                &ToolCallResult {
                    call_id: "call_auto".to_string(),
                    name: "read_file".to_string(),
                    output: "notes contents".to_string(),
                    is_error: false,
                    truncated: false,
                    images: Vec::new(),
                },
                3,
            );
            let mut followup_request = request(
                provider_id,
                vec![
                    DialogMessage::user("Use a tool", 1),
                    first.message.clone(),
                    tool_result,
                    DialogMessage::user("Summarize it", 4),
                ],
                tools(),
            );
            followup_request.model = model.to_string();
            let followup = provider
                .complete(&scope, &followup_request)
                .await
                .expect("replay automatic native continuation with paired tool result");
            assert_eq!(followup.message.content, "The file is ready.");

            let mut ordinary_request = request(
                provider_id,
                vec![DialogMessage::user("Use an ordinary tool call", 5)],
                tools(),
            );
            ordinary_request.model = model.to_string();
            let ordinary = provider
                .complete(&scope, &ordinary_request)
                .await
                .expect("ordinary tool calls remain valid without an explicit scope");
            assert_eq!(ordinary.message.tool_calls.len(), 1);
            assert_eq!(ordinary.message.tool_calls[0].id, "call_plain_auto");
            assert!(ordinary.message.tool_calls[0].arguments.is_empty());

            let requests = server.requests();
            assert_eq!(requests.len(), 3);
            assert_eq!(requests[0].method, "POST");
            assert_eq!(
                requests[0].path,
                if dialect == ResponsesDialect::Openai {
                    "/v1/responses"
                } else {
                    "/responses"
                }
            );
            assert_eq!(
                requests[0].header("authorization"),
                Some("Bearer automatic-native-scope-secret-canary")
            );
            assert_eq!(
                requests[0].json()["model"],
                json!(model),
                "streaming: {streaming}, provider: {provider_id}"
            );
            assert_eq!(requests[1].json()["model"], json!(model));
            assert_eq!(requests[2].json()["model"], json!(model));
            assert_eq!(
                requests[1].json()["input"],
                json!([
                    {"role": "user", "content": "Use a tool"},
                    output[0].clone(),
                    output[1].clone(),
                    output[2].clone(),
                    {
                        "type": "function_call_output",
                        "call_id": "call_auto",
                        "output": "notes contents",
                    },
                    {"role": "user", "content": "Summarize it"},
                ]),
                "streaming: {streaming}, provider: {provider_id}"
            );
        }
    }
}

#[tokio::test]
async fn completed_missing_arguments_follow_approved_responses_default() {
    let provider_id = "openai-missing-arguments";
    let output = vec![function_call_item(
        "fc_missing_args",
        "call_missing_args",
        "read_file",
        None,
        "completed",
    )];
    let server = MockServer::start(vec![Reply::json(terminal_response(
        "resp_missing_args",
        "gpt-test",
        output,
    ))])
    .await;
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let response = provider
        .complete(
            &scope,
            &request(
                provider_id,
                vec![DialogMessage::user("Use the tool", 1)],
                tools(),
            ),
        )
        .await
        .expect("missing Responses arguments map to an empty object per LLM-API-03");
    assert_eq!(response.message.tool_calls.len(), 1);
    assert!(response.message.tool_calls[0].arguments.is_empty());
    assert!(server.requests()[0].json().get("reasoning").is_none());
}

#[tokio::test]
async fn deepseek_sse_preserves_plaintext_output_and_uses_its_terminal() {
    let output = vec![
        json!({
            "id": "rs_deepseek",
            "type": "reasoning",
            "status": "completed",
            "content": [{"type": "reasoning_text", "text": "Plan briefly."}],
        }),
        json!({
            "id": "msg_deepseek",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "DeepSeek answer."}],
        }),
    ];
    let mut sequence_number = 0;
    let mut semantic_frame = |kind: &str, mut value: Value| {
        value["sequence_number"] = json!(sequence_number);
        sequence_number += 1;
        frame(kind, value)
    };
    let mut terminal = terminal_with_reasoning_summary(
        "resp_deepseek_stream",
        "deepseek-flash",
        output.clone(),
        "Top-level OpenAI summary must stay OpenAI-only.",
    );
    terminal["usage"] = json!({
        "input_tokens": 3475,
        "input_tokens_details": {"cached_tokens": 512},
        "output_tokens": 54,
        "cache_write_tokens": 99,
    });
    let frames = vec![
        semantic_frame(
            "response.created",
            json!({"response": {
                "id": "resp_deepseek_stream",
                "model": "deepseek-flash",
                "status": "in_progress",
                "output": [],
            }}),
        ),
        semantic_frame(
            "response.output_item.added",
            json!({
                "output_index": 0,
                "item": {"id": "rs_deepseek", "type": "reasoning", "status": "in_progress"},
            }),
        ),
        semantic_frame(
            "response.reasoning_text.delta",
            json!({
                "item_id": "rs_deepseek",
                "output_index": 0,
                "delta": "Plan briefly.",
            }),
        ),
        semantic_frame(
            "response.reasoning_text.done",
            json!({
                "item_id": "rs_deepseek",
                "output_index": 0,
                "text": "Plan briefly.",
            }),
        ),
        semantic_frame(
            "response.output_item.done",
            json!({"output_index": 0, "item": output[0].clone()}),
        ),
        semantic_frame(
            "response.output_item.added",
            json!({
                "output_index": 1,
                "item": {"id": "msg_deepseek", "type": "message", "status": "in_progress"},
            }),
        ),
        semantic_frame(
            "response.output_text.delta",
            json!({
                "item_id": "msg_deepseek",
                "output_index": 1,
                "delta": "DeepSeek answer.",
            }),
        ),
        semantic_frame(
            "response.output_text.done",
            json!({
                "item_id": "msg_deepseek",
                "output_index": 1,
                "text": "DeepSeek answer.",
            }),
        ),
        semantic_frame(
            "response.output_item.done",
            json!({"output_index": 1, "item": output[1].clone()}),
        ),
        semantic_frame(
            "response.completed",
            json!({"response": terminal.clone()}),
        ),
    ];
    let server = MockServer::start(vec![Reply::sse(frames), Reply::json(terminal)]).await;
    let provider_id = "deepseek-primary";
    let provider = provider(&server, provider_id, ResponsesDialect::Deepseek);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut request = request(
        provider_id,
        vec![DialogMessage::user("Answer carefully", 1)],
        tools(),
    );
    request.model = "deepseek-flash".to_string();
    request.thinking_level = Some(ThinkingLevel::Xhigh);
    let mut stream = provider
        .stream(&scope, &request)
        .await
        .expect("start DeepSeek Responses stream");

    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("DeepSeek Responses stream event"));
    }
    assert_eq!(events.len(), 3);
    assert_eq!(events[0], LlmStreamEvent::ThinkingDelta("Plan briefly.".to_string()));
    assert_eq!(events[1], LlmStreamEvent::TextDelta("DeepSeek answer.".to_string()));
    let LlmStreamEvent::Completed(response) = &events[2] else {
        panic!("expected DeepSeek Responses terminal, got {:?}", events[2]);
    };
    assert_eq!(response.message.content, "DeepSeek answer.");
    assert_eq!(response.message.extra[PROVIDER_CONTINUATION_KEY]["payload"], json!(output.clone()));
    assert_eq!(response.extra["thinking"], json!("Plan briefly."));
    assert_eq!(response.extra["id"], json!("resp_deepseek_stream"));
    assert_eq!(response.usage.input_tokens, 3475);
    assert_eq!(response.usage.output_tokens, 54);
    assert_eq!(response.usage.measured.input_tokens, Some(3475));
    assert_eq!(response.usage.measured.output_tokens, Some(54));
    assert_eq!(response.usage.measured.cache_read_input_tokens, Some(512));
    assert_eq!(response.usage.measured.cache_write_input_tokens, None);

    let body = server.requests()[0].json();
    assert_eq!(body["stream"], json!(true));
    assert!(body.get("store").is_none());
    assert!(body.get("previous_response_id").is_none());
    assert!(body.get("include").is_none());
    assert_eq!(body["tools"][0]["type"], json!("function"));
    assert!(body["tools"][0].get("function").is_none());
    assert_eq!(body["reasoning"]["effort"], json!("max"));
    assert!(body["reasoning"].get("summary").is_none());
    assert_eq!(server.requests()[0].path, "/responses");
    let complete = provider
        .complete(&scope, &request)
        .await
        .expect("complete DeepSeek Responses request");
    assert_eq!(complete.usage.input_tokens, 3475);
    assert_eq!(complete.usage.output_tokens, 54);
    assert_eq!(complete.usage.measured.input_tokens, Some(3475));
    assert_eq!(complete.usage.measured.output_tokens, Some(54));
    assert_eq!(complete.usage.measured.cache_read_input_tokens, Some(512));
    assert_eq!(complete.usage.measured.cache_write_input_tokens, None);
}

#[tokio::test]
async fn incomplete_failed_and_unterminated_streams_never_commit_tool_calls() {
    let incomplete = json!({
        "id": "resp_incomplete",
        "object": "response",
        "status": "incomplete",
        "model": "gpt-test",
        "incomplete_details": {"reason": "max_output_tokens"},
        "output": [{
            "id": "fc_partial",
            "type": "function_call",
            "status": "incomplete",
            "call_id": "call_partial",
            "name": "read_file",
            "arguments": null,
        }],
        "usage": {"input_tokens": 5, "output_tokens": 64},
    });

    let incomplete_frames = vec![
        frame(
            "response.output_item.added",
            json!({
                "output_index": 0,
                "item": {
                    "id": "fc_partial",
                    "type": "function_call",
                    "status": "in_progress",
                    "call_id": "call_partial",
                    "name": "read_file",
                    "arguments": "",
                },
            }),
        ),
        frame(
            "response.output_item.done",
            json!({"output_index": 0, "item": incomplete["output"][0].clone()}),
        ),
        frame("response.incomplete", json!({"response": incomplete.clone()})),
    ];
    let failed = json!({
        "id": "resp_failed",
        "object": "response",
        "status": "failed",
        "model": "gpt-test",
        "output": [],
        "error": {"code": "server_error", "message": "failed"},
    });
    let unterminated_frames = vec![frame(
        "response.output_item.added",
        json!({
            "output_index": 0,
            "item": {
                "id": "fc_unterminated",
                "type": "function_call",
                "status": "in_progress",
                "call_id": "call_unterminated",
                "name": "read_file",
                "arguments": "",
            },
        }),
    )];
    let server = MockServer::start(vec![
        Reply::sse(incomplete_frames),
        Reply::sse(vec![frame("response.failed", json!({"response": failed}))]),
        Reply::sse(unterminated_frames),
    ])
    .await;
    let provider_id = "openai-terminals";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut request = request(
        provider_id,
        vec![DialogMessage::user("Use a tool", 1)],
        tools(),
    );
    request.thinking_level = Some(ThinkingLevel::None);

    let mut incomplete_stream = provider
        .stream(&scope, &request)
        .await
        .expect("start incomplete Responses stream");
    let mut incomplete_events = Vec::new();
    while let Some(event) = incomplete_stream.next().await {
        incomplete_events.push(event.expect("incomplete terminal event"));
    }
    assert_eq!(incomplete_events.len(), 1);
    let LlmStreamEvent::Completed(incomplete_response) = &incomplete_events[0] else {
        panic!("expected max-token terminal, got {:?}", incomplete_events[0]);
    };
    assert_eq!(incomplete_response.finish_reason, FinishReason::MaxTokens);
    assert!(incomplete_response.message.tool_calls.is_empty());
    assert!(!incomplete_response.message.extra.contains_key(PROVIDER_CONTINUATION_KEY));

    let mut failed_stream = provider
        .stream(&scope, &request)
        .await
        .expect("start failed Responses stream");
    let mut saw_failed_terminal = false;
    while let Some(event) = failed_stream.next().await {
        match event {
            Err(_) => saw_failed_terminal = true,
            Ok(LlmStreamEvent::Completed(_)) => panic!("failed response was committed"),
            Ok(_) => {}
        }
    }
    assert!(saw_failed_terminal);

    let mut unterminated_stream = provider
        .stream(&scope, &request)
        .await
        .expect("start unterminated Responses stream");
    let mut saw_eof_error = false;
    while let Some(event) = unterminated_stream.next().await {
        match event {
            Err(_) => saw_eof_error = true,
            Ok(LlmStreamEvent::Completed(_)) => panic!("unterminated response was committed"),
            Ok(_) => {}
        }
    }
    assert!(saw_eof_error);

    for recorded in server.requests() {
        assert_eq!(recorded.json()["reasoning"], json!({"effort": "none"}));
    }
}

#[tokio::test]
async fn provider_errors_and_decoder_failures_do_not_echo_payloads() {
    let upstream_detail = "upstream-message-reason-for-gpt-test";
    let failed_detail = "failed-response-reason-for-gpt-test";
    let sse_decoder_secret = "sse-decoder-secret";
    let json_decoder_secret = "json-decoder-secret";
    let argument_decoder_secret = "argument-decoder-secret";
    let malformed_sse = format!(
        "event: response.created\ndata: {{\"secret\":\"{sse_decoder_secret}\", broken}}\n\n"
    );
    let failed_response = json!({
        "id": "resp_failed_secret",
        "object": "response",
        "status": "failed",
        "model": "gpt-test",
        "output": [],
        "error": {"message": format!("{failed_detail}; credential responses-test-key")},
    });
    let invalid_json_reply = Reply::Response {
        status: 200,
        content_type: "application/json",
        body: format!("{{\"secret\":\"{json_decoder_secret}\", broken}}"),
    };
    let invalid_arguments = format!("not-json-{argument_decoder_secret}");
    let invalid_arguments_response = terminal_response(
        "resp_bad_arguments",
        "gpt-test",
        vec![function_call_item(
            "fc_bad_arguments",
            "call_bad_arguments",
            "read_file",
            Some(invalid_arguments.as_str()),
            "completed",
        )],
    );
    let server = MockServer::start(vec![
        Reply::sse(vec![frame("error", json!({
            "message": format!("{upstream_detail}; credential responses-test-key"),
        }))]),
        Reply::sse(vec![malformed_sse]),
        Reply::sse(vec![frame(
            "response.failed",
            json!({"response": failed_response}),
        )]),
        invalid_json_reply,
        Reply::json(invalid_arguments_response),
    ])
    .await;
    let provider_id = "openai-redacted-errors";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let request = request(
        provider_id,
        vec![DialogMessage::user("Read the file", 1)],
        tools(),
    );

    let stream_error = stream_error_text(&provider, &scope, &request).await;
    assert!(stream_error.contains(upstream_detail));
    assert!(stream_error.contains("[REDACTED]"));
    assert!(!stream_error.contains("responses-test-key"));
    let sse_decode_error = stream_error_text(&provider, &scope, &request).await;
    assert!(!sse_decode_error.contains(sse_decoder_secret));
    let failed_error = stream_error_text(&provider, &scope, &request).await;
    assert!(failed_error.contains(failed_detail));
    assert!(failed_error.contains("[REDACTED]"));
    assert!(!failed_error.contains("responses-test-key"));

    let json_decode_error = provider
        .complete(&scope, &request)
        .await
        .expect_err("malformed JSON response must fail");
    assert!(!json_decode_error.to_string().contains(json_decoder_secret));
    let argument_error = provider
        .complete(&scope, &request)
        .await
        .expect_err("malformed function arguments must fail");
    assert!(!argument_error.to_string().contains(argument_decoder_secret));
}

#[tokio::test]
async fn rejects_native_response_authorization_echo_without_leaking_or_completing() {
    let authorization = "Bearer responses-test-key";
    let output = vec![json!({
        "id": "msg_authorization_echo",
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "Safe response."}],
        "vendor_extension": {"authorization_echo": authorization},
    })];
    let response = terminal_response("resp_authorization_echo", "gpt-test", output);
    let server = MockServer::start(vec![
        Reply::json(response.clone()),
        Reply::sse(vec![frame(
            "response.completed",
            json!({"response": response}),
        )]),
    ])
    .await;
    let provider_id = "openai-authorization-echo";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let request = request(
        provider_id,
        vec![DialogMessage::user("Reply safely", 1)],
        tools(),
    );

    let complete_error = provider
        .complete(&scope, &request)
        .await
        .expect_err("native payload echoing Authorization must fail");
    assert!(!complete_error.to_string().contains("responses-test-key"));
    assert!(!complete_error.to_string().contains(authorization));

    let mut saw_stream_error = false;
    let mut saw_completed = false;
    match provider.stream(&scope, &request).await {
        Err(error) => {
            saw_stream_error = true;
            assert!(!error.to_string().contains("responses-test-key"));
            assert!(!error.to_string().contains(authorization));
        }
        Ok(mut stream) => {
            while let Some(event) = stream.next().await {
                match event {
                    Err(error) => {
                        saw_stream_error = true;
                        assert!(!error.to_string().contains("responses-test-key"));
                        assert!(!error.to_string().contains(authorization));
                    }
                    Ok(LlmStreamEvent::Completed(_)) => saw_completed = true,
                    Ok(_) => {}
                }
            }
        }
    }
    assert!(saw_stream_error);
    assert!(!saw_completed);

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests
        .iter()
        .all(|request| request.header("authorization") == Some(authorization)));
}

#[tokio::test]
async fn openai_responses_http_auth_diagnostics_include_allowlisted_details() {
    // Spec: LLM-API-03, LLM-ACC-03
    let safe_tail = "final safe diagnostic detail retained beyond the length limit";
    let safe_context = "Additional non-sensitive diagnostic context remains available. ".repeat(5);
    let message = format!(
        "Safe explanation begins. Literal fixture value is responses-test-key; percent-encoded fixture value is %72esponses%2Dtest%2Dkey; Base64 fixture value is cmVzcG9uc2VzLXRlc3Qta2V5; hexadecimal fixture value is 726573706f6e7365732d746573742d6b6579. Configured request header value is configured. Body request ID is responses-request-id-canary. Response header request ID is responses-header-id-canary. User prompt echo is prompt-echo-canary. Endpoint path is /endpoint-path-canary/v1/responses. Endpoint query components are endpoint-query-name-canary=endpoint-query-value-canary. Quota exhausted for model gpt-test; request ID responses-request-id-canary; trace trace-9d4e2b71. Before terminal control\u{001b}[31mANSI text\u{001b}[0m after terminal control; before line separator\u{2028}after line separator; before bidi control\u{202e}after bidi control. {safe_context}{safe_tail}"
    );
    assert!(message.len() > 256);
    assert!(message.find(safe_tail).is_some_and(|offset| offset > 256));
    let cases = [
        (
            401u16,
            "invalid_api_key",
            "authentication_error",
            "upstream reports invalid or missing credentials",
        ),
        (
            403u16,
            "model_access_denied",
            "permission_error",
            "upstream reports access to the requested model was denied",
        ),
    ];

    for (status, code, error_type, hint) in cases {
        for streaming in [false, true] {
            let provider_id = "openai-diagnostic";
            let response_body = json!({"error": {
                "message": message.as_str(),
                "code": code,
                "type": error_type,
                "request_id": "responses-request-id-canary",
            }});
            assert!(
                serde_json::to_vec(&response_body)
                    .expect("serialize bounded diagnostic fixture")
                    .len()
                    <= 8 * 1024
            );
            let server = MockServer::start(vec![Reply::json_with_headers(
                status,
                response_body,
                vec![(
                    "x-request-id".to_string(),
                    "responses-header-id-canary".to_string(),
                )],
            )])
            .await;
            let provider_settings = settings(&format!(
                "{}/endpoint-path-canary/v1?endpoint-query-name-canary=endpoint-query-value-canary",
                server.base_url()
            ));
            let adapter = ResponsesProvider::new(
                provider_id,
                provider_settings,
                ResponsesDialect::Openai,
                Arc::new(MapEnv::default()),
            )
            .expect("build OpenAI Responses provider");
            let scope = Scope::new_root(ConfigDocument::new());
            let req = request(
                provider_id,
                vec![DialogMessage::user("prompt-echo-canary", 1)],
                tools(),
            );
            let error = if streaming {
                match adapter.stream(&scope, &req).await {
                    Ok(_) => panic!("HTTP failure must prevent opening a stream"),
                    Err(error) => error,
                }
            } else {
                match adapter.complete(&scope, &req).await {
                    Ok(_) => panic!("HTTP failure must prevent completion"),
                    Err(error) => error,
                }
            };
            let text = error.to_string();

            assert!(text.contains(&format!("HTTP {status}")));
            assert!(text.contains(hint));
            assert!(text.contains("upstream message: "));
            assert!(text.contains(&format!("upstream code: {code}")));
            assert!(text.contains(&format!("upstream type: {error_type}")));
            for redacted in [
                "responses-test-key",
                "%72esponses%2Dtest%2Dkey",
                "cmVzcG9uc2VzLXRlc3Qta2V5",
                "726573706f6e7365732d746573742d6b6579",
            ] {
                assert!(
                    !text.contains(redacted),
                    "status {status}, streaming {streaming}: leaked {redacted}"
                );
            }
            for retained in [
                "Safe explanation begins.",
                "Literal fixture value is [REDACTED]",
                "percent-encoded fixture value is [REDACTED]",
                "Base64 fixture value is [REDACTED]",
                "hexadecimal fixture value is [REDACTED]",
                "Configured request header value is configured.",
                "Body request ID is responses-request-id-canary.",
                "Response header request ID is responses-header-id-canary.",
                "User prompt echo is prompt-echo-canary.",
                "Endpoint path is /endpoint-path-canary/v1/responses.",
                "Endpoint query components are endpoint-query-name-canary=endpoint-query-value-canary.",
                "Quota exhausted for model gpt-test; request ID responses-request-id-canary",
                "trace trace-9d4e2b71",
                "Before terminal control",
                "ANSI text",
                "after terminal control",
                "before line separator",
                "after line separator",
                "before bidi control",
                "after bidi control",
                safe_tail,
            ] {
                assert!(
                    text.contains(retained),
                    "status {status}, streaming {streaming}: missing {retained}"
                );
            }
            assert!(text.contains("[REDACTED]"));
            assert!(!text.contains('\u{001b}'));
            assert!(!text.contains('\u{2028}'));
            assert!(!text.contains('\u{202e}'));
            assert!(!text.contains('\n'));
            assert!(!text.contains('\r'));
            assert_eq!(server.requests().len(), 1);
        }
    }
}

#[tokio::test]
async fn openai_responses_http_auth_diagnostics_reject_unsafe_messages() {
    // Spec: LLM-API-03, LLM-ACC-03, CTR-INV-06
    let cases = [
        (
            "non-credential URL is preserved",
            "Contact https://example.invalid/private for details.".to_string(),
            Some("Contact https://example.invalid/private for details."),
            None,
        ),
        (
            "URL userinfo is scrubbed",
            "Contact https://user:pass-canary-77@example.invalid/private for details."
                .to_string(),
            Some("Contact https://[REDACTED]@example.invalid/private for details."),
            Some("pass-canary-77"),
        ),
        (
            "credential assignment",
            "api_key=unexpected-value".to_string(),
            Some("api_key=[REDACTED]"),
            Some("unexpected-value"),
        ),
        ("empty message", String::new(), None, None),
        ("blank message", "   ".to_string(), None, None),
        (
            "unterminated quoted credential fails closed",
            "api_key=\"unterminated-secret-canary".to_string(),
            None,
            Some("unterminated-secret-canary"),
        ),
    ];

    for (case, message, expected_message, sensitive_span) in cases {
        let provider_id = "openai-unsafe-diagnostic";
        let server = MockServer::start(vec![Reply::json_with_headers(
            403,
            json!({"error": {
                "message": message,
                "code": "model_access_denied",
                "type": "permission_error",
            }}),
            Vec::new(),
        )])
        .await;
        let provider = provider(&server, provider_id, ResponsesDialect::Openai);
        let scope = Scope::new_root(ConfigDocument::new());
        let req = request(
            provider_id,
            vec![DialogMessage::user("Read the file", 1)],
            tools(),
        );
        let error = provider
            .complete(&scope, &req)
            .await
            .expect_err("HTTP failure must prevent completion");
        let text = error.to_string();

        assert!(text.contains("HTTP 403"), "case: {case}");
        assert!(text.contains("upstream reports access to the requested model was denied"));
        if let Some(expected_message) = expected_message {
            assert!(
                text.contains(&format!("upstream message: {expected_message}")),
                "case: {case}"
            );
        } else {
            assert!(!text.contains("upstream message:"), "case: {case}");
        }
        if let Some(sensitive_span) = sensitive_span {
            assert!(!text.contains(sensitive_span), "case: {case}");
        }
        assert!(!text.contains("responses-test-key"), "case: {case}");
        assert_eq!(server.requests().len(), 1);
    }
}

#[tokio::test]
async fn responses_http_diagnostics_fall_back_when_redacted_output_exceeds_limit() {
    // 1,100 ESC bytes serialize as 6,600 JSON bytes (< 8 KiB body budget) but render
    // as 8,800 escaped bytes (> 8 KiB output bound), forcing helper None fallback.
    let message = format!("prefix\u{001b}{}suffix", "\u{001b}".repeat(1100));
    for streaming in [false, true] {
        let server = MockServer::start(vec![Reply::json_with_headers(
            403,
            json!({"error": {
                "message": message,
                "code": "model_access_denied",
                "type": "permission_error",
            }}),
            Vec::new(),
        )])
        .await;
        let provider = provider(&server, "openai-budget-fallback", ResponsesDialect::Openai);
        let scope = Scope::new_root(ConfigDocument::new());
        let req = request(
            "openai-budget-fallback",
            vec![DialogMessage::user("Read the file", 1)],
            tools(),
        );
        let error = if streaming {
            match provider.stream(&scope, &req).await {
                Ok(_) => panic!("HTTP failure must prevent opening a stream"),
                Err(error) => error,
            }
        } else {
            provider.complete(&scope, &req).await.expect_err("HTTP failure")
        };
        let rcode_core::CoreError::External { message, .. } = &error else {
            panic!("expected CoreError::External, got {error:?}");
        };
        assert!(message.contains("HTTP 403"));
        assert!(message.contains("upstream reports access to the requested model was denied"));
        assert!(!message.contains("upstream message:"));
        assert!(!message.contains("prefix"));
        assert!(!message.contains('\u{001b}'));
        assert_eq!(server.requests().len(), 1);
    }
}

#[tokio::test]
async fn openai_responses_http_auth_diagnostics_ignore_unrecognized_fields_and_fallback() {
    // Spec: LLM-API-03, LLM-ACC-03
    let provider_id = "openai-unrecognized-diagnostic";
    let safe_message = "The upstream rejected this authentication policy.";
    let server = MockServer::start(vec![Reply::json_with_headers(
        403,
        json!({"error": {
            "message": safe_message,
            "code": "unrecognized-code-canary",
            "type": "unrecognized-type-canary",
            "request_id": "unrecognized-request-id-canary",
        }}),
        Vec::new(),
    )])
    .await;
    let unrecognized_provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let req = request(
        provider_id,
        vec![DialogMessage::user("Read the file", 1)],
        tools(),
    );
    let error = unrecognized_provider
        .complete(&scope, &req)
        .await
        .expect_err("HTTP failure must prevent completion")
        .to_string();
    assert!(error.contains(&format!("upstream message: {safe_message}")));
    assert!(!error.contains("unrecognized-code-canary"));
    assert!(!error.contains("unrecognized-type-canary"));
    assert!(!error.contains("unrecognized-request-id-canary"));

    let incompatible = MockServer::start(vec![Reply::json_with_headers(
        403,
        json!({"error": {
            "message": safe_message,
            "code": "invalid_api_key",
            "type": "authentication_error",
        }}),
        Vec::new(),
    )])
    .await;
    let incompatible_provider = provider(&incompatible, provider_id, ResponsesDialect::Openai);
    let error = incompatible_provider
        .complete(&scope, &req)
        .await
        .expect_err("HTTP failure must prevent completion")
        .to_string();
    assert!(error.contains(&format!("upstream message: {safe_message}")));
    assert!(!error.contains("upstream code:"));
    assert!(!error.contains("upstream type:"));
    assert!(!error.contains("upstream reports"));

    let oversized_padding = "x".repeat(9 * 1024);
    let malformed = format!(
        "{{\"error\":{{\"code\":\"model_access_denied\",\"message\":\"{safe_message}\""
    );
    let oversized = format!(
        "{{\"error\":{{\"code\":\"model_access_denied\",\"message\":\"{safe_message}\",\"padding\":\"{oversized_padding}\"}}}}"
    );
    for body in [malformed, oversized] {
        let server = MockServer::start(vec![Reply::Response {
            status: 403,
            content_type: "application/json",
            body,
        }])
        .await;
        let provider = provider(&server, provider_id, ResponsesDialect::Openai);
        let error = provider
            .complete(&scope, &req)
            .await
            .expect_err("invalid diagnostic body must not create success")
            .to_string();
        assert!(error.contains("HTTP 403"));
        assert!(!error.contains("upstream reports"));
        assert!(!error.contains("upstream message:"));
        assert!(!error.contains("upstream code:"));
        assert_eq!(server.requests().len(), 1);
    }
}

#[tokio::test]
async fn responses_http_failures_include_safe_details_across_modes() {
    // Spec: LLM-API-03, LLM-ACC-03
    let message = "The upstream rejected this account configuration.";
    let cases = [
        (
            ResponsesDialect::Deepseek,
            401u16,
            "invalid_api_key",
            "authentication_error",
            Some("upstream reports invalid or missing credentials"),
            false,
        ),
        (
            ResponsesDialect::Deepseek,
            403u16,
            "model_access_denied",
            "permission_error",
            Some("upstream reports access to the requested model was denied"),
            true,
        ),
        (
            ResponsesDialect::Openai,
            400u16,
            "model_access_denied",
            "permission_error",
            None,
            false,
        ),
    ];

    for (dialect, status, code, error_type, hint, streaming) in cases {
        let provider_id = "responses-diagnostic";
        let server = MockServer::start(vec![Reply::json_with_headers(
            status,
            json!({"error": {
                "message": message,
                "code": code,
                "type": error_type,
                "request_id": "other-mode-request-id",
            }}),
            Vec::new(),
        )])
        .await;
        let provider = provider(&server, provider_id, dialect);
        let scope = Scope::new_root(ConfigDocument::new());
        let req = request(
            provider_id,
            vec![DialogMessage::user("Read the file", 1)],
            tools(),
        );
        let error = if streaming {
            match provider.stream(&scope, &req).await {
                Ok(_) => panic!("HTTP failure must prevent opening a stream"),
                Err(error) => error,
            }
        } else {
            match provider.complete(&scope, &req).await {
                Ok(_) => panic!("HTTP failure must prevent completion"),
                Err(error) => error,
            }
        }
        .to_string();

        assert!(error.contains(&format!("HTTP {status}")));
        assert!(error.contains(&format!("upstream message: {message}")));
        if let Some(hint) = hint {
            assert!(error.contains(hint));
        } else {
            assert!(!error.contains("upstream reports"));
        }
        let allowlisted = matches!(status, 401 | 403);
        if allowlisted {
            assert!(error.contains(&format!("upstream code: {code}")));
            assert!(error.contains(&format!("upstream type: {error_type}")));
        } else {
            assert!(!error.contains("upstream code:"));
            assert!(!error.contains("upstream type:"));
        }
        assert!(!error.contains("other-mode-request-id"));
        assert_eq!(server.requests().len(), 1);
    }
}

#[tokio::test]
async fn deepseek_responses_http_failures_use_final_retry_detail_and_fail_closed() {
    let discarded = "discarded-deepseek-retry-message";
    let final_message = "final-deepseek-safe-message";
    for streaming in [false, true] {
        let server = MockServer::start(vec![
            Reply::json_with_headers(
                500,
                json!({"error": {"message": discarded}}),
                Vec::new(),
            ),
            Reply::json_with_headers(
                403,
                json!({"error": {
                    "message": final_message,
                    "code": "model_access_denied",
                    "type": "permission_error",
                    "request_id": "deepseek-body-request-id",
                }}),
                Vec::new(),
            ),
        ])
        .await;
        let provider_id = "deepseek-diagnostic";
        let adapter = provider(&server, provider_id, ResponsesDialect::Deepseek);
        let scope = Scope::new_root(ConfigDocument::new());
        let mut req = request(
            provider_id,
            vec![DialogMessage::user("Read the file", 1)],
            tools(),
        );
        req.max_retries = Some(1);
        let error = if streaming {
            match adapter.stream(&scope, &req).await {
                Ok(_) => panic!("HTTP failure must prevent opening a stream"),
                Err(error) => error,
            }
        } else {
            match adapter.complete(&scope, &req).await {
                Ok(_) => panic!("HTTP failure must prevent completion"),
                Err(error) => error,
            }
        };
        let error = error.to_string();

        assert!(error.contains("HTTP 403"));
        assert!(error.contains("upstream reports access to the requested model was denied"));
        assert!(error.contains(&format!("upstream message: {final_message}")));
        assert!(!error.contains(discarded));
        assert!(error.contains("upstream code: model_access_denied"));
        assert!(error.contains("upstream type: permission_error"));
        assert!(!error.contains("deepseek-body-request-id"));
        assert_eq!(server.requests().len(), 2);

        let unsafe_message = "api_key=unexpected value with words";
        let unsafe_server = MockServer::start(vec![Reply::json_with_headers(
            403,
            json!({"error": {
                "message": unsafe_message,
                "code": "model_access_denied",
                "type": "permission_error",
            }}),
            Vec::new(),
        )])
        .await;
        let unsafe_adapter =
            provider(&unsafe_server, provider_id, ResponsesDialect::Deepseek);
        let mut req = request(
            provider_id,
            vec![DialogMessage::user("Read the file", 1)],
            tools(),
        );
        req.max_retries = Some(0);
        let error = if streaming {
            match unsafe_adapter.stream(&scope, &req).await {
                Ok(_) => panic!("HTTP failure must prevent opening a stream"),
                Err(error) => error,
            }
        } else {
            match unsafe_adapter.complete(&scope, &req).await {
                Ok(_) => panic!("HTTP failure must prevent completion"),
                Err(error) => error,
            }
        };
        let error = error.to_string();
        assert!(error.contains("HTTP 403"));
        assert!(error.contains("upstream reports access to the requested model was denied"));
        assert!(error.contains("upstream message: api_key=[REDACTED] value with words"));
        assert!(!error.contains("unexpected"));
        assert_eq!(unsafe_server.requests().len(), 1);
    }
}

#[tokio::test]
async fn deepseek_responses_http_failures_recognize_top_level_detail_envelope() {
    let detail = "deepseek-top-level-detail-envelope";
    for streaming in [false, true] {
        let server = MockServer::start(vec![Reply::json_with_headers(
            500,
            json!({"detail": detail}),
            Vec::new(),
        )])
        .await;
        let provider_id = "deepseek-detail-diagnostic";
        let adapter = provider(&server, provider_id, ResponsesDialect::Deepseek);
        let scope = Scope::new_root(ConfigDocument::new());
        let req = request(
            provider_id,
            vec![DialogMessage::user("Read the file", 1)],
            tools(),
        );
        let error = if streaming {
            match adapter.stream(&scope, &req).await {
                Ok(_) => panic!("HTTP failure must prevent opening a stream"),
                Err(error) => error,
            }
        } else {
            match adapter.complete(&scope, &req).await {
                Ok(_) => panic!("HTTP failure must prevent completion"),
                Err(error) => error,
            }
        };
        let error = error.to_string();
        assert!(error.contains("HTTP 500"));
        assert!(error.contains(&format!("upstream message: {detail}")));
        assert!(!error.contains("upstream code:"));
        assert!(!error.contains("upstream type:"));
        assert_eq!(server.requests().len(), 1);
    }
}

#[cfg(feature = "openai-compat")]
fn deepseek_cache_config(
    base_url: &str,
    provider_id: &str,
    native_context_scope: Option<&str>,
) -> ConfigDocument {
    let mut providers = HashMap::new();
    providers.insert(
        provider_id.to_string(),
        ProviderEntryConfig {
            kind: "deepseek_responses".to_string(),
            thinking_source: None,
            chat_protocol: None,
            native_context_scope: native_context_scope.map(str::to_string),
            prompt_cache: Some(PromptCacheConfig {
                scope: "deepseek-cache-test".to_string(),
                explicit_writes: true,
            }),
            auto_discover: None,
            models: Vec::new(),
            base_url: Some(base_url.to_string()),
            api_key_env: None,
            api_key: None,
            default_timeout_ms: None,
            default_max_retries: None,
            extra_headers: HashMap::new(),
            native_tool_append: false,
        },
    );
    let mut document = ConfigDocument::new();
    document.insert(
        "llm_providers".to_string(),
        serde_json::to_value(LlmProvidersConfig { providers, ..Default::default() }).expect("serialize provider config"),
    );
    document
}

#[cfg(feature = "openai-compat")]
async fn deepseek_cache_provider(
    server: &MockServer,
    provider_id: &str,
    native_context_scope: Option<&str>,
) -> (Scope, Arc<dyn LlmProvider>) {
    let scope = Scope::new_root(deepseek_cache_config(
        &server.base_url(),
        provider_id,
        native_context_scope,
    ));
    let extension = LlmProvidersExtension::with_env(Arc::new(MapEnv::new(&[(
        "DEEPSEEK_API_KEY",
        "test-deepseek-key",
    )])))
        .expect("construct providers extension");
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("register configured provider");
    let provider = scope
        .service::<ProviderRegistry>()
        .expect("provider registry")
        .get(provider_id)
        .expect("configured DeepSeek Responses provider");
    (scope, provider)
}

#[cfg(feature = "openai-compat")]
#[tokio::test]
async fn deepseek_implicit_candidates_require_a_matching_effective_response_url() {
    let mut response = terminal_response("deepseek-cache-response", "deepseek-chat", Vec::new());
    response["usage"] = json!({
        "input_tokens": 12,
        "output_tokens": 3,
        "input_tokens_details": {"cached_tokens": 4},
    });
    let server = MockServer::start(vec![Reply::json(response.clone())]).await;
    let provider_id = "deepseek-cache-route";
    let (scope, provider) = deepseek_cache_provider(&server, provider_id, None).await;
    let mut req = request(
        provider_id,
        vec![DialogMessage::user("Use the cached prefix", 1)],
        Vec::new(),
    );
    req.model = "deepseek-chat".to_string();
    let result = provider
        .complete_with_cache(
            &scope,
            &req,
            &PromptCacheContext::new(Vec::new(), [7; 32]),
        )
        .await
        .expect("complete DeepSeek response");
    assert_eq!(result.response.usage.measured.cache_read_input_tokens, Some(4));
    assert!(matches!(
        result.candidate.expect("matching route candidate").strategy,
        PromptCacheStrategy::Implicit
    ));
    let body = server.requests()[0].json();
    assert!(body.get("prompt_cache_key").is_none());
    assert!(body.get("prompt_cache_options").is_none());
    assert!(body.get("store").is_none());
    assert!(!body.to_string().contains("prompt_cache_breakpoint"));

    let redirect_target = MockServer::start(vec![Reply::json(response)]).await;
    let redirect = MockServer::start(vec![Reply::json_with_headers(
        307,
        json!({}),
        vec![(
            "Location".to_string(),
            format!("{}/responses", redirect_target.base_url()),
        )],
    )])
    .await;
    let (scope, provider) =
        deepseek_cache_provider(&redirect, provider_id, Some("explicit-cache-redirect")).await;
    let redirected = provider
        .complete_with_cache(
            &scope,
            &req,
            &PromptCacheContext::new(Vec::new(), [8; 32]),
        )
        .await
        .expect("follow ordinary DeepSeek redirect");
    assert!(redirected.candidate.is_none());
    assert_eq!(redirect.request_count(), 1);
    assert_eq!(redirect_target.request_count(), 1);
    assert_eq!(redirect_target.requests()[0].method, "POST");
}

#[cfg(feature = "openai-compat")]
#[tokio::test]
async fn deepseek_incomplete_max_tokens_responses_are_successful_without_candidates() {
    let mut response = terminal_response("deepseek-cache-incomplete", "deepseek-chat", Vec::new());
    response["status"] = json!("incomplete");
    response["incomplete_details"] = json!({"reason": "max_output_tokens"});
    response["usage"] = json!({
        "input_tokens": 12,
        "output_tokens": 64,
        "input_tokens_details": {"cached_tokens": 4},
    });
    let server = MockServer::start(vec![Reply::json(response)]).await;
    let provider_id = "deepseek-cache-incomplete";
    let (scope, provider) = deepseek_cache_provider(&server, provider_id, None).await;
    let mut req = request(
        provider_id,
        vec![DialogMessage::user("Use the cached prefix", 1)],
        Vec::new(),
    );
    req.model = "deepseek-chat".to_string();
    let result = provider
        .complete_with_cache(
            &scope,
            &req,
            &PromptCacheContext::new(Vec::new(), [9; 32]),
        )
        .await
        .expect("max-output-token response remains successful");
    assert_eq!(result.response.finish_reason, FinishReason::MaxTokens);
    assert!(result.candidate.is_none());
}

#[tokio::test]
async fn openai_sse_accepts_one_late_done_sentinel_after_a_valid_terminal() {
    let output = vec![json!({
        "id": "msg_eof_fixture",
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "OpenAI fixture answer."}],
    })];
    let head = vec![
        frame(
            "response.created",
            json!({"response": {
                "id": "resp_eof_fixture",
                "model": "gpt-test",
                "status": "in_progress",
                "output": [],
            }}),
        ),
        frame(
            "response.output_item.added",
            json!({"output_index": 0, "item": {
                "id": "msg_eof_fixture",
                "type": "message",
                "status": "in_progress",
                "role": "assistant",
                "content": [],
            }}),
        ),
        frame(
            "response.output_text.delta",
            json!({
                "item_id": "msg_eof_fixture",
                "output_index": 0,
                "content_index": 0,
                "delta": "OpenAI fixture answer.",
            }),
        ),
    ];
    let terminal = terminal_response("resp_eof_fixture", "gpt-test", output);
    let (release_tail, tail_gate) = oneshot::channel();
    let server = MockServer::start(vec![Reply::sse_staged(
        head,
        vec![(
            tail_gate,
            vec![
                frame("response.completed", json!({"response": terminal})),
                "data: [DONE]\n\n".to_string(),
            ],
        )],
    )])
    .await;
    let provider_id = "openai-eof-fixture";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut stream = provider
        .stream(
            &scope,
            &request(
                provider_id,
                vec![DialogMessage::user("Answer briefly", 1)],
                Vec::new(),
            ),
        )
        .await
        .expect("open Responses stream");
    assert_eq!(
        stream.next().await.expect("progress event").expect("valid progress"),
        LlmStreamEvent::TextDelta("OpenAI fixture answer.".to_string())
    );
    release_tail.send(()).expect("release terminal and sentinel");
    let events = stream.collect::<Vec<_>>().await;
    assert_eq!(events.len(), 1);
    match events.into_iter().next().expect("terminal event").expect("valid stream") {
        LlmStreamEvent::Completed(response) => {
            assert_eq!(response.message.content, "OpenAI fixture answer.")
        }
        other => panic!("expected Completed after EOF, got {other:?}"),
    }
}

#[tokio::test]
async fn openai_sse_yields_progress_before_rejecting_a_malformed_later_tail() {
    let output = vec![json!({
        "id": "msg_malformed_tail",
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "Progress before tail."}],
    })];
    let head = vec![
        frame(
            "response.created",
            json!({"response": {
                "id": "resp_malformed_tail",
                "model": "gpt-test",
                "status": "in_progress",
                "output": [],
            }}),
        ),
        frame(
            "response.output_item.added",
            json!({"output_index": 0, "item": {
                "id": "msg_malformed_tail",
                "type": "message",
                "status": "in_progress",
                "role": "assistant",
                "content": [],
            }}),
        ),
        frame(
            "response.output_text.delta",
            json!({
                "item_id": "msg_malformed_tail",
                "output_index": 0,
                "content_index": 0,
                "delta": "Progress before tail.",
            }),
        ),
    ];
    let terminal = terminal_response("resp_malformed_tail", "gpt-test", output);
    let (release_tail, tail_gate) = oneshot::channel();
    let server = MockServer::start(vec![Reply::sse_staged(
        head,
        vec![(
            tail_gate,
            vec![
                frame("response.completed", json!({"response": terminal})),
                "data: {\"type\":".to_string(),
            ],
        )],
    )])
    .await;
    let provider_id = "openai-malformed-tail";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let mut stream = provider
        .stream(
            &scope,
            &request(
                provider_id,
                vec![DialogMessage::user("Answer briefly", 1)],
                Vec::new(),
            ),
        )
        .await
        .expect("open Responses stream");
    assert_eq!(
        stream.next().await.expect("progress event").expect("valid progress"),
        LlmStreamEvent::TextDelta("Progress before tail.".to_string())
    );
    release_tail.send(()).expect("release malformed terminal tail");
    let events = stream.collect::<Vec<_>>().await;
    assert_eq!(events.len(), 1);
    assert!(events[0].is_err());
    assert!(!events
        .iter()
        .any(|event| matches!(event, Ok(LlmStreamEvent::Completed(_)))));
}

#[tokio::test]
async fn openai_complete_uses_reasoning_text_when_no_summary_exists() {
    let output = vec![
        json!({
            "id": "reasoning_complete_fallback",
            "type": "reasoning",
            "status": "completed",
            "summary": [],
            "content": [{
                "type": "reasoning_text",
                "text": "Complete reasoning-text fallback.",
            }],
            "encrypted_content": "complete-encrypted-reasoning-sentinel",
        }),
        json!({
            "id": "message_complete_fallback",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "Complete answer."}],
        }),
    ];
    let server = MockServer::start(vec![Reply::json(terminal_response(
        "resp_complete_reasoning_fallback",
        "gpt-test",
        output.clone(),
    ))])
    .await;
    let provider_id = "openai-complete-reasoning-fallback";
    let provider = provider(&server, provider_id, ResponsesDialect::Openai);
    let scope = Scope::new_root(ConfigDocument::new());
    let response = provider
        .complete(
            &scope,
            &request(
                provider_id,
                vec![DialogMessage::user("Answer briefly", 1)],
                Vec::new(),
            ),
        )
        .await
        .expect("complete OpenAI Responses request with reasoning-text fallback");

    assert_eq!(response.message.content, "Complete answer.");
    assert_eq!(
        response.extra["thinking"],
        json!("Complete reasoning-text fallback.")
    );
    assert_eq!(
        response.message.extra[PROVIDER_CONTINUATION_KEY]["payload"],
        json!(output),
    );
}

#[tokio::test]
async fn injection_responses_preserve_positional_system_marker_and_capability() {
    let output = || {
        vec![json!({
            "id": "msg_injection",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "ok"}],
        })]
    };
    let server = MockServer::start(vec![
        Reply::json(terminal_response("resp_injection_openai", "gpt-test", output())),
        Reply::json(terminal_response(
            "resp_injection_deepseek",
            "gpt-test",
            output(),
        )),
    ])
    .await;
    let scope = Scope::new_root(ConfigDocument::new());
    for (dialect, provider_id) in [
        (ResponsesDialect::Openai, "openai-injection"),
        (ResponsesDialect::Deepseek, "deepseek-injection"),
    ] {
        let provider = provider(&server, provider_id, dialect);
        assert!(
            provider.positional_system_injection(),
            "{dialect:?} must advertise positional system injection support"
        );
        let mut injection = DialogMessage::system("injected system instruction", 2);
        injection.extra.insert(
            "turn_injection".to_string(),
            json!({"id": "injection-1", "source_id": "cli"}),
        );
        let req = request(
            provider_id,
            vec![
                DialogMessage::user("read the file", 1),
                injection,
                DialogMessage::assistant("prior answer", Vec::new(), 3),
                DialogMessage::user("follow up", 4),
            ],
            Vec::new(),
        );
        provider
            .complete(&scope, &req)
            .await
            .expect("complete positional Responses injection request");
    }
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    for recorded in requests {
        let body = recorded.json();
        assert_eq!(body["instructions"], json!("Follow the instructions."));
        let input = body["input"].as_array().expect("Responses input");
        assert_eq!(
            input[0],
            json!({"role": "user", "content": "read the file"})
        );
        assert_eq!(
            input[1],
            json!({"role": "system", "content": "injected system instruction"})
        );
        assert_eq!(
            input[2],
            json!({"role": "assistant", "content": "prior answer"})
        );
        assert_eq!(input[3], json!({"role": "user", "content": "follow up"}));
        assert!(!body.to_string().contains("turn_injection"));
    }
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
async fn volatile_tail_preserves_positional_input_and_isolates_responses_continuation_prefix() {
    let output = || {
        vec![json!({
            "id": "msg_ok",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "ok"}],
        })]
    };
    let server = MockServer::start(vec![
        Reply::json(terminal_response(
            "resp_volatile_openai",
            "gpt-test",
            output(),
        )),
        Reply::json(terminal_response(
            "resp_volatile_replay_openai",
            "gpt-test",
            output(),
        )),
        Reply::json(terminal_response(
            "resp_volatile_deepseek",
            "gpt-test",
            output(),
        )),
        Reply::json(terminal_response(
            "resp_volatile_replay_deepseek",
            "gpt-test",
            output(),
        )),
    ])
    .await;
    let scope = Scope::new_root(ConfigDocument::new());
    let prior_payload = json!([{
        "id": "msg_prior",
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "Prior answer"}],
    }]);

    for (dialect, provider_id) in [
        (ResponsesDialect::Openai, "openai-volatile"),
        (ResponsesDialect::Deepseek, "deepseek-volatile"),
    ] {
        let provider = provider(&server, provider_id, dialect);
        let native_dialect = match dialect {
            ResponsesDialect::Openai => NativeContinuationDialect::OpenaiResponses,
            ResponsesDialect::Deepseek => NativeContinuationDialect::DeepseekResponses,
        };

        let canonical = request(provider_id, vec![DialogMessage::user("hello", 1)], Vec::new());
        let expected_prefix = continuation_prefix(&canonical, 1);
        let mut with_tail = canonical.clone();
        with_tail
            .messages
            .push(volatile_tail_message(Role::System, "ephemeral schema notice", 2));
        with_tail
            .messages
            .push(volatile_tail_message(Role::User, "ephemeral user reminder", 3));
        let response = provider
            .complete(&scope, &with_tail)
            .await
            .expect("complete request with volatile tail");
        let continuation: ProviderContinuation = serde_json::from_value(
            response.message.extra[PROVIDER_CONTINUATION_KEY].clone(),
        )
        .expect("decode volatile continuation");
        assert_eq!(continuation.prefix, expected_prefix);

        let prior_prefix = continuation_prefix(&canonical, 1);
        let mut prior = DialogMessage::assistant("Prior answer", Vec::new(), 2);
        let continuation = ProviderContinuation {
            version: 1,
            provider: provider_id.to_string(),
            model: "gpt-test".to_string(),
            dialect: native_dialect,
            scope: "responses-test-account".to_string(),
            payload: prior_payload.clone(),
            prefix: prior_prefix,
        };
        prior.extra.insert(
            PROVIDER_CONTINUATION_KEY.to_string(),
            serde_json::to_value(continuation).expect("serialize prior continuation"),
        );
        let replay_canonical = request(
            provider_id,
            vec![DialogMessage::user("hello", 1), prior],
            Vec::new(),
        );
        let expected_replay_prefix = continuation_prefix(&replay_canonical, 2);
        let mut replay_with_tail = replay_canonical.clone();
        replay_with_tail
            .messages
            .push(volatile_tail_message(Role::System, "ephemeral schema notice", 3));
        replay_with_tail
            .messages
            .push(volatile_tail_message(Role::User, "ephemeral user reminder", 4));
        let replay_response = provider
            .complete(&scope, &replay_with_tail)
            .await
            .expect("complete replay request with volatile tail");
        let replay_continuation: ProviderContinuation = serde_json::from_value(
            replay_response.message.extra[PROVIDER_CONTINUATION_KEY].clone(),
        )
        .expect("decode replay volatile continuation");
        assert_eq!(replay_continuation.prefix, expected_replay_prefix);
    }

    let requests = server.requests();
    assert_eq!(requests.len(), 4);
    for (index, recorded) in requests.iter().enumerate() {
        let body = recorded.json();
        assert_eq!(body["instructions"], json!("Follow the instructions."));
        let input = body["input"].as_array().expect("Responses input");
        assert_eq!(input[0], json!({"role": "user", "content": "hello"}));
        if index % 2 == 0 {
            assert_eq!(input.len(), 3);
            assert_eq!(
                input[1],
                json!({"role": "system", "content": "ephemeral schema notice"})
            );
            assert_eq!(
                input[2],
                json!({"role": "user", "content": "ephemeral user reminder"})
            );
        } else {
            assert_eq!(input.len(), 4);
            assert_eq!(input[1], prior_payload[0]);
            assert_eq!(
                input[2],
                json!({"role": "system", "content": "ephemeral schema notice"})
            );
            assert_eq!(
                input[3],
                json!({"role": "user", "content": "ephemeral user reminder"})
            );
        }
        let serialized = body.to_string();
        assert!(!serialized.contains("volatile_tail_v1"));
        assert!(!serialized.contains("provider_continuation"));
    }
}

fn stream_diag_detail() -> String {
    concat!(
        "Quota exhausted for model gpt-test; literal responses-test-key, ",
        "base64 cmVzcG9uc2VzLXRlc3Qta2V5, percent %72esponses%2Dtest%2Dkey, ",
        "hex 726573706f6e7365732d746573742d6b6579; token=stream-inline-token-99; ",
        "login https://alice:userinfo-pass-42@example.invalid/auth; ",
        "see https://docs.example.invalid/errors/429 and /v1/responses; ",
        "request ID req-resp-1234; trace trace-resp-5678; ",
        "ordinary prompt echo \"summarize src/lib.rs\"; ",
        "line1\nline2 \u{001b}[31mred\u{001b}[0m \u{2028}sep"
    )
    .to_string()
}

fn assert_stream_diag_detail(message: &str, prefix: &str) {
    let detail = message
        .strip_prefix(&format!("{prefix}: "))
        .unwrap_or_else(|| panic!("expected fixed prefix {prefix:?} with detail, got {message:?}"));
    for retained in [
        "Quota exhausted for model gpt-test",
        "https://[REDACTED]@example.invalid/auth",
        "token=[REDACTED];",
        "https://docs.example.invalid/errors/429",
        "/v1/responses",
        "request ID req-resp-1234",
        "trace trace-resp-5678",
        "ordinary prompt echo \"summarize src/lib.rs\"",
        "line1\\nline2",
        "\\u{001b}",
        "\\u{2028}",
    ] {
        assert!(detail.contains(retained), "missing {retained:?} in {detail}");
    }
    assert!(detail.contains("[REDACTED]"));
    for leaked in [
        "responses-test-key",
        "cmVzcG9uc2VzLXRlc3Qta2V5",
        "%72esponses%2Dtest%2Dkey",
        "726573706f6e7365732d746573742d6b6579",
        "stream-inline-token-99",
        "userinfo-pass-42",
        "alice:",
    ] {
        assert!(!detail.contains(leaked), "leaked {leaked} in {detail}");
    }
    for control in ['\n', '\r', '\u{001b}', '\u{2028}'] {
        assert!(!detail.contains(control), "raw control {control:?} in {detail}");
    }
}

fn external_message(error: &rcode_core::CoreError) -> &str {
    match error {
        rcode_core::CoreError::External { message, .. } => message,
        other => panic!("expected CoreError::External, got {other:?}"),
    }
}

async fn collect_stream_failure(
    provider: &ResponsesProvider,
    scope: &Scope,
    request: &LlmRequest,
) -> String {
    let mut stream = provider
        .stream(scope, request)
        .await
        .expect("open Responses stream");
    while let Some(event) = stream.next().await {
        match event {
            Ok(LlmStreamEvent::Completed(_)) => {
                panic!("Completed emitted before failure")
            }
            Ok(_) => {}
            Err(error) => {
                let message = external_message(&error).to_string();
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
    panic!("stream ended without failure");
}

fn failed_response_with(error: Value) -> Value {
    json!({
        "id": "resp_diag_failed",
        "object": "response",
        "status": "failed",
        "model": "gpt-test",
        "output": [],
        "error": error,
    })
}

#[tokio::test]
async fn responses_failed_and_error_frames_keep_reason_and_redact_credentials() {
    // Spec: LLM-API-03, LLM-ACC-03
    let detail = stream_diag_detail();
    for (dialect, provider_id) in [
        (ResponsesDialect::Openai, "openai-resp-detail"),
        (ResponsesDialect::Deepseek, "deepseek-resp-detail"),
    ] {
        let scope = Scope::new_root(ConfigDocument::new());
        let req = request(
            provider_id,
            vec![DialogMessage::user("ordinary prompt echo", 1)],
            Vec::new(),
        );
        let stream_prefix = format!("{provider_id} returned a Responses stream error");
        let failed_prefix = format!("{provider_id} Responses response failed");

        let complete_server = MockServer::start(vec![Reply::json(failed_response_with(
            json!({"code": "server_error", "message": detail}),
        ))])
        .await;
        let complete_provider = provider(&complete_server, provider_id, dialect);
        let complete_error = complete_provider
            .complete(&scope, &req)
            .await
            .expect_err("complete response.failed must fail");
        assert_stream_diag_detail(external_message(&complete_error), &failed_prefix);

        let failed_sse = MockServer::start(vec![Reply::sse(vec![frame(
            "response.failed",
            json!({"response": failed_response_with(json!({
                "code": "server_error", "message": detail,
            }))}),
        )])])
        .await;
        let failed_provider = provider(&failed_sse, provider_id, dialect);
        let failed_message = collect_stream_failure(&failed_provider, &scope, &req).await;
        assert_stream_diag_detail(&failed_message, &failed_prefix);

        for payload in [
            json!({"error": {"code": "server_error", "message": detail}}),
            json!({"message": detail}),
        ] {
            let server =
                MockServer::start(vec![Reply::sse(vec![frame("error", payload)])]).await;
            let adapter = provider(&server, provider_id, dialect);
            let message = collect_stream_failure(&adapter, &scope, &req).await;
            assert_stream_diag_detail(&message, &stream_prefix);
            assert_eq!(server.request_count(), 1);
        }
        assert_eq!(complete_server.request_count(), 1);
        assert_eq!(failed_sse.request_count(), 1);
    }
}

#[tokio::test]
async fn responses_failure_frames_without_safe_detail_use_exact_fixed_messages() {
    // Spec: LLM-API-03, LLM-ACC-03
    let oversized_detail = format!("{} responses-test-key", "z".repeat(9 * 1024));
    for (dialect, provider_id) in [
        (ResponsesDialect::Openai, "openai-resp-fixed"),
        (ResponsesDialect::Deepseek, "deepseek-resp-fixed"),
    ] {
        let scope = Scope::new_root(ConfigDocument::new());
        let req = request(
            provider_id,
            vec![DialogMessage::user("hi", 1)],
            Vec::new(),
        );
        let stream_fixed = format!("{provider_id} returned a Responses stream error");
        let failed_fixed = format!("{provider_id} Responses response failed");

        for payload in [
            json!({"error": {"message": "   "}}),
            json!({"error": {"message": 42}}),
            json!({"error": {"message": oversized_detail}}),
        ] {
            let server =
                MockServer::start(vec![Reply::sse(vec![frame("error", payload)])]).await;
            let adapter = provider(&server, provider_id, dialect);
            let message = collect_stream_failure(&adapter, &scope, &req).await;
            assert_eq!(message, stream_fixed);
            assert!(!message.contains("responses-test-key"));
        }

        for failed in [
            failed_response_with(json!({"code": "server_error", "message": "  "})),
            failed_response_with(json!({"code": "server_error", "message": oversized_detail})),
        ] {
            let server = MockServer::start(vec![Reply::sse(vec![frame(
                "response.failed",
                json!({"response": failed}),
            )])])
            .await;
            let adapter = provider(&server, provider_id, dialect);
            let message = collect_stream_failure(&adapter, &scope, &req).await;
            assert_eq!(message, failed_fixed);
            assert!(!message.contains("responses-test-key"));
        }

        let complete_server = MockServer::start(vec![Reply::json(failed_response_with(
            json!({"code": "server_error"}),
        ))])
        .await;
        let complete_provider = provider(&complete_server, provider_id, dialect);
        let complete_error = complete_provider
            .complete(&scope, &req)
            .await
            .expect_err("complete response.failed without message must fail");
        assert_eq!(external_message(&complete_error), failed_fixed);
    }
}

#[tokio::test]
async fn responses_failure_diagnostics_preserve_context_overflow_feedback() {
    // Spec: LLM-API-03, LLM-ACC-03, PROTO-API-05
    use rcode_protocol::{InvocationFailureFeedback, ProviderFailure};
    let detail = "Context window exhausted for model gpt-test (responses-test-key)";
    for payload_kind in ["response.failed", "error"] {
        let server = if payload_kind == "response.failed" {
            MockServer::start(vec![Reply::sse(vec![frame(
                "response.failed",
                json!({"response": failed_response_with(json!({
                    "code": "context_length_exceeded", "message": detail,
                }))}),
            )])])
            .await
        } else {
            MockServer::start(vec![Reply::sse(vec![frame(
                "error",
                json!({"error": {"code": "context_length_exceeded", "message": detail}}),
            )])])
            .await
        };
        let adapter = provider(&server, "openai-overflow-detail", ResponsesDialect::Openai);
        let scope = Scope::new_root(ConfigDocument::new());
        let feedback = Arc::new(InvocationFailureFeedback::default());
        scope.register_service(Arc::clone(&feedback)).unwrap();
        let req = request(
            "openai-overflow-detail",
            vec![DialogMessage::user("hi", 1)],
            Vec::new(),
        );
        let message = collect_stream_failure(&adapter, &scope, &req).await;
        assert_eq!(
            feedback.take(),
            Some(ProviderFailure::ContextOverflow),
            "kind {payload_kind}"
        );
        let prefix = if payload_kind == "response.failed" {
            "openai-overflow-detail Responses response failed"
        } else {
            "openai-overflow-detail returned a Responses stream error"
        };
        assert!(message.starts_with(&format!("{prefix}: Context window exhausted")));
        assert!(message.contains("[REDACTED]"));
        assert!(!message.contains("responses-test-key"));
        assert_eq!(server.request_count(), 1);
    }
}
