//! Deterministic timeout and retry-budget tests for the shared wire transport.
//!
//! Deliberate timing waits use paused Tokio time plus explicit loopback I/O gates; no wall-clock
//! sleeps or global environment/CWD mutation (`LLM-ACC-03`, `CTR-INV-07`). Pauses end before the
//! gated response is awaited, and the loopback server shares the test runtime.
//!
//! Spec: LLM-API-02, LLM-API-03, LLM-ACC-03

#![cfg(feature = "openai-compat")]

mod common;

use common::{MapEnv, MockServer, Reply};
use futures_util::StreamExt;
use rcode_core::{ConfigDocument, CoreError, Scope};
use rcode_llm_providers::{ApiKeySource, EnvSource, OpenAiCompatProvider, ProviderSettings};
use rcode_protocol::{DialogMessage, LlmEventStream, LlmProvider, LlmRequest, LlmStreamEvent};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

const KEY_ENV: &str = "MOCK_CHAT_KEY";
const FAST_TIMEOUT_MS: u64 = 50;
const BODY_TIMEOUT_MS: u64 = 250;
const STREAM_IDLE_TIMEOUT_MS: u64 = 250;
const WAIT_BEFORE_RELEASE_MS: u64 = 200;
const SAFETY_TIMEOUT: Duration = Duration::from_secs(2);

const DIAGNOSTIC_URL_CANARY: &str = "diagnostic-url-canary";
const CONFIGURED_HEADER_CANARY: &str = "configured-header-canary";
const RESPONSE_HEADER_CANARY: &str = "response-header-canary";
const UPSTREAM_MESSAGE_CANARY: &str = "upstream-message-canary";

fn completion() -> Value {
    json!({
        "choices": [{
            "message": {"content": "ok", "tool_calls": []},
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1},
    })
}

fn request(timeout_ms: Option<u64>, max_retries: Option<u32>) -> LlmRequest {
    streaming_request(timeout_ms, None, max_retries)
}

fn streaming_request(
    timeout_ms: Option<u64>,
    streaming_timeout_ms: Option<u64>,
    max_retries: Option<u32>,
) -> LlmRequest {
    LlmRequest {
        provider: "openai_compat".to_string(),
        model: "gpt-test".to_string(),
        thinking_level: None,
        system_prompt: None,
        messages: Vec::new(),
        tools: Vec::new(),
        temperature: None,
        max_tokens: None,
        timeout_ms,
        streaming_timeout_ms,
        max_retries,
        extra: Map::new(),
        native_tool_appends: Vec::new(),
    }
}

fn build_provider(
    server: &MockServer,
    default_timeout_ms: Option<u64>,
    default_max_retries: Option<u32>,
) -> OpenAiCompatProvider {
    let env: Arc<dyn EnvSource> = Arc::new(MapEnv::new(&[(KEY_ENV, "sk-loopback")]));
    OpenAiCompatProvider::new(
        "openai_compat",
        ProviderSettings {
            base_url: format!("{}/v1", server.base_url()),
            chat_protocol: Some("generic".to_string()),
            thinking_source: rcode_llm_providers::ThinkingSource::LiveFirst,
            native_context_scope: None,
            api_key: Some(ApiKeySource::Env(KEY_ENV.to_string())),
            default_timeout_ms,
            default_max_retries,
            extra_headers: HashMap::new(),
            native_tool_append: false,
        },
        env,
    )
    .expect("build OpenAI-compatible Chat provider")
}

fn build_diagnostic_provider(
    server: &MockServer,
    default_timeout_ms: Option<u64>,
    default_max_retries: Option<u32>,
) -> OpenAiCompatProvider {
    let env: Arc<dyn EnvSource> = Arc::new(MapEnv::new(&[(KEY_ENV, "sk-loopback")]));
    let mut extra_headers = HashMap::new();
    extra_headers.insert(
        "x-configured-diagnostic".to_string(),
        CONFIGURED_HEADER_CANARY.to_string(),
    );
    OpenAiCompatProvider::new(
        "openai_compat",
        ProviderSettings {
            base_url: format!(
                "{}/{DIAGNOSTIC_URL_CANARY}/v1?access_token={DIAGNOSTIC_URL_CANARY}",
                server.base_url()
            ),
            chat_protocol: Some("generic".to_string()),
            thinking_source: rcode_llm_providers::ThinkingSource::LiveFirst,
            native_context_scope: None,
            api_key: Some(ApiKeySource::Env(KEY_ENV.to_string())),
            default_timeout_ms,
            default_max_retries,
            extra_headers,
            native_tool_append: false,
        },
        env,
    )
    .expect("build diagnostic OpenAI-compatible Chat provider")
}

fn diagnostic_body(code: Option<&str>, error_type: Option<&str>) -> Value {
    let mut error = Map::new();
    if let Some(code) = code {
        error.insert("code".to_string(), json!(code));
    }
    if let Some(error_type) = error_type {
        error.insert("type".to_string(), json!(error_type));
    }
    error.insert("message".to_string(), json!(UPSTREAM_MESSAGE_CANARY));
    json!({"error": error})
}

fn canary_response_headers() -> Vec<(String, String)> {
    vec![
        (
            "x-error-code".to_string(),
            "response-header-error-code".to_string(),
        ),
        (
            "x-upstream-diagnostic".to_string(),
            RESPONSE_HEADER_CANARY.to_string(),
        ),
    ]
}

fn assert_chat_requests(server: &MockServer, expected_count: usize) {
    let requests = server.requests();
    assert_eq!(requests.len(), expected_count);
    for request in requests {
        assert_eq!(request.method, "POST");
        assert_eq!(request.path, "/v1/chat/completions");
        assert_eq!(request.header("authorization"), Some("Bearer sk-loopback"));
    }
}

fn scope() -> Scope {
    Scope::new_root(ConfigDocument::new())
}

fn frame(content: &str, finish_reason: Option<&str>) -> String {
    let choice = match finish_reason {
        Some(reason) => {
            json!({"index": 0, "delta": {"content": content}, "finish_reason": reason})
        }
        None => json!({"index": 0, "delta": {"content": content}}),
    };
    format!("data: {}\n\n", json!({"choices": [choice]}))
}

fn done() -> String {
    "data: [DONE]\n\n".to_string()
}

fn assert_timeout(error: CoreError, expected_ms: u64) {
    match error {
        CoreError::Timeout { timeout_ms, .. } => assert_eq!(timeout_ms, expected_ms),
        other => panic!("expected CoreError::Timeout, got {other:?}"),
    }
}

fn assert_503(error: CoreError) {
    match error {
        CoreError::External { message, .. } => {
            assert!(message.contains("503"), "unexpected failure: {message}");
        }
        other => panic!("expected CoreError::External, got {other:?}"),
    }
}

fn allowed_status_value(status: u16, value: Option<&str>) -> Option<&str> {
    value.filter(|value| {
        matches!(
            (status, *value),
            (401, "invalid_api_key" | "authentication_error")
                | (
                    403,
                    "model_not_found"
                        | "model_access_denied"
                        | "permission_denied"
                        | "permission_error"
                )
        )
    })
}

fn assert_failure_diagnostic(
    error: CoreError,
    status: u16,
    hint: Option<&str>,
    upstream_message: Option<&str>,
    code: Option<&str>,
    error_type: Option<&str>,
) {
    let reason = match status {
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        other => panic!("unexpected diagnostic status {other}"),
    };
    let mut expected = format!(
        "openai_compat returned HTTP {status} ({reason}) for Chat Completions"
    );
    if let Some(hint) = hint {
        expected.push_str("; ");
        expected.push_str(hint);
    }
    if let Some(upstream_message) = upstream_message {
        expected.push_str("; upstream message: ");
        expected.push_str(upstream_message);
    }
    if let Some(code) = code {
        expected.push_str("; upstream code: ");
        expected.push_str(code);
    }
    if let Some(error_type) = error_type {
        expected.push_str("; upstream type: ");
        expected.push_str(error_type);
    }
    let message = match &error {
        CoreError::External { message, .. } => message,
        other => panic!("expected HTTP status diagnostic, got {other:?}"),
    };
    assert_eq!(message, &expected);

    let display = error.to_string();
    let debug = format!("{error:?}");
    for canary in [
        DIAGNOSTIC_URL_CANARY,
        CONFIGURED_HEADER_CANARY,
        RESPONSE_HEADER_CANARY,
        "sk-loopback",
    ] {
        assert!(!display.contains(canary), "diagnostic leaked {canary}: {display}");
        assert!(!debug.contains(canary), "diagnostic leaked {canary}: {debug}");
    }
}

fn assert_diagnostic_requests(server: &MockServer, expected_count: usize) {
    let requests = server.requests();
    assert_eq!(requests.len(), expected_count);
    for request in requests {
        assert_eq!(request.method, "POST");
        assert!(request.path.contains(DIAGNOSTIC_URL_CANARY));
        assert!(request
            .path
            .contains(&format!("access_token={DIAGNOSTIC_URL_CANARY}")));
        assert_eq!(
            request.header("x-configured-diagnostic"),
            Some(CONFIGURED_HEADER_CANARY)
        );
        assert_eq!(request.header("authorization"), Some("Bearer sk-loopback"));
    }
}

#[tokio::test]
async fn retry_budget_resolves_request_then_provider_default() {
    let scope = scope();

    // `None` inherits the configured provider retry budget; 408 is transient.
    let server = MockServer::start(vec![
        Reply::status(408),
        Reply::status(429),
        Reply::json(completion()),
    ])
    .await;
    let provider = build_provider(&server, None, Some(2));
    let req = request(None, None);
    let response = provider
        .complete(&scope, &req)
        .await
        .expect("configured default retries recover");
    assert_eq!(response.message.content, "ok");
    assert_chat_requests(&server, 3);

    // `None` without a configured default means no retries.
    let server = MockServer::start(vec![
        Reply::status(503),
        Reply::json(completion()),
    ])
    .await;
    let provider = build_provider(&server, None, None);
    let req = request(None, None);
    let error = match provider.complete(&scope, &req).await {
        Ok(_) => panic!("no retry budget must make exactly one attempt"),
        Err(error) => error,
    };
    assert_503(error);
    assert_chat_requests(&server, 1);

    // `Some(0)` disables a nonzero configured retry budget.
    let server = MockServer::start(vec![
        Reply::status(503),
        Reply::json(completion()),
    ])
    .await;
    let provider = build_provider(&server, None, Some(2));
    let req = request(None, Some(0));
    let error = match provider.complete(&scope, &req).await {
        Ok(_) => panic!("Some(0) must disable provider default retries"),
        Err(error) => error,
    };
    assert_503(error);
    assert_chat_requests(&server, 1);

    // A positive request budget overrides a zero configured budget.
    let server = MockServer::start(vec![
        Reply::status(503),
        Reply::status(429),
        Reply::json(completion()),
    ])
    .await;
    let provider = build_provider(&server, None, Some(0));
    let req = request(None, Some(2));
    let response = provider
        .complete(&scope, &req)
        .await
        .expect("positive request retries override the zero default");
    assert_eq!(response.message.content, "ok");
    assert_chat_requests(&server, 3);
}

async fn assert_complete_has_no_early_deadline(
    default_timeout_ms: Option<u64>,
    request_timeout_ms: Option<u64>,
) {
    let (gate_tx, gate_rx) = oneshot::channel();
    let server = MockServer::start(vec![Reply::json_gated(completion(), gate_rx)]).await;
    let provider = build_provider(&server, default_timeout_ms, None);
    let scope = scope();
    let req = request(request_timeout_ms, None);
    let future = provider.complete(&scope, &req);
    tokio::pin!(future);

    // Poll under paused time so the completion deadline is armed; the virtual sleep auto-advances
    // and processes timers in order, then the gated operation must still be pending.
    tokio::time::pause();
    tokio::select! {
        biased;
        result = &mut future => {
            panic!("completion resolved before release: {result:?}");
        }
        _ = tokio::time::sleep(Duration::from_millis(WAIT_BEFORE_RELEASE_MS)) => {}
    }
    tokio::select! {
        biased;
        result = &mut future => {
            panic!("completion resolved after the virtual wait but before release: {result:?}");
        }
        _ = std::future::ready(()) => {}
    }
    gate_tx.send(()).expect("release completion response");
    tokio::time::resume();

    let response = tokio::time::timeout(SAFETY_TIMEOUT, &mut future)
        .await
        .expect("completion after release")
        .expect("successful completion after release");
    assert_eq!(response.message.content, "ok");
    assert_chat_requests(&server, 1);
}

#[tokio::test]
async fn none_timeout_without_default_has_no_complete_deadline() {
    assert_complete_has_no_early_deadline(None, None).await;
}

#[tokio::test]
async fn zero_timeout_disables_nonzero_complete_default() {
    assert_complete_has_no_early_deadline(Some(FAST_TIMEOUT_MS), Some(0)).await;
}

#[tokio::test]
async fn positive_timeout_larger_than_default_is_honored() {
    assert_complete_has_no_early_deadline(Some(FAST_TIMEOUT_MS), Some(5_000)).await;
}

#[tokio::test]
async fn configured_default_timeout_bounds_complete() {
    let (gate_tx, gate_rx) = oneshot::channel();
    let server = MockServer::start(vec![Reply::json_gated(completion(), gate_rx)]).await;
    let provider = build_provider(&server, Some(FAST_TIMEOUT_MS), None);
    let scope = scope();
    let req = request(None, None);

    let result = tokio::time::timeout(SAFETY_TIMEOUT, provider.complete(&scope, &req))
        .await
        .expect("configured default timeout must resolve");
    let error = match result {
        Ok(_) => panic!("slow completion must use the provider default deadline"),
        Err(error) => error,
    };
    assert_timeout(error, FAST_TIMEOUT_MS);
    assert_chat_requests(&server, 1);
    drop(gate_tx);
}

#[tokio::test]
async fn positive_request_timeout_overrides_larger_provider_default() {
    let (gate_tx, gate_rx) = oneshot::channel();
    let server = MockServer::start(vec![Reply::json_gated(completion(), gate_rx)]).await;
    let provider = build_provider(&server, Some(1_000), None);
    let scope = scope();
    let req = request(Some(FAST_TIMEOUT_MS), None);

    let result = tokio::time::timeout(SAFETY_TIMEOUT, provider.complete(&scope, &req))
        .await
        .expect("request timeout must resolve");
    let error = match result {
        Ok(_) => panic!("positive request timeout must override the larger default"),
        Err(error) => error,
    };
    assert_timeout(error, FAST_TIMEOUT_MS);
    assert_chat_requests(&server, 1);
    drop(gate_tx);
}

#[tokio::test]
async fn complete_timeout_covers_response_body() {
    let (gate_tx, gate_rx) = oneshot::channel();
    let body = completion().to_string();
    let split = body.len() / 2;
    let (body_head, body_tail) = body.split_at(split);
    let server = MockServer::start(vec![Reply::json_staged(
        body_head.to_string(),
        gate_rx,
        body_tail.to_string(),
    )])
    .await;
    let provider = build_provider(&server, None, None);
    let scope = scope();
    let req = request(Some(BODY_TIMEOUT_MS), None);

    let result = tokio::time::timeout(SAFETY_TIMEOUT, provider.complete(&scope, &req))
        .await
        .expect("whole-operation timeout must resolve during body read");
    let error = match result {
        Ok(_) => panic!("a stalled response body must time out"),
        Err(error) => error,
    };
    assert_timeout(error, BODY_TIMEOUT_MS);
    assert_chat_requests(&server, 1);
    drop(gate_tx);
}

#[tokio::test]
async fn stream_header_acquisition_uses_default_timeout() {
    let (gate_tx, gate_rx) = oneshot::channel();
    let server = MockServer::start(vec![Reply::json_gated(completion(), gate_rx)]).await;
    let provider = build_provider(&server, Some(FAST_TIMEOUT_MS), None);
    let scope = scope();
    let req = request(None, None);

    let result = tokio::time::timeout(SAFETY_TIMEOUT, provider.stream(&scope, &req))
        .await
        .expect("stream header timeout must resolve");
    let error = match result {
        Ok(_) => panic!("header acquisition must use the default timeout"),
        Err(error) => error,
    };
    assert_timeout(error, FAST_TIMEOUT_MS);
    assert_chat_requests(&server, 1);
    drop(gate_tx);
}

#[tokio::test]
async fn stream_idle_gap_yields_timeout_event() {
    let (gate_tx, gate_rx) = oneshot::channel();
    let server = MockServer::start(vec![Reply::sse_gated(
        Vec::new(),
        gate_rx,
        vec![frame("late", Some("stop")), done()],
    )])
    .await;
    let provider = build_provider(&server, None, None);
    let scope = scope();
    let req = request(Some(STREAM_IDLE_TIMEOUT_MS), None);

    let mut stream = provider
        .stream(&scope, &req)
        .await
        .expect("open Chat Completions stream");
    let event = tokio::time::timeout(SAFETY_TIMEOUT, stream.next())
        .await
        .expect("idle timeout must resolve")
        .expect("timeout event");
    let error = event.expect_err("idle SSE read must time out");
    assert_timeout(error, STREAM_IDLE_TIMEOUT_MS);
    assert!(stream.next().await.is_none());
    assert_chat_requests(&server, 1);
    drop(gate_tx);
}

#[tokio::test]
async fn stream_delayed_first_byte_uses_request_deadline() {
    let (gate_tx, gate_rx) = oneshot::channel();
    let server = MockServer::start(vec![Reply::sse_gated(
        Vec::new(),
        gate_rx,
        vec![frame("late", Some("stop")), done()],
    )])
    .await;
    let provider = build_provider(&server, None, None);
    let scope = scope();
    // A long streaming idle timeout must not extend the shared request deadline that covers
    // connection, headers, and the first nonempty body bytes.
    let req = streaming_request(Some(STREAM_IDLE_TIMEOUT_MS), Some(5_000), None);

    let mut stream = provider
        .stream(&scope, &req)
        .await
        .expect("open Chat Completions stream");
    let event = tokio::time::timeout(SAFETY_TIMEOUT, stream.next())
        .await
        .expect("delayed first byte must resolve")
        .expect("timeout event");
    let error = event.expect_err("delayed first body bytes must use the request deadline");
    assert_timeout(error, STREAM_IDLE_TIMEOUT_MS);
    assert!(stream.next().await.is_none());
    assert_chat_requests(&server, 1);
    drop(gate_tx);
}

#[tokio::test]
async fn stream_stall_after_first_bytes_uses_streaming_timeout() {
    let (gate_tx, gate_rx) = oneshot::channel();
    let server = MockServer::start(vec![Reply::sse_gated(
        vec![frame("first", None)],
        gate_rx,
        vec![frame("late", Some("stop")), done()],
    )])
    .await;
    let provider = build_provider(&server, None, None);
    let scope = scope();
    let req = streaming_request(Some(5_000), Some(FAST_TIMEOUT_MS), None);

    let mut stream = provider
        .stream(&scope, &req)
        .await
        .expect("open Chat Completions stream");
    let first = tokio::time::timeout(SAFETY_TIMEOUT, stream.next())
        .await
        .expect("first delta must resolve")
        .expect("first delta event")
        .expect("valid first delta");
    assert_eq!(first, LlmStreamEvent::TextDelta("first".to_string()));

    let event = tokio::time::timeout(SAFETY_TIMEOUT, stream.next())
        .await
        .expect("streaming idle timeout must resolve")
        .expect("timeout event");
    let error = event.expect_err("stalled stream read must use the streaming idle timeout");
    assert_timeout(error, FAST_TIMEOUT_MS);
    assert!(stream.next().await.is_none());
    assert_chat_requests(&server, 1);
    drop(gate_tx);
}

#[tokio::test]
async fn stream_stall_after_first_bytes_inherits_request_timeout() {
    let (gate_tx, gate_rx) = oneshot::channel();
    let server = MockServer::start(vec![Reply::sse_gated(
        vec![frame("first", None)],
        gate_rx,
        vec![frame("late", Some("stop")), done()],
    )])
    .await;
    let provider = build_provider(&server, None, None);
    let scope = scope();
    let req = request(Some(STREAM_IDLE_TIMEOUT_MS), None);

    let mut stream = provider
        .stream(&scope, &req)
        .await
        .expect("open Chat Completions stream");
    let first = tokio::time::timeout(SAFETY_TIMEOUT, stream.next())
        .await
        .expect("first delta must resolve")
        .expect("first delta event")
        .expect("valid first delta");
    assert_eq!(first, LlmStreamEvent::TextDelta("first".to_string()));

    let event = tokio::time::timeout(SAFETY_TIMEOUT, stream.next())
        .await
        .expect("inherited idle timeout must resolve")
        .expect("timeout event");
    let error = event.expect_err("absent streaming timeout must inherit the request deadline");
    assert_timeout(error, STREAM_IDLE_TIMEOUT_MS);
    assert!(stream.next().await.is_none());
    assert_chat_requests(&server, 1);
    drop(gate_tx);
}

#[tokio::test]
async fn streaming_timeout_zero_disables_idle_after_first_bytes() {
    let (gate_tx, gate_rx) = oneshot::channel();
    let server = MockServer::start(vec![Reply::sse_gated(
        vec![frame("a", None)],
        gate_rx,
        vec![frame("b", Some("stop")), done()],
    )])
    .await;
    let provider = build_provider(&server, None, None);
    let scope = scope();
    let req = streaming_request(Some(STREAM_IDLE_TIMEOUT_MS), Some(0), None);

    let mut stream = provider
        .stream(&scope, &req)
        .await
        .expect("open Chat Completions stream");
    let first = stream
        .next()
        .await
        .expect("first delta event")
        .expect("valid first delta");
    assert_eq!(first, LlmStreamEvent::TextDelta("a".to_string()));

    // The request deadline still bounded the first bytes; a disabled idle deadline leaves the
    // much longer inter-frame gap unconstrained.
    let next = next_delta_after_gap(&mut stream, gate_tx, Duration::from_millis(600)).await;
    assert_eq!(next, LlmStreamEvent::TextDelta("b".to_string()));
    let completed = stream
        .next()
        .await
        .expect("completed event")
        .expect("valid completed event");
    match completed {
        LlmStreamEvent::Completed(response) => assert_eq!(response.message.content, "ab"),
        other => panic!("expected Completed event, got {other:?}"),
    }
    assert!(stream.next().await.is_none());
    assert_chat_requests(&server, 1);
}

async fn assert_stream_has_no_idle_deadline(
    default_timeout_ms: Option<u64>,
    request_timeout_ms: Option<u64>,
) {
    let (gate_tx, gate_rx) = oneshot::channel();
    let server = MockServer::start(vec![Reply::sse_gated(
        Vec::new(),
        gate_rx,
        vec![frame("late", Some("stop")), done()],
    )])
    .await;
    let provider = build_provider(&server, default_timeout_ms, None);
    let scope = scope();
    let req = request(request_timeout_ms, None);
    let mut stream = provider
        .stream(&scope, &req)
        .await
        .expect("open stream without an idle deadline");

    // Arm the gated read, let paused time auto-advance through the virtual wait, then prove the
    // read is still pending before releasing the frame.
    tokio::time::pause();
    let next = stream.next();
    tokio::pin!(next);
    tokio::select! {
        biased;
        event = &mut next => {
            panic!("stream read resolved before release: {event:?}");
        }
        _ = tokio::time::sleep(Duration::from_millis(WAIT_BEFORE_RELEASE_MS)) => {}
    }
    tokio::select! {
        biased;
        event = &mut next => {
            panic!("stream read resolved after the virtual wait but before release: {event:?}");
        }
        _ = std::future::ready(()) => {}
    }
    gate_tx.send(()).expect("release SSE frame");
    tokio::time::resume();

    let first = tokio::time::timeout(SAFETY_TIMEOUT, next)
        .await
        .expect("delta after release")
        .expect("delta event")
        .expect("valid delta");
    assert_eq!(first, LlmStreamEvent::TextDelta("late".to_string()));

    let completed = stream
        .next()
        .await
        .expect("completed event")
        .expect("valid completed event");
    match completed {
        LlmStreamEvent::Completed(response) => {
            assert_eq!(response.message.content, "late");
        }
        other => panic!("expected Completed event, got {other:?}"),
    }
    assert!(stream.next().await.is_none());
    assert_chat_requests(&server, 1);
}

#[tokio::test]
async fn none_timeout_without_default_has_no_stream_idle_deadline() {
    assert_stream_has_no_idle_deadline(None, None).await;
}

#[tokio::test]
async fn zero_timeout_disables_nonzero_stream_idle_default() {
    assert_stream_has_no_idle_deadline(Some(FAST_TIMEOUT_MS), Some(0)).await;
}

async fn next_delta_after_gap(
    stream: &mut LlmEventStream,
    gate: oneshot::Sender<()>,
    gap: Duration,
) -> LlmStreamEvent {
    // Arm the next read, let paused time auto-advance through the virtual gap, and prove the
    // gated segment is still pending before releasing it.
    tokio::time::pause();
    let next = stream.next();
    tokio::pin!(next);
    tokio::select! {
        biased;
        event = &mut next => {
            panic!("stream resolved before the gated gap elapsed: {event:?}");
        }
        _ = tokio::time::sleep(gap) => {}
    }
    tokio::select! {
        biased;
        event = &mut next => {
            panic!("stream resolved during the gated gap: {event:?}");
        }
        _ = std::future::ready(()) => {}
    }
    gate.send(()).expect("release SSE segment");
    tokio::time::resume();

    tokio::time::timeout(SAFETY_TIMEOUT, next)
        .await
        .expect("frame after gap")
        .expect("delta event")
        .expect("valid delta")
}

#[tokio::test]
async fn stream_idle_timeout_resets_per_read() {
    // Each gated gap stays below the idle timeout, while the three gaps together exceed it.
    const IDLE_MS: u64 = 1_500;
    let gap = Duration::from_millis(550);

    let (gate_b_tx, gate_b_rx) = oneshot::channel();
    let (gate_c_tx, gate_c_rx) = oneshot::channel();
    let (gate_d_tx, gate_d_rx) = oneshot::channel();
    let server = MockServer::start(vec![Reply::sse_staged(
        vec![frame("a", None)],
        vec![
            (gate_b_rx, vec![frame("b", None)]),
            (gate_c_rx, vec![frame("c", None)]),
            (gate_d_rx, vec![frame("d", Some("stop")), done()]),
        ],
    )])
    .await;
    let provider = build_provider(&server, None, None);
    let scope = scope();
    let req = request(Some(IDLE_MS), None);

    let mut stream = provider
        .stream(&scope, &req)
        .await
        .expect("open Chat Completions stream");

    let first = stream
        .next()
        .await
        .expect("first delta event")
        .expect("valid delta");
    assert_eq!(first, LlmStreamEvent::TextDelta("a".to_string()));

    for (gate, expected) in [(gate_b_tx, "b"), (gate_c_tx, "c"), (gate_d_tx, "d")] {
        let event = next_delta_after_gap(&mut stream, gate, gap).await;
        assert_eq!(event, LlmStreamEvent::TextDelta(expected.to_string()));
    }

    let completed = stream
        .next()
        .await
        .expect("completed event")
        .expect("valid completed event");
    match completed {
        LlmStreamEvent::Completed(response) => assert_eq!(response.message.content, "abcd"),
        other => panic!("expected Completed event, got {other:?}"),
    }
    assert!(stream.next().await.is_none());
    assert_chat_requests(&server, 1);
}

#[tokio::test]
async fn healthy_long_stream_exceeds_request_deadline_when_idle_gaps_fit() {
    // Each gated gap stays below the streaming idle timeout, while all three gaps together
    // exceed the much shorter request deadline that governed only the first body bytes.
    const REQUEST_TIMEOUT_MS: u64 = 500;
    const STREAMING_IDLE_MS: u64 = 1_500;
    let gap = Duration::from_millis(550);

    let (gate_b_tx, gate_b_rx) = oneshot::channel();
    let (gate_c_tx, gate_c_rx) = oneshot::channel();
    let (gate_d_tx, gate_d_rx) = oneshot::channel();
    let server = MockServer::start(vec![Reply::sse_staged(
        vec![frame("a", None)],
        vec![
            (gate_b_rx, vec![frame("b", None)]),
            (gate_c_rx, vec![frame("c", None)]),
            (gate_d_rx, vec![frame("d", Some("stop")), done()]),
        ],
    )])
    .await;
    let provider = build_provider(&server, None, None);
    let scope = scope();
    let req = streaming_request(Some(REQUEST_TIMEOUT_MS), Some(STREAMING_IDLE_MS), None);

    let mut stream = provider
        .stream(&scope, &req)
        .await
        .expect("open Chat Completions stream");
    let first = stream
        .next()
        .await
        .expect("first delta event")
        .expect("valid delta");
    assert_eq!(first, LlmStreamEvent::TextDelta("a".to_string()));

    for (gate, expected) in [(gate_b_tx, "b"), (gate_c_tx, "c"), (gate_d_tx, "d")] {
        let event = next_delta_after_gap(&mut stream, gate, gap).await;
        assert_eq!(event, LlmStreamEvent::TextDelta(expected.to_string()));
    }

    let completed = stream
        .next()
        .await
        .expect("completed event")
        .expect("valid completed event");
    match completed {
        LlmStreamEvent::Completed(response) => assert_eq!(response.message.content, "abcd"),
        other => panic!("expected Completed event, got {other:?}"),
    }
    assert!(stream.next().await.is_none());
    assert_chat_requests(&server, 1);
}

#[tokio::test]
async fn http_failure_diagnostics_add_only_approved_hints_for_generic_chat() {
    let cases = [
        (
            401,
            Some("invalid_api_key"),
            None,
            "upstream reports invalid or missing credentials",
            false,
        ),
        (
            401,
            Some("unrecognized_code"),
            Some("authentication_error"),
            "upstream reports invalid or missing credentials",
            true,
        ),
        (
            403,
            Some("model_not_found"),
            Some("permission_error"),
            "upstream reports the requested model was not found or is not accessible",
            false,
        ),
        (
            403,
            Some("model_access_denied"),
            None,
            "upstream reports access to the requested model was denied",
            true,
        ),
        (
            403,
            Some("permission_denied"),
            None,
            "upstream reports insufficient permissions",
            false,
        ),
        (
            403,
            Some("unrecognized_code"),
            Some("permission_error"),
            "upstream reports insufficient permissions",
            true,
        ),
    ];

    for (status, code, error_type, hint, streaming) in cases {
        let reply = Reply::json_with_headers(
            status,
            diagnostic_body(code, error_type),
            canary_response_headers(),
        );
        let server = MockServer::start(vec![reply]).await;
        let provider = build_diagnostic_provider(&server, None, Some(3));
        let scope = scope();
        let req = request(Some(0), Some(4));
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
        };

        assert_failure_diagnostic(
            error,
            status,
            Some(hint),
            Some(UPSTREAM_MESSAGE_CANARY),
            allowed_status_value(status, code),
            allowed_status_value(status, error_type),
        );
        assert_diagnostic_requests(&server, 1);
    }
}

#[tokio::test]
async fn http_failure_diagnostics_gate_code_and_type_echoes() {
    let access_denied_hint = "upstream reports access to the requested model was denied";

    // Safe allowlisted code/type-only bodies remain available without a message.
    let safe_server = MockServer::start(vec![Reply::json_with_headers(
        403,
        json!({"error": {"code": "model_access_denied", "type": "permission_error"}}),
        canary_response_headers(),
    )])
    .await;
    let safe_provider = build_diagnostic_provider(&safe_server, None, Some(0));
    let scope = scope();
    let req = request(Some(0), Some(0));
    let error = match safe_provider.complete(&scope, &req).await {
        Ok(_) => panic!("HTTP failure must prevent completion"),
        Err(error) => error,
    };
    assert_failure_diagnostic(
        error,
        403,
        Some(access_denied_hint),
        None,
        Some("model_access_denied"),
        Some("permission_error"),
    );

    let build_collision_provider = |server: &MockServer| {
        let env: Arc<dyn EnvSource> = Arc::new(MapEnv::new(&[(KEY_ENV, "model_access_denied")]));
        let mut extra_headers = HashMap::new();
        extra_headers.insert(
            "x-configured-diagnostic".to_string(),
            "permission_error".to_string(),
        );
        OpenAiCompatProvider::new(
            "openai_compat",
            ProviderSettings {
                base_url: format!("{}/v1", server.base_url()),
                chat_protocol: Some("generic".to_string()),
                thinking_source: rcode_llm_providers::ThinkingSource::LiveFirst,
                native_context_scope: None,
                api_key: Some(ApiKeySource::Env(KEY_ENV.to_string())),
                default_timeout_ms: None,
                default_max_retries: Some(0),
                extra_headers,
                native_tool_append: false,
            },
            env,
        )
        .expect("build collision diagnostic provider")
    };

    // A response header value equal to one allowlisted field suppresses only that field.
    let header_server = MockServer::start(vec![Reply::json_with_headers(
        403,
        json!({"error": {"code": "model_access_denied", "type": "permission_error"}}),
        vec![(
            "x-request-id".to_string(),
            "model_access_denied".to_string(),
        )],
    )])
    .await;
    let header_provider = build_diagnostic_provider(&header_server, None, Some(0));
    let error = match header_provider.complete(&scope, &req).await {
        Ok(_) => panic!("HTTP failure must prevent completion"),
        Err(error) => error,
    };
    assert_failure_diagnostic(
        error,
        403,
        Some(access_denied_hint),
        None,
        None,
        Some("permission_error"),
    );

    // Even when approval hints remain local, a code/type equal to a credential or
    // request header value must not be echoed.
    let collision_server = MockServer::start(vec![Reply::json_with_headers(
        403,
        json!({"error": {"message": "Safe diagnostic message.", "code": "model_access_denied", "type": "permission_error"}}),
        Vec::new(),
    )])
    .await;
    let collision_provider = build_collision_provider(&collision_server);
    let error = match collision_provider.complete(&scope, &req).await {
        Ok(_) => panic!("HTTP failure must prevent completion"),
        Err(error) => error,
    };
    assert_failure_diagnostic(
        error,
        403,
        Some(access_denied_hint),
        Some("Safe diagnostic message."),
        None,
        None,
    );

    // Code/type-only responses are gated too and still retain the local hint.
    let code_only_server = MockServer::start(vec![Reply::json_with_headers(
        403,
        json!({"error": {"code": "model_access_denied", "type": "permission_error"}}),
        Vec::new(),
    )])
    .await;
    let code_only_provider = build_collision_provider(&code_only_server);
    let error = match code_only_provider.complete(&scope, &req).await {
        Ok(_) => panic!("HTTP failure must prevent completion"),
        Err(error) => error,
    };
    assert_failure_diagnostic(error, 403, Some(access_denied_hint), None, None, None);
}

#[tokio::test]
async fn http_failure_diagnostics_fall_back_for_untrusted_or_oversized_bodies() {
    let oversized_padding = "x".repeat(9 * 1024);
    let bodies = vec![
        format!(
            "{{\"error\":{{\"code\":\"model_access_denied\",\"message\":\"{UPSTREAM_MESSAGE_CANARY}\","
        ),
        format!(
            "{{\"error\":{{\"padding\":\"{oversized_padding}\",\"code\":\"model_access_denied\",\"message\":\"{UPSTREAM_MESSAGE_CANARY}\"}}}}"
        ),
    ];

    for body in bodies {
        let server = MockServer::start(vec![Reply::ResponseWithHeaders {
            status: 403,
            content_type: "application/json",
            headers: canary_response_headers(),
            body,
        }])
        .await;
        let provider = build_diagnostic_provider(&server, None, Some(3));
        let scope = scope();
        let req = request(Some(0), Some(4));
        let error = match provider.complete(&scope, &req).await {
            Ok(_) => panic!("untrusted HTTP error body must not create success"),
            Err(error) => error,
        };

        assert_failure_diagnostic(error, 403, None, None, None, None);
        assert_diagnostic_requests(&server, 1);
    }
}

async fn assert_stalled_diagnostic_body_falls_back(timeout_ms: Option<u64>) {
    let (gate_tx, gate_rx) = oneshot::channel();
    let body_head = String::from("{\"error\":{\"code\":\"model_access_denied\"");
    let body_tail = format!(",\"message\":\"{UPSTREAM_MESSAGE_CANARY}\"}}}}");
    let (reply, headers_received) = Reply::response_staged(
        403,
        "application/json",
        body_head,
        gate_rx,
        body_tail,
    );
    let server = MockServer::start(vec![reply]).await;
    let provider = build_diagnostic_provider(&server, None, Some(3));
    let scope = scope();
    let req = request(timeout_ms, Some(4));
    let future = provider.complete(&scope, &req);
    tokio::pin!(future);

    tokio::time::pause();
    // Keep paused time from auto-advancing while Tokio drives the real loopback I/O.
    let keep_runtime_runnable = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    let (headers_result, early_result) = tokio::select! {
        biased;
        result = &mut future => (None, Some(result)),
        result = headers_received => (Some(result), None),
    };
    if let Some(result) = early_result {
        keep_runtime_runnable.abort();
        let _ = keep_runtime_runnable.await;
        panic!("stalled error body returned before response headers: {result:?}");
    }
    headers_result
        .expect("wait for staged response headers")
        .expect("mock server sent response headers and body prefix");

    // Let the provider consume the already-written status response before advancing virtual
    // time; the runtime stays runnable so paused time cannot auto-advance, and enough turns
    // pass Tokio's event interval so loopback readiness is delivered to the request future.
    for _ in 0..256 {
        tokio::select! {
            biased;
            result = &mut future => {
                panic!("stalled diagnostic response resolved before deadline advance: {result:?}")
            }
            _ = tokio::task::yield_now() => {}
        }
    }
    keep_runtime_runnable.abort();
    let _ = keep_runtime_runnable.await;

    // The operation deadline must win when configured (< the 100ms probe cap); without an
    // operation deadline, advance just past the probe cap to verify status-only fallback.
    let budget_ms = timeout_ms.unwrap_or(100);
    tokio::time::advance(Duration::from_millis(budget_ms + 1)).await;
    let result = tokio::time::timeout(SAFETY_TIMEOUT, &mut future)
        .await
        .expect("stalled optional body probe must resolve within its budget");
    tokio::time::resume();
    let error = match result {
        Ok(_) => panic!("stalled HTTP failure body must not become success"),
        Err(error) => error,
    };

    assert_failure_diagnostic(error, 403, None, None, None, None);
    assert_diagnostic_requests(&server, 1);
    drop(gate_tx);
}

#[tokio::test]
async fn http_failure_diagnostics_bound_stalled_body_probe_without_operation_deadline() {
    assert_stalled_diagnostic_body_falls_back(None).await;
}

#[tokio::test]
async fn http_failure_diagnostics_keep_status_when_probe_uses_operation_deadline() {
    assert_stalled_diagnostic_body_falls_back(Some(FAST_TIMEOUT_MS)).await;
}

#[tokio::test]
async fn http_failure_diagnostics_probe_propagates_scope_cancellation() {
    let (gate_tx, gate_rx) = oneshot::channel();
    let (reply, headers_received) = Reply::response_staged(
        403,
        "application/json",
        String::from("{\"error\":{\"code\":\"model_access_denied\""),
        gate_rx,
        format!(",\"message\":\"{UPSTREAM_MESSAGE_CANARY}\"}}}}"),
    );
    let server = MockServer::start(vec![reply]).await;
    let provider = build_diagnostic_provider(&server, None, Some(3));
    let scope = scope();
    let req = request(Some(0), Some(4));
    let future = provider.complete(&scope, &req);
    tokio::pin!(future);

    tokio::select! {
        biased;
        result = &mut future => panic!("stalled error body returned before cancellation: {result:?}"),
        _ = headers_received => {}
    }
    tokio::select! {
        biased;
        result = &mut future => panic!("diagnostic probe resolved before cancellation: {result:?}"),
        _ = tokio::task::yield_now() => {}
    }
    scope.cancel();
    let error = tokio::time::timeout(SAFETY_TIMEOUT, &mut future)
        .await
        .expect("scope cancellation must abort the diagnostic body probe")
        .expect_err("scope cancellation must propagate");

    assert!(matches!(error, CoreError::Cancelled));
    assert_diagnostic_requests(&server, 1);
    drop(gate_tx);
}

async fn chat_http_failure(
    provider: &OpenAiCompatProvider,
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
async fn http_failure_diagnostics_recognize_ordered_message_envelopes_for_chat() {
    let cases = vec![
        (
            500u16,
            json!({"error": {"message": "nested-error-message"}}),
            None,
            None,
            None,
            "nested-error-message",
        ),
        (
            500,
            json!({"error": {"message": "   "}, "message": "top-level-message"}),
            None,
            None,
            None,
            "top-level-message",
        ),
        (
            500,
            json!({"error": {"message": 7}, "message": "  ", "detail": "detail-message"}),
            None,
            None,
            None,
            "detail-message",
        ),
        (
            500,
            json!({"message": 9, "error": "error-string-message"}),
            None,
            None,
            None,
            "error-string-message",
        ),
        (
            500,
            json!({"error": {"message": "first-nested"}, "message": "second-top"}),
            None,
            None,
            None,
            "first-nested",
        ),
        (
            500,
            json!({"error": null, "detail": "second-detail", "message": ""}),
            None,
            None,
            None,
            "second-detail",
        ),
        (
            500,
            json!({"error": {
                "message": "status-incompatible-code-message",
                "code": "invalid_api_key",
                "type": "authentication_error",
            }}),
            None,
            None,
            None,
            "status-incompatible-code-message",
        ),
        (
            403,
            json!({"error": {
                "message": "unrecognized-code-message",
                "code": "unrecognized_code",
                "type": "unrecognized_type",
            }}),
            None,
            None,
            None,
            "unrecognized-code-message",
        ),
    ];

    for streaming in [false, true] {
        for (status, body, hint, code, error_type, expected_message) in &cases {
            let server =
                MockServer::start(vec![Reply::json_with_headers(*status, body.clone(), Vec::new())])
                    .await;
            let provider = build_diagnostic_provider(&server, None, None);
            let scope = scope();
            let req = request(Some(0), Some(0));
            let error = chat_http_failure(&provider, &scope, &req, streaming).await;
            assert_failure_diagnostic(
                error,
                *status,
                *hint,
                Some(*expected_message),
                *code,
                *error_type,
            );
            assert_diagnostic_requests(&server, 1);
        }
    }
}

#[tokio::test]
async fn http_failure_diagnostics_use_only_the_final_retry_response() {
    let discarded = "discarded-retry-message-canary";
    let final_message = "final-retry-message";
    for streaming in [false, true] {
        let server = MockServer::start(vec![
            Reply::json_with_headers(
                500,
                json!({"error": {"message": discarded}}),
                Vec::new(),
            ),
            Reply::json_with_headers(
                503,
                json!({"error": {"message": final_message}}),
                Vec::new(),
            ),
        ])
        .await;
        let provider = build_diagnostic_provider(&server, None, Some(2));
        let scope = scope();
        let req = request(Some(0), Some(1));
        let error = chat_http_failure(&provider, &scope, &req, streaming).await;
        assert_failure_diagnostic(
            error,
            503,
            None,
            Some(final_message),
            None,
            None,
        );
        assert_diagnostic_requests(&server, 2);
        assert_eq!(server.request_count(), 2);
    }
}

#[tokio::test]
async fn http_failure_diagnostics_redact_safe_long_context_for_chat() {
    const PROMPT_ECHO_CANARY: &str = "long-context-echo-7f3a9c";
    let long_context = format!(
        "Ordinary request preamble. {} Context tail identifier: {PROMPT_ECHO_CANARY} end.",
        "Long non-sensitive context prose for diagnostic verification. ".repeat(220)
    );
    assert!(long_context.len() > 8 * 1024);
    let safe_tail = "final-safe-long-context-tail";
    let safe_context = "Non-sensitive diagnostic context retained verbatim. ".repeat(12);
    let message = format!(
        "Safe long-context diagnostic begins. key=sk-loopback; base64=c2stbG9vcGJhY2s=; percent=%73%6b%2d%6c%6f%6f%70%62%61%63%6b; hex=736b2d6c6f6f706261636b; header={CONFIGURED_HEADER_CANARY}; response-header={RESPONSE_HEADER_CANARY}; endpoint={DIAGNOSTIC_URL_CANARY}; prompt echo {PROMPT_ECHO_CANARY}; body request id body-request-id-canary; ANSI \u{001b}[31mANSI text\u{001b}[0m; bidi \u{202e}bidi control\u{202e}; line\nbreak {safe_context}{safe_tail}"
    );
    let response_body = json!({"error": {
        "message": message,
        "request_id": "body-request-id-canary",
    }});
    assert!(
        serde_json::to_vec(&response_body)
            .expect("serialize bounded diagnostic fixture")
            .len()
            <= 8 * 1024
    );

    for streaming in [false, true] {
        let server = MockServer::start(vec![Reply::json_with_headers(
            500,
            response_body.clone(),
            canary_response_headers(),
        )])
        .await;
        let provider = build_diagnostic_provider(&server, None, None);
        let scope = scope();
        let mut req = request(Some(0), Some(0));
        req.messages = vec![DialogMessage::user(long_context.clone(), 1)];
        let error = chat_http_failure(&provider, &scope, &req, streaming).await;
        let text = error.to_string();

        assert!(text.contains("HTTP 500"));
        assert!(text.contains("upstream message: "));
        for redacted in [
            "sk-loopback",
            "c2stbG9vcGJhY2s=",
            "%73%6b%2d%6c%6f%6f%70%62%61%63%6b",
            "736b2d6c6f6f706261636b",
            CONFIGURED_HEADER_CANARY,
            RESPONSE_HEADER_CANARY,
            DIAGNOSTIC_URL_CANARY,
            PROMPT_ECHO_CANARY,
            "body-request-id-canary",
        ] {
            assert!(
                !text.contains(redacted),
                "streaming {streaming}: leaked {redacted}: {text}"
            );
        }
        for retained in [
            "Safe long-context diagnostic begins.",
            "key=[REDACTED]",
            "base64=[REDACTED]",
            "percent=[REDACTED]",
            "hex=[REDACTED]",
            "header=[REDACTED]",
            "response-header=[REDACTED]",
            "endpoint=[REDACTED]",
            "prompt echo [REDACTED]",
            "body request id [REDACTED]",
            "ANSI text",
            "bidi control",
            "line\\nbreak",
            safe_tail,
        ] {
            assert!(
                text.contains(retained),
                "streaming {streaming}: missing {retained}: {text}"
            );
        }
        assert!(!text.contains('\u{001b}'));
        assert!(!text.contains('\u{202e}'));
        assert!(!text.contains('\n'));
        assert!(!text.contains('\r'));
        assert_diagnostic_requests(&server, 1);
    }
}

#[tokio::test]
async fn http_failure_diagnostics_fail_closed_for_unredactable_chat_message() {
    let unsafe_message = "api_key=unexpected value with words";
    for streaming in [false, true] {
        let server = MockServer::start(vec![Reply::json_with_headers(
            403,
            json!({"error": {
                "message": unsafe_message,
                "code": "model_access_denied",
                "type": "permission_error",
            }}),
            Vec::new(),
        )])
        .await;
        let provider = build_diagnostic_provider(&server, None, None);
        let scope = scope();
        let req = request(Some(0), Some(0));
        let error = chat_http_failure(&provider, &scope, &req, streaming).await;
        assert_failure_diagnostic(
            error,
            403,
            Some("upstream reports access to the requested model was denied"),
            None,
            None,
            None,
        );
        assert_diagnostic_requests(&server, 1);
    }
}
