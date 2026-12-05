//! Deterministic timeout and retry-budget tests for the shared wire transport.
//!
//! Deliberate timing waits use paused Tokio time plus explicit loopback I/O gates; no wall-clock
//! sleeps or global environment/CWD mutation (`LLM-ACC-03`, `CTR-INV-07`). Pauses end before the
//! gated response is awaited, and the loopback server shares the test runtime.
//!
//! Spec: LLM-API-02, LLM-API-03, LLM-ACC-03

#![cfg(any(feature = "openai", feature = "openai-compat"))]

mod common;

use common::{MapEnv, MockServer, Reply};
use futures_util::StreamExt;
use rcode_core::{ConfigDocument, CoreError, Scope};
use rcode_llm_providers::{ApiKeySource, EnvSource, OpenAiProvider, ProviderSettings};
use rcode_protocol::{LlmEventStream, LlmProvider, LlmRequest, LlmStreamEvent};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

const KEY_ENV: &str = "MOCK_OPENAI_KEY";
const FAST_TIMEOUT_MS: u64 = 50;
const BODY_TIMEOUT_MS: u64 = 250;
const STREAM_IDLE_TIMEOUT_MS: u64 = 250;
const WAIT_BEFORE_RELEASE_MS: u64 = 200;
const SAFETY_TIMEOUT: Duration = Duration::from_secs(2);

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
    LlmRequest {
        provider: "openai".to_string(),
        model: "gpt-test".to_string(),
        thinking_level: None,
        system_prompt: None,
        messages: Vec::new(),
        tools: Vec::new(),
        temperature: None,
        max_tokens: None,
        timeout_ms,
        max_retries,
        extra: Map::new(),
    }
}

fn build_provider(
    server: &MockServer,
    default_timeout_ms: Option<u64>,
    default_max_retries: Option<u32>,
) -> OpenAiProvider {
    let env: Arc<dyn EnvSource> =
        Arc::new(MapEnv::new(&[(KEY_ENV, "sk-loopback")]));
    OpenAiProvider::new(
        "openai",
        ProviderSettings {
            base_url: format!("{}/v1", server.base_url()),
            api_key: Some(ApiKeySource::Env(KEY_ENV.to_string())),
            default_timeout_ms,
            default_max_retries,
            extra_headers: HashMap::new(),
        },
        env,
    )
    .expect("build OpenAI provider")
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
    assert_eq!(server.request_count(), 3);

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
    assert_eq!(server.request_count(), 1);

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
    assert_eq!(server.request_count(), 1);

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
    assert_eq!(server.request_count(), 3);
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
    assert_eq!(server.request_count(), 1);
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
    assert_eq!(server.request_count(), 1);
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
    assert_eq!(server.request_count(), 1);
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
    assert_eq!(server.request_count(), 1);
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
    assert_eq!(server.request_count(), 1);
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
        .expect("open OpenAI stream");
    let event = tokio::time::timeout(SAFETY_TIMEOUT, stream.next())
        .await
        .expect("idle timeout must resolve")
        .expect("timeout event");
    let error = event.expect_err("idle SSE read must time out");
    assert_timeout(error, STREAM_IDLE_TIMEOUT_MS);
    assert!(stream.next().await.is_none());
    assert_eq!(server.request_count(), 1);
    drop(gate_tx);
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
    assert_eq!(server.request_count(), 1);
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
        .expect("open OpenAI stream");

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
    assert_eq!(server.request_count(), 1);
}
