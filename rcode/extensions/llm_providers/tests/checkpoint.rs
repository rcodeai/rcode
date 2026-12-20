//! `LLM-ACC-06` and `LLM-ACC-12`: stateless checkpoint participation, rebuild, and no-op quiescence.
//!
//! Every composition explicitly registers `InMemoryCheckpointBackend`, declares root
//! `Stateless` participation, and owns its loopback servers, channels, and scopes (`CTR-INV-07`).

#![cfg(feature = "openai")]

mod common;

use common::{MapEnv, MockServer, Reply, TestProviderPlugins};
use futures_util::StreamExt;
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, ConfigDocument, CoreError, CoreResult, Engine,
    EngineBuilder, Extension, InMemoryCheckpointBackend, QuiescePhase, Scope,
};
use rcode_llm_providers::{ApiKeySource, LlmProvidersExtension, ProviderSettings};
use rcode_protocol::{
    DialogMessage, LlmEventStream, LlmProvider, LlmRequest, LlmResponse, LlmStreamEvent,
    PromptCacheBinding, PromptCacheContext, PromptCacheStrategy, ProviderRegistry,
    SessionPromptCache, TokenMeasurements,
};
use secrecy::SecretString;
use serde_json::{json, Map, Value};
use std::sync::Arc;
use std::time::Duration;

const ENV_SENTINEL: &str = "LLM_CHECKPOINT_TEST_KEY_7f1a";
const SECRET_SENTINEL: &str = "sk-runtime-secret-sentinel-4d2c";
const QUIESCE_TIMEOUT: Duration = Duration::from_secs(5);

fn frame(event: &str, mut value: Value) -> String {
    value["type"] = json!(event);
    format!("event: {event}\ndata: {value}\n\n")
}

fn response_text_stream_head(response_id: &str, item_id: &str) -> Vec<String> {
    vec![
        frame(
            "response.created",
            json!({"response": {
                "id": response_id,
                "model": "test-model",
                "status": "in_progress",
                "output": [],
            }}),
        ),
        frame(
            "response.output_item.added",
            json!({
                "output_index": 0,
                "item": {
                    "id": item_id,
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
                "item_id": item_id,
                "output_index": 0,
                "content_index": 0,
                "part": {"type": "output_text", "text": ""},
            }),
        ),
        frame(
            "response.output_text.delta",
            json!({
                "item_id": item_id,
                "output_index": 0,
                "content_index": 0,
                "delta": "first",
            }),
        ),
    ]
}

fn response_text_stream_tail(response_id: &str, item_id: &str) -> Vec<String> {
    let output_item = json!({
        "id": item_id,
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "firstsecond"}],
    });
    vec![
        frame(
            "response.output_text.delta",
            json!({
                "item_id": item_id,
                "output_index": 0,
                "content_index": 0,
                "delta": "second",
            }),
        ),
        frame(
            "response.output_text.done",
            json!({
                "item_id": item_id,
                "output_index": 0,
                "content_index": 0,
                "text": "firstsecond",
            }),
        ),
        frame(
            "response.content_part.done",
            json!({
                "item_id": item_id,
                "output_index": 0,
                "content_index": 0,
                "part": {"type": "output_text", "text": "firstsecond"},
            }),
        ),
        frame(
            "response.output_item.done",
            json!({"output_index": 0, "item": output_item.clone()}),
        ),
        frame(
            "response.completed",
            json!({"response": {
                "id": response_id,
                "object": "response",
                "status": "completed",
                "model": "test-model",
                "output": [output_item],
                "usage": {"input_tokens": 11, "output_tokens": 3},
            }}),
        ),
        "data: [DONE]\n\n".to_string(),
    ]
}

fn provider_entry(base_url: &str) -> Value {
    json!({
        "kind": "openai",
        "base_url": base_url,
        "api_key_env": ENV_SENTINEL,
    })
}

fn document(providers: Value) -> ConfigDocument {
    json!({ "llm_providers": { "providers": providers } })
        .as_object()
        .cloned()
        .expect("configuration document must be a JSON object")
}

fn make_extension(
    env: &[(&str, &str)],
) -> (Arc<LlmProvidersExtension>, Arc<dyn Extension>) {
    let concrete = Arc::new(
        LlmProvidersExtension::with_env(Arc::new(MapEnv::new(env)))
            .expect("build llm_providers extension"),
    );
    let erased: Arc<dyn Extension> = concrete.clone();
    (concrete, erased)
}

fn build_engine(
    config: ConfigDocument,
    extensions: Vec<Arc<dyn Extension>>,
    backend: &Arc<InMemoryCheckpointBackend>,
) -> Engine {
    let mut builder = EngineBuilder::new()
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_initial_config(config);
    for extension in extensions {
        builder = builder
            .register_arc(extension)
            .expect("register test extension");
    }
    let engine = builder.build().expect("build isolated engine");
    let backend_service: Arc<dyn CheckpointBackend> = backend.clone();
    engine
        .root_scope()
        .register_service::<dyn CheckpointBackend>(backend_service)
        .expect("register in-memory checkpoint backend exactly once");
    engine
}

fn request(provider: &str) -> LlmRequest {
    LlmRequest {
        provider: provider.to_string(),
        model: "test-model".to_string(),
        thinking_level: None,
        system_prompt: None,
        messages: vec![DialogMessage::user("ping", 0)],
        tools: Vec::new(),
        temperature: None,
        max_tokens: None,
        // No deadline and no retries; the test releases the gates explicitly.
        timeout_ms: Some(0),
        streaming_timeout_ms: None,
        max_retries: Some(0),
        extra: Map::new(),
    }
}

async fn quiesce_all(extension: &LlmProvidersExtension, scope: &Scope) {
    for phase in [
        QuiescePhase::StopIngress,
        QuiescePhase::DrainProducers,
        QuiescePhase::DrainObservers,
    ] {
        tokio::time::timeout(QUIESCE_TIMEOUT, extension.quiesce(scope, phase))
            .await
            .expect("quiesce must return promptly")
            .expect("quiesce must not fail");
    }
}

#[tokio::test]
async fn declares_stateless_and_commits_no_llm_payload() {
    let (_, extension) = make_extension(&[(ENV_SENTINEL, SECRET_SENTINEL)]);
    assert!(matches!(
        extension.checkpoint_participation(),
        CheckpointParticipation::Stateless
    ));

    let backend = Arc::new(InMemoryCheckpointBackend::new());
    let engine = build_engine(
        document(json!({ "openai-main": provider_entry("http://127.0.0.1:9/v1") })),
        vec![extension],
        &backend,
    );
    engine.init().await.expect("engine init");
    let registry = engine
        .root_scope()
        .require_service::<ProviderRegistry>()
        .expect("llm_providers initializes the registry");
    assert_eq!(registry.list(), vec!["openai-main".to_string()]);

    engine.root_scope().request_shutdown();
    engine.run().await.expect("graceful run commits a generation");

    let generation = backend
        .load_latest()
        .await
        .expect("read in-memory generation")
        .expect("graceful run must commit a generation");
    assert_eq!(generation.generation, 1);
    assert!(
        generation.participants.is_empty(),
        "stateless extensions contribute no snapshot: {:?}",
        generation.participants
    );
    let rendered = format!("{generation:?}");
    for secret in [
        "llm_providers",
        "openai-main",
        ENV_SENTINEL,
        SECRET_SENTINEL,
        "127.0.0.1:9",
    ] {
        assert!(
            !rendered.contains(secret),
            "checkpoint leaked provider material {secret}: {rendered}"
        );
    }
}

struct FakeProvider {
    id: String,
    /// Runtime-supplied credentials live only in this process; checkpointing never sees them.
    #[allow(dead_code)]
    settings: ProviderSettings,
}

#[async_trait::async_trait]
impl LlmProvider for FakeProvider {
    fn id(&self) -> &str {
        &self.id
    }

    async fn complete(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::Cancelled)
    }

    async fn stream(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::Cancelled)
    }
}


fn third_party_provider() -> Arc<dyn LlmProvider> {
    Arc::new(FakeProvider {
        id: "third-party".to_string(),
        settings: ProviderSettings {
            base_url: "http://127.0.0.1:9/v1".to_string(),
            api_key: Some(ApiKeySource::Secret(SecretString::from(
                SECRET_SENTINEL.to_string(),
            ))),
            ..ProviderSettings::default()
        },
    })
}

#[tokio::test]
async fn restart_rebuilds_current_config_and_preserves_third_party_provider() {
    let backend = Arc::new(InMemoryCheckpointBackend::new());
    let env = Arc::new(MapEnv::new(&[(ENV_SENTINEL, SECRET_SENTINEL)]));

    let third_party = third_party_provider();
    let third_party_extension: Arc<dyn Extension> = Arc::new(TestProviderPlugins::new(vec![(
        Arc::clone(&third_party),
        true,
    )]));
    let first_extension: Arc<dyn Extension> = Arc::new(
        LlmProvidersExtension::with_env(env).expect("build first llm_providers extension"),
    );
    let first = build_engine(
        document(json!({ "retired": provider_entry("http://127.0.0.1:9/v1") })),
        vec![first_extension, Arc::clone(&third_party_extension)],
        &backend,
    );
    first.init().await.expect("first engine init");
    first.root_scope().request_shutdown();
    first
        .run()
        .await
        .expect("first engine commits its stateless generation");

    // Restart with a changed section and an environment that no longer supplies the configured
    // key: restore must neither resurrect the previous provider nor resolve credentials.
    let second_extension: Arc<dyn Extension> = Arc::new(
        LlmProvidersExtension::with_env(Arc::new(MapEnv::default()))
            .expect("build restarted llm_providers extension"),
    );
    let second = build_engine(
        document(json!({ "added": provider_entry("http://127.0.0.1:9/v1") })),
        vec![second_extension, third_party_extension],
        &backend,
    );
    second.init().await.expect("restore from stateless generation");

    let registry = second
        .root_scope()
        .require_service::<ProviderRegistry>()
        .expect("registry exists after restore");
    assert_eq!(registry.list(), vec!["added".to_string(), "third-party".to_string()]);
    assert!(registry.get("retired").is_none());
    assert!(registry.get("added").is_some());
    let surviving_third_party = registry
        .get("third-party")
        .expect("third-party provider must be untouched");
    assert!(Arc::ptr_eq(&surviving_third_party, &third_party));

    let generation = backend
        .load_latest()
        .await
        .expect("read in-memory generation")
        .expect("generation remains committed");
    assert!(generation.participants.is_empty());
    let rendered = format!("{generation:?}");
    assert!(!rendered.contains(SECRET_SENTINEL));
    assert!(!rendered.contains("third-party"));

    second.shutdown().await.expect("second engine shutdown");
}

#[tokio::test]
async fn quiesce_after_run_natural_exit_is_noop_and_keeps_registry() {
    let (extension, erased) = make_extension(&[(ENV_SENTINEL, SECRET_SENTINEL)]);
    let backend = Arc::new(InMemoryCheckpointBackend::new());
    let engine = build_engine(
        document(json!({ "openai-main": provider_entry("http://127.0.0.1:9/v1") })),
        vec![erased.clone()],
        &backend,
    );
    engine.init().await.expect("engine init");

    let registry = engine
        .root_scope()
        .require_service::<ProviderRegistry>()
        .expect("registry initialized");
    let before = registry.list();
    let provider = registry.get("openai-main").expect("configured provider");

    let run_scope = engine.root_scope();
    let run = tokio::spawn(async move { erased.run(run_scope).await });
    engine.root_scope().cancel();
    tokio::time::timeout(QUIESCE_TIMEOUT, run)
        .await
        .expect("run exits after cancellation")
        .expect("run task joins")
        .expect("run returns Ok");

    for phase in [
        QuiescePhase::StopIngress,
        QuiescePhase::DrainProducers,
        QuiescePhase::DrainObservers,
    ] {
        tokio::time::timeout(QUIESCE_TIMEOUT, extension.quiesce(&engine.root_scope(), phase))
            .await
            .expect("quiesce must return promptly after run exited")
            .expect("quiesce must be a no-op");
        assert_eq!(registry.list(), before);
        let current = registry
            .get("openai-main")
            .expect("quiesce must not remove the provider");
        assert!(Arc::ptr_eq(&current, &provider));
    }

    engine.shutdown().await.expect("engine shutdown");
}

#[tokio::test]
async fn quiesce_does_not_cancel_in_flight_complete_or_stream() {
    let (stream_gate_tx, stream_gate_rx) = tokio::sync::oneshot::channel();
    let stream_head = response_text_stream_head("resp_quiesce", "msg_quiesce");
    let stream_tail = response_text_stream_tail("resp_quiesce", "msg_quiesce");
    let stream_server = MockServer::start(vec![Reply::sse_gated(
        stream_head,
        stream_gate_rx,
        stream_tail,
    )])
    .await;

    let (complete_gate_tx, complete_gate_rx) = tokio::sync::oneshot::channel();
    let complete_server = MockServer::start(vec![Reply::json_staged(
        r#"{"id":"resp_checkpoint_complete","object":"response","status":"completed","model":"test-model","output":["#.to_string(),
        complete_gate_rx,
        r#"{"id":"msg_checkpoint_complete","type":"message","status":"completed","role":"assistant","content":[{"type":"output_text","text":"complete-ok"}]}],"usage":{"input_tokens":11,"output_tokens":3}}"#.to_string(),
    )])
    .await;

    let (extension, erased) = make_extension(&[(ENV_SENTINEL, SECRET_SENTINEL)]);
    let backend = Arc::new(InMemoryCheckpointBackend::new());
    let engine = build_engine(
        document(json!({
            "stream-provider": provider_entry(&stream_server.base_url()),
            "complete-provider": provider_entry(&complete_server.base_url()),
        })),
        vec![erased],
        &backend,
    );
    engine.init().await.expect("engine init");
    let registry = engine
        .root_scope()
        .require_service::<ProviderRegistry>()
        .expect("registry initialized");
    let stream_provider = registry.get("stream-provider").expect("stream provider");
    let complete_provider = registry.get("complete-provider").expect("complete provider");

    let caller = engine.root_scope().fork();
    let mut stream = stream_provider
        .stream(&caller, &request("stream-provider"))
        .await
        .expect("start in-flight stream");
    let first = stream
        .next()
        .await
        .expect("first SSE event")
        .expect("first delta");
    assert_eq!(first, LlmStreamEvent::TextDelta("first".to_string()));

    let complete_caller = engine.root_scope().fork();
    let complete_request = request("complete-provider");
    let complete_task = tokio::spawn(async move {
        complete_provider
            .complete(&complete_caller, &complete_request)
            .await
    });
    complete_server.wait_for_requests(1).await;
    assert!(!complete_task.is_finished(), "complete call must be in flight");

    quiesce_all(&extension, &engine.root_scope()).await;
    assert!(
        !complete_task.is_finished(),
        "quiesce must not abort an in-flight complete call"
    );

    stream_gate_tx.send(()).expect("release SSE gate");
    complete_gate_tx.send(()).expect("release completion gate");

    let response = tokio::time::timeout(QUIESCE_TIMEOUT, complete_task)
        .await
        .expect("complete call finishes")
        .expect("complete task joins")
        .expect("quiesce left complete call untouched");
    assert_eq!(response.message.content, "complete-ok");

    let second = stream
        .next()
        .await
        .expect("second SSE event")
        .expect("second delta");
    assert_eq!(second, LlmStreamEvent::TextDelta("second".to_string()));
    let completed = stream
        .next()
        .await
        .expect("terminal SSE event")
        .expect("completed response");
    let LlmStreamEvent::Completed(response) = completed else {
        panic!("expected terminal Completed event, got {completed:?}");
    };
    assert_eq!(response.message.content, "firstsecond");
    assert!(stream.next().await.is_none());

    engine.shutdown().await.expect("engine shutdown");
}

#[tokio::test]
async fn post_checkpoint_work_cancellation_aborts_stream() {
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel();
    let head = response_text_stream_head("resp_cancel", "msg_cancel");
    let tail = response_text_stream_tail("resp_cancel", "msg_cancel");
    let server = MockServer::start(vec![Reply::sse_gated(head, gate_rx, tail)]).await;

    let (extension, erased) = make_extension(&[(ENV_SENTINEL, SECRET_SENTINEL)]);
    let backend = Arc::new(InMemoryCheckpointBackend::new());
    let engine = build_engine(
        document(json!({ "stream-provider": provider_entry(&server.base_url()) })),
        vec![erased],
        &backend,
    );
    engine.init().await.expect("engine init");
    let provider = engine
        .root_scope()
        .require_service::<ProviderRegistry>()
        .expect("registry initialized")
        .get("stream-provider")
        .expect("stream provider");

    let caller = engine.root_scope().fork();
    let mut stream = provider
        .stream(&caller, &request("stream-provider"))
        .await
        .expect("start stream");
    let first = stream
        .next()
        .await
        .expect("first SSE event")
        .expect("first delta");
    assert_eq!(first, LlmStreamEvent::TextDelta("first".to_string()));

    quiesce_all(&extension, &engine.root_scope()).await;
    // Core's post-checkpoint work cancellation is the only thing that may abort the stream.
    engine.root_scope().request_forced_shutdown();
    let cancelled = stream
        .next()
        .await
        .expect("cancellation event")
        .unwrap_err();
    assert!(matches!(cancelled, CoreError::Cancelled));
    assert!(stream.next().await.is_none());
    drop(gate_tx);

    engine.shutdown().await.expect("engine shutdown");
}

fn cache_provider_entry(base_url: &str, scope: &str) -> Value {
    let mut entry = provider_entry(base_url);
    entry["prompt_cache"] = json!({ "scope": scope });
    entry
}

fn completed_response() -> Value {
    json!({
        "id": "resp_checkpoint",
        "object": "response",
        "status": "completed",
        "model": "test-model",
        "output": [{
            "id": "msg_checkpoint",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "checkpoint-cache-ok"}]
        }],
        "usage": {"input_tokens": 11, "output_tokens": 3}
    })
}

#[tokio::test]
async fn prompt_cache_provider_config_and_call_context_are_not_checkpointed() {
    let first_server = MockServer::start(vec![Reply::json(completed_response())]).await;
    let (_, first_erased) = make_extension(&[(ENV_SENTINEL, SECRET_SENTINEL)]);
    let backend = Arc::new(InMemoryCheckpointBackend::new());
    let first = build_engine(
        document(json!({
            "openai-main": cache_provider_entry(
                &format!("{}/v1", first_server.base_url()),
                "checkpoint-cache-scope-before"
            )
        })),
        vec![first_erased],
        &backend,
    );
    first.init().await.expect("first engine init");
    let first_scope = first.root_scope();
    let first_request = request("openai-main");
    let provider = first_scope
        .require_service::<ProviderRegistry>()
        .expect("provider registry")
        .get("openai-main")
        .expect("configured OpenAI provider");
    let binding_digest = "a".repeat(64);
    let affinity = "b".repeat(64);
    let cache = PromptCacheContext::new(
        vec![SessionPromptCache {
            version: 1,
            binding: PromptCacheBinding {
                version: 1,
                digest: binding_digest.clone(),
            },
            strategy: PromptCacheStrategy::OpenaiResponses {
                affinity: affinity.clone(),
            },
            usage: Some(TokenMeasurements {
                input_tokens: Some(11),
                output_tokens: Some(3),
                cache_read_input_tokens: Some(5),
                cache_write_input_tokens: Some(1),
            }),
        }],
        [0x5a; 32],
    );
    let response = provider
        .complete_with_cache(&first_scope, &first_request, &cache)
        .await
        .expect("cache-aware provider call");
    assert_eq!(response.response.message.content, "checkpoint-cache-ok");
    assert!(response.candidate.is_none());
    let first_request = first_server.requests().pop().expect("captured first request");
    assert!(first_request.json().get("prompt_cache_key").is_none());
    assert!(first_request.json().get("prompt_cache_options").is_none());

    first.root_scope().request_shutdown();
    first.run().await.expect("first engine commits stateless generation");
    let generation = backend
        .load_latest()
        .await
        .expect("read in-memory generation")
        .expect("generation is committed");
    assert!(generation.participants.is_empty());
    let rendered = format!("{generation:?}");
    for cache_material in [
        "checkpoint-cache-scope-before",
        binding_digest.as_str(),
        affinity.as_str(),
    ] {
        assert!(!rendered.contains(cache_material));
    }

    let second_server = MockServer::start(vec![Reply::json(completed_response())]).await;
    let (_, second_erased) = make_extension(&[(ENV_SENTINEL, SECRET_SENTINEL)]);
    let second = build_engine(
        document(json!({
            "openai-current": cache_provider_entry(
                &format!("{}/v1", second_server.base_url()),
                "checkpoint-cache-scope-after"
            )
        })),
        vec![second_erased],
        &backend,
    );
    second.init().await.expect("restore rebuilds current config");
    let second_scope = second.root_scope();
    let registry = second_scope
        .require_service::<ProviderRegistry>()
        .expect("restored provider registry");
    assert_eq!(registry.list(), vec!["openai-current".to_string()]);
    assert!(registry.get("openai-main").is_none());

    let cold_cache = PromptCacheContext::new(Vec::new(), [0x3c; 32]);
    let second_request = request("openai-current");
    let restored_provider = registry
        .get("openai-current")
        .expect("current configured provider");
    let restored_response = restored_provider
        .complete_with_cache(&second_scope, &second_request, &cold_cache)
        .await
        .expect("restored cache-aware provider call");
    assert_eq!(
        restored_response.response.message.content,
        "checkpoint-cache-ok"
    );
    assert!(restored_response.candidate.is_none());
    let restored_request = second_server
        .requests()
        .pop()
        .expect("captured restored request");
    assert!(restored_request.json().get("prompt_cache_key").is_none());
    assert!(restored_request.json().get("prompt_cache_options").is_none());
    second.shutdown().await.expect("second engine shutdown");
}
