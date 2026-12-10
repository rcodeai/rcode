mod common;

use common::MockProvider;
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, ConfigDocument, EngineBuilder,
    InMemoryCheckpointBackend, ScopeFilter,
};
use rcode_protocol::{
    topics, AgentId, DialogMessage, FinishReason, LlmEventStream, LlmPromptCacheResponse,
    LlmProvider, LlmRequest, LlmResponse, PromptCacheBinding, PromptCacheCandidate,
    PromptCacheContext, PromptCacheStrategy, ProviderRegistry, Role, SessionController,
    SessionPromptCache, SessionStore, TokenMeasurements, TokenUsage, ToolRegistry,
    TurnCompletionStatus, TurnId, TurnSubmittedEvent,
};
use std::future::Future;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const PROVIDER_ID: &str = "chatbot-roundtrip-provider";
const ASSISTANT_RESPONSE: &str = "chatbot-roundtrip-assistant-response";
const USER_INPUT: &str = "chatbot-roundtrip-user-input";

fn initial_config(data_dir: &Path) -> ConfigDocument {
    let agent_runtime = AgentRuntimeConfig {
        default_provider: PROVIDER_ID.to_string(),
        default_model: "chatbot-roundtrip-model".to_string(),
        auto_create_session: true,
        stream_responses: false,
        ..AgentRuntimeConfig::default()
    };
    let mut config = ConfigDocument::new();
    config.insert(
        "agent_runtime".to_string(),
        serde_json::to_value(agent_runtime).expect("serialize complete agent_runtime config"),
    );
    config.insert(
        "session_store".to_string(),
        serde_json::json!({
            "backend": "jsonl",
            "fsync_on_append": true,
            "data_dir": data_dir.to_string_lossy()
        }),
    );
    config
}

#[tokio::test]
async fn agent_turn_roundtrips_through_jsonl_and_releases_its_lease() {
    let temporary = tempfile::tempdir().expect("create isolated data directory");
    let data_dir = temporary.path();
    let session_id = rcode_protocol::SessionId::new("chatbot-jsonl-roundtrip");
    let turn_id = TurnId::new("chatbot-jsonl-turn");

    let engine = EngineBuilder::new()
        .register_arc(rcode_agent_runtime::create_extension().expect("agent_runtime factory"))
        .expect("register agent_runtime")
        .register_arc(rcode_session_store::create_extension().expect("session_store factory"))
        .expect("register session_store")
        .with_initial_config(initial_config(data_dir))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build integration engine");
    let root = engine.root_scope();
    let backend: Arc<dyn CheckpointBackend> = Arc::new(InMemoryCheckpointBackend::new());
    root.register_service::<dyn CheckpointBackend>(backend)
        .expect("register in-memory checkpoint backend");
    let providers = Arc::new(ProviderRegistry::new());
    providers
        .register(Arc::new(MockProvider::new(PROVIDER_ID, ASSISTANT_RESPONSE)))
        .expect("register mock provider");
    root.register_service::<ProviderRegistry>(providers)
        .expect("register provider registry");
    root.register_service::<ToolRegistry>(Arc::new(ToolRegistry::new()))
        .expect("register tool registry");

    let engine = Arc::new(engine);
    engine.init().await.expect("initialize engine");
    let mut completed = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("subscribe to turn completions");
    let store = root
        .require_service::<dyn SessionStore>()
        .expect("session store service");

    let run_engine = Arc::clone(&engine);
    let engine_task = tokio::spawn(async move {
        let run_result = run_engine.run().await;
        let shutdown_result = run_engine.shutdown().await;
        run_result.and(shutdown_result)
    });
    root.event_bus()
        .publish(
            &topics::SESSION_TURN_SUBMITTED,
            &root,
            "chatbot-preset-test",
            None,
            TurnSubmittedEvent {
                session_id: session_id.clone(),
                turn_id: turn_id.clone(),
                input: USER_INPUT.to_string(),
                source_frontend: "chatbot-preset-test".to_string(),
            },
        )
        .await
        .expect("publish the submitted turn");

    let completion = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let event = completed.recv().await.expect("turn completion channel remains open");
            if event.payload.turn_id == turn_id {
                break event.payload.as_ref().clone();
            }
        }
    })
    .await
    .expect("agent turn completes");
    assert_eq!(completion.status, TurnCompletionStatus::Completed);
    assert_eq!(completion.final_content.as_deref(), Some(ASSISTANT_RESPONSE));

    let lease = tokio::time::timeout(Duration::from_secs(5), store.lease_session(&session_id))
        .await
        .expect("the completed turn releases its session lease")
        .expect("acquire a real JSONL session lease");
    let agent_id = AgentId::new(format!("{}.agent-0", session_id.0));
    let messages = lease
        .load_messages(&agent_id)
        .await
        .expect("read both messages through the acquired lease");
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].role, Role::User);
    assert_eq!(messages[0].content, USER_INPUT);
    assert_eq!(messages[1].role, Role::Assistant);
    assert_eq!(messages[1].content, ASSISTANT_RESPONSE);
    lease.release().await.expect("release the session lease");

    let jsonl_path = data_dir
        .join("sessions")
        .join(&session_id.0)
        .join("agents")
        .join(format!("{}.agent-0.jsonl", session_id.0));
    let jsonl = std::fs::read_to_string(&jsonl_path).expect("read the persisted JSONL file");
    assert!(jsonl.ends_with('\n'), "every JSONL record ends with a newline");
    let records: Vec<DialogMessage> = jsonl
        .lines()
        .map(|line| serde_json::from_str(line).expect("each JSONL line is a message"))
        .collect();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].role, Role::User);
    assert_eq!(records[0].content, USER_INPUT);
    assert_eq!(records[1].role, Role::Assistant);
    assert_eq!(records[1].content, ASSISTANT_RESPONSE);

    root.request_shutdown();
    tokio::time::timeout(Duration::from_secs(5), engine_task)
        .await
        .expect("engine completes its normal shutdown")
        .expect("engine task joins")
        .expect("engine lifecycle succeeds");
}

#[tokio::test]
async fn prompt_cache_jsonl_checkpoint_reopens_and_reuses_only_matching_binding() {
    type CacheProviderFuture<'a, T> =
        std::pin::Pin<Box<dyn Future<Output = rcode_core::CoreResult<T>> + Send + 'a>>;

    #[derive(Clone)]
    struct CacheInvocation {
        model: String,
        records: Vec<SessionPromptCache>,
        reused: bool,
    }

    struct CacheProvider {
        invocations: Arc<Mutex<Vec<CacheInvocation>>>,
    }

    impl CacheProvider {
        fn invoke(
            &self,
            request: &LlmRequest,
            cache: &PromptCacheContext,
        ) -> LlmPromptCacheResponse {
            let model = request.model.clone();
            let digest = if model == "chatbot-roundtrip-model" {
                "a".repeat(64)
            } else {
                "b".repeat(64)
            };
            let binding = PromptCacheBinding { version: 1, digest };
            let records = cache.records().to_vec();
            let reused = records.iter().any(|record| record.binding == binding);
            self.invocations.lock().unwrap().push(CacheInvocation {
                model,
                records,
                reused,
            });
            let response = LlmResponse {
                message: DialogMessage::assistant(ASSISTANT_RESPONSE, Vec::new(), 1),
                finish_reason: FinishReason::Stop,
                usage: TokenUsage {
                    input_tokens: 24,
                    output_tokens: 5,
                    measured: TokenMeasurements {
                        input_tokens: Some(24),
                        output_tokens: Some(5),
                        cache_read_input_tokens: reused.then_some(12),
                        cache_write_input_tokens: (!reused).then_some(2),
                    },
                },
                extra: serde_json::Map::new(),
            };
            LlmPromptCacheResponse {
                response,
                candidate: Some(PromptCacheCandidate {
                    version: 1,
                    binding,
                    strategy: PromptCacheStrategy::Implicit,
                }),
            }
        }
    }

    impl LlmProvider for CacheProvider {
        fn id(&self) -> &str {
            PROVIDER_ID
        }

        fn complete<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            _scope: &'life1 rcode_core::Scope,
            _request: &'life2 LlmRequest,
        ) -> CacheProviderFuture<'async_trait, LlmResponse>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async {
                Err(rcode_core::CoreError::External {
                    extension: "chatbot-prompt-cache-test".to_string(),
                    message: "the cache-aware completion path was expected".to_string(),
                })
            })
        }

        fn stream<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            _scope: &'life1 rcode_core::Scope,
            _request: &'life2 LlmRequest,
        ) -> CacheProviderFuture<'async_trait, LlmEventStream>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async {
                Err(rcode_core::CoreError::External {
                    extension: "chatbot-prompt-cache-test".to_string(),
                    message: "the non-streaming cache-aware path was expected".to_string(),
                })
            })
        }

        fn complete_with_cache<'life0, 'life1, 'life2, 'life3, 'async_trait>(
            &'life0 self,
            _scope: &'life1 rcode_core::Scope,
            request: &'life2 LlmRequest,
            cache: &'life3 PromptCacheContext,
        ) -> CacheProviderFuture<'async_trait, LlmPromptCacheResponse>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            'life3: 'async_trait,
            Self: 'async_trait,
        {
            let response = self.invoke(request, cache);
            Box::pin(async move { Ok(response) })
        }
    }

    async fn submit_turn(
        root: &rcode_core::Scope,
        completed: &mut rcode_core::EventReceiver<rcode_protocol::TurnCompletedEvent>,
        session_id: &rcode_protocol::SessionId,
        turn_id: &str,
        input: &str,
    ) -> rcode_protocol::TurnCompletedEvent {
        let turn_id = TurnId::new(turn_id);
        root.event_bus()
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                root,
                "chatbot-prompt-cache-test",
                None,
                TurnSubmittedEvent {
                    session_id: session_id.clone(),
                    turn_id: turn_id.clone(),
                    input: input.to_string(),
                    source_frontend: "chatbot-prompt-cache-test".to_string(),
                },
            )
            .await
            .expect("publish prompt-cache turn");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let event = completed
                    .recv()
                    .await
                    .expect("turn completion channel remains open");
                if event.payload.turn_id == turn_id {
                    break event.payload.as_ref().clone();
                }
            }
        })
        .await
        .expect("prompt-cache turn completes")
    }

    let temporary = tempfile::tempdir().expect("create isolated data directory");
    let data_dir = temporary.path();
    let session_id = rcode_protocol::SessionId::new("chatbot-prompt-cache-checkpoint");
    let backend = Arc::new(InMemoryCheckpointBackend::new());
    let invocations = Arc::new(Mutex::new(Vec::new()));
    let provider = Arc::new(CacheProvider {
        invocations: Arc::clone(&invocations),
    });

    let engine = EngineBuilder::new()
        .register_arc(rcode_agent_runtime::create_extension().expect("agent_runtime factory"))
        .expect("register agent_runtime")
        .register_arc(rcode_session_store::create_extension().expect("session_store factory"))
        .expect("register session_store")
        .with_initial_config(initial_config(data_dir))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build initial integration engine");
    let root = engine.root_scope();
    let backend_service: Arc<dyn CheckpointBackend> = backend.clone();
    root.register_service::<dyn CheckpointBackend>(backend_service)
        .expect("register checkpoint backend");
    let providers = Arc::new(ProviderRegistry::new());
    let provider_service: Arc<dyn LlmProvider> = provider.clone();
    providers
        .register(provider_service)
        .expect("register prompt-cache provider");
    root.register_service::<ProviderRegistry>(providers)
        .expect("register provider registry");
    root.register_service::<ToolRegistry>(Arc::new(ToolRegistry::new()))
        .expect("register tool registry");

    let engine = Arc::new(engine);
    engine.init().await.expect("initialize initial engine");
    let mut completed = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("subscribe to initial turn completions");
    let run_engine = Arc::clone(&engine);
    let engine_task = tokio::spawn(async move {
        let run_result = run_engine.run().await;
        let shutdown_result = run_engine.shutdown().await;
        run_result.and(shutdown_result)
    });
    let initial = submit_turn(
        &root,
        &mut completed,
        &session_id,
        "chatbot-prompt-cache-initial",
        "write prompt-cache metadata",
    )
    .await;
    assert_eq!(initial.status, TurnCompletionStatus::Completed);
    assert_eq!(initial.final_content.as_deref(), Some(ASSISTANT_RESPONSE));
    root.request_shutdown();
    tokio::time::timeout(Duration::from_secs(5), engine_task)
        .await
        .expect("initial engine checkpoints and shuts down")
        .expect("initial engine task joins")
        .expect("initial engine lifecycle succeeds");

    let original_digest = "a".repeat(64);
    let cache_path = data_dir
        .join("sessions")
        .join(&session_id.0)
        .join("prompt-cache.json");
    let sidecar: serde_json::Value = serde_json::from_slice(
        &std::fs::read(&cache_path).expect("read JSONL-owned prompt-cache sidecar"),
    )
    .expect("parse prompt-cache sidecar");
    let root_agent_id = AgentId::new(format!("{}.agent-0", session_id.0));
    let persisted_record = sidecar["entries"]
        .as_array()
        .expect("prompt-cache entries")
        .iter()
        .find(|entry| entry["agent_id"].as_str() == Some(root_agent_id.0.as_str()))
        .expect("persisted root-agent cache record");
    assert_eq!(
        persisted_record["record"]["binding"]["digest"].as_str(),
        Some(original_digest.as_str())
    );
    let checkpoint = backend
        .load_latest()
        .await
        .expect("read committed app checkpoint")
        .expect("app checkpoint committed");
    let runtime_payload = checkpoint
        .participants
        .iter()
        .find(|snapshot| snapshot.participant_id == "agent_runtime")
        .expect("runtime checkpoint participant")
        .payload
        .clone();
    let runtime_json: serde_json::Value =
        serde_json::from_slice(&runtime_payload).expect("parse runtime checkpoint payload");
    assert!(
        !runtime_json.to_string().contains("prompt_cache"),
        "runtime checkpoint does not own JSONL prompt-cache state"
    );

    let engine = EngineBuilder::new()
        .register_arc(rcode_agent_runtime::create_extension().expect("agent_runtime factory"))
        .expect("register agent_runtime")
        .register_arc(rcode_session_store::create_extension().expect("session_store factory"))
        .expect("register session_store")
        .with_initial_config(initial_config(data_dir))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build reopened integration engine");
    let root = engine.root_scope();
    let backend_service: Arc<dyn CheckpointBackend> = backend.clone();
    root.register_service::<dyn CheckpointBackend>(backend_service)
        .expect("register checkpoint backend");
    let providers = Arc::new(ProviderRegistry::new());
    let provider_service: Arc<dyn LlmProvider> = provider;
    providers
        .register(provider_service)
        .expect("register reopened prompt-cache provider");
    root.register_service::<ProviderRegistry>(providers)
        .expect("register provider registry");
    root.register_service::<ToolRegistry>(Arc::new(ToolRegistry::new()))
        .expect("register tool registry");
    let engine = Arc::new(engine);
    engine.init().await.expect("restore reopened engine from checkpoint");
    let controller = root
        .require_service::<dyn SessionController>()
        .expect("restored session controller");
    let mut completed = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("subscribe to reopened turn completions");
    let run_engine = Arc::clone(&engine);
    let engine_task = tokio::spawn(async move {
        let run_result = run_engine.run().await;
        let shutdown_result = run_engine.shutdown().await;
        run_result.and(shutdown_result)
    });

    let reopened = submit_turn(
        &root,
        &mut completed,
        &session_id,
        "chatbot-prompt-cache-reopened",
        "reuse JSONL prompt-cache metadata",
    )
    .await;
    assert_eq!(reopened.status, TurnCompletionStatus::Completed);
    assert_eq!(reopened.final_content.as_deref(), Some(ASSISTANT_RESPONSE));

    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert(
        "model".to_string(),
        format!("{PROVIDER_ID}/chatbot-roundtrip-model-v2"),
    );
    controller
        .update_session_metadata(&session_id, metadata)
        .await
        .expect("change the model-bound cache identity");
    let changed = submit_turn(
        &root,
        &mut completed,
        &session_id,
        "chatbot-prompt-cache-changed-binding",
        "do not reuse the old model-bound cache record",
    )
    .await;
    assert_eq!(changed.status, TurnCompletionStatus::Completed);
    assert_eq!(changed.final_content.as_deref(), Some(ASSISTANT_RESPONSE));

    let observed = invocations.lock().unwrap().clone();
    assert_eq!(observed.len(), 3);
    assert!(observed[0].records.is_empty());
    assert!(!observed[0].reused);
    assert_eq!(observed[1].model, "chatbot-roundtrip-model");
    assert_eq!(observed[1].records.len(), 1);
    assert_eq!(observed[1].records[0].binding.digest, original_digest);
    assert!(observed[1].reused);
    assert_eq!(observed[2].model, "chatbot-roundtrip-model-v2");
    assert_eq!(observed[2].records.len(), 1);
    assert_eq!(observed[2].records[0].binding.digest, "a".repeat(64));
    assert!(!observed[2].reused);

    root.request_shutdown();
    tokio::time::timeout(Duration::from_secs(5), engine_task)
        .await
        .expect("reopened engine checkpoints and shuts down")
        .expect("reopened engine task joins")
        .expect("reopened engine lifecycle succeeds");
}
