mod common;

use common::{MockProvider, ProviderPlugin};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, ConfigDocument, CoreError, CoreResult,
    EngineBuilder, InMemoryCheckpointBackend, Scope, ScopeFilter,
};
use rcode_protocol::{
    topics, AgentId, AgentLaunchKind, AgentRecoveryPhase, ContextMode, DialogMessage,
    FinishReason, LlmEventStream, LlmPromptCacheResponse, LlmProvider, LlmRequest, LlmResponse,
    OperationContext, OperationIdIssuer, PromptCacheBinding, OperationSource,
    PromptCacheCandidate, PromptCacheContext, PromptCacheStrategy, Role,
    SessionController, SessionPromptCache, SessionStore, TokenMeasurements, TokenUsage,
    ToolCallRequest, ToolRegistry, TurnCompletionStatus, TurnId, TurnSubmittedEvent,
};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const PROVIDER_ID: &str = "chatbot-roundtrip-provider";
const ASSISTANT_RESPONSE: &str = "chatbot-roundtrip-assistant-response";
const USER_INPUT: &str = "chatbot-roundtrip-user-input";
const TURN_REPLAY_ROOT_PROVIDER_ID: &str = "chatbot-turn-replay-root-provider";
const TURN_REPLAY_CHILD_PROVIDER_ID: &str = "chatbot-turn-replay-child-provider";
const TURN_REPLAY_ROOT_RESPONSE: &str = "chatbot-turn-replay-root-response";
const TURN_REPLAY_CHILD_TASK: &str = "chatbot-turn-replay-child-task";
const TURN_REPLAY_CHILD_RESPONSE: &str = "chatbot-turn-replay-child-response";
const TURN_REPLAY_UNMATCHED_CHILD_MESSAGE: &str = "chatbot-turn-replay-unmatched-child-message";
const TURN_REPLAY_UNREGISTERED_CHILD_MESSAGE: &str =
    "chatbot-turn-replay-unregistered-child-message";
const TURN_REPLAY_UNMATCHED_RECORD_ID: &str = "chatbot-turn-replay-unmatched-record";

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

fn turn_replay_config(data_dir: &Path) -> ConfigDocument {
    let mut subagent_roles = std::collections::BTreeMap::new();
    subagent_roles.insert(
        "reviewer".to_string(),
        rcode_agent_runtime::SubagentRoleConfig {
            description: "Returns a final answer for replay coverage".to_string(),
            model: Some(format!(
                "{TURN_REPLAY_CHILD_PROVIDER_ID}/chatbot-turn-replay-child-model:default"
            )),
            ..rcode_agent_runtime::SubagentRoleConfig::default()
        },
    );
    let agent_runtime = AgentRuntimeConfig {
        default_provider: TURN_REPLAY_ROOT_PROVIDER_ID.to_string(),
        default_model: "chatbot-turn-replay-root-model".to_string(),
        subagent_roles,
        auto_create_session: true,
        stream_responses: false,
        max_retries: 0,
        ..AgentRuntimeConfig::default()
    };
    let mut config = ConfigDocument::new();
    config.insert(
        "agent_runtime".to_string(),
        serde_json::to_value(agent_runtime).expect("serialize turn-replay agent_runtime config"),
    );
    config.insert(
        "session_store".to_string(),
        serde_json::json!({
            "backend": "jsonl",
            "fsync_on_append": true,
            "data_dir": data_dir.to_string_lossy()
        }),
    );
    config.insert(
        "tool_runtime".to_string(),
        serde_json::json!({
            "workspace_root": data_dir.to_string_lossy().to_string(),
            "default_timeout_ms": 5_000,
            "max_output_bytes": 1_024,
            "max_parallel_calls": 1,
            "enable_builtin_fs": false,
            "enable_builtin_subagent_tool": true,
            "enable_custom_subagent": false
        }),
    );
    config.insert(
        "shell".to_string(),
        serde_json::json!({ "enabled": false }),
    );
    config
}

fn turn_display_anchor(message: &DialogMessage) -> rcode_protocol::TurnDisplayAnchor {
    serde_json::from_value(
        message
            .extra
            .get(rcode_protocol::TURN_DISPLAY_ANCHOR_KEY)
            .expect("runtime-authored turn display anchor")
            .clone(),
    )
    .expect("typed turn display anchor")
}

#[tokio::test]
async fn turn_replay_reopens_jsonl_root_and_registered_child_with_exact_metrics() {
    type ReplayProviderFuture<'a, T> =
        std::pin::Pin<Box<dyn Future<Output = rcode_core::CoreResult<T>> + Send + 'a>>;

    struct RootReplayProvider {
        calls: std::sync::atomic::AtomicUsize,
    }

    impl LlmProvider for RootReplayProvider {
        fn id(&self) -> &str {
            TURN_REPLAY_ROOT_PROVIDER_ID
        }

        fn complete<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            _scope: &'life1 rcode_core::Scope,
            request: &'life2 LlmRequest,
        ) -> ReplayProviderFuture<'async_trait, LlmResponse>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            let call = self
                .calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let response = match call {
                0 if request
                    .tools
                    .iter()
                    .any(|tool| tool.name == "spawn_subagent") =>
                {
                    let arguments = serde_json::json!({
                        "role": "reviewer",
                        "task": TURN_REPLAY_CHILD_TASK,
                        "context_mode": "isolated",
                        "name": "Turn Replay Child"
                    })
                    .as_object()
                    .cloned()
                    .expect("spawn_subagent arguments are an object");
                    LlmResponse {
                        message: DialogMessage::assistant(
                            "delegating to reviewer",
                            vec![rcode_protocol::ToolCallRequest {
                                id: "turn-replay-spawn".to_string(),
                                name: "spawn_subagent".to_string(),
                                arguments,
                            }],
                            1,
                        ),
                        finish_reason: FinishReason::ToolCalls,
                        usage: TokenUsage::default(),
                        request_output_duration_ns: None,
                        extra: serde_json::Map::new(),
                    }
                }
                0 => {
                    return Box::pin(async {
                        Err(rcode_core::CoreError::External {
                            extension: "chatbot-turn-replay-test".to_string(),
                            message: "spawn_subagent was absent from the root request".to_string(),
                        })
                    });
                }
                1 => LlmResponse {
                    message: DialogMessage::assistant(
                        TURN_REPLAY_ROOT_RESPONSE,
                        Vec::new(),
                        1,
                    ),
                    finish_reason: FinishReason::Stop,
                    usage: TokenUsage::default(),
                    request_output_duration_ns: None,
                    extra: serde_json::Map::new(),
                },
                _ => {
                    return Box::pin(async {
                        Err(rcode_core::CoreError::External {
                            extension: "chatbot-turn-replay-test".to_string(),
                            message: "unexpected extra root provider call".to_string(),
                        })
                    });
                }
            };
            Box::pin(async move { Ok(response) })
        }

        fn stream<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            _scope: &'life1 rcode_core::Scope,
            _request: &'life2 LlmRequest,
        ) -> ReplayProviderFuture<'async_trait, LlmEventStream>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async {
                Err(rcode_core::CoreError::External {
                    extension: "chatbot-turn-replay-test".to_string(),
                    message: "the turn-replay test uses non-streaming responses".to_string(),
                })
            })
        }
    }

    let temporary = tempfile::tempdir().expect("create isolated replay data directory");
    let data_dir = temporary.path();
    let session_id = rcode_protocol::SessionId::new("chatbot-turn-replay");
    let turn_id = TurnId::new("chatbot-turn-replay-root-turn");
    let checkpoint_backend = Arc::new(InMemoryCheckpointBackend::new());

    let root_provider = Arc::new(RootReplayProvider {
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let engine = EngineBuilder::new()
        .register_arc(rcode_agent_runtime::create_extension().expect("agent_runtime factory"))
        .expect("register agent_runtime")
        .register_arc(rcode_session_store::create_extension().expect("session_store factory"))
        .expect("register session_store")
        .register_arc(rcode_tool_runtime::create_extension().expect("tool_runtime factory"))
        .expect("register tool_runtime")
        .register(ProviderPlugin::new(root_provider.clone()))
        .expect("register root replay provider plugin")
        .register(ProviderPlugin::new(Arc::new(MockProvider::new(
            TURN_REPLAY_CHILD_PROVIDER_ID,
            TURN_REPLAY_CHILD_RESPONSE,
        ))))
        .expect("register child replay provider plugin")
        .with_initial_config(turn_replay_config(data_dir))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build initial replay integration engine");
    let root = engine.root_scope();
    let checkpoint_service: Arc<dyn CheckpointBackend> = checkpoint_backend.clone();
    root.register_service::<dyn CheckpointBackend>(checkpoint_service)
        .expect("register in-memory checkpoint backend");

    let engine = Arc::new(engine);
    engine.init().await.expect("initialize initial replay engine");
    let mut completed = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("subscribe to replay turn completions");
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
            "chatbot-turn-replay-test",
            None,
            TurnSubmittedEvent {
                session_id: session_id.clone(),
                turn_id: turn_id.clone(),
                input: USER_INPUT.to_string(),
                source_frontend: "chatbot-turn-replay-test".to_string(),
                source: OperationSource::Internal,
                operation_id: None,
            },
        )
        .await
        .expect("publish root turn that spawns a child");
    let completion = tokio::time::timeout(Duration::from_secs(5), async {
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
    .expect("root turn and accepted child answer complete");
    assert_eq!(completion.status, TurnCompletionStatus::Completed);
    assert_eq!(
        completion.final_content.as_deref(),
        Some(TURN_REPLAY_ROOT_RESPONSE)
    );
    assert_eq!(
        root_provider
            .calls
            .load(std::sync::atomic::Ordering::Relaxed),
        2,
        "root made one spawn request and one post-child completion request"
    );

    let store = root
        .require_service::<dyn SessionStore>()
        .expect("JSONL session store service");
    let lease = store
        .lease_session(&session_id)
        .await
        .expect("acquire lease to inspect persisted replay provenance");
    let root_agent_id = AgentId::new(format!("{}.agent-0", session_id.0));
    let root_history = lease
        .load_messages(&root_agent_id)
        .await
        .expect("load persisted root history");
    let root_input = root_history
        .iter()
        .find(|message| message.role == Role::User && message.content == USER_INPUT)
        .expect("persisted root input");
    let root_input_anchor = turn_display_anchor(root_input);
    assert_eq!(root_input_anchor.kind, rcode_protocol::TurnDisplayAnchorKind::ExecutionInput);
    assert_eq!(root_input_anchor.session_id, session_id);
    assert_eq!(root_input_anchor.agent_id, root_agent_id);
    assert_eq!(root_input_anchor.turn_id, turn_id);
    assert_eq!(root_input_anchor.record_id, root_input_anchor.root_record_id);
    assert_eq!(root_input_anchor.parent_record_id, None);
    assert_eq!(root_input_anchor.parent_agent_id, None);
    assert_eq!(root_input_anchor.root_reply_ordinal, None);

    let root_final = root_history
        .iter()
        .find(|message| {
            message.role == Role::Assistant && message.content == TURN_REPLAY_ROOT_RESPONSE
        })
        .expect("persisted root final answer");
    let root_final_anchor = turn_display_anchor(root_final);
    assert_eq!(
        root_final_anchor.kind,
        rcode_protocol::TurnDisplayAnchorKind::FinalReply
    );
    assert_eq!(root_final_anchor.session_id, root_input_anchor.session_id);
    assert_eq!(root_final_anchor.agent_id, root_input_anchor.agent_id);
    assert_eq!(root_final_anchor.turn_id, root_input_anchor.turn_id);
    assert_eq!(root_final_anchor.record_id, root_input_anchor.record_id);
    assert_eq!(root_final_anchor.root_record_id, root_input_anchor.root_record_id);
    assert_eq!(root_final_anchor.parent_record_id, None);
    assert_eq!(root_final_anchor.parent_agent_id, None);
    assert_eq!(root_final_anchor.root_reply_ordinal, None);

    let child_registrations = lease
        .list_child_conversations()
        .await
        .expect("read JSONL child registrations")
        .expect("JSONL supports child enumeration");
    assert_eq!(child_registrations.len(), 1);
    let child_registration = &child_registrations[0];
    assert_eq!(child_registration.parent_agent_id, root_agent_id);
    let child_agent_id = child_registration.child_agent_id.clone();
    let child_history = lease
        .load_messages(&child_agent_id)
        .await
        .expect("load registered child history");
    let child_input = child_history
        .iter()
        .find(|message| {
            message.role == Role::User && message.content == TURN_REPLAY_CHILD_TASK
        })
        .expect("persisted child task input");
    let child_input_anchor = turn_display_anchor(child_input);
    let child_final = child_history
        .iter()
        .find(|message| {
            message.role == Role::Assistant && message.content == TURN_REPLAY_CHILD_RESPONSE
        })
        .expect("persisted accepted child final answer");
    let child_final_anchor = turn_display_anchor(child_final);
    assert_eq!(
        child_input_anchor.kind,
        rcode_protocol::TurnDisplayAnchorKind::ExecutionInput
    );
    assert_eq!(
        child_final_anchor.kind,
        rcode_protocol::TurnDisplayAnchorKind::FinalReply
    );
    assert_eq!(child_input_anchor.session_id, session_id);
    assert_eq!(child_input_anchor.agent_id, child_agent_id);
    assert_eq!(child_input_anchor.record_id, child_final_anchor.record_id);
    assert_eq!(child_input_anchor.root_record_id, root_input_anchor.record_id);
    assert_eq!(
        child_input_anchor.parent_record_id.as_deref(),
        Some(root_input_anchor.record_id.as_str())
    );
    assert_eq!(
        child_input_anchor.parent_agent_id.as_ref(),
        Some(&root_agent_id)
    );
    assert_eq!(child_input_anchor.turn_id, child_final_anchor.turn_id);
    assert_eq!(child_input_anchor.root_reply_ordinal, None);
    assert_eq!(child_final_anchor.session_id, session_id);
    assert_eq!(child_final_anchor.agent_id, child_agent_id);
    assert_ne!(child_final_anchor.turn_id, turn_id);
    assert_eq!(
        child_final_anchor.parent_record_id.as_deref(),
        Some(root_input_anchor.record_id.as_str())
    );
    assert_eq!(
        child_final_anchor.parent_agent_id.as_ref(),
        Some(&root_agent_id)
    );
    assert!(
        child_final_anchor.root_reply_ordinal.unwrap_or_default() > 0,
        "accepted child reply has a root-local display ordinal"
    );

    lease
        .append_message(
            &child_agent_id,
            DialogMessage::assistant(TURN_REPLAY_UNMATCHED_CHILD_MESSAGE, Vec::new(), 2),
        )
        .await
        .expect("append unmatched legacy answer to registered child history");
    let unregistered_child_id = AgentId::new(format!("{}.legacy-child", session_id.0));
    lease
        .append_message(
            &unregistered_child_id,
            DialogMessage::assistant(TURN_REPLAY_UNREGISTERED_CHILD_MESSAGE, Vec::new(), 3),
        )
        .await
        .expect("append legacy answer to unregistered child history");
    lease.release().await.expect("release provenance inspection lease");

    root.request_shutdown();
    tokio::time::timeout(Duration::from_secs(5), engine_task)
        .await
        .expect("initial replay app shuts down")
        .expect("initial replay engine task joins")
        .expect("initial replay engine lifecycle succeeds");
    drop(completed);
    drop(store);
    drop(root);
    drop(engine);
    drop(root_provider);

    let engine = EngineBuilder::new()
        .register_arc(rcode_agent_runtime::create_extension().expect("agent_runtime factory"))
        .expect("register agent_runtime")
        .register_arc(rcode_session_store::create_extension().expect("session_store factory"))
        .expect("register session_store")
        .register_arc(rcode_tool_runtime::create_extension().expect("tool_runtime factory"))
        .expect("register tool_runtime")
        .register(ProviderPlugin::new(Arc::new(RootReplayProvider {
            calls: std::sync::atomic::AtomicUsize::new(0),
        })))
        .expect("register reopened root replay provider plugin")
        .register(ProviderPlugin::new(Arc::new(MockProvider::new(
            TURN_REPLAY_CHILD_PROVIDER_ID,
            TURN_REPLAY_CHILD_RESPONSE,
        ))))
        .expect("register reopened child replay provider plugin")
        .with_initial_config(turn_replay_config(data_dir))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build reopened replay integration engine");
    let root = engine.root_scope();
    let checkpoint_service: Arc<dyn CheckpointBackend> = checkpoint_backend;
    root.register_service::<dyn CheckpointBackend>(checkpoint_service)
        .expect("register in-memory checkpoint backend");
    let engine = Arc::new(engine);
    engine.init().await.expect("reopen replay app from stored state");
    let controller = root
        .require_service::<dyn SessionController>()
        .expect("reopened session controller");
    let run_engine = Arc::clone(&engine);
    let engine_task = tokio::spawn(async move {
        let run_result = run_engine.run().await;
        let shutdown_result = run_engine.shutdown().await;
        run_result.and(shutdown_result)
    });

    let replay = controller
        .load_session_replay(&session_id, 2_000)
        .await
        .expect("read anchored replay through reopened controller")
        .expect("JSONL runtime supports session replay");
    let ordinary_root_history = controller
        .load_session_messages(&session_id)
        .await
        .expect("read ordinary root-only history");
    let mut expected_replay_root = ordinary_root_history.clone();
    for message in &mut expected_replay_root {
        if let Some(metadata) = message
            .extra
            .get_mut(rcode_protocol::TOOL_PRESENTATION_KEY)
            .and_then(serde_json::Value::as_object_mut)
        {
            // PROTO-API-06: replay root messages strip private tool-presentation metadata.
            metadata.remove("provider_extra");
            metadata.remove("display_id");
            metadata.remove("display_eligible");
        }
    }
    assert_eq!(replay.root_messages, expected_replay_root);
    let replay_root_input = replay
        .root_messages
        .iter()
        .find(|message| message.role == Role::User && message.content == USER_INPUT)
        .expect("replayed root input");
    let replay_root_anchor = turn_display_anchor(replay_root_input);
    assert_eq!(replay_root_anchor, root_input_anchor);
    let replay_root_final = replay
        .root_messages
        .iter()
        .find(|message| {
            message.role == Role::Assistant && message.content == TURN_REPLAY_ROOT_RESPONSE
        })
        .expect("replayed ordinary root final answer");
    assert_eq!(turn_display_anchor(replay_root_final), root_final_anchor);

    assert_eq!(replay.child_replies.len(), 1);
    let child_reply = &replay.child_replies[0];
    assert_eq!(child_reply.content, TURN_REPLAY_CHILD_RESPONSE);
    assert_ne!(child_reply.content, TURN_REPLAY_UNMATCHED_CHILD_MESSAGE);
    assert_ne!(child_reply.content, TURN_REPLAY_UNREGISTERED_CHILD_MESSAGE);
    assert_eq!(child_reply.anchor, child_final_anchor);
    assert_eq!(child_reply.anchor.agent_id, child_agent_id);
    assert_eq!(
        child_reply.anchor.root_record_id,
        replay_root_anchor.record_id
    );
    assert_eq!(
        child_reply.anchor.parent_record_id.as_deref(),
        Some(replay_root_anchor.record_id.as_str())
    );
    assert_eq!(
        child_reply.anchor.parent_agent_id.as_ref(),
        Some(&root_agent_id)
    );

    let requested_record_ids = vec![
        replay_root_anchor.record_id.clone(),
        child_reply.anchor.record_id.clone(),
        TURN_REPLAY_UNMATCHED_RECORD_ID.to_string(),
    ];
    let exact_metrics = controller
        .load_turn_metrics_by_record_ids(&session_id, &requested_record_ids)
        .await
        .expect("read exact metrics for replay anchors")
        .expect("JSONL runtime supports exact metrics lookup");
    assert_eq!(exact_metrics.len(), 2);
    let mut actual_record_ids: Vec<_> = exact_metrics
        .iter()
        .map(|view| view.record.record_id.clone())
        .collect();
    actual_record_ids.sort();
    let mut expected_record_ids = vec![
        replay_root_anchor.record_id.clone(),
        child_reply.anchor.record_id.clone(),
    ];
    expected_record_ids.sort();
    assert_eq!(actual_record_ids, expected_record_ids);

    let root_metrics = exact_metrics
        .iter()
        .find(|view| view.record.record_id == replay_root_anchor.record_id)
        .expect("root anchor matches its own committed journal row");
    assert_eq!(root_metrics.record.agent_id, root_agent_id);
    assert_eq!(root_metrics.record.turn_id, turn_id);
    assert_eq!(root_metrics.record.parent_record_id, None);
    assert_eq!(root_metrics.record.status, TurnCompletionStatus::Completed);
    let child_metrics = exact_metrics
        .iter()
        .find(|view| view.record.record_id == child_reply.anchor.record_id)
        .expect("child anchor matches its own committed journal row");
    assert_eq!(child_metrics.record.agent_id, child_agent_id);
    assert_eq!(child_metrics.record.turn_id, child_reply.anchor.turn_id);
    assert_eq!(
        child_metrics.record.parent_record_id.as_deref(),
        child_reply.anchor.parent_record_id.as_deref()
    );
    assert_eq!(child_metrics.record.status, TurnCompletionStatus::Completed);

    root.request_shutdown();
    tokio::time::timeout(Duration::from_secs(5), engine_task)
        .await
        .expect("reopened replay app shuts down")
        .expect("reopened replay engine task joins")
        .expect("reopened replay engine lifecycle succeeds");
}

#[tokio::test]
async fn agent_turn_roundtrips_through_jsonl_and_releases_its_lease() {
    let temporary = tempfile::tempdir().expect("create isolated data directory");
    let data_dir = temporary.path();
    let session_id = rcode_protocol::SessionId::new("chatbot-jsonl-roundtrip");
    let turn_id = TurnId::new("chatbot-jsonl-turn");

    let provider = Arc::new(MockProvider::new(PROVIDER_ID, ASSISTANT_RESPONSE));
    let engine = EngineBuilder::new()
        .register_arc(rcode_agent_runtime::create_extension().expect("agent_runtime factory"))
        .expect("register agent_runtime")
        .register_arc(rcode_session_store::create_extension().expect("session_store factory"))
        .expect("register session_store")
        .register(ProviderPlugin::new(provider))
        .expect("register mock provider plugin")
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
                source: OperationSource::Internal,
                operation_id: None,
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
                request_output_duration_ns: None,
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
                    source: OperationSource::Internal,
                    operation_id: None,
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
        .register(ProviderPlugin::new(provider.clone()))
        .expect("register prompt-cache provider plugin")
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
        .register(ProviderPlugin::new(provider))
        .expect("register reopened prompt-cache provider plugin")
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
    root.register_service::<ToolRegistry>(Arc::new(ToolRegistry::new()))
        .expect("register tool registry");
    let engine = Arc::new(engine);
    engine.init().await.expect("restore reopened engine from checkpoint");
    let controller = root
        .require_service::<dyn SessionController>()
        .expect("restored session controller");
    let store = root
        .require_service::<dyn SessionStore>()
        .expect("restored session store");
    let initial_metadata = store
        .load_session(&session_id)
        .await
        .expect("read restored session metadata");
    let initial_model = format!("{PROVIDER_ID}/chatbot-roundtrip-model:default");
    assert_eq!(
        initial_metadata.metadata.get("model"),
        Some(&initial_model),
        "reserved model key holds the current selection"
    );
    assert_eq!(
        initial_metadata
            .metadata
            .get("model_fallbacks")
            .map(String::as_str),
        Some("")
    );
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

    // PROTO-API-12: the direct metadata mutations carry root operation identities.
    let issuer = root.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    let seed_operation = OperationContext::new(
        issuer.issue().expect("issue metadata-seed operation identity"),
    );
    let mut seed_metadata = std::collections::BTreeMap::new();
    seed_metadata.insert("custom".to_string(), Some("preserved".to_string()));
    controller
        .update_session_metadata(seed_operation, &session_id, seed_metadata)
        .await
        .expect("seed unrelated session metadata");
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert(
        "model".to_string(),
        Some(format!("{PROVIDER_ID}/chatbot-roundtrip-model-v2:default")),
    );
    let operation = OperationContext::new(
        issuer.issue().expect("issue model-update operation identity"),
    );
    controller
        .update_session_metadata(operation, &session_id, metadata)
        .await
        .expect("change the model-bound cache identity");
    let updated_metadata = store
        .load_session(&session_id)
        .await
        .expect("read updated session metadata");
    let updated_model = format!("{PROVIDER_ID}/chatbot-roundtrip-model-v2:default");
    assert_eq!(
        updated_metadata.metadata.get("model"),
        Some(&updated_model)
    );
    assert_eq!(
        updated_metadata
            .metadata
            .get("model_fallbacks")
            .map(String::as_str),
        Some(""),
        "omitted reserved metadata is preserved"
    );
    assert_eq!(
        updated_metadata.metadata.get("custom").map(String::as_str),
        Some("preserved"),
        "omitted ordinary metadata is preserved"
    );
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

const CHILD_RESUME_ROOT_PROVIDER_ID: &str = "chatbot-child-resume-root-provider";
const CHILD_RESUME_CHILD_PROVIDER_ID: &str = "chatbot-child-resume-child-provider";
const CHILD_RESUME_ROOT_MODEL: &str = "chatbot-child-resume-root-model";
const CHILD_RESUME_CHILD_MODEL: &str = "chatbot-child-resume-child-model";
const CHILD_RESUME_TITLE: &str = "Persisted Child";
const CHILD_RESUME_INTERRUPTED_TASK: &str = "child-resume-interrupted-task";
const CHILD_RESUME_CONTINUED_TASK: &str = "child-resume-continued-task";
const CHILD_RESUME_RETRIED_ANSWER: &str = "child-resume-retried-answer";
const CHILD_RESUME_CONTINUED_ANSWER: &str = "child-resume-continued-answer";
const CHILD_RESUME_ROOT_SPAWN_INPUT: &str = "child-resume-root-spawn";
const CHILD_RESUME_ROOT_RETRY_INPUT: &str = "child-resume-root-retry";
const CHILD_RESUME_ROOT_REFUSE_INPUT: &str = "child-resume-root-refuse";
const CHILD_RESUME_ROOT_CONTINUE_INPUT: &str = "child-resume-root-continue";
const CHILD_RESUME_ROOT_SPAWN_DONE: &str = "child-resume-root-spawn-done";
const CHILD_RESUME_ROOT_RETRY_DONE: &str = "child-resume-root-retry-done";
const CHILD_RESUME_ROOT_REFUSE_DONE: &str = "child-resume-root-refuse-done";
const CHILD_RESUME_ROOT_CONTINUE_DONE: &str = "child-resume-root-continue-done";

type ChildResumeProviderFuture<'a, T> =
    Pin<Box<dyn Future<Output = CoreResult<T>> + Send + 'a>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildResumeRetryMode {
    VerifiedDurability,
    UnverifiedDurability,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ChildResumeRequestRecord {
    user_messages: Vec<String>,
    assistant_messages: Vec<String>,
}

struct ChildResumeRootProvider {
    child_id: Option<String>,
    retry_mode: ChildResumeRetryMode,
}

impl ChildResumeRootProvider {
    fn complete_root(&self, request: &LlmRequest) -> CoreResult<LlmResponse> {
        let last_user = request
            .messages
            .iter()
            .rev()
            .find(|message| message.role == Role::User)
            .map(|message| message.content.as_str())
            .ok_or_else(|| child_resume_error("root request has no user message"))?;
        match last_user {
            CHILD_RESUME_ROOT_SPAWN_INPUT => {
                if let Some(result) = child_resume_tool_result(request, "child-resume-spawn-call")
                {
                    if !child_resume_result_is_error(result) {
                        return Err(child_resume_error(
                            "spawn_subagent child failure was not an error tool result",
                        ));
                    }
                    if !result.content.contains("subagent status: failed") {
                        return Err(child_resume_error(format!(
                            "unexpected spawn_subagent result: {}",
                            result.content
                        )));
                    }
                    Ok(child_resume_text_response(CHILD_RESUME_ROOT_SPAWN_DONE))
                } else {
                    Ok(child_resume_tool_response(
                        "spawn interrupted child",
                        "child-resume-spawn-call",
                        "spawn_subagent",
                        serde_json::json!({
                            "role": "reviewer",
                            "task": CHILD_RESUME_INTERRUPTED_TASK,
                            "context_mode": "isolated",
                            "name": CHILD_RESUME_TITLE,
                        }),
                    ))
                }
            }
            CHILD_RESUME_ROOT_RETRY_INPUT => {
                let child_id = self.child_id.as_deref().ok_or_else(|| {
                    child_resume_error("missing persisted child id for retry")
                })?;
                if let Some(result) = child_resume_tool_result(request, "child-resume-retry-call")
                {
                    match self.retry_mode {
                        ChildResumeRetryMode::VerifiedDurability => {
                            let prefix = format!(
                                "child agent id: {child_id}\nsubagent status: completed\n"
                            );
                            if child_resume_result_is_error(result)
                                || !result.content.starts_with(&prefix)
                                || !result.content.contains(CHILD_RESUME_RETRIED_ANSWER)
                            {
                                return Err(child_resume_error(format!(
                                    "unexpected resume_subagent retry result: {}",
                                    result.content
                                )));
                            }
                        }
                        ChildResumeRetryMode::UnverifiedDurability => {
                            let expected_refusal = format!(
                                "resume_subagent: child '{child_id}' cannot retry without input: unverified freshness; no automatic replay; supply a new nonempty 'task' to continue."
                            );
                            if !child_resume_result_is_error(result)
                                || !result.content.contains(&expected_refusal)
                            {
                                return Err(child_resume_error(format!(
                                    "task omission across reopen must be refused for unverified durability: {}",
                                    result.content
                                )));
                            }
                        }
                    }
                    Ok(child_resume_text_response(CHILD_RESUME_ROOT_RETRY_DONE))
                } else {
                    Ok(child_resume_tool_response(
                        "resume interrupted child without new input",
                        "child-resume-retry-call",
                        "resume_subagent",
                        serde_json::json!({ "agent_id": child_id }),
                    ))
                }
            }
            CHILD_RESUME_ROOT_REFUSE_INPUT => {
                let child_id = self.child_id.as_deref().ok_or_else(|| {
                    child_resume_error("missing persisted child id for refusal")
                })?;
                if let Some(result) =
                    child_resume_tool_result(request, "child-resume-refuse-call")
                {
                    if !child_resume_result_is_error(result) {
                        return Err(child_resume_error(
                            "completed child retry was not rejected as an error result",
                        ));
                    }
                    let expected_refusal = format!(
                        "resume_subagent: child '{child_id}' completed; supply a new nonempty 'task' to continue."
                    );
                    if !result.content.contains(&expected_refusal) {
                        return Err(child_resume_error(format!(
                            "unexpected completed-child refusal: {}",
                            result.content
                        )));
                    }
                    Ok(child_resume_text_response(CHILD_RESUME_ROOT_REFUSE_DONE))
                } else {
                    Ok(child_resume_tool_response(
                        "attempt retry of completed child",
                        "child-resume-refuse-call",
                        "resume_subagent",
                        serde_json::json!({ "agent_id": child_id }),
                    ))
                }
            }
            CHILD_RESUME_ROOT_CONTINUE_INPUT => {
                let child_id = self.child_id.as_deref().ok_or_else(|| {
                    child_resume_error("missing persisted child id for continuation")
                })?;
                if let Some(result) =
                    child_resume_tool_result(request, "child-resume-continue-call")
                {
                    let prefix =
                        format!("child agent id: {child_id}\nsubagent status: completed\n");
                    if child_resume_result_is_error(result)
                        || !result.content.starts_with(&prefix)
                        || !result.content.contains(CHILD_RESUME_CONTINUED_ANSWER)
                    {
                        return Err(child_resume_error(format!(
                            "unexpected resume_subagent continuation result: {}",
                            result.content
                        )));
                    }
                    Ok(child_resume_text_response(CHILD_RESUME_ROOT_CONTINUE_DONE))
                } else {
                    Ok(child_resume_tool_response(
                        "continue completed child with explicit task",
                        "child-resume-continue-call",
                        "resume_subagent",
                        serde_json::json!({
                            "agent_id": child_id,
                            "task": CHILD_RESUME_CONTINUED_TASK,
                        }),
                    ))
                }
            }
            other => Err(child_resume_error(format!(
                "unexpected root turn input '{other}'"
            ))),
        }
    }
}

impl LlmProvider for ChildResumeRootProvider {
    fn id(&self) -> &str {
        CHILD_RESUME_ROOT_PROVIDER_ID
    }

    fn complete<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        request: &'life2 LlmRequest,
    ) -> ChildResumeProviderFuture<'async_trait, LlmResponse>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        let outcome = self.complete_root(request);
        Box::pin(async move { outcome })
    }

    fn stream<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        _request: &'life2 LlmRequest,
    ) -> ChildResumeProviderFuture<'async_trait, LlmEventStream>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async {
            Err(child_resume_error(
                "child-resume test uses non-streaming root responses",
            ))
        })
    }
}

struct ChildResumeInterruptingProvider {
    calls: Arc<AtomicUsize>,
}

impl LlmProvider for ChildResumeInterruptingProvider {
    fn id(&self) -> &str {
        CHILD_RESUME_CHILD_PROVIDER_ID
    }

    fn complete<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        _request: &'life2 LlmRequest,
    ) -> ChildResumeProviderFuture<'async_trait, LlmResponse>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Err(child_resume_error(
                "simulated interrupted child model request",
            ))
        })
    }

    fn stream<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        _request: &'life2 LlmRequest,
    ) -> ChildResumeProviderFuture<'async_trait, LlmEventStream>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async {
            Err(child_resume_error(
                "child-resume test uses non-streaming child responses",
            ))
        })
    }
}

struct ChildResumeRetryingProvider {
    calls: Arc<Mutex<Vec<ChildResumeRequestRecord>>>,
    retry_mode: ChildResumeRetryMode,
}

impl ChildResumeRetryingProvider {
    fn complete_child(
        &self,
        request: &LlmRequest,
    ) -> CoreResult<LlmResponse> {
        let record = ChildResumeRequestRecord {
            user_messages: request
                .messages
                .iter()
                .filter(|message| message.role == Role::User)
                .map(|message| message.content.clone())
                .collect(),
            assistant_messages: request
                .messages
                .iter()
                .filter(|message| message.role == Role::Assistant)
                .map(|message| message.content.clone())
                .collect(),
        };
        self.calls
            .lock()
            .expect("child call log lock")
            .push(record.clone());
        match record.user_messages.last().map(String::as_str) {
            Some(CHILD_RESUME_INTERRUPTED_TASK) => {
                if self.retry_mode == ChildResumeRetryMode::UnverifiedDurability {
                    return Err(child_resume_error(
                        "task omission after reopen must be refused before child dispatch",
                    ));
                }
                if record.user_messages.len() != 1 || !record.assistant_messages.is_empty() {
                    return Err(child_resume_error(format!(
                        "unexpected interrupted-child retry history: {record:?}"
                    )));
                }
                Ok(child_resume_text_response(CHILD_RESUME_RETRIED_ANSWER))
            }
            Some(CHILD_RESUME_CONTINUED_TASK) => {
                let expected_assistants = match self.retry_mode {
                    ChildResumeRetryMode::VerifiedDurability => {
                        vec![CHILD_RESUME_RETRIED_ANSWER.to_string()]
                    }
                    ChildResumeRetryMode::UnverifiedDurability => Vec::new(),
                };
                if record.user_messages
                    != vec![
                        CHILD_RESUME_INTERRUPTED_TASK.to_string(),
                        CHILD_RESUME_CONTINUED_TASK.to_string(),
                    ]
                    || record.assistant_messages != expected_assistants
                {
                    return Err(child_resume_error(format!(
                        "unexpected continued child history: {record:?}"
                    )));
                }
                Ok(child_resume_text_response(CHILD_RESUME_CONTINUED_ANSWER))
            }
            other => Err(child_resume_error(format!(
                "unexpected child request input {other:?}"
            ))),
        }
    }
}

impl LlmProvider for ChildResumeRetryingProvider {
    fn id(&self) -> &str {
        CHILD_RESUME_CHILD_PROVIDER_ID
    }

    fn complete<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        request: &'life2 LlmRequest,
    ) -> ChildResumeProviderFuture<'async_trait, LlmResponse>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        let outcome = self.complete_child(request);
        Box::pin(async move { outcome })
    }

    fn stream<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        _request: &'life2 LlmRequest,
    ) -> ChildResumeProviderFuture<'async_trait, LlmEventStream>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async {
            Err(child_resume_error(
                "child-resume test uses non-streaming child responses",
            ))
        })
    }
}

fn child_resume_error(message: impl Into<String>) -> CoreError {
    CoreError::External {
        extension: "chatbot-child-resume-test".to_string(),
        message: message.into(),
    }
}

fn child_resume_text_response(content: &str) -> LlmResponse {
    LlmResponse {
        message: DialogMessage::assistant(content, Vec::new(), 1),
        finish_reason: FinishReason::Stop,
        usage: TokenUsage::default(),
        request_output_duration_ns: None,
        extra: serde_json::Map::new(),
    }
}

fn child_resume_tool_response(
    content: &str,
    call_id: &str,
    tool_name: &str,
    arguments: serde_json::Value,
) -> LlmResponse {
    let arguments = arguments
        .as_object()
        .cloned()
        .expect("test tool arguments are a JSON object");
    LlmResponse {
        message: DialogMessage::assistant(
            content,
            vec![ToolCallRequest {
                id: call_id.to_string(),
                name: tool_name.to_string(),
                arguments,
            }],
            1,
        ),
        finish_reason: FinishReason::ToolCalls,
        usage: TokenUsage::default(),
        request_output_duration_ns: None,
        extra: serde_json::Map::new(),
    }
}

fn child_resume_tool_result<'a>(
    request: &'a LlmRequest,
    call_id: &str,
) -> Option<&'a DialogMessage> {
    request.messages.iter().find(|message| {
        message.role == Role::Tool && message.tool_call_id.as_deref() == Some(call_id)
    })
}

fn child_resume_result_is_error(message: &DialogMessage) -> bool {
    message
        .extra
        .get(rcode_protocol::TOOL_RESULT_IS_ERROR_KEY)
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
}

fn child_resume_find_tool_result<'a>(
    messages: &'a [DialogMessage],
    call_id: &str,
) -> &'a DialogMessage {
    messages
        .iter()
        .find(|message| {
            message.role == Role::Tool && message.tool_call_id.as_deref() == Some(call_id)
        })
        .unwrap_or_else(|| panic!("missing tool result for call '{call_id}'"))
}

fn child_resume_config(data_dir: &Path) -> ConfigDocument {
    let mut subagent_roles = std::collections::BTreeMap::new();
    subagent_roles.insert(
        "reviewer".to_string(),
        rcode_agent_runtime::SubagentRoleConfig {
            description: "Resumes persisted child conversations".to_string(),
            model: Some(format!(
                "{CHILD_RESUME_CHILD_PROVIDER_ID}/{CHILD_RESUME_CHILD_MODEL}:default"
            )),
            ..rcode_agent_runtime::SubagentRoleConfig::default()
        },
    );
    let agent_runtime = AgentRuntimeConfig {
        default_provider: CHILD_RESUME_ROOT_PROVIDER_ID.to_string(),
        default_model: CHILD_RESUME_ROOT_MODEL.to_string(),
        subagent_roles,
        auto_create_session: true,
        stream_responses: false,
        max_retries: 1,
        ..AgentRuntimeConfig::default()
    };
    let mut config = ConfigDocument::new();
    config.insert(
        "agent_runtime".to_string(),
        serde_json::to_value(agent_runtime).expect("serialize child-resume agent_runtime config"),
    );
    config.insert(
        "session_store".to_string(),
        serde_json::json!({
            "backend": "jsonl",
            "fsync_on_append": true,
            "data_dir": data_dir.to_string_lossy()
        }),
    );
    config.insert(
        "tool_runtime".to_string(),
        serde_json::json!({
            "workspace_root": data_dir.to_string_lossy().to_string(),
            "default_timeout_ms": 5_000,
            "max_output_bytes": 4_096,
            "max_parallel_calls": 1,
            "enable_builtin_fs": false,
            "enable_builtin_subagent_tool": true,
            "enable_custom_subagent": false
        }),
    );
    config.insert(
        "shell".to_string(),
        serde_json::json!({ "enabled": false }),
    );
    config
}

fn child_resume_operation(scope: &Scope) -> OperationContext {
    let issuer = scope.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    OperationContext::new(issuer.issue().expect("issue child-resume operation id"))
}

/// `PROTO-API-06`, `TOOL-API-04`, `AGT-API-05`: real registered tool and agent runtimes drive
/// standalone child resume, refusal, and explicit continuation through persisted JSONL state.
#[tokio::test]
async fn child_resume_through_registered_tool_runtime_persists_recovery_and_title() {
    let temporary = tempfile::tempdir().expect("create isolated child-resume data directory");
    let data_dir = temporary.path();
    let session_id = rcode_protocol::SessionId::new("chatbot-child-resume");
    let root_agent_id = AgentId::new(format!("{}.agent-0", session_id.0));

    let interrupted_calls = Arc::new(AtomicUsize::new(0));
    let (child_id, created_at) = {
        let checkpoint_backend = Arc::new(InMemoryCheckpointBackend::new());
        let engine = EngineBuilder::new()
            .register_arc(rcode_agent_runtime::create_extension().expect("agent_runtime factory"))
            .expect("register agent_runtime")
            .register_arc(rcode_session_store::create_extension().expect("session_store factory"))
            .expect("register session_store")
            .register_arc(rcode_tool_runtime::create_extension().expect("tool_runtime factory"))
            .expect("register tool_runtime")
            .register(ProviderPlugin::new(Arc::new(ChildResumeRootProvider {
                child_id: None,
                retry_mode: ChildResumeRetryMode::VerifiedDurability,
            })))
            .expect("register child-resume root provider plugin")
            .register(ProviderPlugin::new(Arc::new(ChildResumeInterruptingProvider {
                calls: Arc::clone(&interrupted_calls),
            })))
            .expect("register interrupting child provider plugin")
            .with_initial_config(child_resume_config(data_dir))
            .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
            .with_checkpoint_preparation_timeout(Duration::from_secs(30))
            .with_shutdown_timeout(Duration::from_secs(5))
            .build()
            .expect("build initial child-resume engine");
        let root = engine.root_scope();
        let checkpoint_service: Arc<dyn CheckpointBackend> = checkpoint_backend.clone();
        root.register_service::<dyn CheckpointBackend>(checkpoint_service)
            .expect("register in-memory checkpoint backend");
        let engine = Arc::new(engine);
        engine
            .init()
            .await
            .expect("initialize initial child-resume engine");
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller service");
        let run_engine = Arc::clone(&engine);
        let engine_task = tokio::spawn(async move {
            let run_result = run_engine.run().await;
            let shutdown_result = run_engine.shutdown().await;
            run_result.and(shutdown_result)
        });

        let completed = controller
            .submit_turn_and_wait(
                child_resume_operation(&root),
                &session_id,
                TurnId::new("child-resume-spawn-turn"),
                CHILD_RESUME_ROOT_SPAWN_INPUT.to_string(),
                "chatbot-child-resume-test".to_string(),
            )
            .await
            .expect("initial root turn completes");
        assert_eq!(completed.outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(
            completed.outcome.final_content.as_deref(),
            Some(CHILD_RESUME_ROOT_SPAWN_DONE)
        );
        assert_eq!(
            interrupted_calls.load(Ordering::SeqCst),
            2,
            "one initial provider attempt plus the configured retry budget"
        );

        let store = root
            .require_service::<dyn SessionStore>()
            .expect("JSONL session store service");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease persisted child-resume session");
        let registrations = lease
            .list_child_conversations()
            .await
            .expect("list persisted child conversations")
            .expect("JSONL supports child registrations");
        assert_eq!(registrations.len(), 1);
        let registration = &registrations[0];
        assert_eq!(registration.parent_agent_id, root_agent_id);
        assert_eq!(registration.role.as_deref(), Some("reviewer"));
        assert_eq!(registration.title.as_deref(), Some(CHILD_RESUME_TITLE));
        assert_eq!(registration.context_mode, ContextMode::Isolated);
        let created_at = registration
            .created_at
            .expect("child registration has a creation timestamp");
        assert_eq!(registration.resumed_at, None);
        let child_id = registration.child_agent_id.clone();
        assert_ne!(child_id, root_agent_id);

        let child_history = lease
            .load_messages(&child_id)
            .await
            .expect("load persisted child history");
        let user_contents: Vec<&str> = child_history
            .iter()
            .filter(|message| message.role == Role::User)
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(user_contents, vec![CHILD_RESUME_INTERRUPTED_TASK]);
        assert_eq!(
            child_history
                .iter()
                .filter(|message| message.role == Role::Assistant)
                .count(),
            0,
            "the failed first attempt committed no assistant answer"
        );

        let recovery = lease
            .load_agent_recovery(&child_id)
            .await
            .expect("load persisted child recovery")
            .expect("persisted child recovery record");
        assert_eq!(recovery.agent_id, child_id);
        assert_eq!(recovery.launch_kind, AgentLaunchKind::Builtin);
        assert_eq!(recovery.parent_agent_id.as_ref(), Some(&root_agent_id));
        assert_eq!(recovery.role.as_deref(), Some("reviewer"));
        assert_eq!(recovery.context_mode, ContextMode::Isolated);
        assert_eq!(recovery.phase, AgentRecoveryPhase::Terminal);
        assert!(recovery.retry.eligible, "interrupted model request must be retryable");
        assert_eq!(recovery.retry.block_reason, None);
        let terminal = recovery
            .terminal_outcome
            .expect("persisted child terminal outcome");
        assert_eq!(terminal.status, TurnCompletionStatus::Failed);
        assert!(terminal.retryable_interruption);
        lease
            .release()
            .await
            .expect("release persisted inspection lease");

        root.request_shutdown();
        tokio::time::timeout(Duration::from_secs(5), engine_task)
            .await
            .expect("initial child-resume engine shuts down")
            .expect("initial child-resume engine task joins")
            .expect("initial child-resume engine lifecycle succeeds");
        (child_id, created_at)
    };

    let child_calls: Arc<Mutex<Vec<ChildResumeRequestRecord>>> =
        Arc::new(Mutex::new(Vec::new()));
    // `STR-API-03`: only Unix provides durable ordering of an atomic recovery-sidecar
    // replacement; non-Unix reopens must invalidate retry freshness.
    let durable_retry = cfg!(unix);
    let retry_mode = if durable_retry {
        ChildResumeRetryMode::VerifiedDurability
    } else {
        ChildResumeRetryMode::UnverifiedDurability
    };
    let checkpoint_backend = Arc::new(InMemoryCheckpointBackend::new());
    let engine = EngineBuilder::new()
        .register_arc(rcode_agent_runtime::create_extension().expect("agent_runtime factory"))
        .expect("register agent_runtime")
        .register_arc(rcode_session_store::create_extension().expect("session_store factory"))
        .expect("register session_store")
        .register_arc(rcode_tool_runtime::create_extension().expect("tool_runtime factory"))
        .expect("register tool_runtime")
        .register(ProviderPlugin::new(Arc::new(ChildResumeRootProvider {
            child_id: Some(child_id.0.clone()),
            retry_mode,
        })))
        .expect("register reopened child-resume root provider plugin")
        .register(ProviderPlugin::new(Arc::new(ChildResumeRetryingProvider {
            calls: Arc::clone(&child_calls),
            retry_mode,
        })))
        .expect("register retrying child provider plugin")
        .with_initial_config(child_resume_config(data_dir))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build reopened child-resume engine");
    let root = engine.root_scope();
    let checkpoint_service: Arc<dyn CheckpointBackend> = checkpoint_backend.clone();
    root.register_service::<dyn CheckpointBackend>(checkpoint_service)
        .expect("register reopened in-memory checkpoint backend");
    let engine = Arc::new(engine);
    engine
        .init()
        .await
        .expect("initialize reopened child-resume engine");
    let controller = root
        .require_service::<dyn SessionController>()
        .expect("reopened session controller service");
    let attached = controller
        .attach_session(child_resume_operation(&root), &session_id)
        .await
        .expect("attach persisted child-resume session");
    assert_eq!(attached.outcome.session_id, session_id);
    let run_engine = Arc::clone(&engine);
    let engine_task = tokio::spawn(async move {
        let run_result = run_engine.run().await;
        let shutdown_result = run_engine.shutdown().await;
        run_result.and(shutdown_result)
    });
    let store = root
        .require_service::<dyn SessionStore>()
        .expect("reopened JSONL session store service");

    let summaries = controller
        .list_subagents(&session_id)
        .await
        .expect("list reopened child summaries")
        .expect("JSONL supports child summaries");
    assert_eq!(summaries.len(), 1);
    let summary = &summaries[0];
    assert_eq!(summary.child_agent_id, child_id);
    assert_eq!(summary.parent_agent_id, root_agent_id);
    assert_eq!(summary.role.as_deref(), Some("reviewer"));
    assert_eq!(summary.title.as_deref(), Some(CHILD_RESUME_TITLE));
    assert_eq!(summary.context_mode, ContextMode::Isolated);
    assert!(!summary.running);
    assert_eq!(summary.created_at, Some(created_at));
    assert_eq!(summary.resumed_at, None);
    let view = controller
        .inspect_subagent(&session_id, &child_id)
        .await
        .expect("inspect reopened child")
        .expect("reopened child view");
    assert_eq!(view.summary.child_agent_id, child_id);
    assert_eq!(view.summary.title.as_deref(), Some(CHILD_RESUME_TITLE));
    assert!(view
        .messages
        .iter()
        .any(|message| message.role == Role::User
            && message.content == CHILD_RESUME_INTERRUPTED_TASK));

    let retried_turn = controller
        .submit_turn_and_wait(
            child_resume_operation(&root),
            &session_id,
            TurnId::new("child-resume-retry-turn"),
            CHILD_RESUME_ROOT_RETRY_INPUT.to_string(),
            "chatbot-child-resume-test".to_string(),
        )
        .await
        .expect("child retry root turn completes");
    assert_eq!(retried_turn.outcome.status, TurnCompletionStatus::Completed);
    assert_eq!(
        retried_turn.outcome.final_content.as_deref(),
        Some(CHILD_RESUME_ROOT_RETRY_DONE)
    );
    {
        let calls = child_calls.lock().expect("child call log lock");
        let expected_calls = if durable_retry { 1 } else { 0 };
        assert_eq!(
            calls.len(),
            expected_calls,
            "only verified durability may dispatch an input-free child retry"
        );
        if durable_retry {
            assert_eq!(
                calls[0].user_messages,
                vec![CHILD_RESUME_INTERRUPTED_TASK.to_string()]
            );
            assert!(calls[0].assistant_messages.is_empty());
        }
    }
    let lease = store
        .lease_session(&session_id)
        .await
        .expect("lease session after child retry attempt");
    let registrations = lease
        .list_child_conversations()
        .await
        .expect("list child registrations after retry attempt")
        .expect("JSONL supports child registrations");
    assert_eq!(registrations.len(), 1);
    assert_eq!(registrations[0].child_agent_id, child_id);
    assert_eq!(registrations[0].title.as_deref(), Some(CHILD_RESUME_TITLE));
    assert_eq!(registrations[0].created_at, Some(created_at));
    if durable_retry {
        assert!(
            registrations[0].resumed_at.is_some(),
            "verified resume updates recency"
        );
    } else {
        assert_eq!(
            registrations[0].resumed_at, None,
            "refused task omission across reopen must not refresh recency"
        );
    }
    let child_history = lease
        .load_messages(&child_id)
        .await
        .expect("load child history after retry attempt");
    let user_contents: Vec<&str> = child_history
        .iter()
        .filter(|message| message.role == Role::User)
        .map(|message| message.content.as_str())
        .collect();
    assert_eq!(
        user_contents,
        vec![CHILD_RESUME_INTERRUPTED_TASK],
        "input-free retry must not duplicate the interrupted child input"
    );
    let assistant_contents: Vec<&str> = child_history
        .iter()
        .filter(|message| message.role == Role::Assistant)
        .map(|message| message.content.as_str())
        .collect();
    if durable_retry {
        assert_eq!(assistant_contents, vec![CHILD_RESUME_RETRIED_ANSWER]);
    } else {
        assert!(
            assistant_contents.is_empty(),
            "refused task omission across reopen must dispatch no child work"
        );
    }
    let recovery = lease
        .load_agent_recovery(&child_id)
        .await
        .expect("load child recovery after retry attempt")
        .expect("persisted child recovery after retry attempt");
    assert_eq!(recovery.agent_id, child_id);
    assert!(!recovery.retry.eligible, "retry eligibility is not usable");
    if durable_retry {
        assert_eq!(
            recovery
                .terminal_outcome
                .expect("terminal outcome after retry")
                .status,
            TurnCompletionStatus::Completed
        );
    } else {
        assert_eq!(
            recovery.retry.block_reason,
            Some(rcode_protocol::AgentRetryBlockReason::UnverifiedFreshness)
        );
    }
    lease
        .release()
        .await
        .expect("release retry-attempt inspection lease");
    let root_history = controller
        .load_session_messages(&session_id)
        .await
        .expect("load root history after child retry attempt");
    let retry_result = child_resume_find_tool_result(&root_history, "child-resume-retry-call");
    if durable_retry {
        assert!(!child_resume_result_is_error(retry_result));
        assert!(retry_result.content.starts_with(&format!(
            "child agent id: {}\nsubagent status: completed\n",
            child_id.0
        )));
        assert!(retry_result.content.contains(CHILD_RESUME_RETRIED_ANSWER));
    } else {
        assert!(
            child_resume_result_is_error(retry_result),
            "task omission across reopen must be refused as a tool error"
        );
        assert!(
            retry_result.content.contains(&format!(
                "resume_subagent: child '{}' cannot retry without input: unverified freshness; no automatic replay; supply a new nonempty 'task' to continue.",
                child_id.0
            )),
            "unexpected unverified reopen refusal: {}",
            retry_result.content
        );
    }

    let continued_turn = controller
        .submit_turn_and_wait(
            child_resume_operation(&root),
            &session_id,
            TurnId::new("child-resume-continue-turn"),
            CHILD_RESUME_ROOT_CONTINUE_INPUT.to_string(),
            "chatbot-child-resume-test".to_string(),
        )
        .await
        .expect("child continuation root turn completes");
    assert_eq!(continued_turn.outcome.status, TurnCompletionStatus::Completed);
    assert_eq!(
        continued_turn.outcome.final_content.as_deref(),
        Some(CHILD_RESUME_ROOT_CONTINUE_DONE)
    );
    {
        let calls = child_calls.lock().expect("child call log lock");
        let expected_calls = if durable_retry { 2 } else { 1 };
        assert_eq!(calls.len(), expected_calls);
        let last_call = calls.last().expect("continuation invoked the child provider");
        assert_eq!(
            last_call.user_messages,
            vec![
                CHILD_RESUME_INTERRUPTED_TASK.to_string(),
                CHILD_RESUME_CONTINUED_TASK.to_string(),
            ]
        );
        let expected_assistants = if durable_retry {
            vec![CHILD_RESUME_RETRIED_ANSWER.to_string()]
        } else {
            Vec::new()
        };
        assert_eq!(last_call.assistant_messages, expected_assistants);
    }
    let expected_child_messages: Vec<(Role, String)> = if durable_retry {
        vec![
            (Role::User, CHILD_RESUME_INTERRUPTED_TASK.to_string()),
            (Role::Assistant, CHILD_RESUME_RETRIED_ANSWER.to_string()),
            (Role::User, CHILD_RESUME_CONTINUED_TASK.to_string()),
            (Role::Assistant, CHILD_RESUME_CONTINUED_ANSWER.to_string()),
        ]
    } else {
        vec![
            (Role::User, CHILD_RESUME_INTERRUPTED_TASK.to_string()),
            (Role::User, CHILD_RESUME_CONTINUED_TASK.to_string()),
            (Role::Assistant, CHILD_RESUME_CONTINUED_ANSWER.to_string()),
        ]
    };
    let lease = store
        .lease_session(&session_id)
        .await
        .expect("lease session after child continuation");
    let registrations = lease
        .list_child_conversations()
        .await
        .expect("list child registrations after continuation")
        .expect("JSONL supports child registrations");
    assert_eq!(registrations.len(), 1);
    let registration = &registrations[0];
    assert_eq!(registration.child_agent_id, child_id);
    assert_eq!(registration.parent_agent_id, root_agent_id);
    assert_eq!(registration.role.as_deref(), Some("reviewer"));
    assert_eq!(registration.title.as_deref(), Some(CHILD_RESUME_TITLE));
    assert_eq!(registration.context_mode, ContextMode::Isolated);
    assert_eq!(registration.created_at, Some(created_at));
    let resumed_at_after_continuation = registration
        .resumed_at
        .expect("admitted explicit continuation updated recency");
    let child_history = lease
        .load_messages(&child_id)
        .await
        .expect("load child history after continuation");
    let child_messages: Vec<(Role, String)> = child_history
        .iter()
        .map(|message| (message.role, message.content.clone()))
        .collect();
    assert_eq!(child_messages, expected_child_messages);
    let recovery = lease
        .load_agent_recovery(&child_id)
        .await
        .expect("load child recovery after continuation")
        .expect("persisted child recovery after continuation");
    assert_eq!(recovery.agent_id, child_id);
    assert_eq!(recovery.launch_kind, AgentLaunchKind::Builtin);
    assert_eq!(recovery.parent_agent_id.as_ref(), Some(&root_agent_id));
    assert_eq!(recovery.role.as_deref(), Some("reviewer"));
    assert_eq!(recovery.context_mode, ContextMode::Isolated);
    assert!(!recovery.retry.eligible);
    let terminal = recovery
        .terminal_outcome
        .expect("terminal outcome after continuation");
    assert_eq!(terminal.status, TurnCompletionStatus::Completed);
    assert!(!terminal.retryable_interruption);
    lease
        .release()
        .await
        .expect("release continuation inspection lease");
    let root_history = controller
        .load_session_messages(&session_id)
        .await
        .expect("load root history after child continuation");
    let continued_result =
        child_resume_find_tool_result(&root_history, "child-resume-continue-call");
    assert!(!child_resume_result_is_error(continued_result));
    assert!(continued_result.content.starts_with(&format!(
        "child agent id: {}\nsubagent status: completed\n",
        child_id.0
    )));
    assert!(continued_result
        .content
        .contains(CHILD_RESUME_CONTINUED_ANSWER));
    let view = controller
        .inspect_subagent(&session_id, &child_id)
        .await
        .expect("inspect child after continuation")
        .expect("child view after continuation");
    assert_eq!(view.summary.child_agent_id, child_id);
    assert_eq!(view.summary.parent_agent_id, root_agent_id);
    assert_eq!(view.summary.title.as_deref(), Some(CHILD_RESUME_TITLE));
    assert_eq!(view.summary.role.as_deref(), Some("reviewer"));
    assert_eq!(view.summary.context_mode, ContextMode::Isolated);
    assert!(!view.summary.running);
    assert!(view.summary.resumed_at.is_some());
    assert!(view
        .messages
        .iter()
        .any(|message| message.role == Role::Assistant
            && message.content == CHILD_RESUME_CONTINUED_ANSWER));

    let refused_turn = controller
        .submit_turn_and_wait(
            child_resume_operation(&root),
            &session_id,
            TurnId::new("child-resume-refuse-turn"),
            CHILD_RESUME_ROOT_REFUSE_INPUT.to_string(),
            "chatbot-child-resume-test".to_string(),
        )
        .await
        .expect("child refusal root turn completes");
    assert_eq!(refused_turn.outcome.status, TurnCompletionStatus::Completed);
    assert_eq!(
        refused_turn.outcome.final_content.as_deref(),
        Some(CHILD_RESUME_ROOT_REFUSE_DONE)
    );
    {
        let calls = child_calls.lock().expect("child call log lock");
        let expected_calls = if durable_retry { 2 } else { 1 };
        assert_eq!(
            calls.len(),
            expected_calls,
            "refused retry after completion must not dispatch the child provider"
        );
    }
    let lease = store
        .lease_session(&session_id)
        .await
        .expect("lease session after child refusal");
    let registrations = lease
        .list_child_conversations()
        .await
        .expect("list child registrations after refusal")
        .expect("JSONL supports child registrations");
    assert_eq!(registrations.len(), 1);
    assert_eq!(registrations[0].child_agent_id, child_id);
    assert_eq!(registrations[0].parent_agent_id, root_agent_id);
    assert_eq!(registrations[0].role.as_deref(), Some("reviewer"));
    assert_eq!(registrations[0].title.as_deref(), Some(CHILD_RESUME_TITLE));
    assert_eq!(registrations[0].context_mode, ContextMode::Isolated);
    assert_eq!(registrations[0].created_at, Some(created_at));
    assert_eq!(
        registrations[0].resumed_at,
        Some(resumed_at_after_continuation),
        "refused resume must not refresh recency"
    );
    let child_history = lease
        .load_messages(&child_id)
        .await
        .expect("load child history after refusal");
    let child_messages: Vec<(Role, String)> = child_history
        .iter()
        .map(|message| (message.role, message.content.clone()))
        .collect();
    assert_eq!(child_messages, expected_child_messages);
    let recovery = lease
        .load_agent_recovery(&child_id)
        .await
        .expect("load child recovery after refusal")
        .expect("persisted child recovery after refusal");
    assert_eq!(recovery.agent_id, child_id);
    assert!(!recovery.retry.eligible);
    assert_eq!(
        recovery.retry.block_reason,
        Some(rcode_protocol::AgentRetryBlockReason::Completed)
    );
    assert_eq!(
        recovery
            .terminal_outcome
            .expect("terminal outcome after refusal")
            .status,
        TurnCompletionStatus::Completed
    );
    lease
        .release()
        .await
        .expect("release refusal inspection lease");
    let root_history = controller
        .load_session_messages(&session_id)
        .await
        .expect("load root history after child refusal");
    let refusal_result = child_resume_find_tool_result(&root_history, "child-resume-refuse-call");
    assert!(
        child_resume_result_is_error(refusal_result),
        "completed child retry must be rejected as a tool error"
    );
    assert!(
        refusal_result.content.contains(&format!(
            "resume_subagent: child '{}' completed; supply a new nonempty 'task' to continue.",
            child_id.0
        )),
        "unexpected refusal result: {}",
        refusal_result.content
    );

    root.request_shutdown();
    tokio::time::timeout(Duration::from_secs(5), engine_task)
        .await
        .expect("reopened child-resume engine shuts down")
        .expect("reopened child-resume engine task joins")
        .expect("reopened child-resume engine lifecycle succeeds");
}
