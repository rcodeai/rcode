mod common;

use common::MockProvider;
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, ConfigDocument, EngineBuilder,
    InMemoryCheckpointBackend, ScopeFilter,
};
use rcode_protocol::{
    topics, AgentId, DialogMessage, ProviderRegistry, Role, SessionStore, ToolRegistry,
    TurnCompletionStatus, TurnId, TurnSubmittedEvent,
};
use std::path::Path;
use std::sync::Arc;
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
