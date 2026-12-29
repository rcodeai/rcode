//! `AGT-API-08` durable entry load/validation and no close/shutdown snapshot tests.

mod common;

use common::{
    as_provider, operation_context, text_response, wait_until, within, FakeProvider, Gate, Harness,
    MemoryStore, Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_protocol::{
    keys, topics, AgentContextState, AgentId, AgentMailbox, AgentMailboxMessage, ArtifactEntry,
    ArtifactStore, DataNamespace, DataExpectation, MessageId, SessionDataBinding, SessionDataGrant,
    SessionDataOwner, SessionId, SessionStore, TurnCompletionStatus, TurnId,
};
use std::sync::{Arc, Mutex};

fn config(mailbox_capacity: usize) -> AgentRuntimeConfig {
    AgentRuntimeConfig {
        default_provider: "fake".to_string(),
        default_model: "m".to_string(),
        mailbox_capacity,
        ..AgentRuntimeConfig::default()
    }
}

fn mailbox_namespace() -> DataNamespace {
    DataNamespace::parse("agent_runtime.mailbox").expect("mailbox namespace")
}

fn artifact_namespace() -> DataNamespace {
    DataNamespace::parse("agent_runtime.artifacts").expect("artifact namespace")
}

#[derive(Default)]
struct Probe {
    entered: Gate,
    release: Gate,
    mailbox: Mutex<Option<Arc<AgentMailbox>>>,
    context: Mutex<Option<AgentContextState>>,
}

fn provider(probe: Arc<Probe>) -> Arc<FakeProvider> {
    let responder: Respond = Arc::new(move |scope, request, _index| {
        let probe = Arc::clone(&probe);
        Box::pin(async move {
            *probe.mailbox.lock().unwrap() = Some(
                scope
                    .get_inherited(&keys::AGENT_MAILBOX)
                    .expect("mailbox lookup")
                    .expect("mailbox"),
            );
            *probe.context.lock().unwrap() = Some(
                scope
                    .get_inherited(&keys::AGENT_CONTEXT)
                    .expect("context lookup")
                    .expect("context"),
            );
            let artifacts: Arc<ArtifactStore> = scope
                .get_inherited(&keys::SHARED_ARTIFACTS)
                .expect("artifact lookup")
                .expect("artifact store");
            assert_eq!(
                artifacts.latest("notes").map(|entry| entry.content),
                Some("saved artifact".to_string())
            );
            assert!(request.messages.iter().any(|message| {
                message.content.contains("durable body")
            }));
            probe.entered.open();
            probe.release.wait().await;
            Ok(text_response("ok"))
        })
    });
    FakeProvider::new("fake", responder)
}

async fn start(
    config: &AgentRuntimeConfig,
    store: Arc<MemoryStore>,
    provider: Arc<FakeProvider>,
) -> Harness {
    Harness::start(config, move |root, providers, _tools| {
        let service: Arc<dyn SessionStore> = store;
        root.register_service::<dyn SessionStore>(service)
            .expect("store service");
        providers.declare_provider(as_provider(provider));
    })
    .await
}

async fn seed_durable(
    store: &Arc<MemoryStore>,
    session_id: &SessionId,
    root_agent: &AgentId,
    mailbox_capacity: usize,
    message_id: &str,
    body: &str,
) {
    let lease = store.lease_session(session_id).await.expect("lease");
    let (capability, revoker) = SessionDataGrant::new(Arc::clone(&lease));
    let mailbox = AgentMailbox::new(mailbox_capacity);
    let mailbox_binding = SessionDataBinding::new(
        Arc::clone(&capability),
        SessionDataOwner::Agent(root_agent.clone()),
        mailbox_namespace(),
    );
    mailbox
        .push(
            &mailbox_binding,
            AgentMailboxMessage {
                session_id: session_id.clone(),
                from: AgentId::new("peer"),
                to: root_agent.clone(),
                kind: "note".to_string(),
                body: body.to_string(),
                message_id: MessageId::new(message_id),
            },
        )
        .await
        .expect("mailbox push");
    let artifact_binding = SessionDataBinding::new(
        Arc::clone(&capability),
        SessionDataOwner::Session,
        artifact_namespace(),
    );
    let artifacts = ArtifactStore::new();
    artifacts
        .append(
            &artifact_binding,
            ArtifactEntry {
                key: "notes".to_string(),
                author: root_agent.clone(),
                content: "saved artifact".to_string(),
                created_at_ms: 1,
            },
        )
        .await
        .expect("artifact append");
    revoker.revoke();
    lease.release().await.expect("release");
}

#[tokio::test]
async fn attach_loads_durable_mailbox_and_artifacts_without_replay() {
    within(async {
        let store = MemoryStore::new();
        let first = start(&config(2), Arc::clone(&store), FakeProvider::new(
            "fake",
            Arc::new(|_, _, _| Box::pin(async { Ok(text_response("unused")) })),
        ))
        .await;
        let meta = first.create_session().await;
        first
            .controller
            .close_session(operation_context(), &meta.session_id, "seed".to_string())
            .await
            .expect("close")
            .outcome;
        first.stop().await;
        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        seed_durable(
            &store,
            &meta.session_id,
            &root_agent,
            3,
            "msg-1",
            "durable body",
        )
        .await;

        let probe = Arc::new(Probe::default());
        let second_provider = provider(Arc::clone(&probe));
        let second = start(&config(3), Arc::clone(&store), Arc::clone(&second_provider))
            .await;
        second
            .controller
            .attach_session(operation_context(), &meta.session_id)
            .await
            .expect("attach")
            .outcome;
        assert_eq!(second_provider.call_count(), 0, "attach must not replay");

        let mut completed = second.subscribe(&topics::SESSION_TURN_COMPLETED);
        second.submit(&meta.session_id, "probe", "probe").await;
        probe.entered.wait().await;
        let mailbox = probe.mailbox.lock().unwrap().clone().expect("mailbox");
        assert_eq!(
            mailbox.snapshot().capacity,
            3,
            "durable capacity overrides current config"
        );
        wait_until(|| probe.context.lock().unwrap().is_some()).await;
        probe.release.open();
        let done = Harness::next_completion(&mut completed, &TurnId::new("probe")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        second.stop().await;
    })
    .await;
}

#[tokio::test]
async fn close_and_shutdown_write_no_snapshot_entries() {
    within(async {
        let store = MemoryStore::new();
        let harness = start(
            &config(2),
            Arc::clone(&store),
            FakeProvider::new(
                "fake",
                Arc::new(|_, _, _| Box::pin(async { Ok(text_response("unused")) })),
            ),
        )
        .await;
        let meta = harness.create_session().await;
        harness
            .controller
            .close_session(operation_context(), &meta.session_id, "close".to_string())
            .await
            .expect("close");
        let lease = store.lease_session(&meta.session_id).await.expect("lease");
        let legacy = DataNamespace::parse("agent_runtime").unwrap();
        assert!(lease
            .data_keys(&SessionDataOwner::Session, &legacy)
            .await
            .expect("legacy keys")
            .is_empty());
        assert!(lease
            .data_keys(
                &SessionDataOwner::Agent(AgentId::new(format!("{}.agent-0", meta.session_id.0))),
                &mailbox_namespace(),
            )
            .await
            .expect("mailbox keys")
            .is_empty());
        lease.release().await.expect("release");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn malformed_durable_entry_rejects_attach_without_handle() {
    within(async {
        let store = MemoryStore::new();
        let first = start(
            &config(2),
            Arc::clone(&store),
            FakeProvider::new(
                "fake",
                Arc::new(|_, _, _| Box::pin(async { Ok(text_response("unused")) })),
            ),
        )
        .await;
        let meta = first.create_session().await;
        first
            .controller
            .close_session(operation_context(), &meta.session_id, "seed".to_string())
            .await
            .expect("close");
        first.stop().await;
        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let lease = store.lease_session(&meta.session_id).await.expect("lease");
        lease
            .data_set(
                &SessionDataOwner::Agent(root_agent),
                &mailbox_namespace(),
                "msg-bad",
                DataExpectation::Any,
                serde_json::json!({ "version": 9 }),
            )
            .await
            .expect("bad entry");
        lease.release().await.expect("release");

        let probe = Arc::new(Probe::default());
        let second_provider = provider(probe);
        let second = start(&config(2), Arc::clone(&store), Arc::clone(&second_provider)).await;
        assert!(second
            .controller
            .attach_session(operation_context(), &meta.session_id)
            .await
            .is_err());
        assert!(second
            .controller
            .list_active_sessions()
            .await
            .expect("active")
            .is_empty());
        assert_eq!(second_provider.call_count(), 0);
        second.stop().await;
    })
    .await;
}

#[tokio::test]
async fn delete_removes_durable_entries() {
    within(async {
        let store = MemoryStore::new();
        let harness = start(
            &config(2),
            Arc::clone(&store),
            FakeProvider::new(
                "fake",
                Arc::new(|_, _, _| Box::pin(async { Ok(text_response("unused")) })),
            ),
        )
        .await;
        let meta = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        seed_durable(&store, &meta.session_id, &root_agent, 2, "m", "body").await;
        harness
            .controller
            .delete_session_confirmed(operation_context(), &meta.session_id)
            .await
            .expect("delete");
        assert!(store.lease_session(&meta.session_id).await.is_err());
        harness.stop().await;
    })
    .await;
}
