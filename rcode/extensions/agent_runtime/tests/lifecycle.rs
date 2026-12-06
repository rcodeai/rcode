//! `AGT-API-01`, `AGT-API-02`, `AGT-API-03`: extension identity/ordering, service registration,
//! auto-created sessions, concurrency limits, fallback minimal compositions, and full `Engine`
//! lifecycle participation.

mod common;

use common::{
    as_provider, as_store, config_document, text_response, within, FakeProvider, Gate, Harness,
    MemoryStore, Respond, STORE_IDENTITY,
};
use rcode_agent_runtime::{create_extension, AgentRuntimeConfig};
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, ConfigDocument, CoreError, EngineBuilder,
    InMemoryCheckpointBackend, Scope, ScopeFilter,
};
use rcode_protocol::{
    keys, session_metadata_keys, topics, AgentId, DialogMessage, ProviderRegistry, Role,
    SessionController, SessionId, SessionMeta, SessionStore, StatusBarRegistry, SubagentSpawner,
    ToolRegistry, TurnCompletionStatus, TurnId, TurnSubmittedEvent,
};
use std::collections::BTreeMap;
use std::sync::Arc;

#[tokio::test]
async fn factory_exposes_required_identity_and_soft_ordering() {
    let extension = create_extension().expect("factory must succeed");
    assert_eq!(extension.name(), "agent_runtime");
    assert!(extension.depends_on().is_empty());
    assert_eq!(
        extension.after(),
        &["config_loader", "session_store", "llm_providers", "tool_runtime"]
    );
}

#[tokio::test]
async fn init_registers_services_and_uses_default_config_when_section_absent() {
    within(async {
        let root = Scope::new_root(ConfigDocument::new());
        let extension = create_extension().expect("factory");
        extension.init(&root).await.expect("init with defaults");
        root.config_store()
            .freeze_startup()
            .expect("freeze standalone startup configuration");

        let controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller service");
        let spawner = root
            .require_service::<dyn SubagentSpawner>()
            .expect("subagent spawner service");
        assert_eq!(controller.list_active_sessions().await.unwrap().len(), 0);
        drop(spawner);

        let config = root
            .config()
            .section_or_default::<AgentRuntimeConfig>("agent_runtime")
            .expect("default section");
        let defaults = AgentRuntimeConfig::default();
        assert_eq!(config.default_provider, defaults.default_provider);
        assert_eq!(config.max_tool_iterations, defaults.max_tool_iterations);
        assert_eq!(config.mailbox_capacity, defaults.mailbox_capacity);

        extension.shutdown(&root).await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn invalid_initial_configuration_is_rejected() {
    let mut section = serde_json::to_value(AgentRuntimeConfig::default()).expect("serialize");
    section["max_tool_iterations"] = serde_json::json!(0);
    let mut document = ConfigDocument::new();
    document.insert("agent_runtime".to_string(), section);
    let root = Scope::new_root(document);
    let error = create_extension()
        .unwrap()
        .init(&root)
        .await
        .expect_err("invalid initial configuration must be rejected");
    assert!(
        matches!(error, CoreError::Config(_)),
        "unexpected error: {error:?}"
    );
}

#[tokio::test]
async fn zero_mailbox_capacity_is_rejected_at_startup() {
    let mut section = serde_json::to_value(AgentRuntimeConfig::default()).expect("serialize");
    section["mailbox_capacity"] = serde_json::json!(0);
    let mut document = ConfigDocument::new();
    document.insert("agent_runtime".to_string(), section);
    let root = Scope::new_root(document);
    let error = create_extension()
        .unwrap()
        .init(&root)
        .await
        .expect_err("mailbox_capacity = 0 must be rejected at startup");
    match error {
        CoreError::Config(message) => assert!(
            message.contains("mailbox_capacity"),
            "unexpected rejection: {message}"
        ),
        other => panic!("unexpected error: {other:?}"),
    }
    assert!(!root.config_store().is_startup_frozen());
}

#[tokio::test]
async fn engine_lifecycle_runs_a_turn_and_closes_sessions() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "fake-model".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let engine = EngineBuilder::new()
            .register_arc(create_extension().unwrap())
            .expect("register extension")
            .with_initial_config(config_document(&config))
            .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
            .build()
            .expect("build engine");
        let root = engine.root_scope();
        root.register_service::<dyn CheckpointBackend>(Arc::new(
            InMemoryCheckpointBackend::new(),
        ))
        .expect("in-memory checkpoint backend");

        let providers = Arc::new(ProviderRegistry::new());
        let responder: Respond = Arc::new(
            |_scope: Scope,
             request: rcode_protocol::LlmRequest,
             _index: usize|
             -> rcode_core::BoxFuture<
                'static,
                rcode_core::CoreResult<rcode_protocol::LlmResponse>,
            > {
                let input = request
                    .messages
                    .iter()
                    .rev()
                    .find(|message| message.role == Role::User)
                    .map(|message| message.content.clone())
                    .unwrap_or_default();
                Box::pin(async move { Ok(common::text_response(&format!("echo:{input}"))) })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        providers
            .register(common::as_provider(Arc::clone(&provider)))
            .expect("register provider");
        root.register_service::<ProviderRegistry>(Arc::clone(&providers))
            .unwrap();
        root.register_service::<ToolRegistry>(Arc::new(ToolRegistry::new()))
            .unwrap();

        engine.init().await.expect("engine init");
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("controller service");
        let mut created = root
            .event_bus()
            .subscribe(&topics::SESSION_CREATED, ScopeFilter::All)
            .unwrap();
        let mut completed = root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .unwrap();
        let mut closed = root
            .event_bus()
            .subscribe(&topics::SESSION_CLOSED, ScopeFilter::All)
            .unwrap();

        let engine_task = tokio::spawn(async move { engine.run().await });
        let meta = controller
            .create_session(None, Vec::new(), BTreeMap::new())
            .await
            .expect("create session");
        let created_event = created.recv().await.expect("session created event");
        assert_eq!(created_event.payload.meta.session_id, meta.session_id);

        root.event_bus()
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                &root,
                "test",
                None,
                TurnSubmittedEvent {
                    session_id: meta.session_id.clone(),
                    turn_id: TurnId::new("engine-turn"),
                    input: "hi".to_string(),
                    source_frontend: "test".to_string(),
                },
            )
            .await
            .unwrap();
        let completed_event = Harness::next_completion(&mut completed, &TurnId::new("engine-turn")).await;
        assert_eq!(completed_event.status, TurnCompletionStatus::Completed);
        assert_eq!(completed_event.final_content.as_deref(), Some("echo:hi"));

        root.cancel();
        engine_task
            .await
            .expect("engine task join")
            .expect("engine lifecycle result");

        let closed_event = closed.recv().await.expect("session closed event");
        assert_eq!(closed_event.payload.session_id, meta.session_id);
        assert_eq!(provider.call_count(), 1);
    })
    .await;
}

#[tokio::test]
async fn auto_create_session_routes_turn_into_a_new_session() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            auto_create_session: true,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             _request: rcode_protocol::LlmRequest,
             _index: usize|
             -> rcode_core::BoxFuture<
                'static,
                rcode_core::CoreResult<rcode_protocol::LlmResponse>,
            > {
                Box::pin(async move { Ok(common::text_response("auto reply")) })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers
                .register(common::as_provider(Arc::clone(&provider)))
                .unwrap();
        })
        .await;

        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(
                &rcode_protocol::SessionId::new("adhoc-session"),
                "auto-1",
                "hello",
            )
            .await;

        let created_event = created.recv().await.expect("auto-created session event");
        assert_eq!(
            created_event.payload.meta.session_id,
            rcode_protocol::SessionId::new("adhoc-session")
        );
        let completed_event =
            Harness::next_completion(&mut completed, &TurnId::new("auto-1")).await;
        assert_eq!(completed_event.status, TurnCompletionStatus::Completed);
        assert_eq!(completed_event.final_content.as_deref(), Some("auto reply"));

        let sessions = harness.controller.list_active_sessions().await.unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].session_id.0, "adhoc-session");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn unknown_session_without_auto_create_reports_a_failed_turn() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            auto_create_session: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             _request: rcode_protocol::LlmRequest,
             _index: usize|
             -> rcode_core::BoxFuture<
                'static,
                rcode_core::CoreResult<rcode_protocol::LlmResponse>,
            > {
                Box::pin(async move { Ok(common::text_response("must not run")) })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers
                .register(common::as_provider(Arc::clone(&provider)))
                .unwrap();
        })
        .await;

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&rcode_protocol::SessionId::new("missing"), "lost", "hello")
            .await;
        let completed_event = Harness::next_completion(&mut completed, &TurnId::new("lost")).await;
        assert_eq!(completed_event.status, TurnCompletionStatus::Failed);
        assert!(
            completed_event
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("unknown session"),
            "unexpected error: {:?}",
            completed_event.error
        );
        assert_eq!(provider.call_count(), 0);
        assert!(harness
            .controller
            .list_active_sessions()
            .await
            .unwrap()
            .is_empty());
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn concurrent_session_creation_limit_is_enforced_and_released_on_close() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_concurrent_sessions: 1,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             _request: rcode_protocol::LlmRequest,
             _index: usize|
             -> rcode_core::BoxFuture<
                'static,
                rcode_core::CoreResult<rcode_protocol::LlmResponse>,
            > {
                Box::pin(async move { Ok(common::text_response("ok")) })
            },
        );
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers
                .register(common::as_provider(FakeProvider::new("fake", responder)))
                .unwrap();
        })
        .await;

        let first = harness.create_session().await;
        let error = harness
            .controller
            .create_session(None, Vec::new(), BTreeMap::new())
            .await
            .expect_err("second session must hit the limit");
        match error {
            CoreError::LimitExceeded { resource, limit } => {
                assert_eq!(resource, "concurrent_sessions");
                assert_eq!(limit, 1);
            }
            other => panic!("unexpected error: {other:?}"),
        }

        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        harness
            .controller
            .close_session(&first.session_id, "done".to_string())
            .await
            .expect("close session");
        let closed_event = closed.recv().await.expect("closed event");
        assert_eq!(closed_event.payload.session_id, first.session_id);

        let second = harness
            .controller
            .create_session(None, Vec::new(), BTreeMap::new())
            .await
            .expect("limit slot must be released");
        assert_ne!(second.session_id, first.session_id);
        assert_eq!(harness.controller.list_active_sessions().await.unwrap().len(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn fallback_store_keeps_history_within_the_internal_store() {
    within(async {
        // Minimal composition: no SessionStore service is registered (`AGT-DEC-02`).
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             request: rcode_protocol::LlmRequest,
             index: usize|
             -> rcode_core::BoxFuture<
                'static,
                rcode_core::CoreResult<rcode_protocol::LlmResponse>,
            > {
                let last_user = request
                    .messages
                    .iter()
                    .rev()
                    .find(|message| message.role == Role::User)
                    .map(|message| message.content.clone())
                    .unwrap_or_default();
                Box::pin(async move {
                    Ok(common::text_response(&format!("{index}:{last_user}")))
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers
                .register(common::as_provider(Arc::clone(&provider)))
                .unwrap();
            assert!(root.service::<dyn rcode_protocol::SessionStore>().is_none());
        })
        .await;

        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "f1", "first").await;
        Harness::next_completion(&mut completed, &TurnId::new("f1")).await;
        harness.submit(&meta.session_id, "f2", "second").await;
        let second = Harness::next_completion(&mut completed, &TurnId::new("f2")).await;
        assert_eq!(second.status, TurnCompletionStatus::Completed);

        let requests = provider.requests();
        let second_request = &requests[1];
        let contents: Vec<&str> = second_request
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(
            contents,
            vec!["first", "0:first", "second"],
            "fallback history must persist across turns"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn create_session_with_receipt_returns_the_actual_publication_id() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |_root, _providers, _tools| {}).await;
        let mut created = harness.subscribe(&topics::SESSION_CREATED);

        let (meta, receipt) = harness
            .controller
            .create_session_with_receipt(None, Vec::new(), BTreeMap::new())
            .await
            .expect("create with receipt");
        let envelope = created.recv().await.expect("session created event");
        assert_eq!(envelope.payload.meta.session_id, meta.session_id);
        assert_eq!(
            receipt,
            Some(envelope.id),
            "the receipt must be the exact session.created publication ID"
        );

        // The receipt-bearing companion shares create_session semantics: one event per create.
        let (second_meta, second_receipt) = harness
            .controller
            .create_session_with_receipt(None, Vec::new(), BTreeMap::new())
            .await
            .expect("second create with receipt");
        let second_envelope = created.recv().await.expect("second session created event");
        assert_eq!(
            second_envelope.payload.meta.session_id,
            second_meta.session_id
        );
        assert_eq!(second_receipt, Some(second_envelope.id));
        assert_ne!(second_envelope.id, envelope.id);
        harness.stop().await;
    })
    .await;
}

fn stored_meta(session_id: &str) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(session_id),
        title: Some("stored title".to_string()),
        created_at_ms: 7,
        tags: vec!["stored".to_string()],
        metadata: BTreeMap::from([("origin".to_string(), "other-process".to_string())]),
        extra: serde_json::Map::new(),
    }
}

#[tokio::test]
async fn attach_session_admits_a_stored_session_via_a_standalone_leased_read() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            auto_create_session: false,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, _providers, _tools| {
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;

        let stored = stored_meta("stored-session");
        store
            .create_session(stored.clone())
            .await
            .expect("store session in another process");
        let seeded_agent = AgentId::new("seed-agent");
        let seeded = vec![
            DialogMessage::user("seed history", 1),
            DialogMessage::assistant("seed reply", Vec::new(), 2),
        ];
        let lease = store
            .lease_session(&stored.session_id)
            .await
            .expect("seed history through a standalone lease");
        for message in &seeded {
            lease
                .append_message(&seeded_agent, message.clone())
                .await
                .expect("append seeded history");
        }
        lease.release().await.expect("release seeding lease");

        let created_before = store.create_session_calls();
        let load_before = store.load_session_calls();
        let acquired_before = store.internal_lease_acquisitions();
        let released_before = store.internal_lease_releases();
        let lease_calls_before = store.lease_session_calls();
        let mut created = harness.subscribe(&topics::SESSION_CREATED);

        let attached = harness
            .controller
            .attach_session(&stored.session_id)
            .await
            .expect("attach stored session");
        assert_eq!(attached, stored);
        assert_eq!(store.create_session_calls(), created_before);
        assert_eq!(store.load_session_calls(), load_before + 1);
        assert_eq!(
            store.internal_lease_acquisitions(),
            acquired_before + 1,
            "load_session must acquire the session lease internally"
        );
        assert_eq!(
            store.internal_lease_releases(),
            released_before + 1,
            "load_session must release its internal lease before returning"
        );
        assert_eq!(store.lease_session_calls(), lease_calls_before);
        assert_eq!(
            store.messages(&stored.session_id, &seeded_agent),
            seeded,
            "attach must leave stored history untouched"
        );
        assert!(
            harness
                .controller
                .list_active_sessions()
                .await
                .unwrap()
                .iter()
                .any(|meta| meta.session_id == stored.session_id)
        );

        // Attach publishes no `session.created`: after a later create, the next event is that
        // create, never the attach.
        let new_meta = harness
            .controller
            .create_session(None, Vec::new(), BTreeMap::new())
            .await
            .expect("create a live session");
        let next_event = created.recv().await.expect("next session.created event");
        assert_eq!(
            next_event.payload.meta.session_id, new_meta.session_id,
            "attach_session must not publish a session.created event"
        );

        // A second attach is an idempotent no-op with no store read and no new lease.
        let load_before = store.load_session_calls();
        let acquired_before = store.internal_lease_acquisitions();
        let lease_calls_before = store.lease_session_calls();
        let again = harness
            .controller
            .attach_session(&stored.session_id)
            .await
            .expect("second attach");
        assert_eq!(again, stored);
        assert_eq!(store.load_session_calls(), load_before);
        assert_eq!(store.internal_lease_acquisitions(), acquired_before);
        assert_eq!(store.lease_session_calls(), lease_calls_before);

        let mut active: Vec<String> = harness
            .controller
            .list_active_sessions()
            .await
            .unwrap()
            .into_iter()
            .map(|meta| meta.session_id.0)
            .collect();
        let mut expected = vec!["stored-session".to_string(), new_meta.session_id.0.clone()];
        active.sort();
        expected.sort();
        assert_eq!(active, expected);

        let missing = SessionId::new("missing-session");
        match harness
            .controller
            .attach_session(&missing)
            .await
            .expect_err("missing stored session must fail")
        {
            CoreError::External { extension, .. } => assert_eq!(extension, STORE_IDENTITY),
            other => panic!("unexpected attach error: {other:?}"),
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn concurrent_attaches_yield_one_live_handle_and_one_store_read() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, _providers, _tools| {
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        let stored = stored_meta("stored-concurrent");
        store
            .create_session(stored.clone())
            .await
            .expect("store session");

        let load_before = store.load_session_calls();
        let acquired_before = store.internal_lease_acquisitions();
        let released_before = store.internal_lease_releases();
        let lease_calls_before = store.lease_session_calls();

        let hold = Gate::new();
        let entered = store.load_entered();
        store.hold_loads_until(hold.clone());
        let opener = tokio::spawn(async move {
            entered.wait().await;
            hold.open();
        });
        let (first, second) = tokio::join!(
            harness.controller.attach_session(&stored.session_id),
            harness.controller.attach_session(&stored.session_id),
        );
        opener.await.expect("opener task joins");
        assert_eq!(first.expect("first attach"), stored);
        assert_eq!(second.expect("second attach"), stored);
        assert_eq!(
            store.load_session_calls(),
            load_before + 1,
            "the per-session attach gate must serialize the standalone read"
        );
        assert_eq!(store.internal_lease_acquisitions(), acquired_before + 1);
        assert_eq!(store.internal_lease_releases(), released_before + 1);
        assert_eq!(store.lease_session_calls(), lease_calls_before);
        let active = harness.controller.list_active_sessions().await.unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].session_id, stored.session_id);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn submitting_for_a_stored_but_unattached_session_never_implies_attach() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            auto_create_session: true,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, _providers, _tools| {
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        let stored = stored_meta("stored-idle");
        store
            .create_session(stored.clone())
            .await
            .expect("store session");
        let load_before = store.load_session_calls();
        let create_before = store.create_session_calls();
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness
            .submit(&stored.session_id, "implicit-attach", "hello")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("implicit-attach")).await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert!(
            done.error
                .as_deref()
                .unwrap_or_default()
                .contains("already exists"),
            "unexpected error: {:?}",
            done.error
        );
        assert_eq!(
            store.load_session_calls(),
            load_before,
            "turn submission must not read stored metadata"
        );
        assert_eq!(
            store.create_session_calls(),
            create_before + 1,
            "the auto-create path attempts a duplicate create instead of attaching"
        );
        assert!(
            harness
                .controller
                .list_active_sessions()
                .await
                .unwrap()
                .is_empty(),
            "a stored-but-unattached session must stay out of the live set"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn agent_context_state_is_published_on_the_main_agent_scope() {
    within(async {
        let responder: Respond = Arc::new(
            |_scope: Scope,
             _request: rcode_protocol::LlmRequest,
             _index: usize|
             -> rcode_core::BoxFuture<
                'static,
                rcode_core::CoreResult<rcode_protocol::LlmResponse>,
            > {
                Box::pin(async move { Ok(common::text_response("ok")) })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers
                .register(common::as_provider(Arc::clone(&provider)))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "ctx", "hello").await;
        Harness::next_completion(&mut completed, &TurnId::new("ctx")).await;

        let turn_scope = provider.scope(0);
        let context = turn_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .expect("agent context");
        assert_eq!(context.session_id, meta.session_id);
        assert_eq!(context.depth, 0);
        assert!(context.parent_agent_id.is_none());
        assert!(context.allowed_tools.is_none());
        assert!(turn_scope
            .get_inherited(&keys::AGENT_MAILBOX)
            .unwrap()
            .is_some());
        assert!(turn_scope
            .get_inherited(&keys::SHARED_ARTIFACTS)
            .unwrap()
            .is_some());
        // A turn scope pins a snapshot and publishes its iteration counter.
        assert!(turn_scope.config().version() >= 1);
        let turn_state = turn_scope
            .get_local(&keys::TURN_STATE)
            .unwrap()
            .expect("turn state");
        assert_eq!(turn_state.iteration, 1);
        assert_eq!(turn_state.provider, "fake");
        assert_eq!(
            turn_scope
                .get_inherited(&keys::SESSION_META)
                .unwrap()
                .unwrap()
                .session_id,
            meta.session_id
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn status_providers_reflect_live_session_context_and_completion() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "default-model".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let request_started = Gate::new();
        let request_gate = Gate::new();
        let responder: Respond = Arc::new({
            let request_started = request_started.clone();
            let request_gate = request_gate.clone();
            move |_scope: Scope,
                  _request: rcode_protocol::LlmRequest,
                  _index: usize|
                  -> rcode_core::BoxFuture<
                'static,
                rcode_core::CoreResult<rcode_protocol::LlmResponse>,
            > {
                let request_started = request_started.clone();
                let request_gate = request_gate.clone();
                Box::pin(async move {
                    request_started.open();
                    request_gate.wait().await;
                    Ok(text_response("response"))
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let setup_provider = Arc::clone(&provider);
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers
                .register(as_provider(setup_provider))
                .expect("register fake provider");
        })
        .await;
        let statuses = harness
            .root
            .require_service::<StatusBarRegistry>()
            .expect("shared status registry");

        let no_session = statuses.items(&harness.root, None);
        for key in ["turn_status", "model", "session", "background_busy"] {
            assert_eq!(no_session.get(key).map(String::as_str), Some(""));
        }

        let focused = harness
            .controller
            .create_session(Some("Focused session".to_string()), Vec::new(), BTreeMap::new())
            .await
            .expect("create focused session");
        let background = harness
            .controller
            .create_session(None, Vec::new(), BTreeMap::new())
            .await
            .expect("create background session");
        let mut metadata = focused.metadata.clone();
        metadata.insert(
            session_metadata_keys::MODEL.to_string(),
            "selected/selected-model:high".to_string(),
        );
        harness
            .controller
            .update_session_metadata(&focused.session_id, metadata)
            .await
            .expect("update session model");

        let focused_items = statuses.items(&harness.root, Some(&focused.session_id));
        assert_eq!(
            focused_items.get("session").map(String::as_str),
            Some("Focused session")
        );
        assert_eq!(
            focused_items.get("model").map(String::as_str),
            Some("selected/selected-model:high")
        );
        assert_eq!(
            focused_items.get("turn_status").map(String::as_str),
            Some("")
        );
        assert_eq!(
            focused_items.get("background_busy").map(String::as_str),
            Some("")
        );

        let background_items = statuses.items(&harness.root, Some(&background.session_id));
        assert_eq!(
            background_items.get("session").map(String::as_str),
            Some(background.session_id.0.as_str())
        );
        assert_eq!(
            background_items.get("model").map(String::as_str),
            Some("fake/default-model")
        );

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&background.session_id, "status-turn", "hello")
            .await;
        request_started.wait().await;

        let focused_during_turn = statuses.items(&harness.root, Some(&focused.session_id));
        assert_eq!(
            focused_during_turn.get("turn_status").map(String::as_str),
            Some("")
        );
        assert_eq!(
            focused_during_turn
                .get("background_busy")
                .map(String::as_str),
            Some("1 background session(s) busy")
        );
        let background_during_turn = statuses.items(&harness.root, Some(&background.session_id));
        let expected_turn_status = format!("turn running in {}", background.session_id.0);
        assert_eq!(
            background_during_turn
                .get("turn_status")
                .map(String::as_str),
            Some(expected_turn_status.as_str())
        );
        assert_eq!(
            background_during_turn
                .get("background_busy")
                .map(String::as_str),
            Some("")
        );

        request_gate.open();
        let completion =
            Harness::next_completion(&mut completed, &TurnId::new("status-turn")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        let after_completion = statuses.items(&harness.root, Some(&focused.session_id));
        assert_eq!(
            after_completion
                .get("background_busy")
                .map(String::as_str),
            Some("")
        );
        assert_eq!(
            after_completion.get("turn_status").map(String::as_str),
            Some("")
        );

        harness.stop().await;
    })
    .await;
}
