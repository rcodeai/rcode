//! `AGT-API-01`, `AGT-API-02`, `AGT-API-03`: extension identity/ordering, service registration,
//! auto-created sessions, concurrency limits, fallback minimal compositions, and full `Engine`
//! lifecycle participation.

mod common;

use common::{
    as_provider, as_store, config_document, text_response, with_agent_session_settings, within,
    FakeProvider, Gate, Harness, MemoryStore, Respond, TestProviderPlugin, STORE_IDENTITY,
};
use rcode_agent_runtime::{create_extension, AgentRuntimeConfig};
use rcode_core::{
    ConfigDocument, ConfigReloadStatus, CoreError, DeliveryMode, EngineBuilder, EventReceiver,
    EventTopic, Scope, ScopeFilter,
};
use rcode_protocol::{
    keys, session_metadata_keys, topics, ActivityStatus, AgentId, DialogMessage, ModelFieldPatch, ModelSpec,
    Role, SessionController, SessionDeleteStatus, SessionId, SessionMeta, SessionModelPatch,
    SessionStore, ApprovalBroker, ApprovalDecision, ApprovalOperation, ApprovalUnavailable,
    ShellOperationKind,
    StatusBarRegistry, StatusBarUpdatedEvent, StatusDisplayInput, SubagentSpawner, ToolRegistry,
    TurnCompletionStatus, TurnId,
    FilePolicy, ShellPolicy, WorkspacePolicy,
    OperationSource,
    TurnSubmittedEvent,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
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
        extension
            .post_init(&root)
            .await
            .expect("post init activation");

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
    let engine = EngineBuilder::new()
        .register_arc(create_extension().expect("factory"))
        .expect("register agent runtime")
        .with_initial_config(document)
        .build()
        .expect("build engine");
    let root = engine.root_scope();
    let error = engine
        .init()
        .await
        .expect_err("invalid initial configuration must be rejected at startup");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "agent_runtime");
            assert_eq!(reason.field(), "max_tool_iterations");
            assert_eq!(reason.code(), "range");
            assert!(!reason.to_string().contains('0'));
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert!(!root.config_store().is_startup_frozen());
}

#[tokio::test]
async fn zero_mailbox_capacity_is_rejected_at_startup() {
    let mut section = serde_json::to_value(AgentRuntimeConfig::default()).expect("serialize");
    section["mailbox_capacity"] = serde_json::json!(0);
    let mut document = ConfigDocument::new();
    document.insert("agent_runtime".to_string(), section);
    let engine = EngineBuilder::new()
        .register_arc(create_extension().expect("factory"))
        .expect("register agent runtime")
        .with_initial_config(document)
        .build()
        .expect("build engine");
    let root = engine.root_scope();
    let error = engine
        .init()
        .await
        .expect_err("mailbox_capacity = 0 must be rejected at startup");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "agent_runtime");
            assert_eq!(reason.field(), "mailbox_capacity");
            assert_eq!(reason.code(), "range");
            assert!(
                reason.to_string().contains("mailbox_capacity"),
                "unexpected rejection: {reason}"
            );
        }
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
        let provider_plugin = Arc::new(TestProviderPlugin::default());
        let provider_plugin_extension: Arc<dyn rcode_core::Extension> =
            provider_plugin.clone();
        let engine = EngineBuilder::new()
            .register_arc(provider_plugin_extension)
            .expect("register test provider plugin")
            .register_arc(create_extension().unwrap())
            .expect("register extension")
            .with_initial_config(config_document(&config))
                .build()
            .expect("build engine");
        let root = engine.root_scope();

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
        provider_plugin.declare_provider(common::as_provider(Arc::clone(&provider)));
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

        let mut status_updates = root
            .event_bus()
            .subscribe(&topics::STATUS_BAR_UPDATED, ScopeFilter::Exact(root.id()))
            .unwrap();

        let engine_task = tokio::spawn(async move { engine.run().await });
        let meta = controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None).await.expect("create session").outcome.meta;
        let created_event = created.recv().await.expect("session created event");
        assert_eq!(created_event.payload.meta.session_id, meta.session_id);
        assert_live_count_updated(&mut status_updates, &root).await;

        let operation_id = common::operation_id();
        root.event_bus()
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                &root,
                "test",
                None,
                TurnSubmittedEvent { session_id: meta.session_id.clone(),
                turn_id: TurnId::new("engine-turn"),
                input: "hi".to_string(), images: Vec::new(), source_frontend: "test".to_string(), source: OperationSource::Internal,
                operation_id: Some(operation_id.clone()), },
            )
            .await
            .unwrap();
        let completed_event = Harness::next_completion(&mut completed, &TurnId::new("engine-turn")).await;
        assert_eq!(completed_event.status, TurnCompletionStatus::Completed);
        assert_eq!(completed_event.final_content.as_deref(), Some("echo:hi"));
        assert_eq!(completed_event.operation_id, Some(operation_id));

        root.cancel();
        engine_task
            .await
            .expect("engine task join")
            .expect("engine lifecycle result");

        assert_live_count_updated(&mut status_updates, &root).await;
        assert_no_live_count_update(&mut status_updates).await;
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
            providers.declare_provider(common::as_provider(Arc::clone(&provider)));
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
        let expected_directory = std::fs::canonicalize(
            std::env::current_dir().expect("read current directory"),
        )
        .expect("canonicalize current directory");
        assert_eq!(
            created_event.payload.meta.directory.as_ref(),
            Some(&expected_directory)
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
            providers.declare_provider(common::as_provider(Arc::clone(&provider)));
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
            providers.declare_provider(common::as_provider(FakeProvider::new("fake", responder)));
        })
        .await;

        let first = harness.create_session().await;
        let error = harness
            .controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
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
        let mut status_updates = subscribe_root_status_updates(&harness);
        harness
            .controller.close_session(common::operation_context(), &first.session_id, "done".to_string())
            .await
            .expect("close session");
        let closed_event = closed.recv().await.expect("closed event");
        assert_eq!(closed_event.payload.session_id, first.session_id);
        assert_live_count_updated(&mut status_updates, &harness.root).await;

        let second = harness
            .controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None).await.expect("limit slot must be released").outcome.meta;
        assert_ne!(second.session_id, first.session_id);
        assert_live_count_updated(&mut status_updates, &harness.root).await;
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
            providers.declare_provider(common::as_provider(Arc::clone(&provider)));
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
async fn create_session_events_are_correlated_to_the_root_operation() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |_root, _providers, _tools| {}).await;
        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let mut activity = harness.subscribe(&topics::ACTIVITY_COMPLETED);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let mut status_updates = subscribe_root_status_updates(&harness);

        let source = OperationSource::cli(true);
        let (operation, operation_id) = common::operation_context_with_id();
        let operation = operation.with_source(source);
        let result = harness
            .controller
            .create_session(
                operation,
                Some("private direct session title".to_string()),
                Vec::new(),
                BTreeMap::new(),
                None,
                None,
            )
            .await
            .expect("create session");
        let expected_directory = std::fs::canonicalize(
            std::env::current_dir().expect("read current directory"),
        )
        .expect("canonicalize current directory");
        assert_eq!(
            result.outcome.meta.directory.as_ref(),
            Some(&expected_directory)
        );
        let envelope = created.recv().await.expect("session created event");
        assert_live_count_updated(&mut status_updates, &harness.root).await;
        assert_eq!(result.operation_id, operation_id);
        assert_eq!(envelope.payload.meta.session_id, result.outcome.meta.session_id);
        assert_eq!(
            envelope.payload.operation_id,
            Some(operation_id.clone())
        );
        let completion = activity.recv().await.expect("create activity completion");
        assert_eq!(completion.payload.operation_id, operation_id);
        assert_eq!(completion.payload.kind, "session.create");
        let message = messages.recv().await.expect("session creation message");
        assert_eq!(message.scope_id, harness.root.id());
        assert_eq!(message.payload.kind, "session.create");
        assert_eq!(
            message.payload.operation_id,
            Some(operation_id.clone())
        );
        assert_eq!(message.payload.source, source);
        assert_eq!(message.payload.status, ActivityStatus::Succeeded);
        assert!(message.payload.content.contains(
            &rcode_protocol::short_session_id(&result.outcome.meta.session_id)
        ));
        assert!(!message
            .payload
            .content
            .contains("private direct session title"));
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("session creation emitted multiple operation messages"),
            _ = tokio::task::yield_now() => {}
        }

        let (second_operation, second_operation_id) = common::operation_context_with_id();
        let second_result = harness
            .controller
            .create_session(second_operation, None, Vec::new(), BTreeMap::new(), None, None)
            .await
            .expect("second create session");
        let second_envelope = created.recv().await.expect("second session created event");
        assert_live_count_updated(&mut status_updates, &harness.root).await;
        assert_ne!(second_result.operation_id, result.operation_id);
        assert_eq!(
            second_envelope.payload.operation_id,
            Some(second_operation_id.clone())
        );
        let second_completion = activity.recv().await.expect("second activity completion");
        assert_eq!(second_completion.payload.operation_id, second_operation_id);
        assert_eq!(second_completion.payload.kind, "session.create");

        let second_message = messages
            .recv()
            .await
            .expect("second session creation message");
        assert_eq!(second_message.payload.kind, "session.create");
        assert_eq!(
            second_message.payload.operation_id,
            Some(second_operation_id.clone())
        );

        let (close_operation, close_operation_id) = common::operation_context_with_id();
        let closed = harness
            .controller
            .close_session(
                close_operation,
                &second_result.outcome.meta.session_id,
                "test close".to_string(),
            )
            .await
            .expect("close second session");
        assert_eq!(closed.operation_id, close_operation_id.clone());
        let close_completion = activity.recv().await.expect("close activity completion");
        assert_eq!(close_completion.payload.kind, "session.close");
        assert_eq!(close_completion.payload.operation_id, close_operation_id.clone());
        let close_message = messages.recv().await.expect("session close operation message");
        assert_eq!(close_message.payload.kind, "session.close");
        assert_eq!(
            close_message.payload.operation_id,
            Some(close_operation_id)
        );
        assert_eq!(close_message.payload.status, ActivityStatus::Succeeded);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn session_directory_is_persisted_and_invalid_paths_fail_without_creation() {
    within(async {
        let directory = std::env::temp_dir().join(format!(
            "rcode-agent-runtime-session-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir(&directory).expect("create temporary session directory");
        let file_path = directory.join("file");
        std::fs::write(&file_path, b"not a directory").expect("create temporary file");
        let canonical_directory =
            std::fs::canonicalize(&directory).expect("canonicalize temporary directory");

        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, _providers, _tools| {
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .expect("register session store");
        })
        .await;
        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let mut activity = harness.subscribe(&topics::ACTIVITY_COMPLETED);

        let (operation, operation_id) = common::operation_context_with_id();
        let meta = harness
            .controller
            .create_session(
                operation,
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(directory.join(".")),
                None,
            )
            .await
            .expect("create session with directory")
            .outcome.meta;
        assert_eq!(meta.directory.as_ref(), Some(&canonical_directory));
        let created_event = created.recv().await.expect("session created event");
        assert_eq!(created_event.payload.meta, meta);
        assert_eq!(created_event.payload.operation_id, Some(operation_id.clone()));
        let completion = activity.recv().await.expect("create activity completion");
        assert_eq!(completion.payload.kind, "session.create");
        assert_eq!(completion.payload.status, ActivityStatus::Succeeded);
        assert_eq!(completion.payload.operation_id, operation_id);
        assert_eq!(
            harness.controller.list_active_sessions().await.unwrap(),
            vec![meta.clone()]
        );
        assert_eq!(
            harness.controller.list_stored_sessions().await.unwrap(),
            vec![meta.clone()]
        );
        assert_eq!(store.list_sessions().await.unwrap(), vec![meta.clone()]);

        for invalid_path in [directory.join("missing"), file_path] {
            let (operation, operation_id) = common::operation_context_with_id();
            assert!(
                harness
                    .controller
                    .create_session(
                        operation,
                        None,
                        Vec::new(),
                        BTreeMap::new(),
                        Some(invalid_path),
                        None,
                    )
                    .await
                    .is_err(),
                "a missing path or regular file must not be accepted as a session directory"
            );
            let completion = activity
                .recv()
                .await
                .expect("failed create activity completion");
            assert_eq!(completion.payload.kind, "session.create");
            assert_eq!(completion.payload.status, ActivityStatus::Failed);
            assert_eq!(completion.payload.operation_id, operation_id);
            assert_eq!(
                harness.controller.list_active_sessions().await.unwrap(),
                vec![meta.clone()]
            );
            assert_eq!(store.list_sessions().await.unwrap(), vec![meta.clone()]);
            tokio::select! {
                biased;
                _ = created.recv() => panic!("invalid directory creation emitted session.created"),
                _ = tokio::task::yield_now() => {}
            }
        }

        tokio::select! {
            biased;
            _ = created.recv() => panic!("invalid directory creation emitted session.created"),
            _ = activity.recv() => panic!("create emitted a duplicate activity completion"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
        std::fs::remove_dir_all(&directory).expect("remove temporary session directory");
    })
    .await;
}


#[tokio::test]
async fn failed_session_created_publication_invalidates_insert_and_rollback() {
    within(async {
        let config = AgentRuntimeConfig::default();
        let harness = Harness::start(&config, |root, _providers, _tools| {
            let conflicting_topic =
                EventTopic::<StatusBarUpdatedEvent>::new("session.created", DeliveryMode::Broadcast);
            root.event_bus()
                .subscribe(&conflicting_topic, ScopeFilter::All)
                .expect("register conflicting typed topic");
        })
        .await;
        let mut status_updates = subscribe_root_status_updates(&harness);

        let error = harness
            .controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
            .await
            .expect_err("the conflicting session.created topic must fail publication");
        assert!(matches!(error, CoreError::EventTypeMismatch { .. }));
        assert!(
            harness
                .controller
                .list_active_sessions()
                .await
                .unwrap()
                .is_empty(),
            "failed creation must roll back the live handle"
        );
        assert_live_count_updated(&mut status_updates, &harness.root).await;
        assert_live_count_updated(&mut status_updates, &harness.root).await;
        assert_no_live_count_update(&mut status_updates).await;
        harness.stop().await;
    })
    .await;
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
        let mut expected_stored = stored.clone();
        with_agent_session_settings(&mut expected_stored, &config);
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
        let initialize_before = store.initialize_session_settings_calls();
        let acquired_before = store.internal_lease_acquisitions();
        let released_before = store.internal_lease_releases();
        let lease_calls_before = store.lease_session_calls();
        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let mut status_updates = harness.subscribe(&topics::STATUS_BAR_UPDATED);

        let attached = harness
            .controller.attach_session(common::operation_context(), &stored.session_id).await.expect("attach stored session").outcome;
        assert_eq!(attached, expected_stored);
        assert_live_count_updated(&mut status_updates, &harness.root).await;
        let attached_update = status_updates.recv().await.expect("scoped attach invalidation");
        let attached_status = harness
            .controller
            .read_live_session_status(&stored.session_id, false)
            .await
            .unwrap()
            .expect("attached live status");
        assert_eq!(attached_update.scope_id, attached_status.scope_id);
        assert_eq!(
            attached_update.payload.session_id,
            Some(stored.session_id.clone())
        );
        assert_eq!(attached_update.payload.key, None);
        let first_scope_id = attached_status.scope_id;
        assert_eq!(store.create_session_calls(), created_before);
        assert_eq!(store.load_session_calls(), load_before + 1);
        assert_eq!(
            store.initialize_session_settings_calls(),
            initialize_before + 1,
            "attach initializes missing legacy session settings through one atomic store call"
        );
        assert_eq!(
            store.internal_lease_acquisitions(),
            acquired_before + 2,
            "load_session and initialize_session_settings each acquire the internal lease"
        );
        assert_eq!(
            store.internal_lease_releases(),
            released_before + 2,
            "load_session and initialize_session_settings each release the internal lease"
        );
        assert_eq!(
            store.lease_session_calls(),
            lease_calls_before + 1,
            "attach acquires one standalone lease for unresolved report recovery"
        );
        assert_eq!(
            store.messages(&stored.session_id, &seeded_agent),
            seeded,
            "attach must leave stored history untouched when there are no unresolved outcomes"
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
            .controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None).await.expect("create a live session").outcome.meta;
        let next_event = created.recv().await.expect("next session.created event");
        assert_eq!(
            next_event.payload.meta.session_id, new_meta.session_id,
            "attach_session must not publish a session.created event"
        );
        assert_live_count_updated(&mut status_updates, &harness.root).await;

        // A second attach is an idempotent no-op with no store read, lease, or invalidation.
        let load_before = store.load_session_calls();
        let acquired_before = store.internal_lease_acquisitions();
        let lease_calls_before = store.lease_session_calls();
        let again = harness
            .controller.attach_session(common::operation_context(), &stored.session_id).await.expect("second attach").outcome;
        assert_eq!(again, expected_stored);
        assert_eq!(store.load_session_calls(), load_before);
        assert_eq!(store.internal_lease_acquisitions(), acquired_before);
        assert_eq!(store.lease_session_calls(), lease_calls_before);
        assert_no_live_count_update(&mut status_updates).await;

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
            .controller.attach_session(common::operation_context(), &missing)
            .await
            .expect_err("missing stored session must fail")
        {
            CoreError::External { extension, .. } => assert_eq!(extension, STORE_IDENTITY),
            other => panic!("unexpected attach error: {other:?}"),
        }
        assert_no_live_count_update(&mut status_updates).await;
        let closed = harness
            .controller.close_session(common::operation_context(), &stored.session_id, "test close".to_string())
            .await;
        assert!(closed.is_ok());
        assert_live_count_updated(&mut status_updates, &harness.root).await;
        assert!(
            harness
                .controller
                .read_live_session_status(&stored.session_id, false)
                .await
                .unwrap()
                .is_none()
        );

        let load_before = store.load_session_calls();
        let reattached = harness
            .controller.attach_session(common::operation_context(), &stored.session_id).await.expect("reattach the same stored session").outcome;
        assert_eq!(reattached, expected_stored);
        assert_eq!(store.load_session_calls(), load_before + 1);
        assert_live_count_updated(&mut status_updates, &harness.root).await;
        let reattached_update = status_updates
            .recv()
            .await
            .expect("reattach scoped invalidation");
        let reattached_status = harness
            .controller
            .read_live_session_status(&stored.session_id, false)
            .await
            .unwrap()
            .expect("reattached live status");
        assert_eq!(reattached_update.scope_id, reattached_status.scope_id);
        assert_eq!(
            reattached_update.payload.session_id,
            Some(stored.session_id.clone())
        );
        assert_eq!(reattached_update.payload.key, None);
        assert_ne!(reattached_status.scope_id, first_scope_id);
        tokio::select! {
            biased;
            _ = created.recv() => panic!("reattach published a session.created event"),
            _ = tokio::task::yield_now() => {}
        }

        harness.stop().await;
    })
    .await;
}

/// Spec: AGT-API-03, PROTO-API-01, PROTO-API-06
#[tokio::test]
async fn attach_rejects_suffixless_reserved_model_metadata_before_activation() {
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
        let mut created = harness.subscribe(&topics::SESSION_CREATED);

        for (session_id, key, value) in [
            (
                "suffixless-primary",
                session_metadata_keys::MODEL,
                "legacy/model",
            ),
            (
                "suffixless-fallback",
                session_metadata_keys::MODEL_FALLBACKS,
                "legacy/model",
            ),
        ] {
            let mut invalid = stored_meta(session_id);
            invalid.metadata.insert(key.to_string(), value.to_string());
            store
                .create_session(invalid.clone())
                .await
                .expect("store legacy session metadata");

            let error = harness
                .controller
                .attach_session(common::operation_context(), &invalid.session_id)
                .await
                .expect_err("suffixless reserved model metadata must reject attachment");
            assert!(
                matches!(error, CoreError::Config(_)),
                "unexpected attach error: {error:?}"
            );
            assert!(harness
                .controller
                .list_active_sessions()
                .await
                .unwrap()
                .is_empty());
            assert!(harness
                .controller
                .read_live_session_status(&invalid.session_id, false)
                .await
                .unwrap()
                .is_none());
            assert!(store.list_sessions().await.unwrap().contains(&invalid));
        }

        tokio::select! {
            biased;
            _ = created.recv() => panic!("rejected legacy metadata emitted session.created"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

fn stored_meta(session_id: &str) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(session_id),
        title: Some("stored title".to_string()),
        directory: None,
        created_at_ms: 7,
        tags: vec!["stored".to_string()],
        metadata: BTreeMap::from([
            ("origin".to_string(), "other-process".to_string()),
            (
                session_metadata_keys::MODEL.to_string(),
                "fake/gpt-4o-mini:default".to_string(),
            ),
            (
                session_metadata_keys::MODEL_FALLBACKS.to_string(),
                String::new(),
            ),
        ]),
        extra: serde_json::Map::new(),
    }
}
fn subscribe_root_status_updates(
    harness: &Harness,
) -> EventReceiver<StatusBarUpdatedEvent> {
    harness
        .root
        .event_bus()
        .subscribe(
            &topics::STATUS_BAR_UPDATED,
            ScopeFilter::Exact(harness.root.id()),
        )
        .expect("root status subscription")
}


async fn assert_live_count_updated(
    receiver: &mut EventReceiver<StatusBarUpdatedEvent>,
    root: &Scope,
) {
    let event = receiver
        .recv()
        .await
        .expect("live-session count invalidation");
    assert_eq!(event.scope_id, root.id());
    assert_eq!(event.payload.session_id, None);
    assert_eq!(
        event.payload.key.as_deref(),
        Some("live_session_count")
    );
}

async fn assert_no_live_count_update(receiver: &mut EventReceiver<StatusBarUpdatedEvent>) {
    tokio::select! {
        biased;
        _ = receiver.recv() => panic!("unexpected live-session count invalidation"),
        _ = tokio::task::yield_now() => {}
    }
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
        let mut expected_stored = stored.clone();
        with_agent_session_settings(&mut expected_stored, &config);
        store
            .create_session(stored.clone())
            .await
            .expect("store session");

        let load_before = store.load_session_calls();
        let initialize_before = store.initialize_session_settings_calls();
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
        let mut status_updates = harness.subscribe(&topics::STATUS_BAR_UPDATED);
        let (first, second) = tokio::join!(
            harness.controller.attach_session(common::operation_context(), &stored.session_id),
            harness.controller.attach_session(common::operation_context(), &stored.session_id),
        );
        opener.await.expect("opener task joins");
        assert_eq!(first.expect("first attach").outcome, expected_stored);
        assert_eq!(second.expect("second attach").outcome, expected_stored);
        assert_live_count_updated(&mut status_updates, &harness.root).await;
        let scoped_update = status_updates.recv().await.expect("scoped attach invalidation");
        let live_status = harness
            .controller
            .read_live_session_status(&stored.session_id, false)
            .await
            .unwrap()
            .expect("attached live status");
        assert_eq!(scoped_update.scope_id, live_status.scope_id);
        assert_eq!(
            scoped_update.payload.session_id,
            Some(stored.session_id.clone())
        );
        assert_eq!(scoped_update.payload.key, None);

        assert_no_live_count_update(&mut status_updates).await;
        assert_eq!(
            store.load_session_calls(),
            load_before + 1,
            "the per-session attach gate must serialize the standalone read"
        );
        assert_eq!(
            store.initialize_session_settings_calls(),
            initialize_before + 1,
            "only the winning attach initializes missing legacy session settings"
        );
        assert_eq!(store.internal_lease_acquisitions(), acquired_before + 2);
        assert_eq!(store.internal_lease_releases(), released_before + 2);
        assert_eq!(
            store.lease_session_calls(),
            lease_calls_before + 1,
            "only the winning attach acquires the standalone report recovery lease"
        );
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
        let mut status_updates = subscribe_root_status_updates(&harness);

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
        assert_no_live_count_update(&mut status_updates).await;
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
            providers.declare_provider(common::as_provider(Arc::clone(&provider)));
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
        // The iteration dispatch scope inherits the turn's pinned state and counter.
        assert!(turn_scope.config().version() >= 1);
        let turn_state = turn_scope
            .get_inherited(&keys::TURN_STATE)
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

async fn project_live_status(
    harness: &Harness,
    session_id: Option<&SessionId>,
    selection: &rcode_protocol::StatusSelection,
) -> BTreeMap<String, String> {
    let demand = selection.demand();
    let status = match session_id {
        Some(session_id) => harness
            .controller
            .read_live_session_status(session_id, demand.background_busy_count)
            .await
            .expect("live session status"),
        None => None,
    };
    let paths = match session_id {
        Some(session_id) if demand.paths => harness.controller.live_status_paths(session_id),
        _ => None,
    };
    let live_session_count = Some(
        harness
            .controller
            .list_active_sessions()
            .await
            .expect("active sessions")
            .len(),
    );
    let input = StatusDisplayInput {
        session_id,
        title: status.as_ref().and_then(|status| status.title.as_deref()),
        role: status.as_ref().and_then(|status| status.role.as_deref()),
        created_at_ms: status.as_ref().map(|status| status.created_at_ms),
        busy: status.as_ref().map(|status| status.busy),
        turn_active: status.as_ref().map(|status| status.turn_active),
        primary_model: status
            .as_ref()
            .and_then(|status| status.primary_model.as_ref()),
        background_busy_count: status
            .as_ref()
            .and_then(|status| status.background_busy_count),
        live_session_count,
        paths: paths.as_ref(),
        ..StatusDisplayInput::default()
    };
    selection.values(&input)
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
            providers.declare_provider(as_provider(setup_provider));
        })
        .await;
        let statuses = harness
            .root
            .require_service::<StatusBarRegistry>()
            .expect("shared status registry");
        let selection = statuses.select([
            "{session}",
            "{role}",
            "{model}",
            "{busy}",
            "{session_state}",
            "{turn_status}",
            "{background_busy_count}",
            "{live_session_count}",
            "{session_dir}",
            "{session_dir_name}",
        ]);
        assert!(
            statuses
                .declarations()
                .iter()
                .any(|declaration| declaration.key == "session_dir_name")
        );
        assert!(
            !statuses
                .declarations()
                .iter()
                .any(|declaration| declaration.key == "background_busy")
        );

        let no_session = project_live_status(&harness, None, &selection).await;
        for key in [
            "session",
            "role",
            "model",
            "busy",
            "session_state",
            "turn_status",
            "background_busy_count",
            "session_dir",
            "session_dir_name",
        ] {
            assert_eq!(no_session.get(key).map(String::as_str), None, "{key}");
        }
        assert_eq!(
            no_session.get("live_session_count").map(String::as_str),
            Some("0")
        );

        let focused = harness
            .controller.create_session(common::operation_context(), Some("Focused session".to_string()), Vec::new(), BTreeMap::new(), None, None).await.expect("create focused session").outcome.meta;
        let background = harness
            .controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None).await.expect("create background session").outcome.meta;
        let update = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &focused.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(
                        ModelSpec::parse("selected/selected-model:high")
                            .expect("valid selected model"),
                    ),
                    fallbacks: ModelFieldPatch::Preserve,
                },
            )
            .await
            .expect("update session model");
        assert!(update.outcome.changed);

        let focused_items =
            project_live_status(&harness, Some(&focused.session_id), &selection).await;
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
            focused_items.get("session_state").map(String::as_str),
            Some("idle")
        );
        assert_eq!(
            focused_items.get("busy").map(String::as_str),
            Some("false")
        );
        assert_eq!(
            focused_items
                .get("background_busy_count")
                .map(String::as_str),
            Some("0")
        );
        assert_eq!(
            focused_items
                .get("live_session_count")
                .map(String::as_str),
            Some("2")
        );

        let background_items = project_live_status(
            &harness,
            Some(&background.session_id),
            &selection,
        )
        .await;
        assert_eq!(
            background_items.get("session").map(String::as_str),
            Some("session")
        );
        assert_eq!(
            background_items.get("model").map(String::as_str),
            Some("fake/default-model:default")
        );

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&background.session_id, "status-turn", "hello")
            .await;
        request_started.wait().await;

        let focused_during_turn =
            project_live_status(&harness, Some(&focused.session_id), &selection).await;
        assert_eq!(
            focused_during_turn.get("turn_status").map(String::as_str),
            Some("")
        );
        assert_eq!(
            focused_during_turn
                .get("background_busy_count")
                .map(String::as_str),
            Some("1")
        );
        let background_during_turn = project_live_status(
            &harness,
            Some(&background.session_id),
            &selection,
        )
        .await;
        assert_eq!(
            background_during_turn
                .get("turn_status")
                .map(String::as_str),
            Some("turn running")
        );
        assert_eq!(
            background_during_turn
                .get("background_busy_count")
                .map(String::as_str),
            Some("0")
        );

        request_gate.open();
        let completion =
            Harness::next_completion(&mut completed, &TurnId::new("status-turn")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        let mut after_completion =
            project_live_status(&harness, Some(&focused.session_id), &selection).await;
        for _ in 0..100_000 {
            if after_completion
                .get("background_busy_count")
                .map(String::as_str)
                == Some("0")
            {
                break;
            }
            tokio::task::yield_now().await;
            after_completion =
                project_live_status(&harness, Some(&focused.session_id), &selection).await;
        }
        assert_eq!(
            after_completion
                .get("background_busy_count")
                .map(String::as_str),
            Some("0")
        );
        assert_eq!(
            after_completion.get("turn_status").map(String::as_str),
            Some("")
        );

        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn live_status_paths_capture_live_session_directory_and_inherited_policy() {
    within(async {
        let directory = std::env::temp_dir().join(format!(
            "rcode-agent-runtime-paths-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir(&directory).expect("create temporary session directory");
        let canonical_directory =
            std::fs::canonicalize(&directory).expect("canonicalize temporary directory");
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |_root, _providers, _tools| {}).await;

        let missing = SessionId::new("missing-live-session");
        assert!(harness.controller.live_status_paths(&missing).is_none());

        let meta = harness
            .controller
            .create_session(
                common::operation_context(),
                Some("Paths session".to_string()),
                Vec::new(),
                BTreeMap::new(),
                Some(directory.clone()),
                None,
            )
            .await
            .expect("create session with directory")
            .outcome.meta;
        let paths = harness
            .controller
            .live_status_paths(&meta.session_id)
            .expect("live session paths");
        let live_status = harness
            .controller
            .read_live_session_status(&meta.session_id, false)
            .await
            .expect("live status read")
            .expect("live session");
        assert_eq!(paths.scope_id, live_status.scope_id);
        assert_eq!(paths.directory.as_deref(), Some(canonical_directory.as_path()));
        assert_eq!(paths.workspace_root, None);
        assert_eq!(paths.base_directory, None);

        let policy = WorkspacePolicy {
            ancestor_roots: Arc::from(Vec::<std::path::PathBuf>::new()),
            base_directory: Some(std::path::PathBuf::from("/captured/base")),
            workspace_root: std::path::PathBuf::from("/captured/root"),
            default_timeout_ms: 0,
            max_output_chars: 0,
            shell: ShellPolicy::default(),
            files: FilePolicy::default(),
            virtual_files: Default::default(),
        };
        harness.root.set_local(&keys::WORKSPACE_POLICY, policy);
        let updated = harness
            .controller
            .live_status_paths(&meta.session_id)
            .expect("live session paths after policy change");
        assert_eq!(updated.scope_id, paths.scope_id);
        assert_eq!(updated.directory.as_deref(), Some(canonical_directory.as_path()));
        assert_eq!(
            updated.workspace_root.as_deref(),
            Some(std::path::Path::new("/captured/root"))
        );
        assert_eq!(
            updated.base_directory.as_deref(),
            Some(std::path::Path::new("/captured/base"))
        );

        let registry = harness
            .root
            .require_service::<StatusBarRegistry>()
            .expect("shared status registry");
        let selection = registry.select(["{session_dir}", "{session_dir_name}"]);
        assert!(selection.demand().paths);
        let input = StatusDisplayInput {
            session_id: Some(&meta.session_id),
            paths: Some(&updated),
            ..StatusDisplayInput::default()
        };
        let values = selection.values(&input);
        let expected_name = canonical_directory
            .file_name()
            .expect("temporary directory name")
            .to_string_lossy()
            .into_owned();
        assert_eq!(
            values.get("session_dir_name").map(String::as_str),
            Some(expected_name.as_str())
        );
        assert!(values
            .get("session_dir")
            .is_some_and(|value| value.ends_with(&expected_name)));

        harness.stop().await;
        let _ = std::fs::remove_dir_all(&directory);
    })
    .await;
}

#[tokio::test]
async fn stored_session_discovery_uses_configured_and_fallback_stores() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let setup_store = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, _, _| {
            root.register_service::<dyn SessionStore>(as_store(setup_store))
                .unwrap();
        })
        .await;
        for meta in [stored_meta("stored-b"), stored_meta("stored-a")] {
            store.create_session(meta).await.unwrap();
        }
        let loads_before = store.load_session_calls();
        let acquisitions_before = store.internal_lease_acquisitions();
        let releases_before = store.internal_lease_releases();
        let lease_calls_before = store.lease_session_calls();

        let stored = harness
            .controller
            .list_stored_sessions()
            .await
            .expect("list configured store");
        let stored_ids: Vec<_> = stored
            .iter()
            .map(|meta| meta.session_id.0.as_str())
            .collect();
        assert_eq!(stored_ids, vec!["stored-a", "stored-b"]);
        assert!(
            harness
                .controller
                .list_active_sessions()
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            harness
                .controller
                .read_live_session_status(&SessionId::new("stored-a"), false)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(store.load_session_calls(), loads_before);
        assert_eq!(store.internal_lease_acquisitions(), acquisitions_before);
        assert_eq!(store.internal_lease_releases(), releases_before);
        assert_eq!(store.lease_session_calls(), lease_calls_before);
        harness.stop().await;

        let fallback = Harness::start(&AgentRuntimeConfig::default(), |_, _, _| {}).await;
        let first = fallback
            .controller.create_session(common::operation_context(), Some("First".to_string()), Vec::new(), BTreeMap::new(), None, None).await.unwrap().outcome.meta;
        let second = fallback
            .controller.create_session(common::operation_context(), Some("Second".to_string()), Vec::new(), BTreeMap::new(), None, None).await.unwrap().outcome.meta;
        fallback
            .controller.close_session(common::operation_context(), &first.session_id, "test close".to_string())
            .await
            .unwrap();
        fallback
            .controller.close_session(common::operation_context(), &second.session_id, "test close".to_string())
            .await
            .unwrap();
        let stored = fallback
            .controller
            .list_stored_sessions()
            .await
            .expect("list fallback store");
        let stored_ids: Vec<_> = stored
            .iter()
            .map(|meta| meta.session_id.0.clone())
            .collect();
        let mut expected_ids = vec![first.session_id.0.clone(), second.session_id.0.clone()];
        expected_ids.sort();
        assert_eq!(stored_ids, expected_ids);
        assert!(
            fallback
                .controller
                .list_active_sessions()
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            fallback
                .controller
                .read_live_session_status(&first.session_id, false)
                .await
                .unwrap()
                .is_none()
        );
        fallback.stop().await;
    })
    .await;
}

#[tokio::test]
async fn live_session_status_reports_typed_snapshots_and_busy_transitions() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "default-model".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let started_count = Arc::new(AtomicUsize::new(0));
        let both_started = Gate::new();
        let request_gate = Gate::new();
        let responder: Respond = Arc::new({
            let started_count = Arc::clone(&started_count);
            let both_started = both_started.clone();
            let request_gate = request_gate.clone();
            move |_scope: Scope,
                  _request: rcode_protocol::LlmRequest,
                  _index: usize|
                  -> rcode_core::BoxFuture<
                'static,
                rcode_core::CoreResult<rcode_protocol::LlmResponse>,
            > {
                let started_count = Arc::clone(&started_count);
                let both_started = both_started.clone();
                let request_gate = request_gate.clone();
                Box::pin(async move {
                    if started_count.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                        both_started.open();
                    }
                    request_gate.wait().await;
                    Ok(text_response("response"))
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let setup_provider = Arc::clone(&provider);
        let store = MemoryStore::new();
        let setup_store = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(setup_provider));
            root.register_service::<dyn SessionStore>(as_store(setup_store))
                .unwrap();
        })
        .await;

        let focused = harness
            .controller
            .create_session(
                common::operation_context(),
                Some("Focused".to_string()),
                Vec::new(),
                BTreeMap::from([(
                    session_metadata_keys::MODEL.to_string(),
                    "fake/selected-model:high".to_string(),
                )]),
                None,
                None,
            )
            .await
            .unwrap()
            .outcome.meta;
        let background = harness
            .controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None).await.unwrap().outcome.meta;

        let loads_before_status = store.load_session_calls();
        let acquisitions_before_status = store.internal_lease_acquisitions();
        let releases_before_status = store.internal_lease_releases();
        let lease_calls_before_status = store.lease_session_calls();
        let focused_idle = harness
            .controller
            .read_live_session_status(&focused.session_id, false)
            .await
            .unwrap()
            .expect("focused live status");
        assert_eq!(focused_idle.title.as_deref(), Some("Focused"));
        assert_eq!(focused_idle.created_at_ms, focused.created_at_ms);
        assert!(!focused_idle.busy);
        assert!(!focused_idle.turn_active);
        assert_eq!(
            focused_idle.primary_model,
            Some(ModelSpec::parse("fake/selected-model:high").unwrap())
        );
        assert_eq!(focused_idle.background_busy_count, None);
        let focused_idle_with_count = harness
            .controller
            .read_live_session_status(&focused.session_id, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(focused_idle_with_count.background_busy_count, Some(0));

        let background_idle = harness
            .controller
            .read_live_session_status(&background.session_id, false)
            .await
            .unwrap()
            .expect("background live status");
        assert_eq!(
            background_idle.primary_model,
            Some(ModelSpec::parse("fake/default-model:default").unwrap())
        );
        assert!(!background_idle.busy);
        assert!(!background_idle.turn_active);
        assert_eq!(background_idle.background_busy_count, None);
        let background_idle_with_count = harness
            .controller
            .read_live_session_status(&background.session_id, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(background_idle_with_count.background_busy_count, Some(0));
        assert_eq!(store.load_session_calls(), loads_before_status);
        assert_eq!(
            store.internal_lease_acquisitions(),
            acquisitions_before_status
        );
        assert_eq!(store.internal_lease_releases(), releases_before_status);
        assert_eq!(store.lease_session_calls(), lease_calls_before_status);

        let mut focused_updates = harness
            .root
            .event_bus()
            .subscribe(
                &topics::STATUS_BAR_UPDATED,
                ScopeFilter::Exact(focused_idle.scope_id),
            )
            .expect("focused status subscription");
        let mut background_updates = harness
            .root
            .event_bus()
            .subscribe(
                &topics::STATUS_BAR_UPDATED,
                ScopeFilter::Exact(background_idle.scope_id),
            )
            .expect("background status subscription");
        let focused_turn = TurnId::new("status-focused");
        let background_turn = TurnId::new("status-background");
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&focused.session_id, &focused_turn.0, "hello")
            .await;
        harness
            .submit(&background.session_id, &background_turn.0, "hello")
            .await;
        both_started.wait().await;

        let focused_busy_update = focused_updates
            .recv()
            .await
            .expect("focused busy invalidation");
        let background_busy_update = background_updates
            .recv()
            .await
            .expect("background busy invalidation");
        for (event, session_id, scope_id) in [
            (
                &focused_busy_update,
                &focused.session_id,
                focused_idle.scope_id,
            ),
            (
                &background_busy_update,
                &background.session_id,
                background_idle.scope_id,
            ),
        ] {
            assert_eq!(event.scope_id, scope_id);
            assert_eq!(event.payload.session_id.as_ref(), Some(session_id));
            assert_eq!(event.payload.key.as_deref(), Some("session_state"));
        }
        let focused_busy = harness
            .controller
            .read_live_session_status(&focused.session_id, true)
            .await
            .unwrap()
            .unwrap();
        let background_busy = harness
            .controller
            .read_live_session_status(&background.session_id, true)
            .await
            .unwrap()
            .unwrap();
        assert!(focused_busy.busy);
        assert!(focused_busy.turn_active);
        assert_eq!(focused_busy.background_busy_count, Some(1));
        assert!(background_busy.busy);
        assert!(background_busy.turn_active);
        assert_eq!(background_busy.background_busy_count, Some(1));
        tokio::select! {
            biased;
            _ = focused_updates.recv() => panic!("duplicate focused busy invalidation"),
            _ = tokio::task::yield_now() => {}
        }
        tokio::select! {
            biased;
            _ = background_updates.recv() => panic!("duplicate background busy invalidation"),
            _ = tokio::task::yield_now() => {}
        }

        request_gate.open();
        let first_completion = completed.recv().await.expect("first turn completion");
        let second_completion = completed.recv().await.expect("second turn completion");
        let (focused_completion, background_completion) =
            if first_completion.payload.turn_id == focused_turn {
                (&first_completion, &second_completion)
            } else {
                (&second_completion, &first_completion)
            };
        assert_eq!(focused_completion.payload.turn_id, focused_turn);
        assert_eq!(
            focused_completion.payload.status,
            TurnCompletionStatus::Completed
        );
        assert_eq!(background_completion.payload.turn_id, background_turn);
        assert_eq!(
            background_completion.payload.status,
            TurnCompletionStatus::Completed
        );

        let focused_idle_update = focused_updates
            .recv()
            .await
            .expect("focused idle invalidation");
        let background_idle_update = background_updates
            .recv()
            .await
            .expect("background idle invalidation");
        assert!(focused_idle_update.id > focused_completion.id);
        assert!(background_idle_update.id > background_completion.id);
        assert_eq!(
            focused_idle_update.payload.session_id.as_ref(),
            Some(&focused.session_id)
        );
        assert_eq!(
            focused_idle_update.payload.key.as_deref(),
            Some("session_state")
        );
        assert_eq!(
            background_idle_update.payload.session_id.as_ref(),
            Some(&background.session_id)
        );
        assert_eq!(
            background_idle_update.payload.key.as_deref(),
            Some("session_state")
        );

        let focused_idle_after = harness
            .controller
            .read_live_session_status(&focused.session_id, true)
            .await
            .unwrap()
            .unwrap();
        let background_idle_after = harness
            .controller
            .read_live_session_status(&background.session_id, true)
            .await
            .unwrap()
            .unwrap();
        assert!(!focused_idle_after.busy);
        assert!(!focused_idle_after.turn_active);
        assert_eq!(focused_idle_after.background_busy_count, Some(0));
        assert!(!background_idle_after.busy);
        assert!(!background_idle_after.turn_active);
        assert_eq!(background_idle_after.background_busy_count, Some(0));
        tokio::select! {
            biased;
            _ = focused_updates.recv() => panic!("duplicate focused idle invalidation"),
            _ = tokio::task::yield_now() => {}
        }
        tokio::select! {
            biased;
            _ = background_updates.recv() => panic!("duplicate background idle invalidation"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn update_session_metadata_patches_mixed_keys_and_resets_model_from_current_defaults() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "initial".to_string(),
            default_model: "model-a".to_string(),
            default_thinking_level: "high".to_string(),
            fallback_models: vec!["fallback/backup-model:low".to_string()],
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let setup_store = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, _providers, _tools| {
            root.register_service::<dyn SessionStore>(as_store(setup_store))
                .expect("register session store");
        })
        .await;

        let initial = harness
            .controller
            .create_session(
                common::operation_context(),
                Some("metadata patch".to_string()),
                vec!["tag".to_string()],
                BTreeMap::from([
                    ("remove_me".to_string(), "gone".to_string()),
                    ("retain_me".to_string(), "kept".to_string()),
                ]),
                None,
                None,
            )
            .await
            .expect("create session")
            .outcome.meta;
        assert_eq!(
            initial
                .metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("initial/model-a:high"),
            "reserved model keys hold the current selection"
        );
        assert_eq!(
            initial
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("fallback/backup-model:low")
        );
        assert_eq!(
            initial.metadata.get("remove_me").map(String::as_str),
            Some("gone")
        );
        assert_eq!(
            initial.metadata.get("retain_me").map(String::as_str),
            Some("kept")
        );

        let mut reloaded = config.clone();
        reloaded.default_provider = "reloaded".to_string();
        reloaded.default_model = "model-b".to_string();
        reloaded.default_thinking_level = "minimal".to_string();
        reloaded.fallback_models = vec!["reloaded-fallback/fallback-b:max".to_string()];
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("valid defaults reload");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        assert_eq!(
            harness
                .controller
                .list_active_sessions()
                .await
                .expect("active sessions"),
            vec![initial.clone()],
            "active sessions never inherit reloaded defaults"
        );

        let mut updated_events = harness.subscribe(&topics::SESSION_METADATA_UPDATED);
        let (operation, operation_id) = common::operation_context_with_id();
        let patch = BTreeMap::from([
            (session_metadata_keys::MODEL.to_string(), None),
            ("remove_me".to_string(), None),
            ("set_me".to_string(), Some("added".to_string())),
        ]);
        let result = harness
            .controller
            .update_session_metadata(operation, &initial.session_id, patch)
            .await
            .expect("mixed metadata patch");
        assert_eq!(result.operation_id, operation_id);
        let mut expected = initial.clone();
        expected.metadata.insert(
            session_metadata_keys::MODEL.to_string(),
            "reloaded/model-b:minimal".to_string(),
        );
        expected.metadata.remove("remove_me");
        expected
            .metadata
            .insert("set_me".to_string(), "added".to_string());
        assert_eq!(result.outcome, expected);
        assert_eq!(
            expected
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("fallback/backup-model:low"),
            "omitted model_fallbacks stays unchanged"
        );
        assert_eq!(
            expected.metadata.get("retain_me").map(String::as_str),
            Some("kept"),
            "omitted ordinary metadata stays unchanged"
        );
        assert_eq!(
            harness
                .controller
                .list_active_sessions()
                .await
                .expect("updated live metadata"),
            vec![expected.clone()]
        );
        assert_eq!(
            store
                .load_session(&initial.session_id)
                .await
                .expect("stored metadata"),
            expected
        );
        let event = updated_events
            .recv()
            .await
            .expect("metadata update event");
        assert_eq!(event.payload.meta, expected);
        assert_eq!(event.payload.operation_id, Some(operation_id));
        let status = harness
            .controller
            .read_live_session_status(&initial.session_id, false)
            .await
            .expect("live session status")
            .expect("patched session is live");
        assert_eq!(
            status.primary_model,
            Some(ModelSpec::parse("reloaded/model-b:minimal").expect("reloaded model"))
        );
        harness.stop().await;
    })
    .await;
}

fn shell_approval_operation() -> ApprovalOperation {
    ApprovalOperation::Shell {
        kind: ShellOperationKind::External,
        target: "git".to_string(),
        args: vec!["status".to_string()],
        cwd: std::path::PathBuf::from("/tmp"),
        command: "git status".to_string(),
        shell_type: "bash".to_string(),
    }
}

#[tokio::test]
async fn live_session_retirement_retires_shell_approval_ownership_and_rebind_is_fresh() {
    within(async {
        let broker = Arc::new(ApprovalBroker::new());
        let setup_broker = Arc::clone(&broker);
        let harness = Harness::start(&AgentRuntimeConfig::default(), move |root, _, _| {
            root.register_service::<ApprovalBroker>(setup_broker)
                .expect("register shell approval broker");
        })
        .await;
        let session = harness.create_session().await;
        let agent_id = AgentId::new("approval-agent");
        let operation = shell_approval_operation();

        let owner = broker
            .subscribe_session(session.session_id.clone())
            .expect("dedicated session approval owner");
        let pending = broker.request(
            session.session_id.clone(),
            agent_id.clone(),
            TurnId::new("approval-close"),
            "call-close".to_string(),
            "check status",
            operation.clone(),
        );
        let pending_id = owner
            .snapshot()
            .pop()
            .expect("pending close approval")
            .request_id;
        let revision = owner.revision();

        let closed = harness
            .controller
            .close_session(common::operation_context(), &session.session_id, "retire".to_string())
            .await
            .expect("close live session")
            .outcome;
        assert!(closed.closed);
        assert_eq!(
            pending.await,
            ApprovalDecision::Unavailable(ApprovalUnavailable::SessionClosed)
        );
        assert!(
            owner.snapshot().is_empty(),
            "closed session owner has no pending approvals"
        );
        assert!(
            owner.wait_for_change(revision).await.is_none(),
            "closed session owner cannot observe further changes"
        );
        assert!(
            owner.respond(&pending_id, true, None).is_err(),
            "closed session owner cannot answer a stale request"
        );

        let reattached = harness
            .controller
            .attach_session(common::operation_context(), &session.session_id)
            .await
            .expect("rebind same stored session")
            .outcome;
        assert_eq!(reattached.session_id, session.session_id);
        let fresh_owner = broker
            .subscribe_session(session.session_id.clone())
            .expect("rebind does not inherit the retired session's approval owner");
        assert!(fresh_owner.snapshot().is_empty());

        let delete_pending = broker.request(
            session.session_id.clone(),
            agent_id,
            TurnId::new("approval-delete"),
            "call-delete".to_string(),
            "check status",
            operation.clone(),
        );
        let delete_pending_id = fresh_owner
            .snapshot()
            .pop()
            .expect("pending delete approval")
            .request_id;
        let deleted = harness
            .controller
            .delete_session_confirmed(common::operation_context(), &session.session_id)
            .await
            .expect("delete live session")
            .outcome;
        assert_eq!(deleted.status, SessionDeleteStatus::Deleted);
        assert!(deleted.was_live);
        assert_eq!(
            delete_pending.await,
            ApprovalDecision::Unavailable(ApprovalUnavailable::SessionClosed)
        );
        assert!(fresh_owner.snapshot().is_empty());
        assert!(fresh_owner.respond(&delete_pending_id, true, None).is_err());
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn session_close_denies_only_that_sessions_pending_approvals() {
    within(async {
        let broker = Arc::new(ApprovalBroker::new());
        let setup_broker = Arc::clone(&broker);
        let harness = Harness::start(&AgentRuntimeConfig::default(), move |root, _, _| {
            root.register_service::<ApprovalBroker>(setup_broker)
                .expect("register shell approval broker");
        })
        .await;
        let first = harness.create_session().await;
        let second = harness.create_session().await;
        let operation = shell_approval_operation();
        let first_owner = broker
            .subscribe_session(first.session_id.clone())
            .expect("first dedicated owner");
        let general_owner = broker.subscribe_general().expect("general owner");
        let first_pending = broker.request(
            first.session_id.clone(),
            AgentId::new("first-agent"),
            TurnId::new("first-turn"),
            "first-call".to_string(),
            "check status",
            operation.clone(),
        );
        let second_pending = broker.request(
            second.session_id.clone(),
            AgentId::new("second-agent"),
            TurnId::new("second-turn"),
            "second-call".to_string(),
            "check status",
            operation.clone(),
        );
        let first_pending_id = first_owner
            .snapshot()
            .pop()
            .expect("first pending approval")
            .request_id;
        assert_eq!(general_owner.snapshot().len(), 1);

        let mut second_pending = Box::pin(second_pending);
        harness
            .controller
            .close_session(common::operation_context(), &first.session_id, "retire first".to_string())
            .await
            .expect("close first session")
            .outcome;
        assert_eq!(
            first_pending.await,
            ApprovalDecision::Unavailable(ApprovalUnavailable::SessionClosed)
        );
        assert!(first_owner.snapshot().is_empty());
        assert!(first_owner.respond(&first_pending_id, true, None).is_err());
        assert!(
            general_owner
                .snapshot()
                .iter()
                .any(|request| request.session_id == second.session_id),
            "closing one session preserves another session's general-owner approval"
        );
        tokio::select! {
            biased;
            decision = &mut second_pending => {
                panic!("closing the first session resolved second-session approval: {decision:?}");
            }
            _ = tokio::task::yield_now() => {}
        }

        let second_pending_id = general_owner
            .snapshot()
            .into_iter()
            .next()
            .expect("second pending approval")
            .request_id;
        harness
            .controller
            .close_session(common::operation_context(), &second.session_id, "retire second".to_string())
            .await
            .expect("close second session")
            .outcome;
        assert_eq!(
            second_pending.await,
            ApprovalDecision::Unavailable(ApprovalUnavailable::SessionClosed)
        );
        assert!(general_owner.snapshot().is_empty());
        assert!(general_owner.respond(&second_pending_id, true, None).is_err());

        let probe = broker.request(
            SessionId::new("after-close"),
            AgentId::new("probe-agent"),
            TurnId::new("probe-turn"),
            "probe-call".to_string(),
            "check status",
            operation.clone(),
        );
        let probe_id = general_owner
            .snapshot()
            .pop()
            .expect("general owner remains active for other sessions")
            .request_id;
        general_owner
            .respond(&probe_id, false, None)
            .expect("general owner can deny a later request");
        assert_eq!(probe.await, ApprovalDecision::Deny(None));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn noop_session_close_does_not_retire_shell_approval_ownership() {
    within(async {
        let broker = Arc::new(ApprovalBroker::new());
        let setup_broker = Arc::clone(&broker);
        let harness = Harness::start(&AgentRuntimeConfig::default(), move |root, _, _| {
            root.register_service::<ApprovalBroker>(setup_broker)
                .expect("register shell approval broker");
        })
        .await;
        let ghost = SessionId::new("not-live");
        let owner = broker
            .subscribe_session(ghost.clone())
            .expect("dedicated owner for non-live session");
        let pending = broker.request(
            ghost.clone(),
            AgentId::new("ghost-agent"),
            TurnId::new("ghost-turn"),
            "ghost-call".to_string(),
            "check status",
            shell_approval_operation(),
        );
        let pending_id = owner
            .snapshot()
            .pop()
            .expect("pending ghost approval")
            .request_id;

        let closed = harness
            .controller
            .close_session(common::operation_context(), &ghost, "no-op".to_string())
            .await
            .expect("close non-live session")
            .outcome;
        assert!(!closed.closed);
        assert_eq!(
            owner.snapshot().len(),
            1,
            "a no-op close must not retire unrelated approval ownership"
        );
        owner
            .respond(&pending_id, false, None)
            .expect("owner remains active after no-op close");
        assert_eq!(pending.await, ApprovalDecision::Deny(None));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn runtime_shutdown_retires_all_live_session_shell_approvals() {
    within(async {
        let broker = Arc::new(ApprovalBroker::new());
        let setup_broker = Arc::clone(&broker);
        let harness = Harness::start(&AgentRuntimeConfig::default(), move |root, _, _| {
            root.register_service::<ApprovalBroker>(setup_broker)
                .expect("register shell approval broker");
        })
        .await;
        let first = harness.create_session().await;
        let second = harness.create_session().await;
        let operation = shell_approval_operation();
        let first_owner = broker
            .subscribe_session(first.session_id.clone())
            .expect("dedicated owner");
        let general_owner = broker.subscribe_general().expect("general owner");
        let first_pending = broker.request(
            first.session_id.clone(),
            AgentId::new("first-agent"),
            TurnId::new("first-turn"),
            "first-call".to_string(),
            "check status",
            operation.clone(),
        );
        let second_pending = broker.request(
            second.session_id.clone(),
            AgentId::new("second-agent"),
            TurnId::new("second-turn"),
            "second-call".to_string(),
            "check status",
            operation.clone(),
        );
        let first_pending_id = first_owner
            .snapshot()
            .pop()
            .expect("first pending approval")
            .request_id;
        assert_eq!(general_owner.snapshot().len(), 1);

        harness.stop().await;
        assert_eq!(
            first_pending.await,
            ApprovalDecision::Unavailable(ApprovalUnavailable::SessionClosed)
        );
        assert_eq!(
            second_pending.await,
            ApprovalDecision::Unavailable(ApprovalUnavailable::SessionClosed)
        );
        assert!(first_owner.snapshot().is_empty());
        assert!(first_owner.respond(&first_pending_id, true, None).is_err());
        assert!(general_owner.snapshot().is_empty());
    })
    .await;
}
