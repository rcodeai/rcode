//! `AGT-API-08`, `AGT-INV-01`, `AGT-ACC-10..12`: graceful checkpoint participation, quiescence,
//! live-state capture/restore, and forced-shutdown behavior.
//!
//! Every test builds its own `Scope`/`Engine` and uses only the core in-memory checkpoint backend
//! (`CTR-INV-07`, `CORE-API-10`); no environment, CWD, port, or sleep-based coordination is used.

mod common;

use common::{
    with_agent_session_settings,
    as_cache_provider, as_executor, as_provider, as_store, config_document, ok_results,
    subagent_spec, text_response, tool_call, tool_response, within, FakeExecutor, FakeProvider,
    Gate, MemoryStore, NamedTool, PromptCacheOutcome, PromptCacheProvider, PromptCacheRespond,
    Respond, TestProviderPlugin,
};
use rcode_agent_runtime::{
    create_extension, AgentRoleConfig, AgentRuntimeConfig, RoleScope, SelectedRole,
};
use rcode_core::{
    CheckpointBackend, CheckpointData, CheckpointParticipant, CheckpointParticipation,
    ConfigDocument, CoreError, Engine, EngineBuilder, EventReceiver, Extension,
    InMemoryCheckpointBackend, QuiescePhase, Scope, ScopeFilter,
};
use rcode_protocol::{
    hooks, keys, session_metadata_keys, topics, AgentId, AgentMailboxMessage, ArtifactEntry,
    ContextMode, PromptCacheBinding, PromptCacheCandidate, PromptCacheStrategy,
    Role, SessionController, SessionId, SessionMeta, SessionStore, StatusBarRegistry,
    SubagentResume, SubagentSpawner, OperationSource,
    ThinkingLevel, TokenMeasurements, ToolRegistry, TurnCompletionStatus, TurnId,
    TurnSubmittedEvent,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

fn echo_responder() -> Respond {
    Arc::new(|_scope, request, _index| {
        let input = request
            .messages
            .iter()
            .rev()
            .find(|message| message.role == Role::User)
            .map(|message| message.content.clone())
            .unwrap_or_default();
        Box::pin(async move { Ok(text_response(&format!("echo:{input}"))) })
    })
}

fn build_engine(
    config: &AgentRuntimeConfig,
    backend: &Arc<InMemoryCheckpointBackend>,
    store: Option<&Arc<MemoryStore>>,
    provider: Option<Arc<FakeProvider>>,
) -> (Engine, Scope, Arc<dyn Extension>) {
    let extension = create_extension().expect("agent runtime factory");
    let provider_plugin = Arc::new(TestProviderPlugin::default());
    if let Some(provider) = provider {
        provider_plugin.declare_provider(as_provider(provider));
    }
    let provider_plugin_extension: Arc<dyn Extension> = provider_plugin;
    let engine = EngineBuilder::new()
        .register_arc(provider_plugin_extension)
        .expect("register test provider plugin")
        .register_arc(Arc::clone(&extension))
        .expect("register extension")
        .with_initial_config(config_document(config))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .build()
        .expect("build engine");
    let root = engine.root_scope();
    let backend_concrete = Arc::clone(backend);
    let backend_service: Arc<dyn CheckpointBackend> = backend_concrete;
    root.register_service::<dyn CheckpointBackend>(backend_service)
        .expect("in-memory checkpoint backend");
    if let Some(store) = store {
        root.register_service::<dyn SessionStore>(as_store(Arc::clone(store)))
            .expect("session store service");
    }
    root.register_service::<ToolRegistry>(Arc::new(ToolRegistry::new()))
        .expect("tool registry service");
    (engine, root, extension)
}

fn participant_of(extension: &Arc<dyn Extension>) -> Arc<dyn CheckpointParticipant> {
    match extension.checkpoint_participation() {
        CheckpointParticipation::Participant(participant) => participant,
        CheckpointParticipation::Stateless => {
            panic!("agent_runtime must declare a checkpoint participant")
        }
    }
}

fn payload_of(data: &CheckpointData, id: &str) -> Vec<u8> {
    data.participants
        .iter()
        .find(|participant| participant.participant_id == id)
        .expect("agent_runtime participant snapshot")
        .payload
        .clone()
}

async fn assert_no_event<T: Send + Sync + 'static>(receiver: &mut EventReceiver<T>) {
    tokio::select! {
        biased;
        _ = receiver.recv() => panic!(
            "unexpected checkpoint-restore event on {}",
            std::any::type_name::<T>()
        ),
        _ = tokio::task::yield_now() => {}
    }
}

/// Collects turn completions until every expected turn was seen, without discarding events that
/// arrive out of order (concurrent sessions complete independently).
async fn collect_completions(
    receiver: &mut EventReceiver<rcode_protocol::TurnCompletedEvent>,
    expected: &[TurnId],
) -> Vec<rcode_protocol::TurnCompletedEvent> {
    let mut events: Vec<rcode_protocol::TurnCompletedEvent> = Vec::new();
    while !expected
        .iter()
        .all(|want| events.iter().any(|event| &event.turn_id == want))
    {
        let envelope = receiver.recv().await.expect("turn completed channel closed");
        events.push((*envelope.payload).clone());
    }
    events
}

fn completion(
    events: &[rcode_protocol::TurnCompletedEvent],
    turn: &str,
) -> rcode_protocol::TurnCompletedEvent {
    events
        .iter()
        .find(|event| event.turn_id == TurnId::new(turn))
        .cloned()
        .expect("turn completed")
}

async fn submit(root: &Scope, session_id: &SessionId, turn: &str, input: &str) {
    let operation_id = common::operation_id();
    root.event_bus()
        .publish(
            &topics::SESSION_TURN_SUBMITTED,
            root,
            "test",
            None,
            TurnSubmittedEvent {
                session_id: session_id.clone(),
                turn_id: TurnId::new(turn),
                input: input.to_string(),
                source_frontend: "test".to_string(),
                source: OperationSource::Internal,
                operation_id: Some(operation_id),
            },
        )
        .await
        .expect("submit turn");
}

async fn wait_for_idle_leases(store: &Arc<MemoryStore>) {
    common::wait_until(|| store.active_lease_count() == 0).await;
}

#[tokio::test]
async fn participation_is_structural_and_capture_requires_completed_quiescence() {
    within(async {
        let extension = create_extension().expect("factory");
        let participant = participant_of(&extension);
        assert_eq!(participant.schema_version(), 3);

        let root = Scope::new_root(ConfigDocument::new());
        let error = participant
            .capture(&root)
            .await
            .expect_err("capture before init must fail");
        assert!(matches!(error, CoreError::Checkpoint(_)), "{error:?}");

        extension.init(&root).await.expect("init");
        root.config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension
            .post_init(&root)
            .await
            .expect("post init activation");
        let error = participant
            .capture(&root)
            .await
            .expect_err("capture before quiescence must fail");
        assert!(matches!(error, CoreError::Checkpoint(_)), "{error:?}");

        let controller = root
            .require_service::<dyn SessionController>()
            .expect("controller service");

        // `StopIngress` only records preparation: internal admission stays open.
        extension
            .quiesce(&root, QuiescePhase::StopIngress)
            .await
            .expect("stop ingress");
        let admitted = controller.create_session(common::operation_context(), Some("admitted".to_string()), Vec::new(), BTreeMap::new(), None, None).await.expect("create after StopIngress must remain admitted").outcome;
        assert!(
            matches!(
                controller
                    .attach_session(common::operation_context(), &SessionId::new("missing"))
                    .await
                    .expect_err("missing session attach"),
                CoreError::External { .. }
            ),
            "attach after StopIngress must reach the store, not the seal"
        );
        let (close_operation, close_operation_id) = common::operation_context_with_id();
        let close = controller
            .close_session(
                close_operation,
                &SessionId::new("missing"),
                "missing".to_string(),
            )
            .await
            .expect("close after StopIngress remains admitted");
        assert_eq!(close.operation_id, close_operation_id);
        assert!(!close.outcome.closed);
        assert!(matches!(
            controller
                .cancel_turn(common::operation_context(), &SessionId::new("missing"), None)
                .await
                .expect_err("missing session cancel"),
            CoreError::Config(_)
        ));

        // `DrainProducers` does not seal admission either.
        extension
            .quiesce(&root, QuiescePhase::DrainProducers)
            .await
            .expect("drain producers");
        let second = controller.create_session(common::operation_context(), Some("admitted-during-drain".to_string()), Vec::new(), BTreeMap::new(), None, None).await.expect("create during DrainProducers must remain admitted").outcome;

        // `DrainObservers` installs the durable seal first; later controller calls are cancelled.
        extension
            .quiesce(&root, QuiescePhase::DrainObservers)
            .await
            .expect("drain observers");
        for error in [
            controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
                .await
                .expect_err("create after the final seal"),
            controller.attach_session(common::operation_context(), &SessionId::new("missing"))
                .await
                .expect_err("attach after the final seal"),
            controller.close_session(common::operation_context(), &SessionId::new("missing"), "sealed".to_string())
                .await
                .expect_err("close after the final seal"),
            controller.cancel_turn(common::operation_context(), &SessionId::new("missing"), None)
                .await
                .expect_err("cancel after the final seal"),
        ] {
            assert!(matches!(error, CoreError::Cancelled), "{error:?}");
        }
        assert_eq!(
            controller
                .list_active_sessions()
                .await
                .expect("passive listing stays allowed")
                .len(),
            2
        );

        let payload = participant.capture(&root).await.expect("capture");
        let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload json");
        assert_eq!(value["store_mode"], "fallback");
        let live = value["sessions"].as_array().expect("live sessions");
        assert_eq!(live.len(), 2);
        let live_ids: Vec<&str> = live
            .iter()
            .map(|session| session["session_id"].as_str().expect("session id"))
            .collect();
        let mut expected_live = vec![
            admitted.session_id.0.clone(),
            second.session_id.0.clone(),
        ];
        expected_live.sort();
        assert_eq!(
            live_ids,
            expected_live.iter().map(String::as_str).collect::<Vec<_>>()
        );
        assert!(live.iter().all(|session| session["meta"].is_null()));
        let fallback = value["fallback"]["sessions"]
            .as_array()
            .expect("fallback sessions");
        assert_eq!(
            fallback.len(),
            2,
            "fallback state contains both admitted live sessions"
        );

        // Repeated phases/capture are idempotent and never partial.
        extension
            .quiesce(&root, QuiescePhase::DrainProducers)
            .await
            .expect("repeated drain producers");
        extension
            .quiesce(&root, QuiescePhase::DrainObservers)
            .await
            .expect("repeated drain observers");
        let repeated = participant.capture(&root).await.expect("repeated capture");
        assert_eq!(payload, repeated);

        let error = participant
            .prepare_restore(&root, 4, &payload)
            .await
            .expect_err("unknown schema version");
        assert!(matches!(error, CoreError::Checkpoint(_)), "{error:?}");

        extension.shutdown(&root).await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn stop_ingress_keeps_admission_open_and_drain_producers_drains_late_work() {
    within(async {
        let entered = Gate::new();
        let release = Gate::new();
        let responder: Respond = {
            let entered = entered.clone();
            let release = release.clone();
            Arc::new(move |_scope, request, _index| {
                let input = request
                    .messages
                    .iter()
                    .rev()
                    .find(|message| message.role == Role::User)
                    .map(|message| message.content.clone())
                    .unwrap_or_default();
                if input == "blocked" {
                    let entered = entered.clone();
                    let release = release.clone();
                    Box::pin(async move {
                        entered.open();
                        release.wait().await;
                        Ok(text_response("first"))
                    })
                } else if input == "queued-input" {
                    Box::pin(async { Ok(text_response("queued-turn")) })
                } else {
                    Box::pin(async { Ok(text_response("late-turn")) })
                }
            })
        };
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            mailbox_capacity: 2,
            ..AgentRuntimeConfig::default()
        };
        let harness = common::Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .expect("session store service");
        })
        .await;

        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        submit(&harness.root, &session.session_id, "admitted", "blocked").await;
        entered.wait().await;

        // Admitted before `StopIngress`; the mailbox is published first so routing order is
        // deterministic for a turn dispatched in the same window.
        harness
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                AgentMailboxMessage {
                    session_id: session.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: AgentId::new(format!("{}.agent-0", session.session_id.0)),
                    kind: "note".to_string(),
                    body: "queued-mail".to_string(),
                },
            )
            .await;
        submit(&harness.root, &session.session_id, "queued", "queued-input").await;

        // `StopIngress` returns promptly and seals nothing.
        harness.quiesce(QuiescePhase::StopIngress).await;
        let late_session = harness
            .controller.create_session(common::operation_context(), Some("late-session".to_string()), Vec::new(), BTreeMap::new(), None, None).await.expect("create after StopIngress must remain admitted").outcome;
        assert!(
            matches!(
                harness
                    .controller
                    .attach_session(common::operation_context(), &SessionId::new("missing"))
                    .await
                    .expect_err("attach after StopIngress"),
                CoreError::External { .. }
            ),
            "attach after StopIngress must reach the store, not the seal"
        );
        let (close_operation, close_operation_id) = common::operation_context_with_id();
        let close = harness
            .controller
            .close_session(
                close_operation,
                &SessionId::new("missing"),
                "missing".to_string(),
            )
            .await
            .expect("close after StopIngress remains admitted");
        assert_eq!(close.operation_id, close_operation_id);
        assert!(!close.outcome.closed);
        assert!(matches!(
            harness
                .controller
                .cancel_turn(common::operation_context(), &SessionId::new("missing"), None)
                .await
                .expect_err("cancel after StopIngress"),
            CoreError::Config(_)
        ));

        harness
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                AgentMailboxMessage {
                    session_id: late_session.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: AgentId::new(format!("{}.agent-0", late_session.session_id.0)),
                    kind: "note".to_string(),
                    body: "late-mail".to_string(),
                },
            )
            .await;
        submit(&harness.root, &late_session.session_id, "late", "late-input").await;

        let extension = Arc::clone(&harness.extension);
        let root = harness.root.clone();
        let mut drain = tokio::spawn(async move {
            extension
                .quiesce(&root, QuiescePhase::DrainProducers)
                .await
        });
        tokio::select! {
            biased;
            result = &mut drain => panic!(
                "DrainProducers completed while an admitted turn was still running: {result:?}"
            ),
            _ = tokio::task::yield_now() => {}
        }

        release.open();
        let completions = collect_completions(
            &mut completed,
            &[TurnId::new("admitted"), TurnId::new("queued"), TurnId::new("late")],
        )
        .await;
        let admitted = completion(&completions, "admitted");
        assert_eq!(admitted.status, TurnCompletionStatus::Completed);
        assert_eq!(admitted.final_content.as_deref(), Some("first"));
        let queued = completion(&completions, "queued");
        assert_eq!(queued.status, TurnCompletionStatus::Completed);
        assert_eq!(queued.final_content.as_deref(), Some("queued-turn"));
        let late = completion(&completions, "late");
        assert_eq!(late.status, TurnCompletionStatus::Completed);
        assert_eq!(late.final_content.as_deref(), Some("late-turn"));
        drain
            .await
            .expect("drain task join")
            .expect("drain producers");

        assert_eq!(
            provider.call_count(),
            3,
            "both admitted window turns run exactly once"
        );
        let late_request = provider
            .requests()
            .into_iter()
            .find(|request| {
                request
                    .messages
                    .iter()
                    .any(|message| message.content == "late-input")
            })
            .expect("the late turn ran");
        assert!(
            late_request
                .messages
                .iter()
                .any(|message| message.content == "late-mail"),
            "a late mailbox delivery queued with its turn is routed before that turn's first iteration"
        );
        assert_eq!(store.active_lease_count(), 0);
        assert_eq!(store.lease_session_calls(), store.lease_releases());
        assert_no_event(&mut closed).await;
        assert_eq!(
            harness
                .controller
                .list_active_sessions()
                .await
                .expect("active sessions")
                .len(),
            2,
            "quiesce must not close a live session"
        );

        // `DrainObservers` installs the final seal.
        harness.quiesce(QuiescePhase::DrainObservers).await;
        for error in [
            harness
                .controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
                .await
                .expect_err("create after the final seal"),
            harness
                .controller.attach_session(common::operation_context(), &SessionId::new("missing"))
                .await
                .expect_err("attach after the final seal"),
            harness
                .controller.close_session(common::operation_context(), &SessionId::new("missing"), "sealed".to_string())
                .await
                .expect_err("close after the final seal"),
            harness
                .controller.cancel_turn(common::operation_context(), &SessionId::new("missing"), None)
                .await
                .expect_err("cancel after the final seal"),
        ] {
            assert!(matches!(error, CoreError::Cancelled), "{error:?}");
        }
        let calls_before = provider.call_count();
        submit(&harness.root, &session.session_id, "post-seal", "nope").await;
        harness
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                AgentMailboxMessage {
                    session_id: session.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: AgentId::new(format!("{}.agent-0", session.session_id.0)),
                    kind: "note".to_string(),
                    body: "post-seal-mail".to_string(),
                },
            )
            .await;
        assert_eq!(
            provider.call_count(),
            calls_before,
            "a post-seal turn submission is not dispatched"
        );
        assert_no_event(&mut closed).await;

        let participant = harness.checkpoint_participant();
        let payload = participant.capture(&harness.root).await.expect("capture");
        let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload json");
        assert_eq!(value["store_mode"], "external");
        let sessions = value["sessions"].as_array().expect("live sessions");
        assert_eq!(sessions.len(), 2);
        let captured = sessions
            .iter()
            .find(|entry| {
                entry["session_id"].as_str() == Some(session.session_id.0.as_str())
            })
            .expect("captured active session");
        assert_eq!(
            captured["meta"]["session_id"].as_str(),
            Some(session.session_id.0.as_str())
        );
        assert_eq!(captured["mailbox"]["capacity"], serde_json::json!(2));
        let unread: Vec<&str> = captured["mailbox"]["unread"]
            .as_array()
            .expect("unread array")
            .iter()
            .map(|message| message["body"].as_str().expect("body"))
            .collect();
        let queued_consumed = provider.requests().iter().any(|request| {
            request
                .messages
                .iter()
                .any(|message| message.content == "queued-mail")
        });
        assert!(
            queued_consumed || unread.contains(&"queued-mail"),
            "an admitted mailbox delivery is never dropped"
        );
        assert!(
            !unread.contains(&"post-seal-mail"),
            "a post-seal mailbox publication is not routed"
        );
        harness.stop().await;
    })
    .await;
}

/// A trusted producer's joined publication can still be queued in a reliable receiver when this
/// participant's `DrainProducers` starts: the phase fences the receivers before concluding that no
/// turn is active, dispatches that turn, waits for it, and routes its queued mailbox delivery.
#[tokio::test]
async fn drain_producers_fences_a_queued_trusted_publication_before_declaring_quiescence() {
    within(async {
        let provider = FakeProvider::new(
            "fake",
            Arc::new(|_scope, request, _index| {
                let input = request
                    .messages
                    .iter()
                    .rev()
                    .find(|message| message.role == Role::User)
                    .map(|message| message.content.clone())
                    .unwrap_or_default();
                Box::pin(async move { Ok(text_response(&format!("echo:{input}"))) })
            }),
        );
        let store = MemoryStore::new();
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            auto_create_session: true,
            mailbox_capacity: 3,
            ..AgentRuntimeConfig::default()
        };
        let harness = common::Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .expect("session store service");
        })
        .await;

        let live = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);

        // Park the ingress consumer inside an auto-create store call so the trusted producer's
        // publications stay queued in the reliable receivers, exactly as a compliant CLI or
        // root-owned publisher can leave them when its own `DrainProducers` returns.
        let hold = Gate::new();
        store.hold_creates_until(hold.clone());
        let entered = store.create_entered();
        submit(
            &harness.root,
            &SessionId::new("parked-session"),
            "parked",
            "parked-input",
        )
        .await;
        entered.wait().await;

        // Mailbox first, then the turn: a turn dispatched from the same fence always observes an
        // already-routed delivery on its first iteration.
        harness
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                AgentMailboxMessage {
                    session_id: live.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: AgentId::new(format!("{}.agent-0", live.session_id.0)),
                    kind: "note".to_string(),
                    body: "late-mail".to_string(),
                },
            )
            .await;
        submit(&harness.root, &live.session_id, "late", "late-input").await;
        assert_eq!(
            provider.call_count(),
            0,
            "the parked consumer has not dispatched the queued turn yet"
        );

        harness.quiesce(QuiescePhase::StopIngress).await;
        let extension = Arc::clone(&harness.extension);
        let root = harness.root.clone();
        let mut drain = tokio::spawn(async move {
            extension
                .quiesce(&root, QuiescePhase::DrainProducers)
                .await
        });
        assert!(
            !drain.is_finished(),
            "DrainProducers cannot finish while its consumer is parked"
        );
        tokio::select! {
            biased;
            result = &mut drain => panic!(
                "DrainProducers completed before the parked consumer was released: {result:?}"
            ),
            _ = tokio::task::yield_now() => {}
        }
        assert_eq!(
            provider.call_count(),
            0,
            "no turn is dispatched while the consumer is parked"
        );

        hold.open();
        let completions =
            collect_completions(&mut completed, &[TurnId::new("parked"), TurnId::new("late")])
                .await;
        let parked = completion(&completions, "parked");
        assert_eq!(parked.status, TurnCompletionStatus::Completed);
        assert_eq!(parked.final_content.as_deref(), Some("echo:parked-input"));
        let late = completion(&completions, "late");
        assert_eq!(late.status, TurnCompletionStatus::Completed);
        assert_eq!(late.final_content.as_deref(), Some("echo:late-input"));
        drain
            .await
            .expect("drain task join")
            .expect("drain producers");

        let late_request = provider
            .requests()
            .into_iter()
            .find(|request| {
                request
                    .messages
                    .iter()
                    .any(|message| message.content == "late-input")
            })
            .expect("the queued trusted turn ran");
        assert!(
            late_request
                .messages
                .iter()
                .any(|message| message.content == "late-mail"),
            "the queued mailbox delivery was routed before the turn's first iteration"
        );
        assert_eq!(store.active_lease_count(), 0);
        assert_eq!(
            store.lease_session_calls(),
            store.lease_releases(),
            "each dispatched turn releases its lease exactly once"
        );
        assert_no_event(&mut closed).await;

        harness.quiesce(QuiescePhase::DrainObservers).await;
        for error in [
            harness
                .controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
                .await
                .expect_err("create after the final seal"),
            harness
                .controller.attach_session(common::operation_context(), &SessionId::new("missing"))
                .await
                .expect_err("attach after the final seal"),
            harness
                .controller.close_session(common::operation_context(), &SessionId::new("missing"), "sealed".to_string())
                .await
                .expect_err("close after the final seal"),
            harness
                .controller.cancel_turn(common::operation_context(), &SessionId::new("missing"), None)
                .await
                .expect_err("cancel after the final seal"),
        ] {
            assert!(matches!(error, CoreError::Cancelled), "{error:?}");
        }

        let participant = harness.checkpoint_participant();
        let payload = participant.capture(&harness.root).await.expect("capture");
        let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload json");
        assert_eq!(value["store_mode"], "external");
        let sessions = value["sessions"].as_array().expect("live sessions");
        assert_eq!(sessions.len(), 2);
        let captured = sessions
            .iter()
            .find(|entry| entry["session_id"].as_str() == Some(live.session_id.0.as_str()))
            .expect("captured live session");
        assert_eq!(captured["mailbox"]["capacity"], serde_json::json!(3));
        assert_eq!(
            captured["mailbox"]["unread"],
            serde_json::json!([]),
            "the queued late mailbox delivery was consumed by the dispatched turn"
        );
        harness.stop().await;
    })
    .await;
}

/// Pre-seal trusted controller calls are admitted and settle before the final seal; post-seal
/// calls return `CoreError::Cancelled` without mutating live state.
#[tokio::test]
async fn pre_seal_controller_calls_settle_and_post_seal_calls_are_cancelled() {
    within(async {
        let entered = Gate::new();
        let responder: Respond = {
            let entered = entered.clone();
            Arc::new(move |scope, _request, _index| {
                let entered = entered.clone();
                Box::pin(async move {
                    entered.open();
                    // The runtime's biased cancellation select may drop this future as soon as
                    // the turn scope is cancelled; only `entered` is a valid synchronization
                    // point. The terminal `Cancelled` completion is the settlement proof.
                    scope.cancellation().cancelled().await;
                    Err(CoreError::Cancelled)
                })
            })
        };
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let harness = common::Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .expect("session store service");
        })
        .await;

        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        submit(&harness.root, &session.session_id, "cancelled-turn", "input").await;
        entered.wait().await;

        harness.quiesce(QuiescePhase::StopIngress).await;
        let stored = SessionMeta {
            session_id: SessionId::new("attached-late"),
            title: Some("stored title".to_string()),
            directory: None,
            created_at_ms: 7,
            tags: vec!["stored".to_string()],
            metadata: BTreeMap::from([("origin".to_string(), "other-process".to_string())]),
            extra: serde_json::Map::new(),
        };
        store
            .create_session(stored.clone())
            .await
            .expect("store an attachable session");
        let attached = harness
            .controller.attach_session(common::operation_context(), &stored.session_id).await.expect("attach after StopIngress is admitted").outcome;
        let mut expected_attached = stored.clone();
        expected_attached
            .metadata
            .insert("model".to_string(), "fake/m:default".to_string());
        expected_attached
            .metadata
            .insert("model_fallbacks".to_string(), String::new());
        with_agent_session_settings(&mut expected_attached, &config);
        assert_eq!(attached, expected_attached);
        assert_eq!(
            store
                .load_session(&stored.session_id)
                .await
                .expect("attached legacy metadata persisted"),
            expected_attached
        );
        let created = harness
            .controller.create_session(common::operation_context(), Some("created-late".to_string()), Vec::new(), BTreeMap::new(), None, None).await.expect("create after StopIngress is admitted").outcome;

        // `cancel_turn` admitted in the window is user intent and settles normally.
        assert!(harness
            .controller
            .cancel_turn(common::operation_context(), &session.session_id, Some(&TurnId::new("cancelled-turn")))
            .await
            .expect("cancel after StopIngress is admitted").outcome.accepted);
        let completion =
            common::Harness::next_completion(&mut completed, &TurnId::new("cancelled-turn"))
                .await;
        assert_eq!(completion.status, TurnCompletionStatus::Cancelled);

        // An admitted `close_session` leaves the session stored-only, not restorable live.
        harness
            .controller.close_session(common::operation_context(), &session.session_id, "user-close".to_string())
            .await
            .expect("close after StopIngress is admitted");
        let closed_event = closed.recv().await.expect("session.closed from the admitted close");
        assert_eq!(closed_event.payload.session_id, session.session_id);
        wait_for_idle_leases(&store).await;

        harness.quiesce(QuiescePhase::DrainProducers).await;
        harness.quiesce(QuiescePhase::DrainObservers).await;
        for error in [
            harness
                .controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
                .await
                .expect_err("create after the final seal"),
            harness
                .controller.attach_session(common::operation_context(), &stored.session_id)
                .await
                .expect_err("attach after the final seal"),
            harness
                .controller.close_session(common::operation_context(), &stored.session_id, "sealed".to_string())
                .await
                .expect_err("close after the final seal"),
            harness
                .controller.cancel_turn(common::operation_context(), &stored.session_id, None)
                .await
                .expect_err("cancel after the final seal"),
        ] {
            assert!(matches!(error, CoreError::Cancelled), "{error:?}");
        }

        let participant = harness.checkpoint_participant();
        let payload = participant.capture(&harness.root).await.expect("capture");
        let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload json");
        let mut live_ids: Vec<String> = value["sessions"]
            .as_array()
            .expect("live sessions")
            .iter()
            .map(|entry| entry["session_id"].as_str().expect("session id").to_string())
            .collect();
        live_ids.sort();
        let mut expected = vec![stored.session_id.0.clone(), created.session_id.0.clone()];
        expected.sort();
        assert_eq!(live_ids, expected);
        assert!(
            store
                .list_sessions()
                .await
                .expect("stored sessions")
                .iter()
                .any(|meta| meta.session_id == session.session_id),
            "a closed session remains stored-only"
        );
        assert_eq!(store.active_lease_count(), 0);
        harness.stop().await;
    })
    .await;
}

/// An already-admitted turn that spawns a nested subagent after `StopIngress` finishes during
/// `DrainProducers`; the phase waits for the child tree and routes the turn's late mailbox message.
#[tokio::test]
async fn drain_producers_waits_for_a_subagent_spawned_after_stop_ingress() {
    within(async {
        let tool_entered = Gate::new();
        let tool_release = Gate::new();
        let child_entered = Gate::new();
        let child_release = Gate::new();
        let parent_turn = TurnId::new("parent-turn");
        let responder: Respond = {
            let child_entered = child_entered.clone();
            let child_release = child_release.clone();
            Arc::new(move |_scope, _request, index| {
                if index == 0 {
                    Box::pin(async {
                        Ok(tool_response(
                            "spawning",
                            vec![tool_call("call-1", "spawn-child", &[])],
                        ))
                    })
                } else if index == 1 {
                    let child_entered = child_entered.clone();
                    let child_release = child_release.clone();
                    Box::pin(async move {
                        child_entered.open();
                        child_release.wait().await;
                        Ok(text_response("child-done"))
                    })
                } else {
                    Box::pin(async { Ok(text_response("parent-done")) })
                }
            })
        };
        let provider = FakeProvider::new("fake", responder);
        let setup_provider = Arc::clone(&provider);
        let executor: common::ExecuteBatch = {
            let tool_entered = tool_entered.clone();
            let tool_release = tool_release.clone();
            Arc::new(move |scope, _batch_id, calls| {
                let tool_entered = tool_entered.clone();
                let tool_release = tool_release.clone();
                Box::pin(async move {
                    tool_entered.open();
                    tool_release.wait().await;
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let result = spawner
                        .run_subagent(&scope, None, subagent_spec("Checkpoint Drain Child", "child task", ContextMode::Isolated))
                        .await?;
                    assert_eq!(result.status, TurnCompletionStatus::Completed);
                    assert_eq!(result.output, "child-done");
                    Ok(ok_results(&calls))
                })
            })
        };
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            mailbox_capacity: 3,
            ..AgentRuntimeConfig::default()
        };
        let harness = common::Harness::start(&config, {
            let parent_turn = parent_turn.clone();
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(Arc::clone(&setup_provider)));
                root.hooks()
                    .register(&hooks::SESSION_AFTER_TURN, 0, move |scope, payload| {
                        let fire = payload.event.turn_id == parent_turn;
                        let context = scope.get_inherited(&keys::AGENT_CONTEXT).ok().flatten();
                        let bus = scope.event_bus();
                        Box::pin(async move {
                            if fire {
                                if let Some(context) = context {
                                    bus.publish(
                                        &topics::AGENT_MAILBOX_MESSAGE,
                                        scope,
                                        "test",
                                        None,
                                        AgentMailboxMessage {
                                            session_id: context.session_id.clone(),
                                            from: AgentId::new("peer"),
                                            to: context.agent_id.clone(),
                                            kind: "note".to_string(),
                                            body: "parent-late".to_string(),
                                        },
                                    )
                                    .await
                                    .expect("publish late mailbox message");
                                }
                            }
                            Ok(rcode_core::HookOutcome::Continue)
                        })
                    })
                    .expect("session.after_turn hook");
            }
        })
        .await;
        harness.register_executor(as_executor(FakeExecutor::new(executor)));

        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        submit(
            &harness.root,
            &session.session_id,
            parent_turn.0.as_str(),
            "parent-input",
        )
        .await;
        tool_entered.wait().await;

        harness.quiesce(QuiescePhase::StopIngress).await;
        tool_release.open();
        child_entered.wait().await;

        let extension = Arc::clone(&harness.extension);
        let root = harness.root.clone();
        let mut drain = tokio::spawn(async move {
            extension
                .quiesce(&root, QuiescePhase::DrainProducers)
                .await
        });
        tokio::select! {
            biased;
            result = &mut drain => panic!(
                "DrainProducers completed while the nested subagent was still running: {result:?}"
            ),
            _ = tokio::task::yield_now() => {}
        }
        assert!(!child_release.is_open(), "the child is still held");

        child_release.open();
        let completion = common::Harness::next_completion(&mut completed, &parent_turn).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        assert_eq!(completion.final_content.as_deref(), Some("parent-done"));
        drain
            .await
            .expect("drain task join")
            .expect("drain producers");
        assert_eq!(provider.call_count(), 3);
        assert_no_event(&mut closed).await;

        harness.quiesce(QuiescePhase::DrainObservers).await;
        assert!(matches!(
            harness
                .controller
                .create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
                .await
                .expect_err("create after the final seal"),
            CoreError::Cancelled
        ));

        let participant = harness.checkpoint_participant();
        let payload = participant.capture(&harness.root).await.expect("capture");
        let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload json");
        assert_eq!(value["store_mode"], "fallback");
        let live = value["sessions"].as_array().expect("live sessions");
        assert_eq!(live.len(), 1);
        assert_eq!(
            live[0]["session_id"].as_str(),
            Some(session.session_id.0.as_str())
        );
        assert_eq!(live[0]["mailbox"]["capacity"], serde_json::json!(3));
        let unread: Vec<&str> = live[0]["mailbox"]["unread"]
            .as_array()
            .expect("unread array")
            .iter()
            .map(|message| message["body"].as_str().expect("body"))
            .collect();
        assert_eq!(
            unread,
            vec!["parent-late"],
            "the turn's late mailbox message is captured as unread with its creation capacity"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn external_round_trip_restores_ids_mailboxes_artifacts_and_current_config() {
    within(async {
        let backend = Arc::new(InMemoryCheckpointBackend::new());
        let store = MemoryStore::new();
        let provider = FakeProvider::new("fake", echo_responder());
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            mailbox_capacity: 2,
            max_concurrent_sessions: 8,
            ..AgentRuntimeConfig::default()
        };
        let (engine, root, _extension) =
            build_engine(&config, &backend, Some(&store), Some(Arc::clone(&provider)));

        root.hooks()
            .register(&hooks::SESSION_BEFORE_TURN, 0, |scope, _payload| {
                let artifacts = scope
                    .get_inherited(&keys::SHARED_ARTIFACTS)
                    .expect("artifact lookup")
                    .expect("session artifact store");
                artifacts.append(ArtifactEntry {
                    key: "notes".to_string(),
                    author: AgentId::new("artifact-author"),
                    content: "v1".to_string(),
                    created_at_ms: 11,
                });
                artifacts.append(ArtifactEntry {
                    key: "notes".to_string(),
                    author: AgentId::new("artifact-author"),
                    content: "v2".to_string(),
                    created_at_ms: 12,
                });
                artifacts.append(ArtifactEntry {
                    key: "alpha".to_string(),
                    author: AgentId::new("artifact-author"),
                    content: "alpha-v1".to_string(),
                    created_at_ms: 13,
                });
                Box::pin(async { Ok(rcode_core::HookOutcome::Continue) })
            })
            .expect("artifact hook");
        root.hooks()
            .register(&hooks::SESSION_AFTER_TURN, 0, |scope, _payload| {
                let mailbox = scope
                    .get_inherited(&keys::AGENT_MAILBOX)
                    .expect("mailbox lookup")
                    .expect("agent mailbox");
                let context = scope
                    .get_inherited(&keys::AGENT_CONTEXT)
                    .expect("agent context lookup")
                    .expect("agent context");
                for body in ["m1", "m2", "m3"] {
                    mailbox.push(AgentMailboxMessage {
                        session_id: context.session_id.clone(),
                        from: AgentId::new("peer"),
                        to: context.agent_id.clone(),
                        kind: "note".to_string(),
                        body: body.to_string(),
                    });
                }
                Box::pin(async { Ok(rcode_core::HookOutcome::Continue) })
            })
            .expect("mailbox hook");

        engine.init().await.expect("engine init");
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("controller");
        let mut created = root
            .event_bus()
            .subscribe(&topics::SESSION_CREATED, ScopeFilter::All)
            .expect("created subscription");
        let mut completed = root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("completed subscription");
        let run = tokio::spawn(async move { engine.run().await });

        let live_a = controller.create_session(common::operation_context(), Some("alpha".to_string()), vec!["tag".to_string()], BTreeMap::new(), None, None).await.expect("live alpha").outcome;
        created.recv().await.expect("alpha created event");
        let live_b = controller.create_session(common::operation_context(), Some("beta".to_string()), Vec::new(), BTreeMap::new(), None, None).await.expect("live beta").outcome;
        created.recv().await.expect("beta created event");
        let stored_only = controller.create_session(common::operation_context(), Some("closed".to_string()), Vec::new(), BTreeMap::new(), None, None).await.expect("stored-only candidate").outcome;
        created.recv().await.expect("closed candidate created event");

        submit(&root, &live_a.session_id, "turn-a", "hello-a").await;
        let completion =
            common::Harness::next_completion(&mut completed, &TurnId::new("turn-a")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        assert_eq!(completion.final_content.as_deref(), Some("echo:hello-a"));

        controller.close_session(common::operation_context(), &stored_only.session_id, "stored-only".to_string())
            .await
            .expect("close stored-only session");
        wait_for_idle_leases(&store).await;

        let creates_before = store.create_session_calls();
        let loads_before = store.load_session_calls();
        let leases_before = store.lease_session_calls();
        root.request_shutdown();
        run.await.expect("engine run join").expect("graceful engine run");

        assert_eq!(store.create_session_calls(), creates_before);
        assert_eq!(store.load_session_calls(), loads_before);
        assert_eq!(store.lease_session_calls(), leases_before);
        assert_eq!(store.active_lease_count(), 0);

        let first = backend
            .load_latest()
            .await
            .expect("load checkpoint")
            .expect("committed generation");
        let payload = payload_of(&first, "agent_runtime");
        let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload json");
        assert_eq!(value["store_mode"], "external");
        assert!(value["fallback"].is_null());
        let sessions = value["sessions"].as_array().expect("sessions array");
        assert_eq!(sessions.len(), 2, "closed sessions are not restored live");
        let mut expected_ids = vec![live_a.session_id.0.clone(), live_b.session_id.0.clone()];
        expected_ids.sort();
        let observed_ids: Vec<&str> = sessions
            .iter()
            .map(|session| session["session_id"].as_str().expect("session id"))
            .collect();
        assert_eq!(
            observed_ids,
            expected_ids.iter().map(String::as_str).collect::<Vec<_>>()
        );
        let captured_a = sessions
            .iter()
            .find(|session| {
                session["session_id"].as_str() == Some(live_a.session_id.0.as_str())
            })
            .expect("captured live alpha");
        assert_eq!(
            captured_a["root_agent_id"].as_str(),
            Some(format!("{}.agent-0", live_a.session_id.0).as_str())
        );
        assert_eq!(
            captured_a["meta"]["session_id"].as_str(),
            Some(live_a.session_id.0.as_str())
        );
        assert_eq!(captured_a["mailbox"]["capacity"], serde_json::json!(2));
        let unread: Vec<String> = captured_a["mailbox"]["unread"]
            .as_array()
            .expect("unread array")
            .iter()
            .map(|message| message["body"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(unread, vec!["m2", "m3"]);
        let artifact_keys: Vec<String> = captured_a["artifacts"]
            .as_array()
            .expect("artifact array")
            .iter()
            .map(|entry| entry["key"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(artifact_keys, vec!["alpha", "notes", "notes"]);
        assert!(captured_a["artifacts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry["author"].as_str() == Some("artifact-author")));
        let captured_artifacts = captured_a["artifacts"].clone();
        let captured_a_meta = captured_a["meta"].clone();

        // Restore into a fresh engine with a different current configuration.
        let backend_restore = Arc::clone(&backend);
        let store_restore = Arc::clone(&store);
        let provider_restore = FakeProvider::new("fake", echo_responder());
        let current = AgentRuntimeConfig {
            mailbox_capacity: 5,
            max_concurrent_sessions: 1,
            max_concurrent_subagents: 1,
            ..config.clone()
        };
        let (engine2, root2, _extension2) = build_engine(
            &current,
            &backend_restore,
            Some(&store_restore),
            Some(Arc::clone(&provider_restore)),
        );
        let mut created2 = root2
            .event_bus()
            .subscribe(&topics::SESSION_CREATED, ScopeFilter::All)
            .expect("created subscription");
        let mut closed2 = root2
            .event_bus()
            .subscribe(&topics::SESSION_CLOSED, ScopeFilter::All)
            .expect("closed subscription");
        let loads_before_restore = store_restore.load_session_calls();
        let creates_before_restore = store_restore.create_session_calls();
        engine2.init().await.expect("engine restore init");
        assert_no_event(&mut created2).await;
        assert_no_event(&mut closed2).await;
        assert_eq!(store_restore.load_session_calls(), loads_before_restore);
        assert_eq!(store_restore.create_session_calls(), creates_before_restore);

        let controller2 = root2
            .require_service::<dyn SessionController>()
            .expect("restored controller");
        let active = controller2.list_active_sessions().await.expect("active sessions");
        assert_eq!(
            active.iter().map(|meta| meta.session_id.0.as_str()).collect::<Vec<_>>(),
            expected_ids.iter().map(String::as_str).collect::<Vec<_>>()
        );
        let restored_a = active
            .iter()
            .find(|meta| meta.session_id == live_a.session_id)
            .expect("restored live alpha");
        assert_eq!(
            serde_json::to_value(restored_a).expect("meta json"),
            captured_a_meta
        );
        assert_eq!(
            serde_json::to_value(
                active
                    .iter()
                    .find(|meta| meta.session_id == live_b.session_id)
                    .expect("restored live beta")
            )
            .expect("meta json"),
            sessions
                .iter()
                .find(|session| {
                    session["session_id"].as_str() == Some(live_b.session_id.0.as_str())
                })
                .expect("captured live beta")["meta"]
                .clone()
        );

        let attach_loads = store_restore.load_session_calls();
        let attached = controller2.attach_session(common::operation_context(), &live_a.session_id).await.expect("restored handle attach is idempotent").outcome;
        assert_eq!(attached.session_id, live_a.session_id);
        assert_eq!(
            store_restore.load_session_calls(),
            attach_loads,
            "attach on a restored live session performs no store read"
        );
        assert_no_event(&mut created2).await;

        match controller2.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
            .await
            .expect_err("current max_concurrent_sessions must govern new creates")
        {
            CoreError::LimitExceeded { resource, limit } => {
                assert_eq!(resource, "concurrent_sessions");
                assert_eq!(limit, 1);
            }
            other => panic!("unexpected error: {other:?}"),
        }

        // A stored-only external session stays non-live until the normal leased attach path.
        let restored_stored_only = controller2.attach_session(common::operation_context(), &stored_only.session_id).await.expect("stored-only external session attaches through load_session").outcome;
        assert_eq!(restored_stored_only.session_id, stored_only.session_id);
        assert_eq!(restored_stored_only.title, stored_only.title);
        assert_eq!(
            store_restore.load_session_calls(),
            attach_loads + 1,
            "stored-only attach performs exactly one standalone leased read"
        );
        assert_no_event(&mut created2).await;
        controller2.close_session(common::operation_context(), &stored_only.session_id, "stored-only".to_string())
            .await
            .expect("close re-attached stored-only session");

        let mut completed2 = root2
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("completed subscription");
        let run2 = tokio::spawn(async move { engine2.run().await });
        submit(&root2, &live_a.session_id, "restored-turn", "after-restore").await;
        let completion =
            common::Harness::next_completion(&mut completed2, &TurnId::new("restored-turn"))
                .await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        assert_eq!(completion.session_id, live_a.session_id);
        assert_eq!(completion.agent_id, AgentId::new(format!("{}.agent-0", live_a.session_id.0)));
        assert_eq!(completion.final_content.as_deref(), Some("echo:after-restore"));

        let request = provider_restore.request(0);
        let contents: Vec<&str> = request
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert!(contents.contains(&"hello-a"));
        assert!(contents.contains(&"echo:hello-a"));
        let notice_messages: Vec<_> = request
            .messages
            .iter()
            .filter(|message| message.role == Role::System)
            .collect();
        let notices: Vec<&str> = notice_messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(notices, vec!["m2", "m3"]);
        assert_eq!(
            notice_messages[0]
                .extra
                .get("mailbox_from")
                .and_then(serde_json::Value::as_str),
            Some("peer")
        );
        assert_eq!(
            notice_messages[0]
                .extra
                .get("mailbox_to")
                .and_then(serde_json::Value::as_str),
            Some(format!("{}.agent-0", live_a.session_id.0).as_str()),
            "captured mailbox `from`/`to` IDs are restored verbatim"
        );

        wait_for_idle_leases(&store_restore).await;
        let creates_before_second = store_restore.create_session_calls();
        let loads_before_second = store_restore.load_session_calls();
        let leases_before_second = store_restore.lease_session_calls();
        root2.request_shutdown();
        run2.await.expect("engine run join").expect("second graceful run");

        assert_eq!(store_restore.create_session_calls(), creates_before_second);
        assert_eq!(store_restore.load_session_calls(), loads_before_second);
        assert_eq!(store_restore.lease_session_calls(), leases_before_second);

        let second = backend_restore
            .load_latest()
            .await
            .expect("load second checkpoint")
            .expect("second committed generation");
        let value2: serde_json::Value =
            serde_json::from_slice(&payload_of(&second, "agent_runtime")).expect("payload json");
        let sessions2 = value2["sessions"].as_array().expect("sessions array");
        assert_eq!(sessions2.len(), 2);
        let recaptured_a = sessions2
            .iter()
            .find(|session| {
                session["session_id"].as_str() == Some(live_a.session_id.0.as_str())
            })
            .expect("recaptured live alpha");
        assert_eq!(
            recaptured_a["mailbox"]["capacity"],
            serde_json::json!(2),
            "restored mailboxes keep their captured creation capacity"
        );
        assert_eq!(
            recaptured_a["artifacts"], captured_artifacts,
            "restored artifacts are replayed verbatim"
        );
        assert_eq!(
            recaptured_a["root_agent_id"],
            captured_a["root_agent_id"]
        );
        let expected_second_ids: Vec<&str> = expected_ids.iter().map(String::as_str).collect();
        assert_eq!(
            sessions2
                .iter()
                .map(|session| session["session_id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            expected_second_ids
        );
    })
    .await;
}

#[tokio::test]
async fn fallback_round_trip_restores_complete_store_and_stored_only_sessions() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", echo_responder());
        let harness = common::Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let live = harness
            .controller.create_session(common::operation_context(), Some("live-title".to_string()), vec!["tag".to_string()], BTreeMap::new(), None, None).await.expect("live session").outcome;
        let stored_only = harness
            .controller.create_session(common::operation_context(), Some("stored-title".to_string()), Vec::new(), BTreeMap::new(), None, None).await.expect("stored-only session").outcome;

        submit(&harness.root, &live.session_id, "live-turn", "live-question").await;
        let completion =
            common::Harness::next_completion(&mut completed, &TurnId::new("live-turn")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        submit(
            &harness.root,
            &stored_only.session_id,
            "stored-turn",
            "stored-question",
        )
        .await;
        let completion =
            common::Harness::next_completion(&mut completed, &TurnId::new("stored-turn")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);

        let live_summary = harness
            .controller
            .load_turn_metrics_summary(&live.session_id)
            .await
            .expect("live metrics summary")
            .expect("supported live journal");
        let stored_summary = harness
            .controller
            .load_turn_metrics_summary(&stored_only.session_id)
            .await
            .expect("stored-only metrics summary")
            .expect("supported stored-only journal");
        assert_eq!(live_summary.root_turns, 1);
        assert_eq!(stored_summary.root_turns, 1);
        harness
            .controller.close_session(common::operation_context(), &stored_only.session_id, "keep-stored".to_string())
            .await
            .expect("close stored-only session");

        harness.quiesce(QuiescePhase::StopIngress).await;
        harness.quiesce(QuiescePhase::DrainProducers).await;
        harness.quiesce(QuiescePhase::DrainObservers).await;
        let participant = harness.checkpoint_participant();
        let payload = participant.capture(&harness.root).await.expect("capture");
        let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload json");
        assert_eq!(value["store_mode"], "fallback");
        let live_sessions = value["sessions"].as_array().expect("live sessions");
        assert_eq!(live_sessions.len(), 1);
        assert_eq!(
            live_sessions[0]["session_id"].as_str(),
            Some(live.session_id.0.as_str())
        );
        assert!(live_sessions[0]["meta"].is_null());
        assert_eq!(
            live_sessions[0]["root_agent_id"].as_str(),
            Some(format!("{}.agent-0", live.session_id.0).as_str())
        );
        let fallback_sessions = value["fallback"]["sessions"]
            .as_array()
            .expect("fallback sessions");
        let ids: Vec<&str> = fallback_sessions
            .iter()
            .map(|session| session["meta"]["session_id"].as_str().unwrap())
            .collect();
        let mut expected_fallback_ids = vec![
            live.session_id.0.clone(),
            stored_only.session_id.0.clone(),
        ];
        expected_fallback_ids.sort();
        assert_eq!(
            ids,
            expected_fallback_ids.iter().map(String::as_str).collect::<Vec<_>>()
        );
        let captured_turn_metrics: Vec<(String, serde_json::Value)> = fallback_sessions
            .iter()
            .map(|session| {
                (
                    session["meta"]["session_id"]
                        .as_str()
                        .expect("session ID")
                        .to_string(),
                    session["turn_metrics"].clone(),
                )
            })
            .collect();
        for session in fallback_sessions {
            let agents = session["agents"].as_array().expect("agent histories");
            assert_eq!(agents.len(), 1, "one root agent history per session");
            let expected_agent =
                format!("{}.agent-0", session["meta"]["session_id"].as_str().unwrap());
            assert_eq!(agents[0]["agent_id"].as_str(), Some(expected_agent.as_str()));
            assert!(agents[0]["messages"].as_array().unwrap().len() >= 2);
            assert_eq!(session["turn_metrics"].as_array().unwrap().len(), 1);
            assert_eq!(
                session["child_conversations"].as_array().unwrap().len(),
                0,
                "sessions without child registrations capture an empty registry"
            );
        }
        let captured_live_meta = fallback_sessions
            .iter()
            .find(|session| {
                session["meta"]["session_id"].as_str() == Some(live.session_id.0.as_str())
            })
            .expect("live fallback metadata")
            .get("meta")
            .expect("meta")
            .clone();
        assert_eq!(
            captured_live_meta["title"].as_str(),
            Some("live-title"),
            "the fallback store owns the authoritative SessionMeta copy"
        );
        harness.stop().await;

        // Restore into a fresh fallback-only runtime and prove the store is complete.
        let provider_plugin = Arc::new(TestProviderPlugin::default());
        let provider_restore = FakeProvider::new("fake", echo_responder());
        provider_plugin.declare_provider(as_provider(Arc::clone(&provider_restore)));
        let provider_plugin_extension: Arc<dyn Extension> = provider_plugin.clone();
        let extension = create_extension().expect("factory");
        let engine = EngineBuilder::new()
            .register_arc(provider_plugin_extension)
            .expect("register test provider plugin")
            .register_arc(Arc::clone(&extension))
            .expect("register agent runtime")
            .with_initial_config(config_document(&config))
            .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
            .build()
            .expect("build restore engine");
        let root = engine.root_scope();
        let backend: Arc<dyn CheckpointBackend> =
            Arc::new(InMemoryCheckpointBackend::new());
        root.register_service::<dyn CheckpointBackend>(backend)
            .expect("checkpoint backend");
        root.register_service::<ToolRegistry>(Arc::new(ToolRegistry::new()))
            .expect("tool registry");
        let mut created = root
            .event_bus()
            .subscribe(&topics::SESSION_CREATED, ScopeFilter::All)
            .expect("created subscription");
        engine.init().await.expect("restore engine init");
        let restored_participant = participant_of(&extension);
        let prepared = restored_participant
            .prepare_restore(&root, 3, &payload)
            .await
            .expect("prepare restore");
        restored_participant
            .apply_restore(&root, prepared)
            .await
            .expect("apply restore");
        assert_no_event(&mut created).await;

        let controller = root
            .require_service::<dyn SessionController>()
            .expect("controller");
        let active = controller.list_active_sessions().await.expect("active sessions");
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].session_id, live.session_id);
        assert_eq!(active[0].title, live.title);

        let stored_meta = controller.attach_session(common::operation_context(), &stored_only.session_id).await.expect("stored-only session remains attachable from the restored fallback store").outcome;
        assert_eq!(stored_meta.session_id, stored_only.session_id);
        assert_eq!(stored_meta.title, stored_only.title);
        assert_no_event(&mut created).await;
        assert_eq!(
            controller
                .list_active_sessions()
                .await
                .expect("active sessions")
                .len(),
            2
        );
        assert_eq!(
            controller
                .load_turn_metrics_summary(&live.session_id)
                .await
                .expect("restored live metrics summary")
                .expect("supported live journal"),
            live_summary
        );
        assert_eq!(
            controller
                .load_turn_metrics_summary(&stored_only.session_id)
                .await
                .expect("restored stored-only metrics summary")
                .expect("supported stored-only journal"),
            stored_summary
        );

        let mut completed = root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("completed subscription");
        let run_extension = Arc::clone(&extension);
        let run_scope = root.clone();
        let run = tokio::spawn(async move { run_extension.run(run_scope).await });

        submit(&root, &live.session_id, "live-after", "live-after-question").await;
        let completion =
            common::Harness::next_completion(&mut completed, &TurnId::new("live-after")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        submit(
            &root,
            &stored_only.session_id,
            "stored-after",
            "stored-after-question",
        )
        .await;
        let completion =
            common::Harness::next_completion(&mut completed, &TurnId::new("stored-after")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);

        let live_request = provider_restore.request(0);
        let live_contents: Vec<&str> = live_request
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert!(live_contents.contains(&"live-question"));
        assert!(live_contents.contains(&"echo:live-question"));
        let stored_request = provider_restore.request(1);
        let stored_contents: Vec<&str> = stored_request
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert!(stored_contents.contains(&"stored-question"));
        assert!(stored_contents.contains(&"echo:stored-question"));

        extension
            .quiesce(&root, QuiescePhase::StopIngress)
            .await
            .expect("stop restored fallback ingress");
        extension
            .quiesce(&root, QuiescePhase::DrainProducers)
            .await
            .expect("drain restored fallback producers");
        extension
            .quiesce(&root, QuiescePhase::DrainObservers)
            .await
            .expect("drain restored fallback observers");
        let second_payload = restored_participant
            .capture(&root)
            .await
            .expect("capture restored fallback journal");
        let second_value: serde_json::Value =
            serde_json::from_slice(&second_payload).expect("second payload json");
        let fallback_sessions2 = second_value["fallback"]["sessions"]
            .as_array()
            .expect("recaptured fallback sessions");
        for (session_id, captured_metrics) in &captured_turn_metrics {
            let recaptured = fallback_sessions2
                .iter()
                .find(|session| {
                    session["meta"]["session_id"].as_str() == Some(session_id.as_str())
                })
                .expect("recaptured fallback session");
            let records = recaptured["turn_metrics"]
                .as_array()
                .expect("recaptured turn journal");
            let captured_records = captured_metrics.as_array().expect("captured turn journal");
            assert_eq!(records.len(), captured_records.len() + 1);
            assert_eq!(
                &records[..captured_records.len()],
                captured_records,
                "restored journal records remain in their original order"
            );
        }

        root.cancel();
        run.await.expect("run join").expect("run result");
        extension.shutdown(&root).await.expect("shutdown");
    })
    .await;
}

/// A fallback checkpoint restores child authorization and history so a fresh runtime parent can
/// resume the same child without inheriting a stale active-execution claim.
#[tokio::test]
async fn fallback_checkpoint_restore_resumes_registered_child_with_history() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(|_scope, request, _index| {
            let last_user = request
                .messages
                .iter()
                .rev()
                .find(|message| message.role == Role::User)
                .map(|message| message.content.clone())
                .unwrap_or_default();
            if request
                .messages
                .last()
                .is_some_and(|message| message.role == Role::Tool)
            {
                let response = text_response("parent complete");
                Box::pin(async move { Ok(response) })
            } else if matches!(last_user.as_str(), "parent-first" | "parent-after-restore") {
                let response = tool_response(
                    "delegating",
                    vec![tool_call("delegate-call", "delegate", &[])],
                );
                Box::pin(async move { Ok(response) })
            } else {
                let response = text_response(&format!("child answer: {last_user}"));
                Box::pin(async move { Ok(response) })
            }
        });
        let provider = FakeProvider::new("fake", Arc::clone(&responder));
        let provider_restore = FakeProvider::new("fake", responder);
        let resume_id = Arc::new(std::sync::Mutex::new(None::<AgentId>));
        let child_task = Arc::new(std::sync::Mutex::new("child first task".to_string()));
        let outcomes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let executor = FakeExecutor::new(Arc::new({
            let resume_id = Arc::clone(&resume_id);
            let child_task = Arc::clone(&child_task);
            let outcomes = Arc::clone(&outcomes);
            move |scope, _batch_id, calls| {
                let resume_id = Arc::clone(&resume_id);
                let child_task = Arc::clone(&child_task);
                let outcomes = Arc::clone(&outcomes);
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("subagent spawner service");
                    let task = {
                        let guard = child_task.lock().unwrap();
                        guard.clone()
                    };
                    let resume = {
                        let guard = resume_id.lock().unwrap();
                        guard.clone()
                    };
                    let outcome = match resume {
                        Some(agent_id) => {
                            spawner
                                .resume_subagent(
                                    &scope,
                                    None,
                                    SubagentResume {
                                        agent_id,
                                        task: Some(task),
                                        allow_builtin: false,
                                        allow_custom: false,
                                    },
                                )
                                .await
                        }
                        None => {
                            spawner
                                .run_subagent(
                                    &scope,
                                    None,
                                    subagent_spec("Checkpoint Restore Child", &task, ContextMode::Isolated),
                                )
                                .await
                        }
                    };
                    outcomes.lock().unwrap().push(outcome);
                    Ok(ok_results(&calls))
                })
            }
        }));
        let executor_for_setup = Arc::clone(&executor);
        let harness = common::Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                executor_for_setup,
            ))
                .expect("tool executor service");
        })
        .await;

        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "first", "parent-first").await;
        let completion =
            common::Harness::next_completion(&mut completed, &TurnId::new("first")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        let child_agent_id = {
            let outcomes = outcomes.lock().unwrap();
            let result = outcomes[0]
                .as_ref()
                .expect("initial child run succeeds");
            assert_eq!(result.status, TurnCompletionStatus::Completed);
            assert_eq!(result.output, "child answer: child first task");
            result.child_agent_id.clone()
        };

        harness.quiesce(QuiescePhase::StopIngress).await;
        harness.quiesce(QuiescePhase::DrainProducers).await;
        harness.quiesce(QuiescePhase::DrainObservers).await;
        let payload = harness
            .checkpoint_participant()
            .capture(&harness.root)
            .await
            .expect("capture fallback checkpoint");
        let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload json");
        assert_eq!(value["store_mode"], "fallback");
        let fallback_session = value["fallback"]["sessions"]
            .as_array()
            .expect("fallback sessions")
            .iter()
            .find(|stored| stored["meta"]["session_id"] == session.session_id.0)
            .expect("captured fallback session");
        assert!(fallback_session["child_conversations"]
            .as_array()
            .expect("captured child registry")
            .iter()
            .any(|child| child["child_agent_id"] == child_agent_id.0));
        *resume_id.lock().unwrap() = Some(child_agent_id.clone());
        *child_task.lock().unwrap() = "child resumed task".to_string();
        harness.stop().await;

        let provider_plugin = Arc::new(TestProviderPlugin::default());
        provider_plugin.declare_provider(as_provider(Arc::clone(&provider_restore)));
        let provider_plugin_extension: Arc<dyn Extension> = provider_plugin;
        let extension = create_extension().expect("agent runtime factory");
        let engine = EngineBuilder::new()
            .register_arc(provider_plugin_extension)
            .expect("register test provider plugin")
            .register_arc(Arc::clone(&extension))
            .expect("register agent runtime")
            .with_initial_config(config_document(&config))
            .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
            .build()
            .expect("build restore engine");
        let root = engine.root_scope();
        let backend: Arc<dyn CheckpointBackend> =
            Arc::new(InMemoryCheckpointBackend::new());
        root.register_service::<dyn CheckpointBackend>(backend)
            .expect("checkpoint backend");
        root.register_service::<ToolRegistry>(Arc::new(ToolRegistry::new()))
            .expect("tool registry service");
        root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
            .expect("restored tool executor service");
        engine.init().await.expect("restore engine init");
        let participant = participant_of(&extension);
        let prepared = participant
            .prepare_restore(&root, 3, &payload)
            .await
            .expect("prepare fallback restore");
        participant
            .apply_restore(&root, prepared)
            .await
            .expect("apply fallback restore");

        let mut completed = root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("completed subscription");
        let run_extension = Arc::clone(&extension);
        let run_scope = root.clone();
        let run = tokio::spawn(async move { run_extension.run(run_scope).await });
        submit(&root, &session.session_id, "resumed", "parent-after-restore").await;
        let completion =
            common::Harness::next_completion(&mut completed, &TurnId::new("resumed")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);

        let outcomes = outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 2);
        let resumed = outcomes[1]
            .as_ref()
            .expect("restored child resume succeeds without an active claim");
        assert_eq!(resumed.status, TurnCompletionStatus::Completed);
        assert_eq!(resumed.child_agent_id, child_agent_id);
        assert_eq!(resumed.output, "child answer: child resumed task");

        let requests = provider_restore.requests();
        let child_request_index = requests
            .iter()
            .position(|request| {
                request.messages.iter().any(|message| {
                    message.role == Role::User && message.content == "child resumed task"
                })
            })
            .expect("restored child provider request");
        let child_request = &requests[child_request_index];
        let child_contents: Vec<&str> = child_request
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert!(child_contents.contains(&"child first task"));
        assert!(child_contents.contains(&"child answer: child first task"));
        assert!(child_contents.contains(&"child resumed task"));
        let child_context = provider_restore
            .scope(child_request_index)
            .get_inherited(&keys::AGENT_CONTEXT)
            .expect("restored child context lookup")
            .expect("restored child context");
        assert_eq!(child_context.agent_id, child_agent_id);
        assert_eq!(
            child_context.parent_agent_id,
            Some(AgentId::new(format!("{}.agent-0", session.session_id.0)))
        );

        root.cancel();
        run.await.expect("run join").expect("run result");
        extension.shutdown(&root).await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn legacy_fallback_checkpoint_restores_history_without_metrics() {
    within(async {
        let mut legacy = valid_fallback_payload("s1");
        legacy["fallback"]["sessions"][0]
            .as_object_mut()
            .expect("fallback session object")
            .remove("turn_metrics");
        legacy["fallback"]["sessions"][0]
            .as_object_mut()
            .expect("fallback session object")
            .remove("child_conversations");
        legacy["fallback"]["sessions"][0]
            .as_object_mut()
            .expect("fallback session object")
            .remove("recoveries");
        legacy["fallback"]["sessions"][0]["agents"] = serde_json::json!([{
            "agent_id": "s1.agent-0",
            "messages": [
                rcode_protocol::DialogMessage::user("legacy-history", 1),
            ],
        }]);
        let payload = serde_json::to_vec(&legacy).expect("legacy payload");

        let root = Scope::new_root(ConfigDocument::new());
        let extension = create_extension().expect("factory");
        extension.init(&root).await.expect("init");
        root.config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension
            .post_init(&root)
            .await
            .expect("post init activation");
        let participant = participant_of(&extension);
        let prepared = participant
            .prepare_restore(&root, 1, &payload)
            .await
            .expect("prepare legacy checkpoint");
        participant
            .apply_restore(&root, prepared)
            .await
            .expect("apply legacy checkpoint");

        let controller = root
            .require_service::<dyn SessionController>()
            .expect("controller");
        let session_id = rcode_protocol::SessionId::new("s1");
        assert_eq!(
            controller
                .load_session_messages(&session_id)
                .await
                .expect("load legacy history"),
            vec![rcode_protocol::DialogMessage::user("legacy-history", 1)]
        );
        let summary = controller
            .load_turn_metrics_summary(&session_id)
            .await
            .expect("load legacy metrics summary")
            .expect("fallback journal is supported");
        assert_eq!(summary.root_turns, 0);
        assert_eq!(summary.totals.input_tokens.reported_responses, 0);
        extension.shutdown(&root).await.expect("shutdown");
    })
    .await;
}

/// Older v2 payloads include the turn journal but predate child conversation registrations.
#[tokio::test]
async fn legacy_v2_checkpoint_restores_history_and_metrics_without_child_registration() {
    within(async {
        let mut old_v2 = valid_fallback_payload("s1");
        let root_history = vec![rcode_protocol::DialogMessage::user("old-v2-root-history", 1)];
        let child_history = vec![rcode_protocol::DialogMessage::user("old-v2-child-history", 2)];
        let expected_agents = serde_json::json!([
            {
                "agent_id": "s1.agent-0",
                "messages": root_history,
            },
            {
                "agent_id": "s1.agent-0.child-1",
                "messages": child_history,
            },
        ]);
        let expected_turn_metrics = serde_json::json!([{
            "record_id": "old-v2-record",
            "parent_record_id": null,
            "agent_id": "s1.agent-0",
            "turn_id": "old-v2-turn",
            "status": "completed",
            "completed_at_ms": 123,
            "duration_ms": 45,
            "totals": {
                "completed_responses": 2,
                "tool_successes": 3,
                "tool_failures": 1,
                "input_tokens": {
                    "known_sum": 37,
                    "reported_responses": 2,
                    "overflowed": false,
                },
                "output_tokens": {
                    "known_sum": 11,
                    "reported_responses": 1,
                    "overflowed": false,
                },
                "cache_read_input_tokens": {
                    "known_sum": 5,
                    "reported_responses": 1,
                    "overflowed": false,
                },
                "cache_write_input_tokens": {
                    "known_sum": 2,
                    "reported_responses": 1,
                    "overflowed": false,
                },
                "stream_output": {
                    "output_tokens": 11,
                    "duration_ns": 100000000,
                    "reported_responses": 2,
                    "overflowed": false,
                },
            },
        }]);
        let fallback_session = old_v2["fallback"]["sessions"][0]
            .as_object_mut()
            .expect("fallback session object");
        fallback_session.insert("agents".to_string(), expected_agents.clone());
        fallback_session.insert("turn_metrics".to_string(), expected_turn_metrics.clone());
        // The journal existed in v2; child conversations and recoveries are absent from this old payload.
        fallback_session.remove("child_conversations");
        fallback_session.remove("recoveries");
        let payload = serde_json::to_vec(&old_v2).expect("old v2 payload");

        let root = Scope::new_root(ConfigDocument::new());
        let extension = create_extension().expect("factory");
        extension.init(&root).await.expect("init");
        root.config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension
            .post_init(&root)
            .await
            .expect("post init activation");
        let participant = participant_of(&extension);
        let prepared = participant
            .prepare_restore(&root, 2, &payload)
            .await
            .expect("prepare old v2 checkpoint");
        participant
            .apply_restore(&root, prepared)
            .await
            .expect("apply old v2 checkpoint");

        let controller = root
            .require_service::<dyn SessionController>()
            .expect("controller");
        let session_id = SessionId::new("s1");
        assert_eq!(
            controller
                .load_session_messages(&session_id)
                .await
                .expect("load old v2 root history"),
            root_history
        );
        let summary = controller
            .load_turn_metrics_summary(&session_id)
            .await
            .expect("load old v2 metrics")
            .expect("fallback journal is supported");
        assert_eq!(summary.root_turns, 1);
        assert_eq!(summary.subagent_turns, 0);
        assert_eq!(summary.totals.completed_responses, 2);
        assert_eq!(summary.totals.tool_successes, 3);
        assert_eq!(summary.totals.tool_failures, 1);
        assert_eq!(summary.totals.input_tokens.known_sum, 37);
        assert_eq!(summary.totals.input_tokens.reported_responses, 2);
        assert_eq!(summary.totals.output_tokens.known_sum, 11);
        assert_eq!(summary.totals.cache_read_input_tokens.known_sum, 5);
        assert_eq!(summary.totals.cache_write_input_tokens.known_sum, 2);

        let legacy_stream_output = summary
            .totals
            .stream_output
            .as_ref()
            .expect("legacy stream output remains raw");
        assert_eq!(legacy_stream_output.output_tokens, 11);
        assert_eq!(legacy_stream_output.duration_ns, 100_000_000);
        assert_eq!(legacy_stream_output.reported_responses, 2);
        assert!(!legacy_stream_output.overflowed);
        assert!(summary.totals.request_output.is_none());
        let legacy_view = rcode_protocol::TurnMetricsView {
            record: summary.last_root_turn.clone().expect("legacy root turn"),
            total_tokens: None,
        };
        assert_eq!(
            rcode_protocol::project_turn_status_value(
                &legacy_view,
                "turn_estimated_output_tokens_per_second",
            ),
            None,
            "legacy stream output must not become projected TPS"
        );
        extension
            .quiesce(&root, QuiescePhase::StopIngress)
            .await
            .expect("stop ingress");
        extension
            .quiesce(&root, QuiescePhase::DrainProducers)
            .await
            .expect("drain producers");
        extension
            .quiesce(&root, QuiescePhase::DrainObservers)
            .await
            .expect("drain observers");
        let round_trip = participant
            .capture(&root)
            .await
            .expect("capture restored old v2 checkpoint");
        let round_trip: serde_json::Value =
            serde_json::from_slice(&round_trip).expect("round-trip payload json");
        let round_trip_session = &round_trip["fallback"]["sessions"][0];
        assert_eq!(round_trip_session["agents"], expected_agents);
        assert_eq!(round_trip_session["turn_metrics"], expected_turn_metrics);
        assert!(
            round_trip_session["turn_metrics"][0]["totals"]
                .get("request_output")
                .is_none(),
            "legacy checkpoint must not acquire request-output data"
        );
        assert_eq!(
            round_trip_session["child_conversations"],
            serde_json::json!([]),
            "history must not manufacture a child registration"
        );
        assert_eq!(
            round_trip_session["recoveries"],
            serde_json::json!([]),
            "legacy checkpoints carry no recovery evidence"
        );

        extension.shutdown(&root).await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn checkpoint_rejects_incomplete_legacy_live_model_metadata() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "new-model".to_string(),
            default_thinking_level: "high".to_string(),
            fallback_models: vec!["fallback/fallback-model:low".to_string()],
            ..AgentRuntimeConfig::default()
        };

        // External mode: complete metadata prepares, incomplete metadata rejects with no store
        // calls and no partial live or stored state.
        let store = MemoryStore::new();
        let root = Scope::new_root(config_document(&config));
        root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
            .expect("session store service");
        let extension = create_extension().expect("factory");
        extension.init(&root).await.expect("init");
        root.config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension
            .post_init(&root)
            .await
            .expect("post init activation");
        let participant = participant_of(&extension);
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("controller");
        let mut external = valid_fallback_payload("s1");
        external["store_mode"] = serde_json::json!("external");
        let external_meta = external["fallback"]["sessions"][0]["meta"].clone();
        external["sessions"][0]["meta"] = external_meta;
        external["fallback"] = serde_json::Value::Null;
        participant
            .prepare_restore(
                &root,
                3,
                &serde_json::to_vec(&external).expect("valid external payload"),
            )
            .await
            .expect("complete external metadata prepares");
        let mut missing_model = external.clone();
        missing_model["sessions"][0]["meta"]["metadata"]
            .as_object_mut()
            .expect("metadata object")
            .remove("model");
        let mut missing_fallbacks = external.clone();
        missing_fallbacks["sessions"][0]["meta"]["metadata"]
            .as_object_mut()
            .expect("metadata object")
            .remove("model_fallbacks");

        let creates_before = store.create_session_calls();
        let loads_before = store.load_session_calls();
        let leases_before = store.lease_session_calls();
        for (case, payload) in [
            ("missing model", missing_model),
            ("missing model_fallbacks", missing_fallbacks),
        ] {
            let error = participant
                .prepare_restore(
                    &root,
                    3,
                    &serde_json::to_vec(&payload).expect("incomplete payload"),
                )
                .await
                .expect_err(case);
            assert!(matches!(error, CoreError::Checkpoint(_)), "{case}: {error:?}");
        }
        assert_eq!(store.create_session_calls(), creates_before);
        assert_eq!(store.load_session_calls(), loads_before);
        assert_eq!(store.lease_session_calls(), leases_before);
        assert!(controller
            .list_active_sessions()
            .await
            .expect("no live sessions")
            .is_empty());
        assert!(controller
            .list_stored_sessions()
            .await
            .expect("no stored sessions")
            .is_empty());
        root.cancel();
        extension.shutdown(&root).await.expect("shutdown");

        // Fallback mode rejects the same incomplete records before any partial apply.
        let root = Scope::new_root(config_document(&config));
        let extension = create_extension().expect("factory");
        extension.init(&root).await.expect("init");
        root.config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension
            .post_init(&root)
            .await
            .expect("post init activation");
        let participant = participant_of(&extension);
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("controller");
        let valid = valid_fallback_payload("s1");
        let mut missing_model = valid.clone();
        missing_model["fallback"]["sessions"][0]["meta"]["metadata"]
            .as_object_mut()
            .expect("metadata object")
            .remove("model");
        let mut missing_fallbacks = valid;
        missing_fallbacks["fallback"]["sessions"][0]["meta"]["metadata"]
            .as_object_mut()
            .expect("metadata object")
            .remove("model_fallbacks");
        for (case, payload) in [
            ("missing model", missing_model),
            ("missing model_fallbacks", missing_fallbacks),
        ] {
            let error = participant
                .prepare_restore(
                    &root,
                    3,
                    &serde_json::to_vec(&payload).expect("incomplete payload"),
                )
                .await
                .expect_err(case);
            assert!(matches!(error, CoreError::Checkpoint(_)), "{case}: {error:?}");
            assert!(controller
                .list_active_sessions()
                .await
                .expect("no partial live state")
                .is_empty());
            assert!(controller
                .list_stored_sessions()
                .await
                .expect("no partial fallback state")
                .is_empty());
        }
        root.cancel();
        extension.shutdown(&root).await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn prepare_restore_rejects_incompatible_payloads_without_mutating_state() {
    within(async {
        let root = Scope::new_root(ConfigDocument::new());
        let extension = create_extension().expect("factory");
        let participant = participant_of(&extension);
        extension.init(&root).await.expect("init");
        root.config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension.post_init(&root).await.expect("post init activation");
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("controller");

        let valid = valid_fallback_payload("s1");
        let valid_bytes = serde_json::to_vec(&valid).expect("valid payload");
        participant
            .prepare_restore(&root, 3, &valid_bytes)
            .await
            .expect("valid v3 payload prepares");
        let mut v2_payload = valid.clone();
        v2_payload["fallback"]["sessions"][0]
            .as_object_mut()
            .expect("fallback session object")
            .remove("recoveries");
        let v2_bytes = serde_json::to_vec(&v2_payload).expect("v2 payload");
        participant
            .prepare_restore(&root, 2, &v2_bytes)
            .await
            .expect("valid v2 payload prepares without recovery records");
        let mut legacy = v2_payload.clone();
        legacy["fallback"]["sessions"][0]
            .as_object_mut()
            .expect("fallback session object")
            .remove("turn_metrics");
        legacy["fallback"]["sessions"][0]
            .as_object_mut()
            .expect("fallback session object")
            .remove("child_conversations");
        let legacy_bytes = serde_json::to_vec(&legacy).expect("legacy payload");
        participant
            .prepare_restore(&root, 1, &legacy_bytes)
            .await
            .expect("valid v1 payload prepares without recorded metrics");
        let mut external = valid.clone();
        external["store_mode"] = serde_json::json!("external");
        let mut unsorted = valid.clone();
        unsorted["sessions"] = serde_json::json!([
            live_session_json("s1"),
            live_session_json("s0"),
        ]);
        unsorted["fallback"]["sessions"] = serde_json::json!([
            fallback_session_json("s0"),
            fallback_session_json("s1"),
        ]);
        let mut duplicate = valid.clone();
        duplicate["sessions"] = serde_json::json!([
            live_session_json("s1"),
            live_session_json("s1"),
        ]);
        let metric_record = serde_json::json!({
            "record_id": "record-1",
            "parent_record_id": null,
            "agent_id": "s1.agent-0",
            "turn_id": "turn-1",
            "status": "completed",
            "completed_at_ms": 1,
            "duration_ms": 2,
            "totals": {
                "completed_responses": 0,
                "tool_successes": 0,
                "tool_failures": 0,
                "input_tokens": {
                    "known_sum": 0,
                    "reported_responses": 0,
                    "overflowed": false,
                },
                "output_tokens": {
                    "known_sum": 0,
                    "reported_responses": 0,
                    "overflowed": false,
                },
                "cache_read_input_tokens": {
                    "known_sum": 0,
                    "reported_responses": 0,
                    "overflowed": false,
                },
                "cache_write_input_tokens": {
                    "known_sum": 0,
                    "reported_responses": 0,
                    "overflowed": false,
                },
            },
        });
        let mut duplicate_metrics = valid.clone();
        duplicate_metrics["fallback"]["sessions"][0]["turn_metrics"] =
            serde_json::json!([metric_record.clone(), metric_record]);
        let mut missing_metrics = valid.clone();
        missing_metrics["fallback"]["sessions"][0]
            .as_object_mut()
            .expect("fallback session object")
            .remove("turn_metrics");
        let mut duplicate_child_conversations = valid.clone();
        let child_conversation =
            valid["fallback"]["sessions"][0]["child_conversations"][0].clone();
        duplicate_child_conversations["fallback"]["sessions"][0]["child_conversations"] =
            serde_json::json!([child_conversation.clone(), child_conversation]);
        let mut wrong_child_parent = valid.clone();
        wrong_child_parent["fallback"]["sessions"][0]["child_conversations"][0]
            ["parent_agent_id"] = serde_json::json!("unknown-parent");
        let mut wrong_root = valid.clone();
        wrong_root["sessions"][0]["root_agent_id"] = serde_json::json!("s1.agent-9");
        let mut zero_capacity = valid.clone();
        zero_capacity["sessions"][0]["mailbox"]["capacity"] = serde_json::json!(0);
        let mut overflowing = valid.clone();
        overflowing["sessions"][0]["mailbox"]["capacity"] = serde_json::json!(1);
        overflowing["sessions"][0]["mailbox"]["unread"] = serde_json::json!([
            mailbox_message_json("s1", "s1.agent-0", "one"),
            mailbox_message_json("s1", "s1.agent-0", "two"),
        ]);
        let mut wrong_target = valid.clone();
        wrong_target["sessions"][0]["mailbox"]["unread"] =
            serde_json::json!([mailbox_message_json("s1", "s1.agent-9", "one")]);
        let mut unsorted_artifacts = valid.clone();
        unsorted_artifacts["sessions"][0]["artifacts"] = serde_json::json!([
            {"key": "b", "author": "a", "content": "x", "created_at_ms": 1},
            {"key": "a", "author": "a", "content": "y", "created_at_ms": 2},
        ]);
        let mut missing_fallback = valid.clone();
        missing_fallback["fallback"] = serde_json::Value::Null;
        let mut missing_live = valid.clone();
        missing_live["fallback"]["sessions"] = serde_json::json!([]);
        let mut suffixless_model_metadata = valid.clone();
        suffixless_model_metadata["fallback"]["sessions"][0]["meta"]["metadata"]["model"] =
            serde_json::json!("openai/gpt-4o");
        let mut malformed_fallback_model_metadata = valid.clone();
        malformed_fallback_model_metadata["fallback"]["sessions"][0]["meta"]["metadata"]
            ["model_fallbacks"] =
            serde_json::json!("openai/gpt-4o:high,anthropic/claude-sonnet-4");

        let recovery = recovery_json("s1");
        let mut with_recovery = valid.clone();
        with_recovery["fallback"]["sessions"][0]["recoveries"] =
            serde_json::json!([recovery.clone()]);
        let with_recovery_bytes =
            serde_json::to_vec(&with_recovery).expect("valid recovery payload");
        participant
            .prepare_restore(&root, 3, &with_recovery_bytes)
            .await
            .expect("valid v3 recovery record prepares");

        let mut child_recovery = recovery.clone();
        child_recovery["agent_id"] = serde_json::json!("s1.agent-0.child-1");
        child_recovery["launch_kind"] = serde_json::json!("direct");
        child_recovery["parent_agent_id"] = serde_json::json!("s1.agent-0");
        child_recovery["depth"] = serde_json::json!(1);
        child_recovery["mailbox"] = serde_json::json!({"capacity": 2, "unread": []});
        child_recovery["history_binding"]["message_count"] = serde_json::json!(0);
        child_recovery
            .as_object_mut()
            .expect("child recovery object")
            .remove("latest_request_anchor");
        child_recovery["phase"] = serde_json::json!("idle");
        child_recovery["retry"] =
            serde_json::json!({"remaining_budget": 2, "remaining_iterations": 4, "eligible": false});
        let mut conflicting_artifact_recovery = child_recovery.clone();
        conflicting_artifact_recovery["shared_artifacts"]["entries"][0]["content"] =
            serde_json::json!("different-content");
        let mut wrong_recovery_identity = recovery.clone();
        wrong_recovery_identity["session_id"] = serde_json::json!("other-session");
        wrong_recovery_identity["latest_request_anchor"]["session_id"] =
            serde_json::json!("other-session");
        wrong_recovery_identity["mailbox"] = serde_json::json!({"capacity": 2, "unread": []});
        let mut invalid_recovery_snapshot = recovery.clone();
        invalid_recovery_snapshot["shared_artifacts"]["entries"][0]["key"] =
            serde_json::json!("");
        let mut missing_recoveries = valid.clone();
        missing_recoveries["fallback"]["sessions"][0]
            .as_object_mut()
            .expect("fallback session object")
            .remove("recoveries");
        let mut unsorted_recoveries = valid.clone();
        unsorted_recoveries["fallback"]["sessions"][0]["recoveries"] =
            serde_json::json!([child_recovery.clone(), recovery.clone()]);
        let mut duplicate_recoveries = valid.clone();
        duplicate_recoveries["fallback"]["sessions"][0]["recoveries"] =
            serde_json::json!([recovery.clone(), recovery.clone()]);
        let mut conflicting_recoveries = valid.clone();
        conflicting_recoveries["fallback"]["sessions"][0]["recoveries"] =
            serde_json::json!([recovery.clone(), conflicting_artifact_recovery]);
        let mut wrong_recovery_identity_payload = valid.clone();
        wrong_recovery_identity_payload["fallback"]["sessions"][0]["recoveries"] =
            serde_json::json!([wrong_recovery_identity]);
        let mut invalid_recovery_snapshot_payload = valid.clone();
        invalid_recovery_snapshot_payload["fallback"]["sessions"][0]["recoveries"] =
            serde_json::json!([invalid_recovery_snapshot]);

        let cases = [
            ("invalid json", b"{not-json".to_vec(), 3u32),
            (
                "schema version",
                serde_json::to_vec(&valid).expect("valid json"),
                1u32,
            ),
            (
                "unknown schema version",
                serde_json::to_vec(&valid).expect("valid json"),
                4u32,
            ),
            ("store mode", serde_json::to_vec(&external).unwrap(), 3),
            ("unsorted sessions", serde_json::to_vec(&unsorted).unwrap(), 3),
            ("duplicate sessions", serde_json::to_vec(&duplicate).unwrap(), 3),
            (
                "duplicate turn metric record IDs",
                serde_json::to_vec(&duplicate_metrics).unwrap(),
                3,
            ),
            (
                "missing v3 turn journal",
                serde_json::to_vec(&missing_metrics).unwrap(),
                3,
            ),
            (
                "duplicate child conversation IDs",
                serde_json::to_vec(&duplicate_child_conversations).unwrap(),
                3,
            ),
            (
                "child conversation has unknown parent",
                serde_json::to_vec(&wrong_child_parent).unwrap(),
                3,
            ),
            ("wrong root", serde_json::to_vec(&wrong_root).unwrap(), 3),
            (
                "zero capacity",
                serde_json::to_vec(&zero_capacity).unwrap(),
                3,
            ),
            (
                "capacity overflow",
                serde_json::to_vec(&overflowing).unwrap(),
                3,
            ),
            (
                "wrong mailbox target",
                serde_json::to_vec(&wrong_target).unwrap(),
                3,
            ),
            (
                "artifact order",
                serde_json::to_vec(&unsorted_artifacts).unwrap(),
                3,
            ),
            (
                "missing fallback",
                serde_json::to_vec(&missing_fallback).unwrap(),
                3,
            ),
            (
                "suffixless reserved model metadata",
                serde_json::to_vec(&suffixless_model_metadata).unwrap(),
                3,
            ),
            (
                "malformed model fallback metadata",
                serde_json::to_vec(&malformed_fallback_model_metadata).unwrap(),
                3,
            ),
            (
                "missing live session",
                serde_json::to_vec(&missing_live).unwrap(),
                3,
            ),
            (
                "missing v3 recovery records",
                serde_json::to_vec(&missing_recoveries).unwrap(),
                3,
            ),
            (
                "unsorted recovery records",
                serde_json::to_vec(&unsorted_recoveries).unwrap(),
                3,
            ),
            (
                "duplicate recovery records",
                serde_json::to_vec(&duplicate_recoveries).unwrap(),
                3,
            ),
            (
                "conflicting shared artifact snapshots",
                serde_json::to_vec(&conflicting_recoveries).unwrap(),
                3,
            ),
            (
                "wrong recovery identity",
                serde_json::to_vec(&wrong_recovery_identity_payload).unwrap(),
                3,
            ),
            (
                "invalid recovery artifact snapshot",
                serde_json::to_vec(&invalid_recovery_snapshot_payload).unwrap(),
                3,
            ),
        ];
        for (case, payload, version) in cases {
            let error = participant
                .prepare_restore(&root, version, &payload)
                .await
                .expect_err(case);
            assert!(matches!(error, CoreError::Checkpoint(_)), "{case}: {error:?}");
        }
        let mut malformed_stored_role = valid.clone();
        malformed_stored_role["fallback"]["sessions"][0]["meta"]["extra"]["session_settings_v1"] =
            serde_json::json!({
                "agent_runtime.roles": {
                    "name": "reviewer",
                    "config": { "scope": "invalid", "description": "Invalid scope" },
                },
            });
        let malformed_role_bytes =
            serde_json::to_vec(&malformed_stored_role).expect("malformed role payload");
        let error = participant
            .prepare_restore(&root, 3, &malformed_role_bytes)
            .await
            .expect_err("malformed stored role must reject restore preparation");
        assert!(
            matches!(error, CoreError::Checkpoint(_) | CoreError::Config(_)),
            "unexpected error: {error:?}"
        );
        assert!(
            controller
                .list_active_sessions()
                .await
                .expect("active sessions")
                .is_empty(),
            "failed prepare must not mutate live state"
        );
        assert!(
            controller
                .list_stored_sessions()
                .await
                .expect("stored sessions")
                .is_empty(),
            "failed prepare must not mutate the fallback store"
        );
        extension.shutdown(&root).await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn checkpoint_restore_preserves_frozen_role_over_conflicting_live_catalog() {
    within(async {
        let reviewer = AgentRoleConfig {
            scope: RoleScope::All,
            description: "Frozen restore role".to_string(),
            model: Some("role/r-model:high".to_string()),
            fallback_models: vec!["role-fallback/r-fallback:low".to_string()],
            system_prompt: Some("Frozen restore prompt".to_string()),
            allowed_tools: Some(vec!["read".to_string()]),
            max_iterations: Some(2),
            temperature: Some(0.6),
            max_tokens: Some(200),
        };
        let mut roles = BTreeMap::new();
        roles.insert("reviewer".to_string(), reviewer.clone());
        let config = AgentRuntimeConfig {
            default_provider: "role".to_string(),
            default_model: "base-model".to_string(),
            default_thinking_level: "default".to_string(),
            roles,
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("role", echo_responder());
        let setup_provider = Arc::clone(&provider);
        let harness = common::Harness::start(&config, move |_root, providers, tools| {
            providers.declare_provider(as_provider(setup_provider));
            tools
                .register(NamedTool::new("read"))
                .expect("register read tool");
            tools
                .register(NamedTool::new("write"))
                .expect("register write tool");
        })
        .await;
        let session = harness
            .controller
            .create_session(
                common::operation_context(),
                Some("restore roled".to_string()),
                Vec::new(),
                BTreeMap::new(),
                None,
                Some("reviewer".to_string()),
            )
            .await
            .expect("create roled session")
            .outcome;
        assert_eq!(session.main_role(), Some("reviewer"));
        let expected_selection = serde_json::to_value(SelectedRole {
            name: "reviewer".to_string(),
            config: reviewer.clone(),
        })
        .expect("selected role serialization");

        harness.quiesce(QuiescePhase::StopIngress).await;
        harness.quiesce(QuiescePhase::DrainProducers).await;
        harness.quiesce(QuiescePhase::DrainObservers).await;
        let participant = harness.checkpoint_participant();
        let payload = participant
            .capture(&harness.root)
            .await
            .expect("capture roled session");
        harness.stop().await;

        let restore_config = AgentRuntimeConfig {
            default_provider: "role".to_string(),
            default_model: "other-model".to_string(),
            default_thinking_level: "low".to_string(),
            fallback_models: vec!["role/other-fallback:default".to_string()],
            roles: BTreeMap::from([(
                "reviewer".to_string(),
                AgentRoleConfig {
                    scope: RoleScope::All,
                    description: "Live reviewer".to_string(),
                    model: Some("role/live-model:low".to_string()),
                    fallback_models: vec!["role-fallback/live-fallback:max".to_string()],
                    system_prompt: Some("Live prompt".to_string()),
                    allowed_tools: Some(vec!["write".to_string()]),
                    max_iterations: Some(7),
                    temperature: Some(0.9),
                    max_tokens: Some(999),
                },
            )]),
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let backend = Arc::new(InMemoryCheckpointBackend::new());
        let provider_restore = FakeProvider::new("role", echo_responder());
        let (engine2, root2, extension2) = build_engine(
            &restore_config,
            &backend,
            None,
            Some(Arc::clone(&provider_restore)),
        );
        let tools = root2
            .require_service::<ToolRegistry>()
            .expect("restored tool registry");
        tools
            .register(NamedTool::new("read"))
            .expect("register restored read tool");
        tools
            .register(NamedTool::new("write"))
            .expect("register restored write tool");
        engine2.init().await.expect("restore engine init");
        let participant2 = participant_of(&extension2);
        let prepared = participant2
            .prepare_restore(&root2, 3, &payload)
            .await
            .expect("prepare roled restore");
        participant2
            .apply_restore(&root2, prepared)
            .await
            .expect("apply roled restore");

        let controller2 = root2
            .require_service::<dyn SessionController>()
            .expect("restored controller");
        let live_roles = controller2.available_main_roles();
        assert!(live_roles.iter().any(|role| role.name == "reviewer"));
        assert!(live_roles
            .iter()
            .any(|role| role.name == "reviewer" && role.description == "Live reviewer"));
        let active = controller2
            .list_active_sessions()
            .await
            .expect("restored active sessions");
        assert_eq!(active.len(), 1);
        let restored = &active[0];
        assert_eq!(restored.session_id, session.session_id);
        assert_eq!(restored.title.as_deref(), Some("restore roled"));
        assert_eq!(restored.main_role(), Some("reviewer"));
        assert_eq!(
            restored.metadata.get("model").map(String::as_str),
            Some("role/r-model:high")
        );
        assert_eq!(
            restored
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("role-fallback/r-fallback:low")
        );
        let restored_settings = restored
            .extra
            .get(session_metadata_keys::SESSION_SETTINGS)
            .and_then(serde_json::Value::as_object)
            .expect("restored session settings object");
        assert_eq!(
            restored_settings.get("agent_runtime.roles"),
            Some(&expected_selection)
        );
        let live = controller2
            .read_live_session_status(&restored.session_id, false)
            .await
            .expect("restored live status")
            .expect("restored session is live");
        assert_eq!(live.role.as_deref(), Some("reviewer"));
        let statuses = root2
            .require_service::<StatusBarRegistry>()
            .expect("restored status registry");
        assert_eq!(
            statuses
                .items(&root2, Some(&restored.session_id))
                .get("role")
                .map(String::as_str),
            Some("reviewer")
        );

        let mut completed2 = root2
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("restored completed subscription");
        let run = tokio::spawn(async move { engine2.run().await });
        submit(
            &root2,
            &session.session_id,
            "restored-role-turn",
            "hello restored",
        )
        .await;
        let completion =
            common::Harness::next_completion(&mut completed2, &TurnId::new("restored-role-turn"))
                .await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        assert_eq!(
            completion.final_content.as_deref(),
            Some("echo:hello restored")
        );
        let request = provider_restore.request(0);
        assert_eq!(request.provider, "role");
        assert_eq!(request.model, "r-model");
        assert_eq!(request.thinking_level, Some(ThinkingLevel::High));
        assert_eq!(
            request.system_prompt.as_deref(),
            Some("Frozen restore prompt")
        );
        assert_eq!(request.temperature, Some(0.6));
        assert_eq!(request.max_tokens, Some(200));
        let mut tool_names: Vec<String> = request
            .tools
            .iter()
            .map(|definition| definition.name.clone())
            .collect();
        tool_names.sort();
        assert_eq!(tool_names, vec!["read"]);
        let context = provider_restore
            .scope(0)
            .get_inherited(&keys::AGENT_CONTEXT)
            .expect("restored context lookup")
            .expect("restored agent context");
        assert_eq!(context.role.as_deref(), Some("reviewer"));
        assert_eq!(context.allowed_tools, Some(vec!["read".to_string()]));
        root2.request_shutdown();
        run.await
            .expect("restored engine run join")
            .expect("graceful restored engine run");
    })
    .await;
}

#[tokio::test]
async fn forced_shutdown_skips_checkpoint_preparation() {
    within(async {
        let backend = Arc::new(InMemoryCheckpointBackend::new());
        let provider = FakeProvider::new(
            "fake",
            Arc::new(|_scope, _request, _index| {
                Box::pin(async { Ok::<_, CoreError>(text_response("unused")) })
            }),
        );
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let (engine, root, _extension) =
            build_engine(&config, &backend, None, Some(provider));
        let mut closed = root
            .event_bus()
            .subscribe(&topics::SESSION_CLOSED, ScopeFilter::All)
            .expect("closed subscription");
        engine.init().await.expect("engine init");
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("controller");
        let run = tokio::spawn(async move { engine.run().await });
        let session = controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None).await.expect("create session").outcome;

        root.request_forced_shutdown();
        run.await
            .expect("forced run join")
            .expect("forced shutdown lifecycle");

        assert_eq!(
            backend.latest_generation(),
            None,
            "forced shutdown must not prepare or commit a checkpoint"
        );
        let closed_event = tokio::time::timeout(Duration::from_secs(1), closed.recv())
            .await
            .expect("destructive shutdown publishes session.closed")
            .expect("closed envelope");
        assert_eq!(closed_event.payload.session_id, session.session_id);
    })
    .await;
}

#[tokio::test]
async fn graceful_shutdown_waits_for_an_active_nested_subagent_before_commit() {
    within(async {
        let backend = Arc::new(InMemoryCheckpointBackend::new());
        let store = MemoryStore::new();
        let entered = Gate::new();
        let release = Gate::new();
        let cancelled = Gate::new();
        let responder: Respond = Arc::new({
            let entered = entered.clone();
            let release = release.clone();
            let cancelled = cancelled.clone();
            move |scope, _request, index| {
                let entered = entered.clone();
                let release = release.clone();
                let cancelled = cancelled.clone();
                Box::pin(async move {
                    match index {
                        0 => Ok(tool_response(
                            "delegating",
                            vec![tool_call("spawn-child-call", "spawn-child", &[])],
                        )),
                        1 => {
                            entered.open();
                            tokio::select! {
                                biased;
                                _ = scope.cancellation().cancelled() => {
                                    cancelled.open();
                                    Err(CoreError::Cancelled)
                                }
                                _ = release.wait() => Ok(text_response("child done")),
                            }
                        }
                        _ => Ok(text_response("parent done")),
                    }
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            max_concurrent_subagents: 1,
            ..AgentRuntimeConfig::default()
        };
        let (engine, root, _extension) =
            build_engine(&config, &backend, Some(&store), Some(Arc::clone(&provider)));
        let executor = FakeExecutor::new(Arc::new(move |scope, _batch_id, calls| {
            Box::pin(async move {
                let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                let result = spawner
                    .run_subagent(
                        &scope,
                        None,
                        subagent_spec(
                            "Shutdown Drain Child",
                            "child task",
                            ContextMode::Isolated,
                        ),
                    )
                    .await?;
                assert_eq!(result.status, TurnCompletionStatus::Completed);
                assert_eq!(result.output, "child done");
                Ok(ok_results(&calls))
            })
        }));
        root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
            .expect("tool executor service");
        let mut completed = root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("completed subscription");
        engine.init().await.expect("engine init");
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("controller");
        let run = tokio::spawn(async move { engine.run().await });

        let session = controller
            .create_session(
                common::operation_context(),
                Some("nested-drain".to_string()),
                Vec::new(),
                BTreeMap::new(),
                None,
                None,
            )
            .await
            .expect("session")
            .outcome;
        let parent_turn = TurnId::new("parent-turn");
        submit(
            &root,
            &session.session_id,
            parent_turn.0.as_str(),
            "parent-input",
        )
        .await;
        tokio::select! {
            biased;
            event = common::Harness::next_completion(&mut completed, &parent_turn) => panic!(
                "parent turn finished before the child reached its provider: {event:?}"
            ),
            _ = entered.wait() => {}
        }
        assert!(!release.is_open(), "the child is held inside its turn");
        assert_eq!(provider.call_count(), 2);

        root.request_shutdown();

        // The internal seal is installed only at the start of `DrainObservers`, after this phase
        // has waited for every admitted turn and nested tree. While the child still holds its
        // quota, a controller call is admitted through to the store instead of being rejected.
        let probe = SessionId::new("shutdown-seal-probe");
        match controller
            .attach_session(common::operation_context(), &probe)
            .await
        {
            Err(CoreError::External { .. }) => {}
            other => panic!(
                "graceful preparation must keep controller admission open while the child runs: \
                 {other:?}"
            ),
        }
        assert_eq!(
            controller
                .list_active_sessions()
                .await
                .expect("passive listing during the drain window")
                .len(),
            1
        );

        for _ in 0..1024 {
            assert!(
                !run.is_finished(),
                "shutdown finished while the active child still held its quota"
            );
            assert!(
                !cancelled.is_open(),
                "graceful shutdown cancelled the active child"
            );
            assert_eq!(
                provider.call_count(),
                2,
                "the parent turn advanced before its child was released"
            );
            assert_eq!(
                backend.latest_generation(),
                None,
                "a checkpoint committed before the active child drained"
            );
            tokio::task::yield_now().await;
        }

        release.open();
        let completion = common::Harness::next_completion(&mut completed, &parent_turn).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        assert_eq!(completion.final_content.as_deref(), Some("parent done"));
        wait_for_idle_leases(&store).await;

        run.await
            .expect("engine run join")
            .expect("graceful shutdown lifecycle");
        assert!(!cancelled.is_open(), "the child completed without cancellation");
        assert_eq!(provider.call_count(), 3);
        assert!(
            matches!(
                controller.attach_session(common::operation_context(), &probe).await,
                Err(CoreError::Cancelled)
            ),
            "the completed graceful drain leaves the internal seal installed"
        );

        let committed = backend
            .load_latest()
            .await
            .expect("load checkpoint")
            .expect("checkpoint commits after the child drains");
        let payload: serde_json::Value =
            serde_json::from_slice(&payload_of(&committed, "agent_runtime"))
                .expect("payload json");
        assert_eq!(payload["store_mode"], "external");
        let sessions = payload["sessions"].as_array().expect("sessions");
        assert_eq!(sessions.len(), 1);
        assert_eq!(
            sessions[0]["session_id"].as_str(),
            Some(session.session_id.0.as_str())
        );
    })
    .await;
}

#[tokio::test]
async fn prepare_restore_accepts_legacy_workspace_policy_ceiling_in_fallback_records() {
    within(async {
        let root = Scope::new_root(ConfigDocument::new());
        let extension = create_extension().expect("factory");
        let participant = participant_of(&extension);
        extension.init(&root).await.expect("init");
        root.config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension.post_init(&root).await.expect("post init activation");

        let mut payload = valid_fallback_payload("s1");
        let mut recovery = recovery_json("s1");
        recovery["ceiling"]["workspace_policy"] = serde_json::json!({
            "ancestor_roots": ["/", "/workspace"],
            "base_directory": "/workspace/session",
            "workspace_root": "/workspace/project",
            "default_timeout_ms": 30_000,
            "max_output_bytes": 65_536,
            "allowed_commands": ["git", "cargo"]
        });
        payload["fallback"]["sessions"][0]["recoveries"] = serde_json::json!([recovery]);
        let bytes = serde_json::to_vec(&payload).expect("legacy recovery payload");

        let prepared = participant
            .prepare_restore(&root, 3, &bytes)
            .await
            .expect("legacy workspace policy ceiling decodes without shell state");
        participant
            .apply_restore(&root, prepared)
            .await
            .expect("apply legacy recovery restore");
        extension.shutdown(&root).await.expect("shutdown");
    })
    .await;
}

fn live_session_json(session_id: &str) -> serde_json::Value {
    serde_json::json!({
        "session_id": session_id,
        "meta": null,
        "root_agent_id": format!("{session_id}.agent-0"),
        "mailbox": {"capacity": 1, "unread": []},
        "artifacts": [],
    })
}

fn fallback_session_json(session_id: &str) -> serde_json::Value {
    serde_json::json!({
        "meta": {
            "session_id": session_id,
            "title": null,
            "created_at_ms": 1,
            "tags": [],
            "metadata": {
                "model": "fake/m:default",
                "model_fallbacks": "",
            },
            "extra": {},
        },
        "agents": [],
        "child_conversations": [{
            "child_agent_id": format!("{session_id}.agent-0.child-1"),
            "parent_agent_id": format!("{session_id}.agent-0"),
            "role": "worker",
            "context_mode": "isolated",
        }],
        "turn_metrics": [],
        "recoveries": [],
    })
}

fn mailbox_message_json(session_id: &str, to: &str, body: &str) -> serde_json::Value {
    serde_json::json!({
        "session_id": session_id,
        "from": "peer",
        "to": to,
        "kind": "note",
        "body": body,
    })
}

fn recovery_json(session_id: &str) -> serde_json::Value {
    let agent_id = format!("{session_id}.agent-0");
    serde_json::json!({
        "version": 1,
        "session_id": session_id,
        "agent_id": agent_id,
        "launch_kind": "root",
        "depth": 0,
        "context_mode": "isolated",
        "settings": {
            "system_prompt": "recovery-prompt",
            "models": {"candidates": [{"provider": "fake", "model": "m"}]},
            "request_timeout_ms": 120000,
            "max_retries": 2,
            "tool_batch_timeout_ms": 120000,
        },
        "ceiling": {"max_iterations": 4},
        "mailbox": {
            "capacity": 2,
            "unread": [{
                "session_id": session_id,
                "from": "old-peer",
                "to": agent_id,
                "kind": "note",
                "body": "old-inbox",
            }],
        },
        "shared_artifacts": {
            "revision": 1,
            "entries": [{
                "key": "old-artifact",
                "author": "old-author",
                "content": "old-content",
                "created_at_ms": 7,
            }],
        },
        "latest_request_anchor": {
            "session_id": session_id,
            "agent_id": agent_id,
            "turn_id": "turn-1",
            "record_id": "record-1",
            "root_record_id": "record-1",
            "kind": "execution_input",
        },
        "history_binding": {
            "message_count": 1,
            "digest": "0000000000000000000000000000000000000000000000000000000000000000",
        },
        "phase": "committed",
        "retry": {"remaining_budget": 2, "remaining_iterations": 4, "eligible": true},
    })
}

fn valid_fallback_payload(session_id: &str) -> serde_json::Value {
    serde_json::json!({
        "store_mode": "fallback",
        "sessions": [live_session_json(session_id)],
        "fallback": {"sessions": [fallback_session_json(session_id)]},
    })
}

/// `AGT-API-08`/`AGT-ACC-10`: a lifecycle call already inside `admit_lifecycle` when
/// `DrainObservers` installs the durable seal still settles before capture; the phase waits for
/// it instead of sealing it out or capturing without it.
#[tokio::test]
async fn drain_observers_waits_for_an_in_flight_admitted_lifecycle_call() {
    within(async {
        let store = MemoryStore::new();
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let harness = common::Harness::start(&config, |root, _providers, _tools| {
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .expect("session store service");
        })
        .await;
        let base = harness.create_session().await;

        let hold = Gate::new();
        store.hold_creates_until(hold.clone());
        let entered = store.create_entered();
        let controller = Arc::clone(&harness.controller);
        let create = tokio::spawn(async move {
            controller.create_session(common::operation_context(), Some("in-flight-created".to_string()), Vec::new(), BTreeMap::new(), None, None)
                .await
        });
        entered.wait().await;

        let extension = Arc::clone(&harness.extension);
        let root = harness.root.clone();
        let drain = tokio::spawn(async move {
            extension
                .quiesce(&root, QuiescePhase::DrainObservers)
                .await
        });
        assert!(
            !drain.is_finished(),
            "DrainObservers completed while an admitted lifecycle call was still in flight"
        );

        hold.open();
        let created = create
            .await
            .expect("create task join")
            .expect("in-flight create settles");
        drain
            .await
            .expect("drain task join")
            .expect("drain observers");

        assert!(matches!(
            harness
                .controller
                .create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
                .await
                .expect_err("create after the final seal"),
            CoreError::Cancelled
        ));

        let participant = harness.checkpoint_participant();
        let payload = participant.capture(&harness.root).await.expect("capture");
        let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload json");
        let mut live_ids: Vec<String> = value["sessions"]
            .as_array()
            .expect("live sessions")
            .iter()
            .map(|entry| entry["session_id"].as_str().expect("session id").to_string())
            .collect();
        live_ids.sort();
        let mut expected = vec![base.session_id.0.clone(), created.outcome.session_id.0.clone()];
        expected.sort();
        assert_eq!(
            live_ids, expected,
            "the admitted lifecycle call settled before capture"
        );
        assert_eq!(store.active_lease_count(), 0);
        harness.stop().await;
    })
    .await;
}

/// `AGT-API-08`/`AGT-ACC-10`: `DrainProducers` keeps controller admission open; a create call
/// admitted while the phase is already waiting is included in the settle wait, and its session is
/// captured by the later `DrainObservers`.
#[tokio::test]
async fn drain_producers_waits_for_a_controller_call_admitted_during_the_phase() {
    within(async {
        let entered = Gate::new();
        let release = Gate::new();
        let responder: Respond = {
            let entered = entered.clone();
            let release = release.clone();
            Arc::new(move |_scope, _request, _index| {
                let entered = entered.clone();
                let release = release.clone();
                Box::pin(async move {
                    entered.open();
                    release.wait().await;
                    Ok(text_response("active-done"))
                })
            })
        };
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            mailbox_capacity: 2,
            ..AgentRuntimeConfig::default()
        };
        let harness = common::Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .expect("session store service");
        })
        .await;

        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        submit(&harness.root, &session.session_id, "active", "active-input").await;
        entered.wait().await;
        harness.quiesce(QuiescePhase::StopIngress).await;

        let extension = Arc::clone(&harness.extension);
        let root = harness.root.clone();
        let drain = tokio::spawn(async move {
            extension
                .quiesce(&root, QuiescePhase::DrainProducers)
                .await
        });
        assert!(
            !drain.is_finished(),
            "DrainProducers completed while an admitted turn was still running"
        );

        let hold = Gate::new();
        store.hold_creates_until(hold.clone());
        let create_entered = store.create_entered();
        let controller = Arc::clone(&harness.controller);
        let create = tokio::spawn(async move {
            controller.create_session(common::operation_context(), Some("during-drain".to_string()), Vec::new(), BTreeMap::new(), None, None)
                .await
        });
        create_entered.wait().await;

        release.open();
        let active =
            common::Harness::next_completion(&mut completed, &TurnId::new("active")).await;
        assert_eq!(active.status, TurnCompletionStatus::Completed);
        assert!(
            !drain.is_finished(),
            "DrainProducers completed while the admitted controller call was still in flight"
        );

        hold.open();
        let created = create
            .await
            .expect("create task join")
            .expect("controller call admitted during DrainProducers settles");
        drain
            .await
            .expect("drain task join")
            .expect("drain producers");
        assert_eq!(store.active_lease_count(), 0);

        harness.quiesce(QuiescePhase::DrainObservers).await;
        for error in [
            harness
                .controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
                .await
                .expect_err("create after the final seal"),
            harness
                .controller.attach_session(common::operation_context(), &SessionId::new("missing"))
                .await
                .expect_err("attach after the final seal"),
            harness
                .controller.close_session(common::operation_context(), &SessionId::new("missing"), "sealed".to_string())
                .await
                .expect_err("close after the final seal"),
            harness
                .controller.cancel_turn(common::operation_context(), &SessionId::new("missing"), None)
                .await
                .expect_err("cancel after the final seal"),
        ] {
            assert!(matches!(error, CoreError::Cancelled), "{error:?}");
        }

        let participant = harness.checkpoint_participant();
        let payload = participant.capture(&harness.root).await.expect("capture");
        let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload json");
        let mut live_ids: Vec<String> = value["sessions"]
            .as_array()
            .expect("live sessions")
            .iter()
            .map(|entry| entry["session_id"].as_str().expect("session id").to_string())
            .collect();
        live_ids.sort();
        let mut expected = vec![session.session_id.0.clone(), created.outcome.session_id.0.clone()];
        expected.sort();
        assert_eq!(
            live_ids, expected,
            "the controller call admitted during DrainProducers is captured"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn prompt_cache_fallback_checkpoint_restores_without_cache_records() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "checkpoint-cache".to_string(),
            default_model: "cache-model".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let binding = PromptCacheBinding {
            version: 1,
            digest: "c".repeat(64),
        };
        let measured = rcode_protocol::TokenMeasurements {
            input_tokens: Some(18),
            output_tokens: Some(5),
            cache_write_input_tokens: Some(2),
            ..TokenMeasurements::default()
        };
        let responder: PromptCacheRespond = Arc::new({
            let binding = binding.clone();
            move |_scope, _invocation, _index| {
                let binding = binding.clone();
                Box::pin(async move {
                    let mut response = text_response("fallback checkpoint response");
                    response.usage.measured = measured;
                    Ok(PromptCacheOutcome::Complete {
                        response,
                        candidate: Some(PromptCacheCandidate {
                            version: 1,
                            binding,
                            strategy: PromptCacheStrategy::Implicit,
                        }),
                    })
                })
            }
        });
        let provider = PromptCacheProvider::new("checkpoint-cache", responder);
        let backend = Arc::new(InMemoryCheckpointBackend::new());
        let provider_plugin = Arc::new(TestProviderPlugin::default());
        provider_plugin.declare_provider(as_cache_provider(Arc::clone(&provider)));
        let provider_plugin_extension: Arc<dyn Extension> = provider_plugin;

        let engine = EngineBuilder::new()
            .register_arc(provider_plugin_extension)
            .expect("register test provider plugin")
            .register_arc(create_extension().expect("agent_runtime factory"))
            .expect("register agent_runtime")
            .with_initial_config(config_document(&config))
            .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
            .with_checkpoint_preparation_timeout(Duration::from_secs(30))
            .with_shutdown_timeout(Duration::from_secs(5))
            .build()
            .expect("build initial fallback engine");
        let root = engine.root_scope();
        let backend_service: Arc<dyn CheckpointBackend> = backend.clone();
        root.register_service::<dyn CheckpointBackend>(backend_service)
            .expect("register checkpoint backend");
        root.register_service::<ToolRegistry>(Arc::new(ToolRegistry::new()))
            .expect("register tool registry");

        let engine = Arc::new(engine);
        engine.init().await.expect("initialize initial fallback engine");
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller");
        let session = controller.create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None).await.expect("create fallback session").outcome;
        let mut completed = root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("subscribe to fallback completions");
        let run_engine = Arc::clone(&engine);
        let engine_task = tokio::spawn(async move {
            let run_result = run_engine.run().await;
            let shutdown_result = run_engine.shutdown().await;
            run_result.and(shutdown_result)
        });

        submit(&root, &session.session_id, "cache-fallback-first", "first").await;
        assert_eq!(
            common::Harness::next_completion(
                &mut completed,
                &TurnId::new("cache-fallback-first"),
            )
            .await
            .status,
            TurnCompletionStatus::Completed
        );
        submit(&root, &session.session_id, "cache-fallback-hit", "second").await;
        assert_eq!(
            common::Harness::next_completion(
                &mut completed,
                &TurnId::new("cache-fallback-hit"),
            )
            .await
            .status,
            TurnCompletionStatus::Completed
        );

        root.request_shutdown();
        tokio::time::timeout(Duration::from_secs(5), engine_task)
            .await
            .expect("initial fallback engine checkpoints")
            .expect("initial fallback engine task joins")
            .expect("initial fallback engine lifecycle succeeds");
        let checkpoint = backend
            .load_latest()
            .await
            .expect("load fallback checkpoint")
            .expect("fallback checkpoint committed");
        let payload = payload_of(&checkpoint, "agent_runtime");
        let payload_value: serde_json::Value =
            serde_json::from_slice(&payload).expect("parse fallback runtime checkpoint");
        assert_eq!(payload_value["store_mode"], "fallback");
        assert!(!payload_value.to_string().contains(&binding.digest));

        let provider_plugin = Arc::new(TestProviderPlugin::default());
        provider_plugin.declare_provider(as_cache_provider(Arc::clone(&provider)));
        let provider_plugin_extension: Arc<dyn Extension> = provider_plugin;
        let engine = EngineBuilder::new()
            .register_arc(provider_plugin_extension)
            .expect("register test provider plugin")
            .register_arc(create_extension().expect("agent_runtime factory"))
            .expect("register agent_runtime")
            .with_initial_config(config_document(&config))
            .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
            .with_checkpoint_preparation_timeout(Duration::from_secs(30))
            .with_shutdown_timeout(Duration::from_secs(5))
            .build()
            .expect("build restored fallback engine");
        let root = engine.root_scope();
        let backend_service: Arc<dyn CheckpointBackend> = backend;
        root.register_service::<dyn CheckpointBackend>(backend_service)
            .expect("register checkpoint backend");
        root.register_service::<ToolRegistry>(Arc::new(ToolRegistry::new()))
            .expect("register tool registry");
        let engine = Arc::new(engine);
        engine.init().await.expect("restore fallback runtime checkpoint");
        let mut completed = root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("subscribe to restored fallback completions");
        let run_engine = Arc::clone(&engine);
        let engine_task = tokio::spawn(async move {
            let run_result = run_engine.run().await;
            let shutdown_result = run_engine.shutdown().await;
            run_result.and(shutdown_result)
        });
        submit(
            &root,
            &session.session_id,
            "cache-fallback-restored",
            "after restore",
        )
        .await;
        assert_eq!(
            common::Harness::next_completion(
                &mut completed,
                &TurnId::new("cache-fallback-restored"),
            )
            .await
            .status,
            TurnCompletionStatus::Completed
        );

        let invocations = provider.invocations();
        assert_eq!(invocations.len(), 3);
        assert!(invocations[0].records.is_empty());
        assert_eq!(invocations[1].records.len(), 1);
        assert_eq!(invocations[1].records[0].binding, binding);
        assert!(invocations[2].records.is_empty());

        root.request_shutdown();
        tokio::time::timeout(Duration::from_secs(5), engine_task)
            .await
            .expect("restored fallback engine checkpoints")
            .expect("restored fallback engine task joins")
            .expect("restored fallback engine lifecycle succeeds");
    })
    .await;
}
