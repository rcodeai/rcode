//! `AGT-API-04`, `AGT-API-05`, `AGT-API-07`: attach-time recovery of unresolved background
//! outcomes for root and registered descendants, without submitting a turn or scheduling wake.

mod common;

use common::{
    as_provider, as_store, text_response, with_agent_session_settings, within, FakeProvider,
    Harness, MemoryStore, Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::Scope;
use rcode_protocol::{
    session_metadata_keys, topics, AgentId, BgTaskAck, BgTaskId, BgTaskOrigin, BgTaskPolicy,
    BgTaskReport, BgTaskStatus, ChildConversation, ContextMode, DialogMessage, LlmRequest,
    LlmResponse, Role, SessionId, SessionMeta, SessionStore,
    ToolCallRequest, ToolPresentationStatus, TurnId, BGTASK_RECORD_VERSION,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

fn stored_meta(session_id: &SessionId) -> SessionMeta {
    SessionMeta {
        session_id: session_id.clone(),
        title: Some("attached".to_string()),
        directory: None,
        created_at_ms: 7,
        tags: Vec::new(),
        metadata: BTreeMap::from([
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

fn background_ack(
    session_id: &SessionId,
    agent_id: &AgentId,
    call_id: &str,
    is_root: bool,
    parent_execution_id: Option<&str>,
) -> BgTaskAck {
    BgTaskAck {
        version: BGTASK_RECORD_VERSION,
        task_id: BgTaskId::new(format!("task-{call_id}")),
        description: format!("run {call_id}"),
        policy: BgTaskPolicy::Always,
        origin: BgTaskOrigin {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: TurnId::new("turn-history"),
            execution_id: format!("exec-{call_id}"),
            call_id: call_id.to_string(),
            tool_name: "bgtask".to_string(),
            is_root,
            parent_execution_id: parent_execution_id.map(str::to_string),
        },
    }
}

fn history_with_ack(ack: &BgTaskAck) -> Vec<DialogMessage> {
    let request = ToolCallRequest {
        id: ack.origin.call_id.clone(),
        name: ack.origin.tool_name.clone(),
        arguments: serde_json::Map::new(),
    };
    let result = ack.tool_result();
    let mut tool_message = DialogMessage::tool_result(&result, 3);
    ack.write_to_message(&mut tool_message)
        .expect("acknowledgement writes to its paired tool row");
    vec![
        DialogMessage::user("stored input", 1),
        DialogMessage::assistant("calling tool", vec![request], 2),
        tool_message,
    ]
}

fn committed_reports(
    store: &MemoryStore,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> Vec<BgTaskReport> {
    store
        .messages(session_id, agent_id)
        .iter()
        .filter_map(|message| message.bg_task_report())
        .collect()
}

fn child_registration(
    child_agent_id: &AgentId,
    parent_agent_id: &AgentId,
    title: &str,
) -> ChildConversation {
    ChildConversation {
        child_agent_id: child_agent_id.clone(),
        parent_agent_id: parent_agent_id.clone(),
        role: None,
        title: Some(title.to_string()),
        context_mode: ContextMode::Isolated,
        created_at: Some(1),
        resumed_at: None,
    }
}

#[tokio::test]
async fn attach_without_submit_materializes_root_and_registered_descendants_without_wake() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            auto_create_session: false,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let provider_calls = Arc::new(AtomicUsize::new(0));
        let responder: Respond = Arc::new({
            let provider_calls = Arc::clone(&provider_calls);
            move |_scope: Scope,
                  _request: LlmRequest,
                  _index: usize|
                  -> rcode_core::BoxFuture<'static, rcode_core::CoreResult<LlmResponse>> {
                let provider_calls = Arc::clone(&provider_calls);
                Box::pin(async move {
                    provider_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(text_response("unexpected autonomous continuation"))
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
            }
        })
        .await;

        let session_id = SessionId::new("attached-history");
        let meta = stored_meta(&session_id);
        let mut expected_meta = meta.clone();
        with_agent_session_settings(&mut expected_meta, &config);
        store
            .create_session(meta.clone())
            .await
            .expect("store session in another process");
        let root_agent = AgentId::new(format!("{}.agent-0", session_id.0));
        let direct_child = AgentId::new("child-direct");
        let nested_child = AgentId::new("child-nested");
        let dangling_child = AgentId::new("child-dangling");
        let orphan = AgentId::new("child-orphan");

        let root_ack = background_ack(&session_id, &root_agent, "root-call", true, None);
        let direct_ack = background_ack(
            &session_id,
            &direct_child,
            "direct-call",
            false,
            Some("exec-root-call"),
        );
        let nested_ack = background_ack(
            &session_id,
            &nested_child,
            "nested-call",
            false,
            Some("exec-direct-call"),
        );
        let dangling_ack = background_ack(
            &session_id,
            &dangling_child,
            "dangling-call",
            false,
            Some("exec-orphan-call"),
        );
        let orphan_ack = background_ack(
            &session_id,
            &orphan,
            "orphan-call",
            false,
            Some("exec-root-call"),
        );

        store.seed_messages(&session_id, &root_agent, history_with_ack(&root_ack));
        store.seed_messages(&session_id, &direct_child, history_with_ack(&direct_ack));
        store.seed_messages(&session_id, &nested_child, history_with_ack(&nested_ack));
        store.seed_messages(
            &session_id,
            &dangling_child,
            history_with_ack(&dangling_ack),
        );
        store.seed_messages(&session_id, &orphan, history_with_ack(&orphan_ack));
        store.seed_child_conversation(
            &session_id,
            child_registration(&direct_child, &root_agent, "direct"),
        );
        store.seed_child_conversation(
            &session_id,
            child_registration(&nested_child, &direct_child, "nested"),
        );
        store.seed_child_conversation(
            &session_id,
            child_registration(
                &dangling_child,
                &AgentId::new("unregistered-parent"),
                "dangling",
            ),
        );

        let mut turn_started = harness.subscribe(&topics::SESSION_TURN_STARTED);
        let mut turn_completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut presentations = harness.subscribe(&topics::TOOL_PRESENTATION_COMPLETED);
        let load_before = store.load_session_calls();
        let lease_before = store.lease_session_calls();

        let attached = harness
            .controller
            .attach_session(common::operation_context(), &session_id)
            .await
            .expect("attach stored session")
            .outcome;
        assert_eq!(attached, expected_meta);
        assert_eq!(store.load_session_calls(), load_before + 1);
        assert_eq!(
            store.lease_session_calls(),
            lease_before + 1,
            "attach recovery acquires one standalone lease"
        );
        assert_eq!(
            store.active_lease_count(),
            0,
            "attach recovery releases its standalone lease before returning"
        );

        for (agent_id, expected_task, is_root, expected_parent) in [
            (&root_agent, "task-root-call", true, None),
            (
                &direct_child,
                "task-direct-call",
                false,
                Some("exec-root-call"),
            ),
            (
                &nested_child,
                "task-nested-call",
                false,
                Some("exec-direct-call"),
            ),
        ] {
            let reports = committed_reports(&store, &session_id, agent_id);
            assert_eq!(reports.len(), 1, "one unresolved outcome for {agent_id:?}");
            let report = &reports[0];
            assert_eq!(report.task_id.as_str(), expected_task);
            assert_eq!(report.status, BgTaskStatus::OutcomeUnknown);
            assert_eq!(report.result, None);
            assert_eq!(report.origin.agent_id, *agent_id);
            assert_eq!(report.origin.is_root, is_root);
            assert_eq!(report.origin.parent_execution_id.as_deref(), expected_parent);
            assert!(
                store
                    .messages(&session_id, agent_id)
                    .iter()
                    .any(|message| message.role == Role::System
                        && message.bg_task_report().as_ref() == Some(report)),
                "recovered report must be a durable model-visible system row"
            );
        }

        for unauthorized in [&dangling_child, &orphan] {
            let history = store.messages(&session_id, unauthorized);
            assert_eq!(
                history.len(),
                3,
                "history without an authorized root lineage is not recovered"
            );
            assert!(history
                .iter()
                .all(|message| message.bg_task_report().is_none()));
        }

        for (agent_id, is_root) in [
            (&root_agent, true),
            (&direct_child, false),
            (&nested_child, false),
        ] {
            let event = presentations
                .recv()
                .await
                .expect("terminal presentation for the recovered owner");
            assert_eq!(event.payload.session_id, session_id);
            assert_eq!(event.payload.agent_id, *agent_id);
            assert_eq!(event.payload.is_root, is_root);
            assert_eq!(event.payload.status, ToolPresentationStatus::OutcomeUnknown);
        }

        tokio::select! {
            biased;
            _ = turn_started.recv() => panic!("attach recovery started an autonomous turn"),
            _ = turn_completed.recv() => panic!("attach recovery completed an autonomous turn"),
            _ = tokio::task::yield_now() => {}
        }
        assert_eq!(
            provider_calls.load(Ordering::SeqCst),
            0,
            "outcome_unknown recovery never wakes a provider"
        );
        let inspected = harness
            .controller
            .load_session_messages(&session_id)
            .await
            .expect("inspect attached root history");
        assert_eq!(inspected.len(), 4);
        let inspected_report = inspected
            .iter()
            .find_map(|message| message.bg_task_report())
            .expect("root report is visible through public inspection");
        assert_eq!(inspected_report.task_id.as_str(), "task-root-call");
        assert_eq!(inspected_report.status, BgTaskStatus::OutcomeUnknown);
        assert!(!harness
            .controller
            .read_live_session_status(&session_id, false)
            .await
            .expect("live status")
            .expect("attached session is live")
            .busy);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn duplicate_reattach_keeps_one_materialized_unknown_report() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            auto_create_session: false,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let harness = Harness::start(&config, {
            let store = Arc::clone(&store);
            move |root, _providers, _tools| {
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
            }
        })
        .await;

        let session_id = SessionId::new("reattached-history");
        let meta = stored_meta(&session_id);
        let mut expected_meta = meta.clone();
        with_agent_session_settings(&mut expected_meta, &config);
        store
            .create_session(meta.clone())
            .await
            .expect("store session");
        let root_agent = AgentId::new(format!("{}.agent-0", session_id.0));
        let ack = background_ack(&session_id, &root_agent, "recover-once", true, None);
        store.seed_messages(&session_id, &root_agent, history_with_ack(&ack));

        let loads_before_first = store.load_session_calls();
        let leases_before_first = store.lease_session_calls();
        let first = harness
            .controller
            .attach_session(common::operation_context(), &session_id)
            .await
            .expect("first attach")
            .outcome;
        assert_eq!(first, expected_meta);
        assert_eq!(store.load_session_calls(), loads_before_first + 1);
        assert_eq!(store.lease_session_calls(), leases_before_first + 1);
        let after_first = store.messages(&session_id, &root_agent);
        assert_eq!(after_first.len(), 4);
        let first_reports = committed_reports(&store, &session_id, &root_agent);
        assert_eq!(first_reports.len(), 1);
        assert_eq!(first_reports[0].task_id.as_str(), "task-recover-once");

        // An already-live reattach is an idempotent no-op with no store read or extra lease.
        let loads_before_noop = store.load_session_calls();
        let leases_before_noop = store.lease_session_calls();
        let noop = harness
            .controller
            .attach_session(common::operation_context(), &session_id)
            .await
            .expect("live attach no-op")
            .outcome;
        assert_eq!(noop, expected_meta);
        assert_eq!(store.load_session_calls(), loads_before_noop);
        assert_eq!(store.lease_session_calls(), leases_before_noop);
        assert_eq!(store.messages(&session_id, &root_agent), after_first);

        harness
            .controller
            .close_session(
                common::operation_context(),
                &session_id,
                "close before reattach".to_string(),
            )
            .await
            .expect("close attached session");
        assert_eq!(
            store.messages(&session_id, &root_agent),
            after_first,
            "close must not remove the durable recovered report"
        );

        let loads_before_second = store.load_session_calls();
        let leases_before_second = store.lease_session_calls();
        let reattached = harness
            .controller
            .attach_session(common::operation_context(), &session_id)
            .await
            .expect("duplicate reattach")
            .outcome;
        assert_eq!(reattached, expected_meta);
        assert_eq!(store.load_session_calls(), loads_before_second + 1);
        assert_eq!(
            store.lease_session_calls(),
            leases_before_second + 1,
            "reattach rescans history under one standalone lease"
        );
        assert_eq!(
            store.active_lease_count(),
            0,
            "reattach releases its standalone lease"
        );
        let after_second = store.messages(&session_id, &root_agent);
        assert_eq!(
            after_second, after_first,
            "reattach must not append a duplicate outcome_unknown report"
        );
        let reports = committed_reports(&store, &session_id, &root_agent);
        assert_eq!(reports.len(), 1);
        assert_eq!(reports, first_reports);

        harness.stop().await;
    })
    .await;
}
