//! `AGT-ACC-04`: single-turn cancellation, session cancellation with sibling isolation, shutdown
//! drain, and cancellation of active child subagents.

mod common;

use common::{
    as_executor, as_provider, subagent_spec, within, FakeExecutor, FakeProvider, Gate, Harness,
    Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreResult, Scope, ScopeFilter};
use rcode_protocol::{
    topics, LlmRequest, LlmResponse, Role, SubagentResult, SubagentSpawner,
    ToolCallRequest, ToolCallResult, TurnCompletionStatus, TurnId,
};
use std::sync::{Arc, Mutex};

fn last_user(request: &LlmRequest) -> String {
    request
        .messages
        .iter()
        .rev()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.clone())
        .unwrap_or_default()
}

fn blocking_responder(gate: Gate) -> Respond {
    Arc::new(
        move |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
            'static,
            CoreResult<LlmResponse>,
        > {
            let gate = gate.clone();
            let input = last_user(&request);
            Box::pin(async move {
                if input == "block" {
                    gate.wait().await;
                    Ok(common::text_response("unblocked"))
                } else {
                    Ok(common::text_response("second reply"))
                }
            })
        },
    )
}

#[tokio::test]
async fn cancel_turn_aborts_only_the_active_turn_and_keeps_the_session_alive() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let gate = Gate::new();
        let provider = FakeProvider::new("fake", blocking_responder(gate));
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness.submit(&meta.session_id, "turn-1", "block").await;
        common::wait_until(|| provider.call_count() == 1).await;
        let cancelled = harness
            .controller.cancel_turn(common::operation_context(), &meta.session_id, Some(&TurnId::new("turn-1"))).await.expect("cancel_turn").outcome.accepted;
        assert!(cancelled);
        let done = Harness::next_completion(&mut completed, &TurnId::new("turn-1")).await;
        assert_eq!(done.status, TurnCompletionStatus::Cancelled);
        assert_eq!(provider.call_count(), 1);

        // The session remains usable after a single-turn cancellation.
        harness.submit(&meta.session_id, "turn-2", "quick").await;
        let second = Harness::next_completion(&mut completed, &TurnId::new("turn-2")).await;
        assert_eq!(second.status, TurnCompletionStatus::Completed);
        assert_eq!(second.final_content.as_deref(), Some("second reply"));
        let active = harness.controller.list_active_sessions().await.unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].session_id, meta.session_id);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn disabling_provider_does_not_cancel_an_already_issued_call() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let gate = Gate::new();
        let provider = FakeProvider::new("fake", blocking_responder(gate.clone()));
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "disable-inflight", "block").await;
        common::wait_until(|| provider.call_count() == 1).await;

        harness
            .provider_plugin
            .disable_provider("fake")
            .expect("disable provider owner");
        gate.open();

        let done =
            Harness::next_completion(&mut completed, &TurnId::new("disable-inflight")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("unblocked"));
        assert_eq!(provider.call_count(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn cancel_turn_requires_the_matching_turn_id() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let gate = Gate::new();
        let provider = FakeProvider::new("fake", blocking_responder(gate));
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "turn-1", "block").await;
        common::wait_until(|| provider.call_count() == 1).await;

        assert!(!harness
            .controller
            .cancel_turn(common::operation_context(), &meta.session_id, Some(&TurnId::new("other-turn")))
            .await
            .unwrap().outcome.accepted);
        assert_eq!(provider.call_count(), 1);
        assert!(harness
            .controller
            .cancel_turn(common::operation_context(), &meta.session_id, Some(&TurnId::new("turn-1")))
            .await
            .unwrap().outcome.accepted);
        let done = Harness::next_completion(&mut completed, &TurnId::new("turn-1")).await;
        assert_eq!(done.status, TurnCompletionStatus::Cancelled);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn closing_a_session_cancels_its_turn_but_not_a_sibling_session() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let gate = Gate::new();
        let provider = FakeProvider::new("fake", blocking_responder(gate));
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;

        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let first = harness.create_session().await;
        let first_created = created.recv().await.expect("first created");
        let second = harness.create_session().await;
        let second_created = created.recv().await.expect("second created");

        let mut first_completed = harness
            .root
            .event_bus()
            .subscribe(
                &topics::SESSION_TURN_COMPLETED,
                ScopeFilter::Subtree(first_created.payload.scope_id),
            )
            .unwrap();
        let mut second_completed = harness
            .root
            .event_bus()
            .subscribe(
                &topics::SESSION_TURN_COMPLETED,
                ScopeFilter::Subtree(second_created.payload.scope_id),
            )
            .unwrap();
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);

        harness.submit(&first.session_id, "blocked", "block").await;
        common::wait_until(|| provider.call_count() == 1).await;
        harness.submit(&second.session_id, "sibling", "quick").await;

        harness
            .controller.close_session(common::operation_context(), &first.session_id, "test close".to_string())
            .await
            .expect("close session");
        let closed_event = closed.recv().await.expect("session closed event");
        assert_eq!(closed_event.payload.session_id, first.session_id);
        assert_eq!(closed_event.payload.reason, "test close");

        let cancelled = Harness::next_completion(&mut first_completed, &TurnId::new("blocked")).await;
        assert_eq!(cancelled.status, TurnCompletionStatus::Cancelled);
        let sibling = Harness::next_completion(&mut second_completed, &TurnId::new("sibling")).await;
        assert_eq!(sibling.status, TurnCompletionStatus::Completed);
        assert_eq!(sibling.final_content.as_deref(), Some("second reply"));

        let active = harness.controller.list_active_sessions().await.unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].session_id, second.session_id);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn shutdown_cancels_every_session_and_drains_active_turns() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let gate = Gate::new();
        let responder: Respond = Arc::new({
            let gate = gate.clone();
            move |_scope: Scope,
                  _request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let gate = gate.clone();
                Box::pin(async move {
                    gate.wait().await;
                    Ok(common::text_response("late reply"))
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let first = harness.create_session().await;
        let second = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        harness.submit(&first.session_id, "first", "block").await;
        harness.submit(&second.session_id, "second", "block").await;
        common::wait_until(|| provider.call_count() == 2).await;

        harness.extension.shutdown(&harness.root).await.expect("shutdown");

        let mut closed_sessions = Vec::new();
        for _ in 0..2 {
            let event = closed.recv().await.expect("session closed event");
            closed_sessions.push(event.payload.session_id.clone());
        }
        closed_sessions.sort_by(|left, right| left.0.cmp(&right.0));
        let mut expected = vec![first.session_id.clone(), second.session_id.clone()];
        expected.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(closed_sessions, expected);

        let mut cancelled = Vec::new();
        for _ in 0..2 {
            let event = completed.recv().await.expect("cancelled turn completion");
            cancelled.push(event.payload.clone());
        }
        assert!(cancelled
            .iter()
            .all(|event| event.status == TurnCompletionStatus::Cancelled));
        let mut turns: Vec<&str> = cancelled
            .iter()
            .map(|event| event.turn_id.0.as_str())
            .collect();
        turns.sort();
        assert_eq!(turns, vec!["first", "second"]);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn closing_a_session_aborts_an_active_child_subagent() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let child_gate = Gate::new();
        let responder: Respond = Arc::new({
            let child_gate = child_gate.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if last_user(&request) == "blocking child" {
                    let gate = child_gate.clone();
                    Box::pin(async move {
                        gate.wait().await;
                        Ok(common::text_response("child finished"))
                    })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("s1", "delegate", &[])],
                        ))
                    })
                }
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let outcomes: Arc<Mutex<Vec<CoreResult<SubagentResult>>>> = Arc::new(Mutex::new(Vec::new()));
        let outcomes_for_executor = Arc::clone(&outcomes);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let outcomes = Arc::clone(&outcomes_for_executor);
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("spawner service");
                    let result = spawner
                        .run_subagent(&scope, None, subagent_spec("Blocking Child", "blocking child", rcode_protocol::ContextMode::Isolated))
                        .await;
                    outcomes.lock().unwrap().push(result);
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "sub-cancel", "parent ask").await;
        // Parent LLM call, then the subagent LLM call blocks indefinitely.
        common::wait_until(|| provider.call_count() == 2).await;

        harness
            .controller.close_session(common::operation_context(), &meta.session_id, "abort tree".to_string())
            .await
            .expect("close session");

        let done = Harness::next_completion(&mut completed, &TurnId::new("sub-cancel")).await;
        assert_eq!(done.status, TurnCompletionStatus::Cancelled);
        assert!(
            outcomes.lock().unwrap().is_empty(),
            "the dropped tool future must not report a subagent result"
        );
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
