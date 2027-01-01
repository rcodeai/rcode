//! `AGT-API-07`, `AGT-ACC-07`, `PROTO-INV-04`: exactly one turn-scoped `SessionLease`,
//! propagated through nested agent/subagent work, mailbox notices, forks, and released once on
//! every exit path.

mod common;

use common::{
    as_executor, as_provider, as_store, subagent_spec, wait_until, within, FakeExecutor,
    FakeProvider, Gate, Harness, MemoryStore,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreError, CoreResult, HookOutcome, Scope};
use rcode_protocol::{
    hooks, keys, topics, AgentId, AgentMailboxMessage, ContextMode, LlmRequest, LlmResponse, Role,
    SessionStore, SubagentSpawner, ToolCallRequest, ToolCallResult, TurnCompletionStatus, TurnId,
    TurnInputHookPayload,
};
use std::sync::{Arc, Mutex};

fn last_user_content(request: &LlmRequest) -> String {
    request
        .messages
        .iter()
        .rev()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.clone())
        .unwrap_or_default()
}

/// Whether a tool result was already appended after the current iteration's user prompt.
fn has_tool_after_last_user(request: &LlmRequest) -> bool {
    let start = request
        .messages
        .iter()
        .rposition(|message| message.role == Role::User)
        .map(|index| index + 1)
        .unwrap_or(0);
    request.messages[start..]
        .iter()
        .any(|message| message.role == Role::Tool)
}

#[tokio::test]
async fn one_turn_lease_covers_iterations_mailbox_and_a_nested_forked_subagent() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_tool_iterations: 4,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let provider = FakeProvider::new(
            "fake",
            Arc::new(
                |_scope: Scope,
                 request: LlmRequest,
                 _index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let input = last_user_content(&request);
                    if input == "seed" {
                        Box::pin(async move { Ok(common::text_response("seed reply")) })
                    } else if input == "child task" {
                        Box::pin(async move { Ok(common::text_response("child answer")) })
                    } else if input == "main ask" {
                        if has_tool_after_last_user(&request) {
                            Box::pin(async move { Ok(common::text_response("main done")) })
                        } else {
                            Box::pin(async move {
                                Ok(common::tool_response(
                                    "delegating",
                                    vec![common::tool_call("d1", "delegate", &[])],
                                ))
                            })
                        }
                    } else {
                        Box::pin(async move { Ok(common::text_response("unexpected")) })
                    }
                },
            ),
        );
        let executor = FakeExecutor::new(Arc::new(
            |scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    let context = scope
                        .get_inherited(&keys::AGENT_CONTEXT)
                        .expect("agent context lookup")
                        .expect("agent context state");
                    let mailbox = scope
                        .get_inherited(&keys::AGENT_MAILBOX)
                        .expect("mailbox lookup")
                        .expect("mailbox state");
                    scope
                        .event_bus()
                        .publish(
                            &topics::AGENT_MAILBOX_MESSAGE,
                            &scope,
                            "lease-test",
                            None,
                            AgentMailboxMessage {
                                session_id: context.session_id.clone(),
                                from: rcode_protocol::AgentId::new("peer"),
                                to: context.agent_id.clone(),
                                kind: "note".to_string(),
                                body: "peer says hi".to_string(),
                                message_id: rcode_protocol::MessageId::new("lease-peer-hi"),
                            },
                        )
                        .await
                        .expect("publish mailbox message");
                    wait_until(|| !mailbox.is_empty()).await;

                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("subagent spawner service");
                    spawner
                        .run_subagent(
                            &scope,
                            None,
                            subagent_spec("Lease Forked Child", "child task", ContextMode::ForkedSnapshot),
                        )
                        .await
                        .expect("forked subagent run");
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(Arc::clone(
                &executor,
            )))
            .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut spawned = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);

        harness.submit(&meta.session_id, "seed", "seed").await;
        let seed = Harness::next_completion(&mut completed, &TurnId::new("seed")).await;
        assert_eq!(seed.status, TurnCompletionStatus::Completed);
        // Completion is published before the turn owner's single release; wait for that release
        // so the baseline cannot absorb it into the main turn's counters.
        wait_until(|| store.active_lease_count() == 0).await;

        let lease_calls_before = store.lease_session_calls();
        let releases_before = store.lease_releases();
        let handles_before = store.lease_handles().len();
        let ops_before = store.lease_ops().len();

        harness
            .submit(&meta.session_id, "main", "main ask")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("main")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("main done"));
        wait_until(|| store.active_lease_count() == 0).await;

        assert_eq!(
            store.lease_session_calls(),
            lease_calls_before + 1,
            "the turn (including nested work) must acquire exactly one lease"
        );
        assert_eq!(
            store.lease_releases(),
            releases_before + 1,
            "the turn owner must release exactly once on completion"
        );
        assert_eq!(store.lease_handles().len(), handles_before + 1);
        assert_eq!(store.active_lease_count(), 0, "no lease may outlive the turn");

        let spawned_event = spawned.recv().await.expect("subagent spawned event");
        let child_id = spawned_event.payload.child_agent_id.clone();
        let root_agent_id = format!("{}.agent-0", meta.session_id.0);
        let ops = store.lease_ops();
        let turn_ops = &ops[ops_before..];
        assert!(!turn_ops.is_empty(), "the turn must perform store work");
        let lease_id = turn_ops[0].lease_id;
        assert!(
            turn_ops.iter().all(|op| op.lease_id == lease_id),
            "every parent and child operation must use the same lease handle"
        );
        assert!(
            turn_ops
                .iter()
                .any(|op| op.agent_id.0 == root_agent_id),
            "parent history must be written through the turn lease"
        );
        assert!(
            turn_ops.iter().any(|op| op.agent_id == child_id),
            "nested child history must use the parent turn's lease"
        );
        assert!(
            turn_ops
                .iter()
                .any(|op| op.operation == "fork-target" && op.agent_id == child_id),
            "ForkedSnapshot history must be copied through the propagated lease"
        );

        let entries = store.session_messages(&meta.session_id);
        let parent = entries
            .iter()
            .find(|(agent, _)| agent.0 == root_agent_id)
            .expect("parent history");
        assert!(
            parent
                .1
                .iter()
                .any(|message| message.role == Role::System
                    && message.content == "peer says hi"),
            "mailbox notices must be persisted through the turn lease"
        );
        let child = entries
            .iter()
            .find(|(agent, _)| agent == &child_id)
            .expect("child history");
        assert_eq!(child.1[0].content, "seed");
        assert!(
            child
                .1
                .iter()
                .any(|message| message.content == "child task"),
            "the forked child history must carry the child task"
        );
        harness.stop().await;
    })
    .await;
}

fn short_circuit_short_turns<'a>(
    _scope: &'a Scope,
    payload: &'a mut TurnInputHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.input == "short" {
            payload.short_circuit_reply = Some("cached".to_string());
            Ok(HookOutcome::ShortCircuit)
        } else {
            Ok(HookOutcome::Continue)
        }
    })
}

#[tokio::test]
async fn short_circuit_failure_and_stream_cancellation_each_release_exactly_once() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let block_gate = Gate::new();
        let provider = FakeProvider::new(
            "fake",
            Arc::new({
                let block_gate = block_gate.clone();
                move |_scope: Scope,
                      request: LlmRequest,
                      _index: usize|
                      -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let input = last_user_content(&request);
                    let block_gate = block_gate.clone();
                    Box::pin(async move {
                        match input.as_str() {
                            "block" => {
                                block_gate.wait().await;
                                Ok(common::text_response("unblocked"))
                            }
                            "fail" => Err(CoreError::External {
                                extension: "lease_test".to_string(),
                                message: "provider failed".to_string(),
                            }),
                            _ => Ok(common::text_response("ok")),
                        }
                    })
                }
            }),
        );
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(&hooks::SESSION_BEFORE_TURN, 0, short_circuit_short_turns)
            .unwrap();
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        let calls = store.lease_session_calls();
        let releases = store.lease_releases();
        harness.submit(&meta.session_id, "short", "short").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("short")).await;
        assert_eq!(done.status, TurnCompletionStatus::ShortCircuited);
        wait_until(|| store.active_lease_count() == 0).await;
        assert_eq!(store.lease_session_calls(), calls + 1);
        assert_eq!(store.lease_releases(), releases + 1);

        let calls = store.lease_session_calls();
        let releases = store.lease_releases();
        harness.submit(&meta.session_id, "fail", "fail").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("fail")).await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        wait_until(|| store.active_lease_count() == 0).await;
        assert_eq!(store.lease_session_calls(), calls + 1);
        assert_eq!(store.lease_releases(), releases + 1);

        let calls = store.lease_session_calls();
        let releases = store.lease_releases();
        harness.submit(&meta.session_id, "cancel", "block").await;
        wait_until(|| provider.call_count() == 2).await;
        assert!(harness
            .controller
            .cancel_turn(common::operation_context(), &meta.session_id, Some(&TurnId::new("cancel")))
            .await
            .unwrap().outcome.accepted);
        let done = Harness::next_completion(&mut completed, &TurnId::new("cancel")).await;
        assert_eq!(done.status, TurnCompletionStatus::Cancelled);
        wait_until(|| store.active_lease_count() == 0).await;
        assert_eq!(store.lease_session_calls(), calls + 1);
        assert_eq!(store.lease_releases(), releases + 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn shutdown_cancels_the_active_turn_and_releases_its_lease() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let block_gate = Gate::new();
        let provider = FakeProvider::new(
            "fake",
            Arc::new({
                let block_gate = block_gate.clone();
                move |_scope: Scope,
                      _request: LlmRequest,
                      _index: usize|
                      -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let block_gate = block_gate.clone();
                    Box::pin(async move {
                        block_gate.wait().await;
                        Ok(common::text_response("late"))
                    })
                }
            }),
        );
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let calls = store.lease_session_calls();
        let releases = store.lease_releases();

        harness
            .submit(&meta.session_id, "during-shutdown", "block")
            .await;
        wait_until(|| provider.call_count() == 1).await;
        assert_eq!(store.active_lease_count(), 1);

        harness
            .extension
            .shutdown(&harness.root)
            .await
            .expect("shutdown drains the active turn");
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("during-shutdown")).await;
        assert_eq!(done.status, TurnCompletionStatus::Cancelled);
        assert_eq!(store.lease_session_calls(), calls + 1);
        assert_eq!(
            store.lease_releases(),
            releases + 1,
            "shutdown must release the active turn's lease exactly once"
        );
        assert_eq!(store.active_lease_count(), 0);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn cancelling_a_turn_waiting_for_a_lease_drops_it_without_releasing_the_holder() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let provider = FakeProvider::new(
            "fake",
            Arc::new(
                |_scope: Scope,
                 _request: LlmRequest,
                 _index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    Box::pin(async move { Ok(common::text_response("must not run")) })
                },
            ),
        );
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;

        let holder = store
            .lease_session(&meta.session_id)
            .await
            .expect("test holds the session lease");
        let lease_calls_before = store.lease_session_calls();
        let releases_before = store.lease_releases();
        let mut started = harness.observe(&topics::SESSION_TURN_STARTED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness
            .submit(&meta.session_id, "waiting", "hello")
            .await;
        let started_event = started.recv().await.expect("turn started event");
        assert_eq!(started_event.payload.turn_id, TurnId::new("waiting"));
        wait_until(|| store.lease_session_calls() == lease_calls_before + 1).await;

        assert!(harness
            .controller
            .cancel_turn(common::operation_context(), &meta.session_id, Some(&TurnId::new("waiting")))
            .await
            .unwrap().outcome.accepted);
        let done = Harness::next_completion(&mut completed, &TurnId::new("waiting")).await;
        assert_eq!(done.status, TurnCompletionStatus::Cancelled);
        assert_eq!(
            store.lease_releases(),
            releases_before,
            "the cancelled waiter must not release the holder's lease"
        );
        assert_eq!(store.active_lease_count(), 1);
        assert_eq!(provider.call_count(), 0);

        holder.release().await.expect("holder release");
        assert_eq!(store.lease_releases(), releases_before + 1);
        assert_eq!(store.active_lease_count(), 0);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn controller_loads_root_agent_messages_through_store_lease() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new(
            "fake",
            Arc::new(|_scope: Scope, _request: LlmRequest, _index: usize| {
                Box::pin(async move { Ok(common::text_response("hello back")) })
            }),
        );
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let meta = harness.create_session().await;
        assert!(harness
            .controller
            .load_session_messages(&meta.session_id)
            .await
            .expect("empty initial history")
            .is_empty());

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "t1", "hi there").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("t1")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);

        let history = harness
            .controller
            .load_session_messages(&meta.session_id)
            .await
            .expect("load session history");
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].role, Role::User);
        assert_eq!(history[0].content, "hi there");
        assert_eq!(history[1].role, Role::Assistant);
        assert_eq!(history[1].content, "hello back");
        harness.stop().await;
    })
    .await;
}

struct LeaseToolDropSignal(Gate);

impl Drop for LeaseToolDropSignal {
    fn drop(&mut self) {
        self.0.open();
    }
}

#[tokio::test]
async fn dropped_child_waiter_keeps_turn_lease_until_child_cleanup_settles() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            max_tool_iterations: 4,
            ..AgentRuntimeConfig::default()
        };
        let child_started = Gate::new();
        let child_dropped = Gate::new();
        let hold_child = Gate::new();
        let cleanup_store_entered = Gate::new();
        let cleanup_store_release = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let store = MemoryStore::new();

        let provider = FakeProvider::new(
            "fake",
            Arc::new({
                let child_started = child_started.clone();
                let child_dropped = child_dropped.clone();
                let hold_child = hold_child.clone();
                let cleanup_store_entered = cleanup_store_entered.clone();
                let cleanup_store_release = cleanup_store_release.clone();
                let child_id = Arc::clone(&child_id);
                let store = Arc::clone(&store);
                move |scope: Scope,
                      request: LlmRequest,
                      _index: usize|
                      -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let context = scope
                        .get_inherited(&keys::AGENT_CONTEXT)
                        .ok()
                        .flatten()
                        .expect("agent context");
                    if context.depth > 0 {
                        let agent_id = context.agent_id;
                        store.gate_recovery_store(
                            &agent_id,
                            cleanup_store_entered.clone(),
                            cleanup_store_release.clone(),
                        );
                        *child_id.lock().unwrap() = Some(agent_id);
                        let child_started = child_started.clone();
                        let child_dropped = child_dropped.clone();
                        let hold_child = hold_child.clone();
                        return Box::pin(async move {
                            child_started.open();
                            let _drop_signal = LeaseToolDropSignal(child_dropped);
                            hold_child.wait().await;
                            Ok(common::text_response("late child answer"))
                        });
                    }
                    Box::pin(async move {
                        if has_tool_after_last_user(&request) {
                            Ok(common::text_response("main done"))
                        } else {
                            Ok(common::tool_response(
                                "delegate",
                                vec![common::tool_call("lease-drop-parent-call", "delegate", &[])],
                            ))
                        }
                    })
                }
            }),
        );
        let executor = FakeExecutor::new(Arc::new({
            let child_started = child_started.clone();
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_started = child_started.clone();
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let mut child_run = Box::pin(spawner.run_subagent(
                        &scope,
                        None,
                        subagent_spec("Lease Held Child", "child task", ContextMode::Isolated),
                    ));
                    tokio::select! {
                        biased;
                        _ = child_started.wait() => {}
                        result = child_run.as_mut() => {
                            let result = result?;
                            panic!(
                                "child completed before root dropped waiter: {:?}",
                                result.status
                            );
                        }
                    }
                    drop(child_run);
                    // The root turn returns immediately without waiting for child cleanup.
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(Arc::clone(
                &executor,
            )))
            .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let calls_before = store.lease_session_calls();
        let releases_before = store.lease_releases();

        harness
            .submit(&meta.session_id, "lease-drop-main", "delegate and drop")
            .await;

        // Child cleanup reaches its gated recovery write; never wait on root completion before
        // opening it in case the ancestor turn drains abandoned children before completing.
        cleanup_store_entered.wait().await;
        child_dropped.wait().await;
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            store.lease_session_calls(),
            calls_before + 1,
            "child must join the root turn's single backend lease"
        );
        assert_eq!(
            store.lease_releases(),
            releases_before,
            "backend lease must not be released while the child cleanup participant is active"
        );
        assert_eq!(store.active_lease_count(), 1);

        cleanup_store_release.open();
        let done = Harness::next_completion(&mut completed, &TurnId::new("lease-drop-main")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("main done"));
        wait_until(|| store.active_lease_count() == 0).await;
        assert_eq!(store.lease_releases(), releases_before + 1);
        assert_eq!(store.lease_session_calls(), calls_before + 1);
        harness.stop().await;
    })
    .await;
}
