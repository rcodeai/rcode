//! `AGT-API-03`, `PROTO-API-06`: explicit root retry admission, correlation, and rejection.

mod common;

use common::{
    as_executor, as_provider, as_store, config_document, respond_ok, text_response, tool_call,
    tool_response, wait_until, within, FakeExecutor, FakeProvider, Gate, Harness, MemoryStore,
    Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreError, CoreResult, EventReceiver, Scope};
use rcode_protocol::{
    topics, LlmRequest, LlmResponse, Role, SessionController, SessionId, SessionStore,
    TurnCompletionStatus, TurnId,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

async fn queued_event<T: Send + Sync + 'static>(receiver: &mut EventReceiver<T>) -> bool {
    tokio::select! {
        biased;
        _ = receiver.recv() => true,
        _ = std::future::ready(()) => false,
    }
}

async fn wait_idle(controller: &Arc<dyn SessionController>, session_id: &SessionId) {
    for _ in 0..100_000 {
        let status = controller
            .read_live_session_status(session_id, false)
            .await
            .expect("live status read")
            .expect("session remains live");
        if !status.busy {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("session worker did not become idle before the bounded yield budget elapsed");
}

/// `PROTO-API-06`: retry never auto-creates a missing session and publishes no turn events.
#[tokio::test]
async fn retry_turn_rejects_missing_session_without_auto_create_or_events() {
    let config = AgentRuntimeConfig {
        auto_create_session: true,
        ..AgentRuntimeConfig::default()
    };
    let responder: Respond =
        Arc::new(|_scope, _request, _index| respond_ok(text_response("unused")));
    let provider = FakeProvider::new("openai", responder);
    let declared = Arc::clone(&provider);
    let harness = Harness::start(&config, move |_root, plugin, _tools| {
        plugin.declare_provider(as_provider(declared));
    })
    .await;
    let mut started = harness.subscribe(&topics::SESSION_TURN_STARTED);
    let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
    let session_id = SessionId::new("retry-missing");

    let result = within(harness.controller.retry_turn(
        common::operation_context(),
        &session_id,
        TurnId::new("retry-missing-turn"),
        "test".to_string(),
    ))
    .await;

    assert!(result.is_err(), "missing live session must be rejected");
    assert!(
        harness
            .controller
            .list_active_sessions()
            .await
            .expect("list active sessions")
            .is_empty(),
        "retry must not auto-create a session"
    );
    assert_eq!(provider.call_count(), 0, "retry dispatched work");
    assert!(!queued_event(&mut started).await, "retry fabricated turn.started");
    assert!(
        !queued_event(&mut completed).await,
        "retry fabricated turn.completed"
    );
    harness.stop().await;
}

/// `PROTO-API-06`: retry never queues behind a busy live worker.
#[tokio::test]
async fn retry_turn_rejects_busy_worker_without_queueing() {
    let config = AgentRuntimeConfig {
        max_retries: 0,
        ..AgentRuntimeConfig::default()
    };
    let entered = Gate::new();
    let release = Gate::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let responder: Respond = Arc::new({
        let entered = entered.clone();
        let release = release.clone();
        let calls = Arc::clone(&calls);
        move |_scope, _request, _index| {
            calls.fetch_add(1, Ordering::SeqCst);
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                entered.open();
                release.wait().await;
                Ok(text_response("busy-done"))
            })
        }
    });
    let provider = FakeProvider::new("openai", responder);
    let declared = Arc::clone(&provider);
    let harness = Harness::start(&config, move |_root, plugin, _tools| {
        plugin.declare_provider(as_provider(declared));
    })
    .await;
    let session = harness.create_session().await;
    let controller = Arc::clone(&harness.controller);
    let active_session = session.session_id.clone();
    let active = tokio::spawn(async move {
        controller
            .submit_turn_and_wait(
                common::operation_context(),
                &active_session,
                TurnId::new("active-turn"),
                "hello".to_string(),
                "test".to_string(),
            )
            .await
    });
    within(entered.wait()).await;

    let result = within(harness.controller.retry_turn(
        common::operation_context(),
        &session.session_id,
        TurnId::new("retry-busy-turn"),
        "test".to_string(),
    ))
    .await;

    assert!(result.is_err(), "busy live worker must reject retry");
    release.open();
    let active = within(active)
        .await
        .expect("active turn join")
        .expect("active submit result");
    assert_eq!(active.outcome.status, TurnCompletionStatus::Completed);
    wait_idle(&harness.controller, &session.session_id).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "a rejected retry must not be queued behind the active turn"
    );
    assert_eq!(provider.call_count(), 1);
    harness.stop().await;
}

/// `PROTO-API-06`: retry rejects a completed request without duplicating input or dispatching.
#[tokio::test]
async fn retry_turn_rejects_completed_request_without_duplicate_input() {
    let config = AgentRuntimeConfig {
        max_retries: 0,
        ..AgentRuntimeConfig::default()
    };
    let responder: Respond =
        Arc::new(|_scope, _request, _index| respond_ok(text_response("first answer")));
    let provider = FakeProvider::new("openai", responder);
    let declared = Arc::clone(&provider);
    let harness = Harness::start(&config, move |_root, plugin, _tools| {
        plugin.declare_provider(as_provider(declared));
    })
    .await;
    let session = harness.create_session().await;
    let completed = within(harness.controller.submit_turn_and_wait(
        common::operation_context(),
        &session.session_id,
        TurnId::new("completed-turn"),
        "hello".to_string(),
        "test".to_string(),
    ))
    .await
    .expect("direct submit");
    assert_eq!(completed.outcome.status, TurnCompletionStatus::Completed);
    let before = harness
        .controller
        .load_session_messages(&session.session_id)
        .await
        .expect("load committed history");
    assert_eq!(before.len(), 2, "one user input and one final answer");
    assert_eq!(provider.call_count(), 1);

    let mut started = harness.subscribe(&topics::SESSION_TURN_STARTED);
    let mut completed_events = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
    let result = within(harness.controller.retry_turn(
        common::operation_context(),
        &session.session_id,
        TurnId::new("retry-after-completed"),
        "test".to_string(),
    ))
    .await;

    assert!(result.is_err(), "completed request must reject retry");
    assert_eq!(provider.call_count(), 1, "rejected retry dispatched work");
    let after = harness
        .controller
        .load_session_messages(&session.session_id)
        .await
        .expect("load committed history");
    assert_eq!(after, before, "rejected retry changed committed history");
    assert!(!queued_event(&mut started).await);
    assert!(!queued_event(&mut completed_events).await);
    harness.stop().await;
}

fn cancelled_then_success_responder(first_entered: Gate) -> Respond {
    Arc::new(
        move |_scope: Scope,
              _request: LlmRequest,
              index: usize|
              -> BoxFuture<'static, CoreResult<LlmResponse>> {
            if index == 0 {
                let entered = first_entered.clone();
                Box::pin(async move {
                    entered.open();
                    std::future::pending::<()>().await;
                    Ok(text_response("unreachable"))
                })
            } else {
                Box::pin(async move { Ok(text_response("retry-answer")) })
            }
        },
    )
}

async fn interrupt_first_turn(
    harness: &Harness,
    provider: &Arc<FakeProvider>,
    entered: Gate,
) -> (SessionId, TurnId) {
    let session = harness.create_session().await;
    let turn_id = TurnId::new("interrupted-turn");
    let controller = Arc::clone(&harness.controller);
    let session_id = session.session_id.clone();
    let first_turn_id = turn_id.clone();
    let first = tokio::spawn(async move {
        controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session_id,
                first_turn_id,
                "please".to_string(),
                "test".to_string(),
            )
            .await
    });
    within(entered.wait()).await;
    let cancelled = within(harness.controller.cancel_turn(
        common::operation_context(),
        &session.session_id,
        Some(&turn_id),
    ))
    .await
    .expect("cancel call");
    assert!(cancelled.outcome.accepted, "active turn was not cancelled");
    let first = within(first)
        .await
        .expect("first turn join")
        .expect("first turn result");
    assert_eq!(first.outcome.status, TurnCompletionStatus::Cancelled);
    assert_eq!(provider.call_count(), 1);
    (session.session_id, turn_id)
}

/// `PROTO-API-06`, `AGT-API-07`: a reserved retry is cancellable while waiting for its lease,
/// publishes no turn lifecycle events before eligibility is consumed, leaves the holder's lease
/// untouched, and preserves retry eligibility for a later attempt.
#[tokio::test]
async fn cancel_retry_while_waiting_for_lease_leaves_eligibility_and_events() {
    let config = AgentRuntimeConfig::default();
    let entered = Gate::new();
    let provider = FakeProvider::new("openai", cancelled_then_success_responder(entered.clone()));
    let declared = Arc::clone(&provider);
    let store = MemoryStore::new();
    let store_service = Arc::clone(&store);
    let harness = Harness::start(&config, move |root, plugin, _tools| {
        plugin.declare_provider(as_provider(declared));
        root.register_service::<dyn SessionStore>(as_store(store_service))
            .unwrap();
    })
    .await;
    let (session_id, _) = interrupt_first_turn(&harness, &provider, entered).await;
    wait_until(|| store.active_lease_count() == 0).await;

    let holder = store
        .lease_session(&session_id)
        .await
        .expect("test holds the session lease");
    let lease_calls_before = store.lease_session_calls();
    let releases_before = store.lease_releases();
    let mut started = harness.subscribe(&topics::SESSION_TURN_STARTED);
    let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

    let controller = Arc::clone(&harness.controller);
    let retry_session = session_id.clone();
    let retry_turn_id = TurnId::new("retry-waiting-lease");
    let task_turn_id = retry_turn_id.clone();
    let retry_task = tokio::spawn(async move {
        controller
            .retry_turn(
                common::operation_context(),
                &retry_session,
                task_turn_id,
                "test".to_string(),
            )
            .await
    });
    wait_until(|| store.lease_session_calls() == lease_calls_before + 1).await;

    let status = harness
        .controller
        .read_live_session_status(&session_id, false)
        .await
        .expect("live status read")
        .expect("session remains live");
    assert!(status.busy, "reserved retry must mark the worker busy");
    assert!(status.turn_active, "reserved retry must publish the active turn");

    let cancelled = within(harness.controller.cancel_turn(
        common::operation_context(),
        &session_id,
        Some(&retry_turn_id),
    ))
    .await
    .expect("cancel call");
    assert!(
        cancelled.outcome.accepted,
        "reserved retry must be cancellable while waiting for its lease"
    );
    let result = within(retry_task).await.expect("retry task join");
    assert!(
        matches!(result, Err(CoreError::Cancelled)),
        "cancelled preflight retry must return without a started turn"
    );
    assert_eq!(
        store.lease_releases(),
        releases_before,
        "cancelled waiter must not release the holder's lease"
    );
    assert_eq!(store.active_lease_count(), 1);
    assert_eq!(provider.call_count(), 1, "cancelled preflight dispatched a model call");
    assert!(
        !queued_event(&mut started).await,
        "cancelled preflight retry fabricated turn.started"
    );
    assert!(
        !queued_event(&mut completed).await,
        "cancelled preflight retry fabricated turn.completed"
    );
    let ready = harness
        .controller
        .read_live_session_status(&session_id, false)
        .await
        .expect("live status read")
        .expect("session remains live");
    assert!(
        !ready.busy && !ready.turn_active,
        "direct retry result must arrive for an owner-confirmed idle worker"
    );

    holder.release().await.expect("holder release");
    let retried = within(harness.controller.retry_turn(
        common::operation_context(),
        &session_id,
        TurnId::new("retry-after-lease-cancel"),
        "test".to_string(),
    ))
    .await
    .expect("preflight cancellation must not consume eligibility");
    assert_eq!(retried.outcome.status, TurnCompletionStatus::Completed);
    assert_eq!(
        retried.outcome.final_content.as_deref(),
        Some("retry-answer")
    );
    assert_eq!(provider.call_count(), 2);
    harness.stop().await;
}

/// `PROTO-API-06`, `AGT-API-04`: explicit retry after cancellation runs without duplicate input,
/// keeps the caller's fresh turn/operation correlation, and consumes eligibility.
#[tokio::test]
async fn retry_turn_after_cancellation_runs_without_duplicate_input() {
    let config = AgentRuntimeConfig::default();
    let entered = Gate::new();
    let provider = FakeProvider::new("openai", cancelled_then_success_responder(entered.clone()));
    let declared = Arc::clone(&provider);
    let harness = Harness::start(&config, move |_root, plugin, _tools| {
        plugin.declare_provider(as_provider(declared));
    })
    .await;
    let (session_id, _) = interrupt_first_turn(&harness, &provider, entered).await;
    let mut started = harness.subscribe(&topics::SESSION_TURN_STARTED);
    let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

    let (operation, operation_id) = common::operation_context_with_id();
    let retry_turn_id = TurnId::new("retry-cancelled");
    let retried = within(harness.controller.retry_turn(
        operation,
        &session_id,
        retry_turn_id.clone(),
        "test".to_string(),
    ))
    .await
    .expect("eligible retry must run");

    assert_eq!(retried.operation_id, operation_id);
    assert_eq!(retried.outcome.turn_id, retry_turn_id);
    assert_eq!(retried.outcome.status, TurnCompletionStatus::Completed);
    assert_eq!(
        retried.outcome.final_content.as_deref(),
        Some("retry-answer")
    );
    assert_eq!(retried.outcome.operation_id, Some(operation_id.clone()));
    assert_eq!(provider.call_count(), 2);

    let started_event = started.recv().await.expect("retry turn.started");
    assert_eq!(started_event.payload.turn_id, retry_turn_id);
    assert_eq!(started_event.payload.operation_id, Some(operation_id.clone()));
    let completed_event = completed.recv().await.expect("retry turn.completed");
    assert_eq!(completed_event.payload.turn_id, retry_turn_id);
    assert_eq!(
        completed_event.payload.operation_id,
        Some(operation_id)
    );

    let messages = harness
        .controller
        .load_session_messages(&session_id)
        .await
        .expect("load committed history");
    assert_eq!(
        messages
            .iter()
            .filter(|message| message.role == Role::User)
            .count(),
        1,
        "retry appended a duplicate user input"
    );
    assert_eq!(
        messages
            .iter()
            .filter(|message| message.role == Role::Assistant)
            .count(),
        1,
        "retry did not commit exactly one final answer"
    );

    let again = within(harness.controller.retry_turn(
        common::operation_context(),
        &session_id,
        TurnId::new("retry-again"),
        "test".to_string(),
    ))
    .await;
    assert!(again.is_err(), "consumed eligibility must reject a second retry");
    assert_eq!(provider.call_count(), 2);
    harness.stop().await;
}

/// `PROTO-API-06`, `AGT-API-03`: close settles an accepted retry turn once before `session.closed`.
#[tokio::test]
async fn close_session_settles_active_retry_before_closed_event() {
    let config = AgentRuntimeConfig::default();
    let first_entered = Gate::new();
    let retry_entered = Gate::new();
    let responder: Respond = Arc::new({
        let first_entered = first_entered.clone();
        let retry_entered = retry_entered.clone();
        move |_scope: Scope,
              _request: LlmRequest,
              index: usize|
              -> BoxFuture<'static, CoreResult<LlmResponse>> {
            if index == 0 {
                let entered = first_entered.clone();
                Box::pin(async move {
                    entered.open();
                    std::future::pending::<()>().await;
                    Ok(text_response("unreachable"))
                })
            } else if index == 1 {
                let entered = retry_entered.clone();
                Box::pin(async move {
                    entered.open();
                    std::future::pending::<()>().await;
                    Ok(text_response("unreachable"))
                })
            } else {
                Box::pin(async move { Ok(text_response("unexpected-third-call")) })
            }
        }
    });
    let provider = FakeProvider::new("openai", responder);
    let declared = Arc::clone(&provider);
    let harness = Harness::start(&config, move |_root, plugin, _tools| {
        plugin.declare_provider(as_provider(declared));
    })
    .await;
    let (session_id, _) = interrupt_first_turn(&harness, &provider, first_entered).await;
    let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
    let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
    let retry_turn_id = TurnId::new("retry-closed");
    let (retry_operation, retry_operation_id) = common::operation_context_with_id();
    let controller = Arc::clone(&harness.controller);
    let retry_session = session_id.clone();
    let task_turn_id = retry_turn_id.clone();
    let retry_task = tokio::spawn(async move {
        controller
            .retry_turn(
                retry_operation,
                &retry_session,
                task_turn_id,
                "test".to_string(),
            )
            .await
    });
    within(retry_entered.wait()).await;

    let (close_operation, close_operation_id) = common::operation_context_with_id();
    let close = within(harness.controller.close_session(
        close_operation,
        &session_id,
        "test-close".to_string(),
    ))
    .await
    .expect("close session");
    assert!(close.outcome.closed);
    let retried = within(retry_task)
        .await
        .expect("retry join")
        .expect("accepted retry terminal result");
    assert_eq!(
        retried.outcome.status,
        TurnCompletionStatus::Cancelled,
        "closing session must cancel the active retry turn"
    );
    assert_eq!(retried.outcome.turn_id, TurnId::new("retry-closed"));
    assert_eq!(retried.operation_id, retry_operation_id);
    assert_eq!(provider.call_count(), 2);

    let completed_event = completed.recv().await.expect("retry completion before close");
    assert_eq!(completed_event.payload.turn_id, retry_turn_id);
    assert_eq!(completed_event.payload.status, TurnCompletionStatus::Cancelled);
    let closed_event = closed.recv().await.expect("session.closed");
    assert_eq!(closed_event.payload.session_id, session_id);
    assert_eq!(closed_event.payload.operation_id, Some(close_operation_id));
    assert_eq!(provider.call_count(), 2);
    harness.stop().await;
}

/// `PROTO-API-06`, `AGT-API-04`: explicit retry applies the recorded provider timeout/retry budget
/// and tool-batch timeout even after the active configuration reloads to different limits.
#[tokio::test]
async fn retry_uses_recorded_effective_limits_after_reload() {
    let config = AgentRuntimeConfig {
        default_provider: "fake".to_string(),
        default_model: "model-recorded".to_string(),
        request_timeout_ms: 4_321,
        streaming_timeout_ms: 6_543,
        max_retries: 1,
        tool_batch_timeout_ms: 5_000,
        ..AgentRuntimeConfig::default()
    };
    let entered = Gate::new();
    let executor_completed = Arc::new(AtomicBool::new(false));
    let responder: Respond = Arc::new({
        let entered = entered.clone();
        move |_scope: Scope,
              _request: LlmRequest,
              index: usize|
              -> BoxFuture<'static, CoreResult<LlmResponse>> {
            if index == 0 {
                let entered = entered.clone();
                Box::pin(async move {
                    entered.open();
                    std::future::pending::<()>().await;
                    Ok(text_response("unreachable"))
                })
            } else if index == 1 {
                Box::pin(async move {
                    Ok(tool_response(
                        "calling recorded tool",
                        vec![tool_call("recorded-1", "recorded_tool", &[])],
                    ))
                })
            } else {
                Box::pin(async move { Ok(text_response("retry-with-recorded-limits")) })
            }
        }
    });
    let provider = FakeProvider::new("fake", responder);
    let declared = Arc::clone(&provider);
    let completed_flag = Arc::clone(&executor_completed);
    let executor = FakeExecutor::new(Arc::new(
        move |_scope: Scope,
              _batch_id: String,
              calls: Vec<rcode_protocol::ToolCallRequest>|
              -> BoxFuture<'static, CoreResult<Vec<rcode_protocol::ToolCallResult>>> {
            let completed_flag = Arc::clone(&completed_flag);
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(250)).await;
                completed_flag.store(true, Ordering::SeqCst);
                Ok(common::ok_results(&calls))
            })
        },
    ));
    let harness = Harness::start(&config, move |_root, plugin, _tools| {
        plugin.declare_provider(as_provider(declared));
    })
    .await;
    harness.register_executor(as_executor(executor));
    let (session_id, _) = interrupt_first_turn(&harness, &provider, entered).await;
    assert_eq!(provider.request(0).streaming_timeout_ms, Some(6_543));
    assert_eq!(provider.request(0).timeout_ms, Some(4_321));
    assert_eq!(provider.request(0).max_retries, Some(1));

    let mut reloaded = config.clone();
    reloaded.request_timeout_ms = 9_999;
    reloaded.streaming_timeout_ms = 8_888;
    reloaded.max_retries = 5;
    reloaded.tool_batch_timeout_ms = 100;
    harness
        .root
        .config_store()
        .propose_reload(&harness.root, config_document(&reloaded))
        .await
        .expect("valid reload must commit");

    let retried = within(harness.controller.retry_turn(
        common::operation_context(),
        &session_id,
        TurnId::new("retry-recorded-limits"),
        "test".to_string(),
    ))
    .await
    .expect("eligible retry must run");
    assert_eq!(retried.outcome.status, TurnCompletionStatus::Completed);
    assert_eq!(
        retried.outcome.final_content.as_deref(),
        Some("retry-with-recorded-limits")
    );
    assert_eq!(provider.call_count(), 3);
    let retry_request = provider.request(1);
    assert_eq!(
        retry_request.timeout_ms,
        Some(4_321),
        "retry must keep the recorded provider timeout"
    );
    assert_eq!(
        retry_request.streaming_timeout_ms,
        Some(6_543),
        "retry must keep the recorded streaming timeout"
    );
    assert_eq!(
        retry_request.max_retries,
        Some(1),
        "retry must keep the recorded provider retry budget"
    );
    assert!(
        executor_completed.load(Ordering::SeqCst),
        "retry must keep the recorded tool-batch timeout"
    );
    harness.stop().await;
}
