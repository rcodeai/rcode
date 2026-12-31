//! Runtime turn-injection integration coverage (`PROTO-API-03`, `PROTO-API-06`, `AGT-API-04`):
//! final-answer continuation, system-then-user delivery ordering, ordinary user/system committed
//! events, independent per-response ledger intervals and display anchors, pending pop, stale
//! closed targets, provider/tool timeout interruption, and child-execution target isolation.

mod common;

use common::{
    as_executor, as_provider, config_document, operation_context, subagent_spec, text_response,
    tool_call, tool_response, within, FakeExecutor, FakeProvider, Gate, Harness, Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{
    BoxFuture, ConfigReloadStatus, CoreError, CoreResult, EventReceiver, Scope,
};
use rcode_protocol::{
    topics, AgentId, ContextMode, DialogMessage, InjectionRequest, InjectionRole, InjectionTarget,
    LlmRequest, LlmResponse, Role, SessionId, SubagentActivity, SubagentResult,
    SubagentSpawner, SystemInjectionCommittedEvent, TokenMeasurements, TokenUsage,
    ToolCallRequest, ToolCallResult, ToolExecutor, TurnCompletionStatus, TurnDisplayAnchor,
    TurnDisplayAnchorKind, TurnInjectionStatus, TurnInjectionUpdatedEvent, TurnId,
    UserInjectionCommittedEvent, TOOL_RESULT_IS_ERROR_KEY, TOOL_RESULT_OUTCOME_KEY,
    TOOL_RESULT_OUTCOME_UNKNOWN, TURN_DISPLAY_ANCHOR_KEY,
};
use std::sync::{Arc, Mutex};

const INJECTION_MARKER_KEY: &str = "turn_injection";

fn fake_config() -> AgentRuntimeConfig {
    AgentRuntimeConfig {
        default_provider: "fake".to_string(),
        ..AgentRuntimeConfig::default()
    }
}

fn injection_request(
    role: InjectionRole,
    content: &str,
    timeout_ms: Option<u64>,
) -> InjectionRequest {
    InjectionRequest {
        role,
        content: content.to_string(),
        timeout_ms,
    }
}

fn request_contains(request: &LlmRequest, content: &str) -> bool {
    request
        .messages
        .iter()
        .any(|message| message.content.contains(content))
}

fn position_of(request: &LlmRequest, content: &str) -> Option<usize> {
    request
        .messages
        .iter()
        .position(|message| message.content.contains(content))
}

fn assert_injection_marker(message: &DialogMessage, id: &str, source_id: &str) {
    let marker = message
        .extra
        .get(INJECTION_MARKER_KEY)
        .unwrap_or_else(|| panic!("missing injection marker on {:?}", message.content));
    let object = marker
        .as_object()
        .unwrap_or_else(|| panic!("injection marker must be an object: {marker}"));
    assert_eq!(object.len(), 2, "unexpected injection marker fields: {marker}");
    assert_eq!(
        object.get("id").and_then(serde_json::Value::as_str),
        Some(id)
    );
    assert_eq!(
        object.get("source_id").and_then(serde_json::Value::as_str),
        Some(source_id)
    );
}

fn assert_user_injection_message(request: &LlmRequest, content: &str) {
    let message = request
        .messages
        .iter()
        .find(|message| message.content == content)
        .unwrap_or_else(|| panic!("provider request missing committed user injection {content}"));
    assert_eq!(message.role, Role::User);
}

fn assert_system_notice(request: &LlmRequest, content: &str) {
    let message = request
        .messages
        .iter()
        .find(|message| message.content.contains(content))
        .unwrap_or_else(|| panic!("provider request missing projected system notice for {content}"));
    assert_eq!(
        message.role,
        Role::User,
        "unsupported positional adapters must receive system injections as user notices"
    );
    assert_ne!(message.content, content);
    assert!(message.content.contains(content));
}

async fn next_user_committed(
    receiver: &mut EventReceiver<UserInjectionCommittedEvent>,
) -> UserInjectionCommittedEvent {
    let envelope = within(receiver.recv())
        .await
        .expect("user committed event receiver remains open");
    (*envelope.payload).clone()
}

async fn next_system_committed(
    receiver: &mut EventReceiver<SystemInjectionCommittedEvent>,
) -> SystemInjectionCommittedEvent {
    let envelope = within(receiver.recv())
        .await
        .expect("system committed event receiver remains open");
    (*envelope.payload).clone()
}

fn turn_display_anchor(message: &DialogMessage) -> TurnDisplayAnchor {
    serde_json::from_value(
        message
            .extra
            .get(TURN_DISPLAY_ANCHOR_KEY)
            .expect("runtime display anchor persisted")
            .clone(),
    )
    .expect("valid runtime display anchor")
}

fn measured_text_response(
    content: &str,
    input_tokens: u64,
    output_tokens: u64,
    cache_read_input_tokens: u64,
) -> LlmResponse {
    let mut response = text_response(content);
    response.usage = TokenUsage {
        input_tokens,
        output_tokens,
        measured: TokenMeasurements {
            input_tokens: Some(input_tokens),
            output_tokens: Some(output_tokens),
            cache_read_input_tokens: Some(cache_read_input_tokens),
            cache_write_input_tokens: None,
        },
    };
    response
}

async fn assert_no_event<T: Send + Sync + 'static>(receiver: &mut EventReceiver<T>, what: &str) {
    tokio::select! {
        biased;
        _ = receiver.recv() => panic!("{what}"),
        _ = tokio::task::yield_now() => {}
    }
}

async fn wait_for_injection_targets(
    harness: &Harness,
    session_id: &SessionId,
    count: usize,
) -> Vec<InjectionTarget> {
    for _ in 0..100_000 {
        let targets = harness
            .controller
            .list_injection_targets(session_id)
            .await
            .expect("list live injection targets");
        if targets.len() >= count {
            return targets;
        }
        tokio::task::yield_now().await;
    }
    panic!("expected at least {count} live injection target(s)");
}

async fn root_injection_target(harness: &Harness, session_id: &SessionId) -> InjectionTarget {
    let root_agent_id = AgentId::new(format!("{}.agent-0", session_id.0));
    wait_for_injection_targets(harness, session_id, 1)
        .await
        .into_iter()
        .find(|target| target.agent_id == root_agent_id)
        .expect("root execution injection target")
}

async fn wait_for_no_injection_targets(harness: &Harness, session_id: &SessionId) {
    for _ in 0..100_000 {
        let targets = harness
            .controller
            .list_injection_targets(session_id)
            .await
            .expect("list live injection targets");
        if targets.is_empty() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("initial injection targets were not retired");
}

async fn collect_injection_events_until_closed(
    receiver: &mut EventReceiver<TurnInjectionUpdatedEvent>,
    target: &InjectionTarget,
) -> Vec<TurnInjectionUpdatedEvent> {
    let mut events = Vec::new();
    loop {
        let envelope = within(receiver.recv())
            .await
            .expect("injection event receiver remains open");
        let event = (*envelope.payload).clone();
        if &event.target == target {
            let closed = event.status == TurnInjectionStatus::Closed;
            events.push(event);
            if closed {
                return events;
            }
        }
    }
}

/// Opens its gate when the guarded future is dropped.
struct OpenOnDrop(Gate);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

#[tokio::test]
async fn injection_root_final_answer_continues_execution() {
    within(async {
        let config = fake_config();
        let entered = Gate::new();
        let release = Gate::new();
        let responder: Respond = Arc::new({
            let entered = entered.clone();
            let release = release.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if request_contains(&request, "follow-up") {
                    Box::pin(async move { Ok(text_response("continued final")) })
                } else {
                    let entered = entered.clone();
                    let release = release.clone();
                    Box::pin(async move {
                        entered.open();
                        release.wait().await;
                        Ok(text_response("first final"))
                    })
                }
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut committed = harness.subscribe(&topics::TURN_INJECTION_USER_COMMITTED);

        harness
            .submit(&meta.session_id, "final-continue", "start")
            .await;
        within(entered.wait()).await;
        let target = root_injection_target(&harness, &meta.session_id).await;

        let operation = common::operation_context();
        let source_id = operation.source().to_string();
        let enqueued = harness
            .controller
            .enqueue_injection(
                operation,
                &target,
                injection_request(InjectionRole::User, "follow-up", None),
            )
            .await
            .expect("enqueue follow-up");
        let receipt = enqueued.outcome;
        assert_eq!(receipt.content, "follow-up");
        assert_eq!(receipt.source_id, source_id);

        release.open();
        let done = Harness::next_completion(&mut completed, &TurnId::new("final-continue")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("continued final"));
        assert_eq!(provider.call_count(), 2);
        assert!(!request_contains(&provider.request(0), "follow-up"));
        assert_user_injection_message(&provider.request(1), "follow-up");

        let committed_event = next_user_committed(&mut committed).await;
        assert_eq!(committed_event.target, target);
        assert_eq!(committed_event.id, receipt.id);
        assert_eq!(committed_event.source_id, receipt.source_id);
        assert_eq!(committed_event.content, "follow-up");
        assert_no_event(&mut committed, "duplicate user injection committed event").await;

        let history = harness
            .controller
            .load_session_messages(&meta.session_id)
            .await
            .expect("load committed history");
        assert_eq!(history.len(), 4);
        assert_eq!(history[0].role, Role::User);
        assert_eq!(history[0].content, "start");
        assert_eq!(history[1].role, Role::Assistant);
        assert_eq!(history[1].content, "first final");
        assert_eq!(history[2].role, Role::User);
        assert_eq!(history[2].content, "follow-up");
        assert_injection_marker(&history[2], &receipt.id, &receipt.source_id);
        assert_eq!(history[3].role, Role::Assistant);
        assert_eq!(history[3].content, "continued final");

        wait_for_no_injection_targets(&harness, &meta.session_id).await;
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn injection_role_ordering_is_system_fifo_then_user_fifo() {
    within(async {
        let config = fake_config();
        let entered = Gate::new();
        let release = Gate::new();
        let responder: Respond = Arc::new({
            let entered = entered.clone();
            let release = release.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let entered = entered.clone();
                let release = release.clone();
                Box::pin(async move {
                    if index == 0 {
                        entered.open();
                        release.wait().await;
                        Ok(text_response("first"))
                    } else if request_contains(&request, "sys-beta") {
                        Ok(text_response("ordered-final"))
                    } else {
                        Ok(text_response("ordered-missing"))
                    }
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut committed = harness.subscribe(&topics::TURN_INJECTION_USER_COMMITTED);
        let mut system_committed = harness.subscribe(&topics::TURN_INJECTION_SYSTEM_COMMITTED);

        harness
            .submit(&meta.session_id, "ordering", "start")
            .await;
        within(entered.wait()).await;
        let target = root_injection_target(&harness, &meta.session_id).await;

        let (operation, enqueue_operation_id) = common::operation_context_with_id();
        let source_id = operation.source().to_string();
        let admitted = harness
            .controller
            .enqueue_injections(
                operation,
                &target,
                vec![
                    injection_request(InjectionRole::User, "user-alpha", None),
                    injection_request(InjectionRole::System, "sys-alpha", None),
                    injection_request(InjectionRole::User, "user-beta", None),
                    injection_request(InjectionRole::System, "sys-beta", None),
                ],
            )
            .await
            .expect("enqueue batch");
        assert_eq!(admitted.operation_id, enqueue_operation_id);
        let receipts = admitted.outcome;
        assert_eq!(receipts.len(), 4);
        for (index, receipt) in receipts.iter().enumerate() {
            assert_eq!(receipt.sequence, index as u64 + 1);
            assert_eq!(receipt.source_id, source_id);
            assert_eq!(
                receipt.content,
                ["user-alpha", "sys-alpha", "user-beta", "sys-beta"][index]
            );
        }
        let ids: std::collections::BTreeSet<&str> =
            receipts.iter().map(|receipt| receipt.id.as_str()).collect();
        assert_eq!(ids.len(), 4, "receipts must carry distinct IDs");

        let pending = harness
            .controller
            .list_injections(&target)
            .await
            .expect("list pending injections");
        assert_eq!(
            pending
                .iter()
                .map(|entry| entry.content.as_str())
                .collect::<Vec<_>>(),
            ["sys-alpha", "sys-beta", "user-alpha", "user-beta"]
        );

        release.open();
        let done = Harness::next_completion(&mut completed, &TurnId::new("ordering")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("ordered-final"));
        assert_eq!(provider.call_count(), 2);

        let history = harness
            .controller
            .load_session_messages(&meta.session_id)
            .await
            .expect("load committed history");
        assert_eq!(history.len(), 7);
        assert_eq!(history[0].role, Role::User);
        assert_eq!(history[0].content, "start");
        assert_eq!(history[1].role, Role::Assistant);
        assert_eq!(history[1].content, "first");

        let expected = [
            (Role::System, "sys-alpha", &receipts[1]),
            (Role::System, "sys-beta", &receipts[3]),
            (Role::User, "user-alpha", &receipts[0]),
            (Role::User, "user-beta", &receipts[2]),
        ];
        for (offset, (role, content, receipt)) in expected.iter().enumerate() {
            let message = &history[2 + offset];
            assert_eq!(message.role, *role);
            assert_eq!(message.content, *content);
            assert_injection_marker(message, &receipt.id, &receipt.source_id);
            assert!(
                message.extra.get(TURN_DISPLAY_ANCHOR_KEY).is_none(),
                "ordinary injection must not carry a display anchor"
            );
        }
        assert_eq!(history[6].role, Role::Assistant);
        assert_eq!(history[6].content, "ordered-final");

        let second_request = provider.request(1);
        assert_eq!(second_request.messages.len(), 6);
        let positions: Vec<usize> = ["sys-alpha", "sys-beta", "user-alpha", "user-beta"]
            .iter()
            .map(|content| {
                position_of(&second_request, content)
                    .unwrap_or_else(|| panic!("provider request missing {content}"))
            })
            .collect();
        assert!(
            positions.windows(2).all(|pair| pair[0] < pair[1]),
            "provider request must preserve injected delivery order: {positions:?}"
        );
        assert_system_notice(&second_request, "sys-alpha");
        assert_system_notice(&second_request, "sys-beta");
        assert_user_injection_message(&second_request, "user-alpha");
        assert_user_injection_message(&second_request, "user-beta");

        for (receipt, content) in [(&receipts[0], "user-alpha"), (&receipts[2], "user-beta")] {
            let event = next_user_committed(&mut committed).await;
            assert_eq!(event.target, target);
            assert_eq!(event.id, receipt.id);
            assert_eq!(event.source_id, receipt.source_id);
            assert_eq!(event.content, content);
        }
        assert_no_event(
            &mut committed,
            "system or duplicate user injection committed event",
        )
        .await;
        for (receipt, content) in [(&receipts[1], "sys-alpha"), (&receipts[3], "sys-beta")] {
            let event = next_system_committed(&mut system_committed).await;
            assert_eq!(event.target, target);
            assert_eq!(event.id, receipt.id);
            assert_eq!(event.source_id, receipt.source_id);
            assert_eq!(event.content, content);
        }
        assert_no_event(
            &mut system_committed,
            "user or duplicate system injection committed event",
        )
        .await;

        wait_for_no_injection_targets(&harness, &meta.session_id).await;
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn injection_ab_responses_have_independent_ledger_intervals_and_anchors() {
    within(async {
        let config = fake_config();
        let entered = Gate::new();
        let release = Gate::new();
        let responder: Respond = Arc::new({
            let entered = entered.clone();
            let release = release.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let entered = entered.clone();
                let release = release.clone();
                Box::pin(async move {
                    if index == 0 {
                        entered.open();
                        release.wait().await;
                        Ok(measured_text_response("ab-first", 11, 7, 2))
                    } else if request_contains(&request, "ab-system")
                        && request_contains(&request, "ab-user")
                    {
                        Ok(measured_text_response("ab-second", 23, 13, 5))
                    } else {
                        Ok(text_response("ab-missing-injection"))
                    }
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut user_committed = harness.subscribe(&topics::TURN_INJECTION_USER_COMMITTED);
        let mut system_committed = harness.subscribe(&topics::TURN_INJECTION_SYSTEM_COMMITTED);

        harness
            .submit(&meta.session_id, "ab-ledger", "ab-start")
            .await;
        within(entered.wait()).await;
        let target = root_injection_target(&harness, &meta.session_id).await;

        let admitted = harness
            .controller
            .enqueue_injections(
                common::operation_context(),
                &target,
                vec![
                    injection_request(InjectionRole::User, "ab-user", None),
                    injection_request(InjectionRole::System, "ab-system", None),
                ],
            )
            .await
            .expect("enqueue A/B injections")
            .outcome;
        assert_eq!(admitted.len(), 2);
        let user_receipt = &admitted[0];
        let system_receipt = &admitted[1];
        assert_eq!(user_receipt.content, "ab-user");
        assert_eq!(system_receipt.content, "ab-system");

        release.open();
        let done = Harness::next_completion(&mut completed, &TurnId::new("ab-ledger")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("ab-second"));
        assert_eq!(provider.call_count(), 2);
        assert!(!request_contains(&provider.request(0), "ab-user"));
        assert!(!request_contains(&provider.request(0), "ab-system"));

        let injected_request = provider.request(1);
        assert_system_notice(&injected_request, "ab-system");
        assert_user_injection_message(&injected_request, "ab-user");
        let system_position = position_of(&injected_request, "ab-system")
            .expect("projected system injection present");
        let user_position =
            position_of(&injected_request, "ab-user").expect("user injection present");
        assert!(system_position < user_position);
        assert!(
            injected_request
                .messages
                .iter()
                .all(|message| !message.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY)),
            "provider-bound request must strip display anchors"
        );

        let system_event = next_system_committed(&mut system_committed).await;
        assert_eq!(system_event.target, target);
        assert_eq!(system_event.id, system_receipt.id);
        assert_eq!(system_event.source_id, system_receipt.source_id);
        assert_eq!(system_event.content, "ab-system");
        assert_no_event(
            &mut system_committed,
            "duplicate or user injection on system committed topic",
        )
        .await;
        let user_event = next_user_committed(&mut user_committed).await;
        assert_eq!(user_event.target, target);
        assert_eq!(user_event.id, user_receipt.id);
        assert_eq!(user_event.source_id, user_receipt.source_id);
        assert_eq!(user_event.content, "ab-user");
        assert_no_event(
            &mut user_committed,
            "duplicate or system injection on user committed topic",
        )
        .await;

        let summary = harness
            .controller
            .load_turn_metrics_summary(&meta.session_id)
            .await
            .expect("load turn metrics summary")
            .expect("fallback store supports metrics");
        assert_eq!(summary.root_turns, 1);
        assert_eq!(summary.subagent_turns, 0);
        let record = summary
            .last_root_turn
            .expect("one root execution metrics record");
        assert!(
            record.response_ledger,
            "new production execution record must opt into the response ledger"
        );
        record.validate_intervals().expect("valid response intervals");
        assert_eq!(record.totals.completed_responses, 2);
        assert_eq!(record.totals.input_tokens.known_sum, 34);
        assert_eq!(record.totals.input_tokens.reported_responses, 2);
        assert_eq!(record.totals.output_tokens.known_sum, 20);
        assert_eq!(record.totals.output_tokens.reported_responses, 2);
        assert_eq!(record.totals.cache_read_input_tokens.known_sum, 7);
        assert_eq!(record.totals.tool_successes, 0);
        assert_eq!(record.totals.tool_failures, 0);
        assert_eq!(record.intervals.len(), 2);

        let interval_a = &record.intervals[0];
        assert_eq!(interval_a.record_id, record.record_id);
        assert_eq!(interval_a.index, 0);
        assert_eq!(interval_a.tool_execution_id, None);
        assert_eq!(interval_a.totals.completed_responses, 1);
        assert_eq!(interval_a.totals.input_tokens.known_sum, 11);
        assert_eq!(interval_a.totals.input_tokens.reported_responses, 1);
        assert_eq!(interval_a.totals.output_tokens.known_sum, 7);
        assert_eq!(interval_a.totals.cache_read_input_tokens.known_sum, 2);
        assert_eq!(interval_a.totals.tool_successes, 0);
        assert_eq!(interval_a.totals.tool_failures, 0);

        let interval_b = &record.intervals[1];
        assert_eq!(interval_b.record_id, record.record_id);
        assert_eq!(interval_b.index, 1);
        assert_eq!(interval_b.tool_execution_id, None);
        assert_eq!(interval_b.totals.completed_responses, 1);
        assert_eq!(interval_b.totals.input_tokens.known_sum, 23);
        assert_eq!(interval_b.totals.input_tokens.reported_responses, 1);
        assert_eq!(interval_b.totals.output_tokens.known_sum, 13);
        assert_eq!(interval_b.totals.cache_read_input_tokens.known_sum, 5);
        assert_eq!(interval_b.totals.tool_successes, 0);
        assert_eq!(interval_b.totals.tool_failures, 0);
        assert_ne!(interval_a.totals, interval_b.totals);
        assert_ne!(interval_a.totals, record.totals);
        assert_ne!(interval_b.totals, record.totals);

        let completion_metrics = done
            .turn_metrics
            .as_ref()
            .expect("root completion carries trusted metrics view");
        assert!(completion_metrics.record.response_ledger);
        assert_eq!(completion_metrics.record.record_id, record.record_id);
        assert_eq!(completion_metrics.record.intervals, record.intervals);

        let interval_a_view = harness
            .controller
            .load_turn_status(&meta.session_id, &record.record_id, Some(0))
            .await
            .expect("load interval 0 status")
            .expect("interval 0 view");
        assert_eq!(interval_a_view.record.record_id, record.record_id);
        assert_eq!(interval_a_view.record.totals.completed_responses, 1);
        assert_eq!(interval_a_view.record.totals.input_tokens.known_sum, 11);
        assert_eq!(interval_a_view.record.totals.output_tokens.known_sum, 7);
        assert_eq!(interval_a_view.total_tokens, Some(18));
        let interval_b_view = harness
            .controller
            .load_turn_status(&meta.session_id, &record.record_id, Some(1))
            .await
            .expect("load interval 1 status")
            .expect("interval 1 view");
        assert_eq!(interval_b_view.record.record_id, record.record_id);
        assert_eq!(interval_b_view.record.totals.completed_responses, 1);
        assert_eq!(interval_b_view.record.totals.input_tokens.known_sum, 23);
        assert_eq!(interval_b_view.record.totals.output_tokens.known_sum, 13);
        assert_eq!(interval_b_view.total_tokens, Some(36));
        let latest_view = harness
            .controller
            .load_turn_status(&meta.session_id, &record.record_id, None)
            .await
            .expect("load latest status")
            .expect("latest interval view");
        assert_eq!(latest_view.record.totals.completed_responses, 1);
        assert_eq!(latest_view.record.totals.input_tokens.known_sum, 23);
        assert_eq!(latest_view.total_tokens, Some(36));

        let history = harness
            .controller
            .load_session_messages(&meta.session_id)
            .await
            .expect("load committed history");
        assert_eq!(history.len(), 5);
        assert_eq!(history[0].role, Role::User);
        assert_eq!(history[0].content, "ab-start");
        assert_eq!(history[1].role, Role::Assistant);
        assert_eq!(history[1].content, "ab-first");
        assert_eq!(history[2].role, Role::System);
        assert_eq!(history[2].content, "ab-system");
        assert_injection_marker(&history[2], &system_receipt.id, &system_receipt.source_id);
        assert_eq!(history[3].role, Role::User);
        assert_eq!(history[3].content, "ab-user");
        assert_injection_marker(&history[3], &user_receipt.id, &user_receipt.source_id);
        assert_eq!(history[4].role, Role::Assistant);
        assert_eq!(history[4].content, "ab-second");
        for injected in [&history[2], &history[3]] {
            assert!(
                injected.extra.get(TURN_DISPLAY_ANCHOR_KEY).is_none(),
                "injected message must not carry any display anchor"
            );
        }

        let input_anchor = turn_display_anchor(&history[0]);
        assert_eq!(input_anchor.kind, TurnDisplayAnchorKind::ExecutionInput);
        assert_eq!(input_anchor.agent_id, target.agent_id);
        assert_eq!(input_anchor.turn_id, TurnId::new("ab-ledger"));
        assert_eq!(input_anchor.record_id, record.record_id);
        assert_eq!(input_anchor.root_record_id, record.record_id);
        assert_eq!(input_anchor.parent_record_id, None);
        assert_eq!(input_anchor.parent_agent_id, None);
        assert_eq!(input_anchor.root_reply_ordinal, None);
        assert_eq!(input_anchor.interval_index, None);

        let first_anchor = turn_display_anchor(&history[1]);
        assert_eq!(first_anchor.kind, TurnDisplayAnchorKind::FinalReply);
        assert_eq!(first_anchor.record_id, record.record_id);
        assert_eq!(first_anchor.root_record_id, record.record_id);
        assert_eq!(first_anchor.parent_record_id, None);
        assert_eq!(first_anchor.parent_agent_id, None);
        assert_eq!(first_anchor.root_reply_ordinal, None);
        assert_eq!(first_anchor.interval_index, Some(0));

        let second_anchor = turn_display_anchor(&history[4]);
        assert_eq!(second_anchor.kind, TurnDisplayAnchorKind::FinalReply);
        assert_eq!(second_anchor.record_id, record.record_id);
        assert_eq!(second_anchor.root_record_id, record.record_id);
        assert_eq!(second_anchor.root_reply_ordinal, None);
        assert_eq!(second_anchor.interval_index, Some(1));

        wait_for_no_injection_targets(&harness, &meta.session_id).await;
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn injection_queued_pop_withdraws_newest_pending_per_role() {
    within(async {
        let config = fake_config();
        let entered = Gate::new();
        let release = Gate::new();
        let responder: Respond = Arc::new({
            let entered = entered.clone();
            let release = release.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let entered = entered.clone();
                let release = release.clone();
                Box::pin(async move {
                    if index == 0 {
                        entered.open();
                        release.wait().await;
                        Ok(text_response("first"))
                    } else if request_contains(&request, "sys-keep") {
                        Ok(text_response("pop-covered"))
                    } else {
                        Ok(text_response("pop-missing"))
                    }
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut committed = harness.subscribe(&topics::TURN_INJECTION_USER_COMMITTED);
        let mut system_committed = harness.subscribe(&topics::TURN_INJECTION_SYSTEM_COMMITTED);

        harness.submit(&meta.session_id, "pop", "start").await;
        within(entered.wait()).await;
        let target = root_injection_target(&harness, &meta.session_id).await;

        let receipts = harness
            .controller
            .enqueue_injections(
                common::operation_context(),
                &target,
                vec![
                    injection_request(InjectionRole::User, "user-old", None),
                    injection_request(InjectionRole::System, "sys-keep", None),
                    injection_request(InjectionRole::User, "user-new", None),
                    injection_request(InjectionRole::System, "sys-pop", None),
                ],
            )
            .await
            .expect("enqueue batch")
            .outcome;
        assert_eq!(receipts.len(), 4);

        let pending = harness
            .controller
            .list_injections(&target)
            .await
            .expect("list pending");
        assert_eq!(
            pending
                .iter()
                .map(|entry| entry.content.as_str())
                .collect::<Vec<_>>(),
            ["sys-keep", "sys-pop", "user-old", "user-new"]
        );

        let (operation, user_pop_operation) = common::operation_context_with_id();
        let popped_user = harness
            .controller
            .pop_injection(operation, &target, InjectionRole::User)
            .await
            .expect("pop newest user");
        assert_eq!(popped_user.operation_id, user_pop_operation);
        let popped_user = popped_user.outcome.expect("newest user pending entry");
        assert_eq!(popped_user.id, receipts[2].id);
        assert_eq!(popped_user.content, "user-new");

        let (operation, system_pop_operation) = common::operation_context_with_id();
        let popped_system = harness
            .controller
            .pop_injection(operation, &target, InjectionRole::System)
            .await
            .expect("pop newest system");
        assert_eq!(popped_system.operation_id, system_pop_operation);
        let popped_system = popped_system.outcome.expect("newest system pending entry");
        assert_eq!(popped_system.id, receipts[3].id);
        assert_eq!(popped_system.content, "sys-pop");

        let pending = harness
            .controller
            .list_injections(&target)
            .await
            .expect("list after pops");
        assert_eq!(
            pending
                .iter()
                .map(|entry| entry.content.as_str())
                .collect::<Vec<_>>(),
            ["sys-keep", "user-old"]
        );

        let (operation, remaining_pop_operation) = common::operation_context_with_id();
        let remaining_user = harness
            .controller
            .pop_injection(operation, &target, InjectionRole::User)
            .await
            .expect("pop remaining user");
        assert_eq!(remaining_user.operation_id, remaining_pop_operation);
        assert_eq!(
            remaining_user
                .outcome
                .expect("remaining user pending entry")
                .id,
            receipts[0].id
        );

        let (operation, empty_pop_operation) = common::operation_context_with_id();
        let empty_pop = harness
            .controller
            .pop_injection(operation, &target, InjectionRole::User)
            .await
            .expect("pop empty user queue");
        assert_eq!(empty_pop.operation_id, empty_pop_operation);
        assert!(empty_pop.outcome.is_none());

        release.open();
        let done = Harness::next_completion(&mut completed, &TurnId::new("pop")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("pop-covered"));
        assert_eq!(provider.call_count(), 2);
        assert_system_notice(&provider.request(1), "sys-keep");
        for withdrawn in ["sys-pop", "user-old", "user-new"] {
            assert!(
                !request_contains(&provider.request(1), withdrawn),
                "withdrawn injection {withdrawn} reached the provider"
            );
        }
        assert_no_event(
            &mut committed,
            "withdrawn or system injection published user committed event",
        )
        .await;
        let system_event = next_system_committed(&mut system_committed).await;
        assert_eq!(system_event.target, target);
        assert_eq!(system_event.id, receipts[1].id);
        assert_eq!(system_event.source_id, receipts[1].source_id);
        assert_eq!(system_event.content, "sys-keep");
        assert_no_event(
            &mut system_committed,
            "withdrawn or duplicate system injection committed event",
        )
        .await;

        let history = harness
            .controller
            .load_session_messages(&meta.session_id)
            .await
            .expect("load committed history");
        assert_eq!(history.len(), 4);
        assert_eq!(history[0].content, "start");
        assert_eq!(history[1].content, "first");
        assert_eq!(history[2].role, Role::System);
        assert_eq!(history[2].content, "sys-keep");
        assert_injection_marker(&history[2], &receipts[1].id, &receipts[1].source_id);
        assert_eq!(history[3].content, "pop-covered");
        for withdrawn in ["sys-pop", "user-old", "user-new"] {
            assert!(
                history
                    .iter()
                    .all(|message| !message.content.contains(withdrawn)),
                "withdrawn injection {withdrawn} was committed"
            );
        }

        wait_for_no_injection_targets(&harness, &meta.session_id).await;
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn injection_stale_closed_target_rejects_operations_without_redirection() {
    within(async {
        let config = fake_config();
        let first_entered = Gate::new();
        let first_dropped = Gate::new();
        let second_entered = Gate::new();
        let second_release = Gate::new();
        let responder: Respond = Arc::new({
            let first_entered = first_entered.clone();
            let first_dropped = first_dropped.clone();
            let second_entered = second_entered.clone();
            let second_release = second_release.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if request_contains(&request, "second") {
                    let entered = second_entered.clone();
                    let release = second_release.clone();
                    Box::pin(async move {
                        entered.open();
                        release.wait().await;
                        Ok(text_response("second-done"))
                    })
                } else {
                    let entered = first_entered.clone();
                    let dropped = first_dropped.clone();
                    Box::pin(async move {
                        let _signal = OpenOnDrop(dropped);
                        entered.open();
                        std::future::pending::<CoreResult<LlmResponse>>().await
                    })
                }
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut injection_events = harness.subscribe(&topics::TURN_INJECTION_UPDATED);
        let mut committed = harness.subscribe(&topics::TURN_INJECTION_USER_COMMITTED);

        harness.submit(&meta.session_id, "first", "first").await;
        within(first_entered.wait()).await;
        let stale_target = root_injection_target(&harness, &meta.session_id).await;

        let enqueued = harness
            .controller
            .enqueue_injection(
                common::operation_context(),
                &stale_target,
                injection_request(InjectionRole::User, "dropped-on-close", None),
            )
            .await
            .expect("enqueue pending entry")
            .outcome;
        assert_eq!(
            harness
                .controller
                .list_injections(&stale_target)
                .await
                .expect("list before cancel")
                .len(),
            1
        );

        let cancelled = harness
            .controller
            .cancel_turn(
                common::operation_context(),
                &meta.session_id,
                Some(&TurnId::new("first")),
            )
            .await
            .expect("cancel turn")
            .outcome;
        assert!(cancelled.accepted);
        let first_done =
            Harness::next_completion(&mut completed, &TurnId::new("first")).await;
        assert_eq!(first_done.status, TurnCompletionStatus::Cancelled);
        within(first_dropped.wait()).await;

        let events =
            collect_injection_events_until_closed(&mut injection_events, &stale_target).await;
        let statuses: Vec<TurnInjectionStatus> = events.iter().map(|event| event.status).collect();
        assert_eq!(statuses.first(), Some(&TurnInjectionStatus::Opened));
        let queued_index = statuses
            .iter()
            .position(|status| *status == TurnInjectionStatus::Queued)
            .expect("queued lifecycle event");
        let failed_index = statuses
            .iter()
            .position(|status| *status == TurnInjectionStatus::Failed)
            .expect("failed pending entry event on closure");
        let closed_index = statuses
            .iter()
            .position(|status| *status == TurnInjectionStatus::Closed)
            .expect("closed target event");
        assert!(queued_index < failed_index && failed_index < closed_index);
        let failed = events
            .iter()
            .find(|event| event.status == TurnInjectionStatus::Failed)
            .expect("failed event");
        assert_eq!(failed.id.as_deref(), Some(enqueued.id.as_str()));
        assert_eq!(failed.source_id.as_deref(), Some(enqueued.source_id.as_str()));
        let closed = events
            .iter()
            .find(|event| event.status == TurnInjectionStatus::Closed)
            .expect("closed event");
        assert!(closed.id.is_none());
        assert!(closed.source_id.is_none());

        wait_for_no_injection_targets(&harness, &meta.session_id).await;
        assert_no_event(
            &mut committed,
            "failed pending injection published user committed event",
        )
        .await;

        let list_error = harness
            .controller
            .list_injections(&stale_target)
            .await
            .expect_err("closed target list must fail");
        assert!(matches!(list_error, CoreError::Config(_)));
        let enqueue_error = harness
            .controller
            .enqueue_injection(
                common::operation_context(),
                &stale_target,
                injection_request(InjectionRole::User, "late", None),
            )
            .await
            .expect_err("closed target enqueue must fail");
        assert!(matches!(enqueue_error, CoreError::Config(_)));
        let pop_error = harness
            .controller
            .pop_injection(
                common::operation_context(),
                &stale_target,
                InjectionRole::User,
            )
            .await
            .expect_err("closed target pop must fail");
        assert!(matches!(pop_error, CoreError::Config(_)));
        let remove_error = harness
            .controller
            .remove_injection(
                common::operation_context(),
                &stale_target,
                &enqueued.id,
            )
            .await
            .expect_err("closed target remove must fail");
        assert!(matches!(remove_error, CoreError::Config(_)));

        harness.submit(&meta.session_id, "second", "second").await;
        within(second_entered.wait()).await;
        let live_target = root_injection_target(&harness, &meta.session_id).await;
        assert_eq!(live_target.agent_id, stale_target.agent_id);
        assert_ne!(live_target.execution_id, stale_target.execution_id);
        assert!(
            harness
                .controller
                .list_injections(&live_target)
                .await
                .expect("list live target")
                .is_empty(),
            "stale target operations must not redirect into the new execution"
        );
        let redirected_error = harness
            .controller
            .enqueue_injection(
                common::operation_context(),
                &stale_target,
                injection_request(InjectionRole::User, "must-not-redirect", None),
            )
            .await
            .expect_err("stale target must still fail while a new execution is live");
        assert!(matches!(redirected_error, CoreError::Config(_)));
        assert!(
            harness
                .controller
                .list_injections(&live_target)
                .await
                .expect("list live target after stale enqueue")
                .is_empty()
        );

        second_release.open();
        let second_done =
            Harness::next_completion(&mut completed, &TurnId::new("second")).await;
        assert_eq!(second_done.status, TurnCompletionStatus::Completed);
        assert_eq!(second_done.final_content.as_deref(), Some("second-done"));
        wait_for_no_injection_targets(&harness, &meta.session_id).await;
        assert_no_event(
            &mut committed,
            "stale target or second turn published user committed event",
        )
        .await;

        let history = harness
            .controller
            .load_session_messages(&meta.session_id)
            .await
            .expect("load committed history");
        assert!(
            history
                .iter()
                .all(|message| !message.content.contains("dropped-on-close")
                    && !message.content.contains("must-not-redirect")),
            "failed stale-target entries must never enter history"
        );
        assert!(provider.requests().iter().all(|request| {
            !request_contains(request, "dropped-on-close")
                && !request_contains(request, "must-not-redirect")
        }));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn injection_timeout_interrupts_provider_wait_then_continues() {
    within(async {
        let config = fake_config();
        let entered = Gate::new();
        let dropped = Gate::new();
        let responder: Respond = Arc::new({
            let entered = entered.clone();
            let dropped = dropped.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if index == 0 {
                    let entered = entered.clone();
                    let dropped = dropped.clone();
                    Box::pin(async move {
                        let _signal = OpenOnDrop(dropped);
                        entered.open();
                        std::future::pending::<CoreResult<LlmResponse>>().await
                    })
                } else if request_contains(&request, "late-provider") {
                    Box::pin(async move { Ok(text_response("injected-after-timeout")) })
                } else {
                    Box::pin(async move { Ok(text_response("stale-after-interrupt")) })
                }
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut committed = harness.subscribe(&topics::TURN_INJECTION_USER_COMMITTED);
        let mut injection_events = harness.subscribe(&topics::TURN_INJECTION_UPDATED);

        harness
            .submit(&meta.session_id, "provider-timeout", "start")
            .await;
        within(entered.wait()).await;
        let target = root_injection_target(&harness, &meta.session_id).await;

        let enqueued = harness
            .controller
            .enqueue_injection(
                common::operation_context(),
                &target,
                injection_request(InjectionRole::User, "late-provider", Some(50)),
            )
            .await
            .expect("enqueue timed injection")
            .outcome;
        assert_eq!(enqueued.timeout_ms, Some(50));

        within(dropped.wait()).await;
        let done = Harness::next_completion(
            &mut completed,
            &TurnId::new("provider-timeout"),
        )
        .await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("injected-after-timeout"));
        assert_eq!(
            provider.call_count(),
            2,
            "interrupted iteration must not run a stale provider request before injection"
        );

        assert!(!request_contains(&provider.request(0), "late-provider"));
        let injected_request = provider.request(1);
        assert_eq!(injected_request.messages.len(), 2);
        assert_eq!(injected_request.messages[0].role, Role::User);
        assert_eq!(injected_request.messages[0].content, "start");
        assert_eq!(injected_request.messages[1].role, Role::User);
        assert_eq!(injected_request.messages[1].content, "late-provider");

        let events = collect_injection_events_until_closed(&mut injection_events, &target).await;
        let statuses: Vec<TurnInjectionStatus> = events.iter().map(|event| event.status).collect();
        assert_eq!(
            statuses,
            vec![
                TurnInjectionStatus::Opened,
                TurnInjectionStatus::Queued,
                TurnInjectionStatus::Interrupting,
                TurnInjectionStatus::Inserting,
                TurnInjectionStatus::Inserted,
                TurnInjectionStatus::Closed,
            ],
            "provider timeout must interrupt, immediately insert, then close on the final answer"
        );
        for event in &events[1..5] {
            assert_eq!(event.id.as_deref(), Some(enqueued.id.as_str()));
            assert_eq!(event.source_id.as_deref(), Some(enqueued.source_id.as_str()));
        }
        assert!(events[0].id.is_none() && events[0].source_id.is_none());
        assert!(events[5].id.is_none() && events[5].source_id.is_none());

        let committed_event = next_user_committed(&mut committed).await;
        assert_eq!(committed_event.target, target);
        assert_eq!(committed_event.id, enqueued.id);
        assert_eq!(committed_event.source_id, enqueued.source_id);
        assert_eq!(committed_event.content, "late-provider");
        assert_no_event(&mut committed, "duplicate user injection committed event").await;

        let history = harness
            .controller
            .load_session_messages(&meta.session_id)
            .await
            .expect("load committed history");
        assert_eq!(history.len(), 3);
        assert_eq!(history[0].role, Role::User);
        assert_eq!(history[0].content, "start");
        assert_eq!(history[1].role, Role::User);
        assert_eq!(history[1].content, "late-provider");
        assert_injection_marker(&history[1], &enqueued.id, &enqueued.source_id);
        assert_eq!(history[2].role, Role::Assistant);
        assert_eq!(history[2].content, "injected-after-timeout");
        assert!(history
            .iter()
            .all(|message| message.content != "stale-after-interrupt"));

        wait_for_no_injection_targets(&harness, &meta.session_id).await;
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn injection_timeout_interrupts_dispatched_tool_and_settles_unknown() {
    within(async {
        let config = fake_config();
        let responder: Respond = Arc::new(
            |_scope: Scope,
             request: LlmRequest,
             index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if index == 0 {
                    Box::pin(async move {
                        Ok(tool_response(
                            "calling tool",
                            vec![tool_call("call-slow", "slow-tool", &[])],
                        ))
                    })
                } else if request_contains(&request, "late-tool") {
                    Box::pin(async move { Ok(text_response("tool-injected-done")) })
                } else {
                    Box::pin(async move { Ok(text_response("stale-after-tool-interrupt")) })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let started = Gate::new();
        let dropped = Gate::new();
        let executor = FakeExecutor::new(Arc::new({
            let started = started.clone();
            let dropped = dropped.clone();
            move |_scope: Scope,
                  _batch_id: String,
                  _calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let started = started.clone();
                let dropped = dropped.clone();
                Box::pin(async move {
                    let _signal = OpenOnDrop(dropped);
                    started.open();
                    std::future::pending::<CoreResult<Vec<ToolCallResult>>>().await
                })
            }
        }));
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn ToolExecutor>(as_executor(executor))
                    .expect("tool executor service");
            }
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut committed = harness.subscribe(&topics::TURN_INJECTION_USER_COMMITTED);
        let mut injection_events = harness.subscribe(&topics::TURN_INJECTION_UPDATED);

        harness
            .submit(&meta.session_id, "tool-timeout", "start")
            .await;
        within(started.wait()).await;
        let target = root_injection_target(&harness, &meta.session_id).await;

        let enqueued = harness
            .controller
            .enqueue_injection(
                common::operation_context(),
                &target,
                injection_request(InjectionRole::User, "late-tool", Some(50)),
            )
            .await
            .expect("enqueue timed injection")
            .outcome;

        within(dropped.wait()).await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("tool-timeout")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("tool-injected-done"));
        assert_eq!(
            provider.call_count(),
            2,
            "interrupted tool iteration must not run a stale provider request before injection"
        );

        let next_request = provider.request(1);
        assert_eq!(next_request.messages.len(), 4);
        let tool_index = next_request
            .messages
            .iter()
            .position(|message| {
                message.role == Role::Tool
                    && message.tool_call_id.as_deref() == Some("call-slow")
            })
            .expect("interrupted tool batch must settle a paired unknown result");
        let unknown_result = &next_request.messages[tool_index];
        assert_eq!(
            unknown_result.extra.get(TOOL_RESULT_OUTCOME_KEY),
            Some(&serde_json::json!(TOOL_RESULT_OUTCOME_UNKNOWN))
        );
        assert_eq!(
            unknown_result.extra.get(TOOL_RESULT_IS_ERROR_KEY),
            Some(&serde_json::json!(true))
        );
        assert!(next_request.messages.iter().any(|message| {
            message.role == Role::Assistant
                && message
                    .tool_calls
                    .iter()
                    .any(|call| call.id == "call-slow")
        }));
        assert_user_injection_message(&next_request, "late-tool");
        let injection_index = next_request
            .messages
            .iter()
            .position(|message| message.content == "late-tool")
            .expect("first next request must include the committed user injection");
        assert!(tool_index < injection_index);

        let events = collect_injection_events_until_closed(&mut injection_events, &target).await;
        let statuses: Vec<TurnInjectionStatus> = events.iter().map(|event| event.status).collect();
        assert_eq!(
            statuses,
            vec![
                TurnInjectionStatus::Opened,
                TurnInjectionStatus::Queued,
                TurnInjectionStatus::Interrupting,
                TurnInjectionStatus::Inserting,
                TurnInjectionStatus::Inserted,
                TurnInjectionStatus::Closed,
            ],
            "tool timeout must interrupt, immediately insert, then close on the final answer"
        );
        for event in &events[1..5] {
            assert_eq!(event.id.as_deref(), Some(enqueued.id.as_str()));
            assert_eq!(event.source_id.as_deref(), Some(enqueued.source_id.as_str()));
        }
        assert!(events[0].id.is_none() && events[0].source_id.is_none());
        assert!(events[5].id.is_none() && events[5].source_id.is_none());

        let committed_event = next_user_committed(&mut committed).await;
        assert_eq!(committed_event.target, target);
        assert_eq!(committed_event.id, enqueued.id);
        assert_eq!(committed_event.source_id, enqueued.source_id);
        assert_eq!(committed_event.content, "late-tool");
        assert_no_event(&mut committed, "duplicate user injection committed event").await;

        let history = harness
            .controller
            .load_session_messages(&meta.session_id)
            .await
            .expect("load committed history");
        assert_eq!(history.len(), 5);
        assert_eq!(history[0].role, Role::User);
        assert_eq!(history[0].content, "start");
        assert_eq!(history[1].role, Role::Assistant);
        assert!(history[1]
            .tool_calls
            .iter()
            .any(|call| call.id == "call-slow"));
        assert_eq!(history[2].role, Role::Tool);
        assert_eq!(history[2].tool_call_id.as_deref(), Some("call-slow"));
        assert_eq!(
            history[2].extra.get(TOOL_RESULT_OUTCOME_KEY),
            Some(&serde_json::json!(TOOL_RESULT_OUTCOME_UNKNOWN))
        );
        assert_eq!(history[3].role, Role::User);
        assert_eq!(history[3].content, "late-tool");
        assert_injection_marker(&history[3], &enqueued.id, &enqueued.source_id);
        assert_eq!(history[4].role, Role::Assistant);
        assert_eq!(history[4].content, "tool-injected-done");
        assert!(history
            .iter()
            .all(|message| message.content != "stale-after-tool-interrupt"));

        wait_for_no_injection_targets(&harness, &meta.session_id).await;
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn injection_child_and_root_targets_are_isolated() {
    within(async {
        let config = fake_config();
        let child_entered = Gate::new();
        let child_release = Gate::new();
        let responder: Respond = Arc::new({
            let child_entered = child_entered.clone();
            let child_release = child_release.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let last_user = request
                    .messages
                    .iter()
                    .rev()
                    .find(|message| message.role == Role::User)
                    .map(|message| message.content.clone())
                    .unwrap_or_default();
                if last_user == "child-only-injection" {
                    Box::pin(async move { Ok(text_response("child answered injection")) })
                } else if last_user == "root-only-injection" {
                    Box::pin(async move { Ok(text_response("root answered injection")) })
                } else if last_user == "child task" {
                    let entered = child_entered.clone();
                    let release = child_release.clone();
                    Box::pin(async move {
                        entered.open();
                        release.wait().await;
                        Ok(text_response("child answer"))
                    })
                } else if request.messages.iter().any(|message| message.role == Role::Tool) {
                    Box::pin(async move { Ok(text_response("root done")) })
                } else if last_user == "parent task" {
                    Box::pin(async move {
                        Ok(tool_response(
                            "delegate",
                            vec![tool_call("spawn-child", "delegate", &[])],
                        ))
                    })
                } else {
                    Box::pin(async move { Ok(text_response("unexpected request")) })
                }
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let outcomes: Arc<Mutex<Vec<CoreResult<SubagentResult>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let executor = FakeExecutor::new(Arc::new({
            let outcomes = Arc::clone(&outcomes);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let outcomes = Arc::clone(&outcomes);
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("subagent spawner service");
                    let outcome = spawner
                        .run_subagent(
                            &scope,
                            None,
                            subagent_spec("Injection Isolation Child", "child task", ContextMode::Isolated),
                        )
                        .await;
                    outcomes.lock().unwrap().push(outcome);
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn ToolExecutor>(as_executor(executor))
                    .expect("tool executor service");
            }
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut spawned = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);
        let mut committed = harness.subscribe(&topics::TURN_INJECTION_USER_COMMITTED);

        harness
            .submit(&meta.session_id, "isolation", "parent task")
            .await;
        within(child_entered.wait()).await;
        let spawned_event = within(spawned.recv())
            .await
            .expect("subagent spawned event")
            .payload;
        let targets = wait_for_injection_targets(&harness, &meta.session_id, 2).await;
        let root_agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let root_target = targets
            .iter()
            .find(|target| target.agent_id == root_agent_id)
            .cloned()
            .expect("root injection target");
        let child_target = targets
            .iter()
            .find(|target| target.agent_id == spawned_event.child_agent_id)
            .cloned()
            .expect("child injection target");
        assert_eq!(root_target.session_id, meta.session_id);
        assert_eq!(child_target.session_id, meta.session_id);
        assert_ne!(root_target.agent_id, child_target.agent_id);
        assert_ne!(root_target.execution_id, child_target.execution_id);
        assert!(!root_target.execution_id.is_empty());
        assert!(!child_target.execution_id.is_empty());

        let root_receipt = harness
            .controller
            .enqueue_injection(
                common::operation_context(),
                &root_target,
                injection_request(InjectionRole::User, "root-only-injection", None),
            )
            .await
            .expect("enqueue root injection")
            .outcome;
        let child_receipt = harness
            .controller
            .enqueue_injection(
                common::operation_context(),
                &child_target,
                injection_request(InjectionRole::User, "child-only-injection", None),
            )
            .await
            .expect("enqueue child injection")
            .outcome;
        let root_pending = harness
            .controller
            .list_injections(&root_target)
            .await
            .expect("list root pending");
        assert_eq!(root_pending.len(), 1);
        assert_eq!(root_pending[0].id, root_receipt.id);
        let child_pending = harness
            .controller
            .list_injections(&child_target)
            .await
            .expect("list child pending");
        assert_eq!(child_pending.len(), 1);
        assert_eq!(child_pending[0].id, child_receipt.id);

        child_release.open();
        let done = Harness::next_completion(&mut completed, &TurnId::new("isolation")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("root answered injection"));
        {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 1);
            let child = outcomes[0]
                .as_ref()
                .expect("child execution must succeed");
            assert_eq!(child.status, TurnCompletionStatus::Completed);
            assert_eq!(child.output, "child answered injection");
            assert_eq!(child.child_agent_id, child_target.agent_id);
        }

        let requests = provider.requests();
        let child_injected: Vec<&LlmRequest> = requests
            .iter()
            .filter(|request| request_contains(request, "child-only-injection"))
            .collect();
        assert_eq!(child_injected.len(), 1);
        assert!(!request_contains(child_injected[0], "root-only-injection"));
        assert_user_injection_message(child_injected[0], "child-only-injection");
        let root_injected: Vec<&LlmRequest> = requests
            .iter()
            .filter(|request| request_contains(request, "root-only-injection"))
            .collect();
        assert_eq!(root_injected.len(), 1);
        assert!(!request_contains(root_injected[0], "child-only-injection"));
        assert_user_injection_message(root_injected[0], "root-only-injection");
        assert!(requests.iter().any(|request| {
            request
                .messages
                .iter()
                .rev()
                .find(|message| message.role == Role::User)
                .is_some_and(|message| message.content == "child task")
                && !request_contains(request, "root-only-injection")
                && !request_contains(request, "child-only-injection")
        }));

        let committed_events = [
            next_user_committed(&mut committed).await,
            next_user_committed(&mut committed).await,
        ];
        assert_no_event(&mut committed, "unexpected user injection committed event").await;
        let child_event = committed_events
            .iter()
            .find(|event| &event.target == &child_target)
            .expect("child user injection committed event");
        assert_eq!(child_event.id, child_receipt.id);
        assert_eq!(child_event.source_id, child_receipt.source_id);
        assert_eq!(child_event.content, "child-only-injection");
        let root_event = committed_events
            .iter()
            .find(|event| &event.target == &root_target)
            .expect("root user injection committed event");
        assert_eq!(root_event.id, root_receipt.id);
        assert_eq!(root_event.source_id, root_receipt.source_id);
        assert_eq!(root_event.content, "root-only-injection");

        let root_history = harness
            .controller
            .load_session_messages(&meta.session_id)
            .await
            .expect("load root history");
        let injected = root_history
            .iter()
            .find(|message| message.content == "root-only-injection")
            .expect("root injection persisted");
        assert_eq!(injected.role, Role::User);
        assert_injection_marker(injected, &root_receipt.id, &root_receipt.source_id);
        assert!(root_history
            .iter()
            .all(|message| !message.content.contains("child-only-injection")));

        wait_for_no_injection_targets(&harness, &meta.session_id).await;
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn committed_child_injections_are_captured_for_active_inspection() {
    within(async {
        let config = fake_config();
        let first_entered = Gate::new();
        let first_release = Gate::new();
        let second_entered = Gate::new();
        let second_release = Gate::new();
        let responder: Respond = Arc::new({
            let first_entered = first_entered.clone();
            let first_release = first_release.clone();
            let second_entered = second_entered.clone();
            let second_release = second_release.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let first_entered = first_entered.clone();
                let first_release = first_release.clone();
                let second_entered = second_entered.clone();
                let second_release = second_release.clone();
                Box::pin(async move {
                    if request_contains(&request, "child system")
                        && request_contains(&request, "child user")
                    {
                        second_entered.open();
                        second_release.wait().await;
                        Ok(text_response("child final"))
                    } else if request
                        .messages
                        .iter()
                        .rev()
                        .find(|message| message.role == Role::User)
                        .is_some_and(|message| message.content == "child task")
                    {
                        first_entered.open();
                        first_release.wait().await;
                        Ok(text_response("child first"))
                    } else if request
                        .messages
                        .iter()
                        .any(|message| message.role == Role::Tool)
                    {
                        Ok(text_response("root done"))
                    } else if request
                        .messages
                        .iter()
                        .rev()
                        .find(|message| message.role == Role::User)
                        .is_some_and(|message| message.content == "parent task")
                    {
                        Ok(tool_response(
                            "delegate",
                            vec![tool_call("spawn-child", "delegate", &[])],
                        ))
                    } else {
                        Ok(text_response("unexpected request"))
                    }
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let outcomes: Arc<Mutex<Vec<CoreResult<SubagentResult>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let executor = FakeExecutor::new(Arc::new({
            let outcomes = Arc::clone(&outcomes);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let outcomes = Arc::clone(&outcomes);
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("subagent spawner service");
                    let outcome = spawner
                        .run_subagent(
                            &scope,
                            None,
                            subagent_spec("Injection Inspection Child", "child task", ContextMode::Isolated),
                        )
                        .await;
                    outcomes.lock().unwrap().push(outcome);
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn ToolExecutor>(as_executor(executor))
                    .expect("tool executor service");
            }
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut spawned = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);

        harness
            .submit(&meta.session_id, "child-capture", "parent task")
            .await;
        within(first_entered.wait()).await;
        let spawned_event = within(spawned.recv())
            .await
            .expect("subagent spawned event")
            .payload;
        let targets = wait_for_injection_targets(&harness, &meta.session_id, 2).await;
        let child_target = targets
            .iter()
            .find(|target| target.agent_id == spawned_event.child_agent_id)
            .cloned()
            .expect("child injection target");
        let admitted = harness
            .controller
            .enqueue_injections(
                common::operation_context(),
                &child_target,
                vec![
                    injection_request(InjectionRole::User, "child user", None),
                    injection_request(InjectionRole::System, "child system", None),
                ],
            )
            .await
            .expect("enqueue child injections")
            .outcome;
        assert_eq!(admitted.len(), 2);

        first_release.open();
        within(second_entered.wait()).await;
        let active_view = within(
            harness
                .controller
                .inspect_subagent(&meta.session_id, &spawned_event.child_agent_id),
        )
        .await
        .expect("active child inspection completes")
        .expect("active child exists");
        assert!(active_view.summary.running);
        let live_messages: Vec<_> = active_view
            .live
            .iter()
            .filter_map(|activity| match activity {
                SubagentActivity::Message(message) => Some(message),
                _ => None,
            })
            .collect();
        let live_contents: Vec<&str> = live_messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(
            live_contents,
            vec!["child task", "child first", "child system", "child user"],
            "active child capture must contain committed ordinary injections after the preceding reply"
        );
        assert_eq!(live_messages[2].role, Role::System);
        assert_eq!(live_messages[3].role, Role::User);
        assert!(live_messages[2].anchor.is_none());
        assert!(live_messages[3].anchor.is_none());

        second_release.open();
        let done = Harness::next_completion(&mut completed, &TurnId::new("child-capture")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("root done"));
        {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 1);
            assert_eq!(
                outcomes[0]
                    .as_ref()
                    .expect("child execution succeeds")
                    .output,
                "child final"
            );
        }
        wait_for_no_injection_targets(&harness, &meta.session_id).await;
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn disabled_injection_refuses_new_requests_preserves_pending_and_reenables() {
    within(async {
        let config = fake_config();
        let first_started = Gate::new();
        let first_release = Gate::new();
        let responder: Respond = Arc::new({
            let first_started = first_started.clone();
            let first_release = first_release.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let first_started = first_started.clone();
                let first_release = first_release.clone();
                Box::pin(async move {
                    if index == 0 {
                        first_started.open();
                        first_release.wait().await;
                        Ok(text_response("first"))
                    } else {
                        let before = request_contains(&request, "accepted before disable");
                        let after = request_contains(&request, "accepted after reenable");
                        Ok(text_response(if before && after {
                            "delivered"
                        } else {
                            "missing"
                        }))
                    }
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "inject-disabled", "work")
            .await;
        within(first_started.wait()).await;
        let target = root_injection_target(&harness, &meta.session_id).await;

        let before = harness
            .controller
            .enqueue_injection(
                operation_context(),
                &target,
                injection_request(InjectionRole::User, "accepted before disable", None),
            )
            .await
            .expect("enabled ordinary injection")
            .outcome;

        let mut disabled = config.clone();
        disabled.enable_injection = false;
        let reload = harness
            .config_source
            .propose_reload(&harness.root, config_document(&disabled))
            .await
            .expect("valid injection toggle reload");
        assert_eq!(reload.status, ConfigReloadStatus::Applied);

        assert!(matches!(
            harness
                .controller
                .enqueue_injection(
                    operation_context(),
                    &target,
                    injection_request(InjectionRole::User, "rejected single", None),
                )
                .await,
            Err(CoreError::Config(_))
        ));
        assert!(matches!(
            harness
                .controller
                .enqueue_injections(
                    operation_context(),
                    &target,
                    vec![
                        injection_request(InjectionRole::User, "rejected batch user", None),
                        injection_request(InjectionRole::System, "rejected batch system", None),
                    ],
                )
                .await,
            Err(CoreError::Config(_))
        ));
        assert_eq!(
            harness
                .controller
                .list_injections(&target)
                .await
                .expect("pending injection remains inspectable while disabled"),
            vec![before.clone()],
            "disabled admission must preserve accepted pending entries"
        );

        let reload = harness
            .config_source
            .propose_reload(&harness.root, config_document(&config))
            .await
            .expect("valid injection re-enable reload");
        assert_eq!(reload.status, ConfigReloadStatus::Applied);
        let after = harness
            .controller
            .enqueue_injection(
                operation_context(),
                &target,
                injection_request(InjectionRole::User, "accepted after reenable", None),
            )
            .await
            .expect("re-enabled ordinary injection")
            .outcome;
        assert_eq!(
            harness
                .controller
                .list_injections(&target)
                .await
                .expect("list injections after re-enable"),
            vec![before, after]
        );

        first_release.open();
        let done = Harness::next_completion(&mut completed, &TurnId::new("inject-disabled")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("delivered"));
        assert!(
            provider.request(1).messages.iter().all(|message| {
                message.content != "rejected single"
                    && message.content != "rejected batch user"
                    && message.content != "rejected batch system"
            }),
            "rejected injection requests must never reach a prompt"
        );
        harness.stop().await;
    })
    .await;
}
