use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::*;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

struct NoopWake;

impl Wake for NoopWake {
    fn wake(self: Arc<Self>) {}
}

fn poll_ready<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(NoopWake));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    match Future::poll(future.as_mut(), &mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("mock operation must complete on the first poll"),
    }
}

fn tool_call(id: &str) -> ToolCallRequest {
    ToolCallRequest {
        id: id.to_string(),
        name: "inspect".to_string(),
        arguments: Map::new(),
    }
}

fn success_result(call_id: &str, timestamp_ms: u64) -> DialogMessage {
    DialogMessage::tool_result(
        &ToolCallResult {
            call_id: call_id.to_string(),
            name: "inspect".to_string(),
            output: "done".to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        },
        timestamp_ms,
    )
}

fn valid_pair(call_id: &str) -> Vec<DialogMessage> {
    vec![
        DialogMessage::assistant("invoke", vec![tool_call(call_id)], 1),
        DialogMessage::tool_outcome_unknown(call_id.to_string(), 2),
    ]
}

#[test]
fn unknown_tool_outcome_is_explicit_and_roundtrips() {
    assert_eq!(TOOL_RESULT_OUTCOME_KEY, "tool_result_outcome");
    assert_eq!(TOOL_RESULT_OUTCOME_UNKNOWN, "outcome_unknown");

    let mut message = DialogMessage::tool_outcome_unknown("private-call-id".to_string(), 42);
    message.extra.insert("opaque_extension".to_string(), json!({"trace": [1, "x"]}));
    assert_eq!(message.role, Role::Tool);
    assert_eq!(message.tool_call_id.as_deref(), Some("private-call-id"));
    assert!(message.tool_calls.is_empty());
    assert_eq!(message.timestamp_ms, 42);
    assert_eq!(
        message.content,
        "No tool outcome was observed; side effects may have occurred."
    );
    assert!(!message.content.contains("private-call-id"));
    assert_eq!(message.extra.get(TOOL_RESULT_IS_ERROR_KEY), Some(&Value::Bool(true)));
    assert_eq!(
        message.extra.get(TOOL_RESULT_OUTCOME_KEY),
        Some(&Value::String(TOOL_RESULT_OUTCOME_UNKNOWN.to_string()))
    );

    let encoded = serde_json::to_value(&message).expect("serialize unknown tool outcome");
    assert_eq!(encoded["extra"][TOOL_RESULT_IS_ERROR_KEY], json!(true));
    assert_eq!(
        encoded["extra"][TOOL_RESULT_OUTCOME_KEY],
        json!(TOOL_RESULT_OUTCOME_UNKNOWN)
    );
    assert_eq!(
        serde_json::from_value::<DialogMessage>(encoded).expect("deserialize unknown tool outcome"),
        message
    );
}

#[test]
fn active_tool_history_start_keeps_multiple_batches_after_latest_user() {
    let mut history = vec![DialogMessage::user("request", 0)];
    history.extend(valid_pair("first"));
    history.extend(valid_pair("second"));

    validate_tool_history(&history).expect("all batches are paired");
    assert_eq!(active_tool_history_start(&history), 1);
}

#[test]
fn active_tool_history_start_is_zero_without_a_settlement_boundary() {
    let history = valid_pair("call-without-user");

    assert_eq!(active_tool_history_start(&history), 0);
}

#[test]
fn active_tool_history_start_uses_new_user_as_abort_boundary() {
    let mut history = valid_pair("previous");
    history.push(DialogMessage::user("new request", 3));
    history.extend(valid_pair("current"));

    validate_tool_history(&history).expect("complete batches around the user message");
    assert_eq!(active_tool_history_start(&history), 3);
}

#[test]
fn active_tool_history_start_settles_at_final_assistant() {
    let mut history = valid_pair("call");
    history.push(DialogMessage::assistant("finished", Vec::new(), 3));

    validate_tool_history(&history).expect("paired batch followed by final assistant");
    assert_eq!(active_tool_history_start(&history), history.len());
}

#[test]
fn active_tool_history_start_does_not_validate_tool_pairing() {
    let paired = valid_pair("paired");
    validate_tool_history(&paired).expect("paired history is valid");
    assert_eq!(active_tool_history_start(&paired), 0);

    let unpaired = vec![DialogMessage::assistant(
        "unfinished call",
        vec![tool_call("unpaired")],
        1,
    )];
    assert!(validate_tool_history(&unpaired).is_err());
    assert_eq!(active_tool_history_start(&unpaired), 0);
}

#[test]
fn history_helpers_accept_ordered_batches_and_strip_only_the_active_batch() {
    let mut old_assistant = DialogMessage::assistant(
        "older batch",
        vec![tool_call("reused"), tool_call("older-second")],
        1,
    );
    old_assistant
        .extra
        .insert("opaque_assistant".to_string(), json!({"kept": true}));
    let mut old_unknown = DialogMessage::tool_outcome_unknown("reused".to_string(), 2);
    old_unknown
        .extra
        .insert("opaque_result".to_string(), json!(["kept", 7]));
    let mut old_success = success_result("older-second", 3);
    old_success
        .extra
        .insert("result_extension".to_string(), json!("untouched"));
    let mut user = DialogMessage::user("continue", 4);
    user.extra.insert("opaque_user".to_string(), json!({"x": 1}));
    let mut active = DialogMessage::assistant(
        "current batch",
        vec![tool_call("reused"), tool_call("active-second")],
        5,
    );
    active
        .extra
        .insert("opaque_active".to_string(), json!({"retained_only_if_not_stripped": true}));
    let history = vec![old_assistant, old_unknown, old_success, user, active];

    validate_tool_history(&history[..4]).expect("complete ordered history with unknown result");
    let unchanged = child_history_prefix(&history[..4], None).expect("validate full prefix");
    assert_eq!(unchanged, &history[..4]);
    assert!(std::ptr::eq(unchanged.as_ptr(), history.as_ptr()));

    let active_ids = vec!["reused".to_string(), "active-second".to_string()];
    let prefix = child_history_prefix(&history, Some(&active_ids)).expect("strip trailing batch");
    assert_eq!(prefix, &history[..4]);
    assert!(std::ptr::eq(prefix.as_ptr(), history.as_ptr()));
    assert_eq!(prefix[0].extra["opaque_assistant"], json!({"kept": true}));
    assert_eq!(prefix[1].extra["opaque_result"], json!(["kept", 7]));
    assert_eq!(prefix[2].extra["result_extension"], json!("untouched"));
    assert_eq!(prefix[3].extra["opaque_user"], json!({"x": 1}));

    assert!(child_history_prefix(
        &history,
        Some(&["active-second".to_string(), "reused".to_string()])
    )
    .is_err());
    assert!(child_history_prefix(&history, Some(&["reused".to_string()])).is_err());
}

#[test]
fn history_validation_rejects_malformed_pairs_and_outcome_markers() {
    validate_tool_history(&valid_pair("call-1")).expect("valid unknown-outcome pair");

    let mut wrong_value = DialogMessage::tool_outcome_unknown("call-1".to_string(), 2);
    wrong_value
        .extra
        .insert(TOOL_RESULT_OUTCOME_KEY.to_string(), json!("other"));
    assert!(validate_tool_history(&[
        DialogMessage::assistant("invoke", vec![tool_call("call-1")], 1),
        wrong_value,
    ])
    .is_err());

    let mut non_string_value = DialogMessage::tool_outcome_unknown("call-1".to_string(), 2);
    non_string_value
        .extra
        .insert(TOOL_RESULT_OUTCOME_KEY.to_string(), json!(true));
    assert!(validate_tool_history(&[
        DialogMessage::assistant("invoke", vec![tool_call("call-1")], 1),
        non_string_value,
    ])
    .is_err());

    let mut missing_error = DialogMessage::tool_outcome_unknown("call-1".to_string(), 2);
    missing_error.extra.remove(TOOL_RESULT_IS_ERROR_KEY);
    assert!(validate_tool_history(&[
        DialogMessage::assistant("invoke", vec![tool_call("call-1")], 1),
        missing_error,
    ])
    .is_err());

    let mut success_outcome = DialogMessage::tool_outcome_unknown("call-1".to_string(), 2);
    success_outcome
        .extra
        .insert(TOOL_RESULT_IS_ERROR_KEY.to_string(), json!(false));
    assert!(validate_tool_history(&[
        DialogMessage::assistant("invoke", vec![tool_call("call-1")], 1),
        success_outcome,
    ])
    .is_err());

    let mut malformed_error = success_result("call-1", 2);
    malformed_error
        .extra
        .insert(TOOL_RESULT_IS_ERROR_KEY.to_string(), json!("true"));
    assert!(validate_tool_history(&[
        DialogMessage::assistant("invoke", vec![tool_call("call-1")], 1),
        malformed_error,
    ])
    .is_err());

    let mut result_with_calls = DialogMessage::tool_outcome_unknown("call-1".to_string(), 2);
    result_with_calls.tool_calls.push(tool_call("nested"));
    assert!(validate_tool_history(&[
        DialogMessage::assistant("invoke", vec![tool_call("call-1")], 1),
        result_with_calls,
    ])
    .is_err());

    let mut marker_on_user = DialogMessage::user("bad marker role", 1);
    marker_on_user.extra.insert(
        TOOL_RESULT_OUTCOME_KEY.to_string(),
        json!(TOOL_RESULT_OUTCOME_UNKNOWN),
    );
    assert!(validate_tool_history(&[marker_on_user]).is_err());

    let malformed_call = DialogMessage::assistant("empty", vec![tool_call("")], 1);
    assert!(validate_tool_history(&[malformed_call]).is_err());
    let duplicate_calls = DialogMessage::assistant(
        "duplicate",
        vec![tool_call("private-call-id"), tool_call("private-call-id")],
        1,
    );
    let error = validate_tool_history(&[duplicate_calls]).expect_err("duplicate IDs fail closed");
    assert!(!error.contains("private-call-id"), "diagnostics must not expose call IDs");
    assert!(validate_tool_history(&[success_result("orphan", 1)]).is_err());
    assert!(validate_tool_history(&[
        DialogMessage::assistant("missing", vec![tool_call("missing")], 1)
    ])
    .is_err());
}

struct LegacyLease {
    session_id: SessionId,
    messages: Mutex<BTreeMap<String, Vec<DialogMessage>>>,
    fork_calls: Mutex<usize>,
    load_calls: Mutex<usize>,
}

impl LegacyLease {
    fn new() -> Self {
        Self {
            session_id: SessionId::new("session-legacy"),
            messages: Mutex::new(BTreeMap::new()),
            fork_calls: Mutex::new(0),
            load_calls: Mutex::new(0),
        }
    }

    fn set_history(&self, agent: &AgentId, messages: Vec<DialogMessage>) {
        self.messages
            .lock()
            .expect("history lock")
            .insert(agent.0.clone(), messages);
    }

    fn history(&self, agent: &AgentId) -> Vec<DialogMessage> {
        self.messages
            .lock()
            .expect("history lock")
            .get(&agent.0)
            .cloned()
            .unwrap_or_default()
    }

    fn fork_count(&self) -> usize {
        *self.fork_calls.lock().expect("fork-count lock")
    }

    fn load_count(&self) -> usize {
        *self.load_calls.lock().expect("load-count lock")
    }
}

#[async_trait]
impl SessionLease for LegacyLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn append_message(&self, agent_id: &AgentId, message: DialogMessage) -> CoreResult<()> {
        self.messages
            .lock()
            .expect("history lock")
            .entry(agent_id.0.clone())
            .or_default()
            .push(message);
        Ok(())
    }

    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        *self.load_calls.lock().expect("load-count lock") += 1;
        Ok(self.history(agent_id))
    }

    async fn fork_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()> {
        *self.fork_calls.lock().expect("fork-count lock") += 1;
        let snapshot = self.history(source_agent);
        self.set_history(target_agent, snapshot);
        Ok(())
    }

    async fn release(&self) -> CoreResult<()> {
        Ok(())
    }
}

#[test]
fn legacy_lease_default_validates_none_and_rejects_some_without_mutation() {
    let lease = LegacyLease::new();
    let source = AgentId::new("source");
    let target = AgentId::new("target");
    let complete_history = vec![
        DialogMessage::assistant("invoke", vec![tool_call("call-1")], 1),
        success_result("call-1", 2),
    ];
    lease.set_history(&source, complete_history.clone());
    let existing_target = vec![DialogMessage::user("existing", 9)];
    lease.set_history(&target, existing_target.clone());

    poll_ready(lease.fork_child_messages(&source, &target, None))
        .expect("default None validates and delegates exact fork");
    assert_eq!(lease.history(&target), complete_history);
    assert_eq!(lease.fork_count(), 1);
    assert_eq!(lease.load_count(), 1);

    let malformed_history = vec![DialogMessage::assistant(
        "unfinished",
        vec![tool_call("missing-result")],
        10,
    )];
    lease.set_history(&source, malformed_history);
    lease.set_history(&target, existing_target.clone());
    assert!(poll_ready(lease.fork_child_messages(&source, &target, None)).is_err());
    assert_eq!(lease.history(&target), existing_target);
    assert_eq!(lease.fork_count(), 1, "malformed history must fail before fork_messages");
    assert_eq!(lease.load_count(), 2);

    let active_ids: Arc<[String]> = Arc::from(vec!["missing-result".to_string()]);
    let error = poll_ready(lease.fork_child_messages(&source, &target, Some(active_ids)))
        .expect_err("legacy default must reject active-batch forks");
    assert!(matches!(error, CoreError::External { .. }));
    assert_eq!(lease.history(&target), existing_target);
    assert_eq!(lease.fork_count(), 1, "Some must not silently exact-fork");
    assert_eq!(lease.load_count(), 2, "Some must fail before loading history");

    lease.set_history(&source, complete_history);
    let before_self_fork = lease.history(&source);
    let error = poll_ready(lease.fork_child_messages(&source, &source, None))
        .expect_err("child-only forks must reject the source as their own target");
    assert!(matches!(
        error,
        CoreError::External { extension, message }
            if extension == "rcode-protocol"
                && message.contains("source and target agents must differ")
    ));
    assert_eq!(lease.history(&source), before_self_fork);
    assert_eq!(lease.load_count(), 2, "self-target must fail before load_messages");
    assert_eq!(lease.fork_count(), 1, "self-target must fail before fork_messages");
}

#[test]
fn history_helpers_reject_mismatches_and_malformed_active_prefixes() {
    let mut legacy_result = success_result("legacy", 2);
    legacy_result.extra.remove(TOOL_RESULT_IS_ERROR_KEY);
    validate_tool_history(&[
        DialogMessage::assistant("legacy call", vec![tool_call("legacy")], 1),
        legacy_result,
    ])
    .expect("legacy absence of the error marker remains success");

    let out_of_order = vec![
        DialogMessage::assistant(
            "batch",
            vec![tool_call("first"), tool_call("second")],
            1,
        ),
        success_result("second", 2),
        success_result("first", 3),
    ];
    assert!(validate_tool_history(&out_of_order).is_err());

    let mut non_assistant_call = DialogMessage::user("bad call role", 1);
    non_assistant_call.tool_calls.push(tool_call("call"));
    assert!(validate_tool_history(&[non_assistant_call]).is_err());

    let empty: [DialogMessage; 0] = [];
    assert!(child_history_prefix(&empty, Some(&["call".to_string()])).is_err());
    assert!(child_history_prefix(&empty, Some(&[])).is_err());

    let no_calls = vec![DialogMessage::assistant("answer", Vec::new(), 1)];
    assert!(child_history_prefix(&no_calls, Some(&["call".to_string()])).is_err());

    let mut active_with_marker =
        DialogMessage::assistant("active", vec![tool_call("call")], 1);
    active_with_marker.extra.insert(
        TOOL_RESULT_OUTCOME_KEY.to_string(),
        json!(TOOL_RESULT_OUTCOME_UNKNOWN),
    );
    assert!(child_history_prefix(&[active_with_marker], Some(&["call".to_string()])).is_err());

    let duplicate_active = vec![DialogMessage::assistant(
        "duplicate active IDs",
        vec![tool_call("call"), tool_call("call")],
        1,
    )];
    assert!(child_history_prefix(&duplicate_active, Some(&["call".to_string()])).is_err());

    let invalid_prefix = vec![
        success_result("orphan", 1),
        DialogMessage::assistant("active", vec![tool_call("call")], 2),
    ];
    assert!(child_history_prefix(&invalid_prefix, Some(&["call".to_string()])).is_err());

    let non_trailing_batch = vec![
        DialogMessage::assistant("active", vec![tool_call("call")], 1),
        DialogMessage::assistant("later", Vec::new(), 2),
    ];
    assert!(child_history_prefix(&non_trailing_batch, Some(&["call".to_string()])).is_err());
}

#[test]
fn volatile_tail_entries_are_excluded_from_canonical_history_helpers() {
    let assistant = DialogMessage::assistant("call", vec![tool_call("call")], 1);
    let result = success_result("call", 2);
    let mut volatile_user = DialogMessage::user("volatile notice", 3);
    volatile_user.id = None;
    volatile_user
        .extra
        .insert(VOLATILE_TAIL_KEY.to_string(), json!(true));
    let with_tail = vec![assistant.clone(), result.clone(), volatile_user];

    assert_eq!(active_tool_history_start(&[assistant.clone(), result.clone()]), 0);
    assert_eq!(
        active_tool_history_start(&with_tail),
        0,
        "a volatile tail user notice never settles an active tool suffix"
    );
    assert!(validate_tool_history(&[assistant, result]).is_ok());
    assert!(
        validate_tool_history(&with_tail).is_err(),
        "volatile tail entries are not canonical history"
    );

    let session = SessionId("session".to_string());
    let agent = AgentId("agent".to_string());
    let mut input = DialogMessage::user("input", 4);
    input.id = Some(MessageId::new("input-1"));
    let mut reply = DialogMessage::assistant("answer", Vec::new(), 5);
    reply.id = Some(MessageId::new("reply-1"));
    let proof = AcceptedReplyProof::new(
        session.clone(),
        agent.clone(),
        MessageId::new("reply-1"),
        MessageId::new("input-1"),
    );
    proof.write_to_message(&mut reply).expect("canonical proof");
    assert_eq!(confirmed_prefix_end(&[input.clone(), reply.clone()], &session), 2);

    let mut volatile_reply = DialogMessage::assistant("volatile answer", Vec::new(), 6);
    volatile_reply.id = Some(MessageId::new("volatile-1"));
    volatile_reply
        .extra
        .insert(VOLATILE_TAIL_KEY.to_string(), json!(true));
    let forged = AcceptedReplyProof::new(
        session.clone(),
        agent,
        MessageId::new("volatile-1"),
        MessageId::new("reply-1"),
    );
    assert!(
        forged.write_to_message(&mut volatile_reply).is_err(),
        "volatile tail entries must never receive accepted-reply metadata"
    );
    volatile_reply.extra.insert(
        ACCEPTED_REPLY_KEY.to_string(),
        serde_json::to_value(&forged).expect("serialize forged proof"),
    );
    assert!(volatile_reply.accepted_reply_proof().is_none());
    assert_eq!(
        confirmed_prefix_end(&[input, reply, volatile_reply], &session),
        2,
        "a volatile tail entry never extends the confirmed canonical prefix"
    );
}
