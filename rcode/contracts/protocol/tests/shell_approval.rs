//! `PROTO-API-04` / `CTR-API-02`: in-memory shell approval rendezvous guarantees.
//!
//! CTR-INV-07: these tests use only in-memory broker state; they touch no filesystem paths.

use rcode_core::CoreError;
use rcode_protocol::{
    AgentId, SessionId, ShellApprovalBroker, ShellApprovalDecision, ShellApprovalOwner,
    ShellApprovalRequest, ShellApprovalUnavailable, ShellOperation, ShellOperationKind, TurnId,
};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

struct CountingWake {
    wakes: AtomicUsize,
}

impl CountingWake {
    fn new() -> Self {
        Self {
            wakes: AtomicUsize::new(0),
        }
    }

    fn count(&self) -> usize {
        self.wakes.load(Ordering::SeqCst)
    }
}

impl Wake for CountingWake {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
}

fn counting_waker() -> (Arc<CountingWake>, Waker) {
    let counter = Arc::new(CountingWake::new());
    let waker = Waker::from(Arc::clone(&counter));
    (counter, waker)
}

fn block_on<F: Future>(future: F) -> F::Output {
    let (_, waker) = counting_waker();
    let mut context = Context::from_waker(&waker);
    let mut future = Box::pin(future);
    match future.as_mut().poll(&mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("test future did not complete immediately"),
    }
}

fn poll_once<F: Future>(future: &mut Pin<Box<F>>, waker: &Waker) -> Poll<F::Output> {
    let mut context = Context::from_waker(waker);
    future.as_mut().poll(&mut context)
}

fn expect_pending<F: Future<Output = ShellApprovalDecision>>(
    future: &mut Pin<Box<F>>,
    waker: &Waker,
) {
    assert!(
        matches!(poll_once(future, waker), Poll::Pending),
        "expected the request future to wait for a decision"
    );
}

fn expect_decision<F: Future<Output = ShellApprovalDecision>>(
    future: &mut Pin<Box<F>>,
    waker: &Waker,
    expected: ShellApprovalDecision,
) {
    match poll_once(future, waker) {
        Poll::Ready(actual) => assert_eq!(actual, expected, "unexpected approval decision"),
        Poll::Pending => panic!("request future did not resolve"),
    }
}

fn deny_with(advice: &str) -> ShellApprovalDecision {
    ShellApprovalDecision::Deny(Some(advice.to_string()))
}

fn unavailable(cause: ShellApprovalUnavailable) -> ShellApprovalDecision {
    ShellApprovalDecision::Unavailable(cause)
}

fn expect_ready_revision<F: Future<Output = Option<u64>>>(
    future: &mut Pin<Box<F>>,
    waker: &Waker,
) -> Option<u64> {
    match poll_once(future, waker) {
        Poll::Ready(revision) => revision,
        Poll::Pending => panic!("change notification remained pending"),
    }
}

fn operation(
    kind: ShellOperationKind,
    target: &str,
    args: &[&str],
    cwd: &str,
) -> ShellOperation {
    ShellOperation {
        kind,
        target: target.to_string(),
        args: args.iter().map(|arg| (*arg).to_string()).collect(),
        cwd: PathBuf::from(cwd),
    }
}

const ORIGINAL_COMMAND: &str = "  echo 'original command'  \n";
const SHELL_TYPE: &str = "bash";
const DESCRIPTION: &str = "echo original";

fn enqueue(
    broker: &ShellApprovalBroker,
    session: &str,
    agent: &str,
    turn: &str,
    call: &str,
    operation: &ShellOperation,
) -> impl Future<Output = ShellApprovalDecision> + Send + 'static {
    broker.request(
        SessionId::new(session),
        AgentId::new(agent),
        TurnId::new(turn),
        call.to_string(),
        operation,
        ORIGINAL_COMMAND,
        SHELL_TYPE,
        DESCRIPTION,
    )
}

fn only_request(owner: &ShellApprovalOwner) -> ShellApprovalRequest {
    let mut snapshot = owner.snapshot();
    assert_eq!(snapshot.len(), 1, "expected exactly one pending request");
    snapshot.remove(0)
}

#[test]
fn no_responder_is_unavailable_immediately_without_pending_state() {
    let broker = ShellApprovalBroker::new();
    let op = operation(
        ShellOperationKind::External,
        "/bin/echo",
        &["hello"],
        "/workspace",
    );
    assert_eq!(
        block_on(enqueue(
            &broker,
            "session-a",
            "session-a.agent-0",
            "turn-1",
            "call-1",
            &op,
        )),
        unavailable(ShellApprovalUnavailable::NoResponder)
    );

    let empty_default = ShellApprovalBroker::default();
    assert_eq!(
        block_on(empty_default.request(
            SessionId::new("session-b"),
            AgentId::new("session-b.agent-0"),
            TurnId::new("turn-2"),
            "call-2".to_string(),
            &op,
            ORIGINAL_COMMAND,
            SHELL_TYPE,
            DESCRIPTION,
        )),
        unavailable(ShellApprovalUnavailable::NoResponder)
    );
}

#[test]
fn session_owner_grants_or_denies_one_request_once() {
    let broker = ShellApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session opt-in");
    assert!(owner.snapshot().is_empty());

    let op = operation(
        ShellOperationKind::External,
        "/usr/bin/printf",
        &["%s", "hi"],
        "/workspace/project",
    );
    let mut allowed = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-1",
        "turn-1",
        "call-allow",
        &op,
    ));
    let (waker_counter, waker) = counting_waker();

    let request = only_request(&owner);
    assert!(!request.request_id.is_empty());
    assert_eq!(request.session_id, SessionId::new("session-a"));
    assert_eq!(request.agent_id, AgentId::new("session-a.agent-1"));
    assert_eq!(request.turn_id, TurnId::new("turn-1"));
    assert_eq!(request.call_id, "call-allow");
    assert_eq!(request.kind, ShellOperationKind::External);
    assert_eq!(request.target, "/usr/bin/printf");
    assert_eq!(
        request.args,
        vec!["%s".to_string(), "hi".to_string()]
    );
    assert_eq!(request.cwd, PathBuf::from("/workspace/project"));
    assert_eq!(request.command, ORIGINAL_COMMAND);
    assert_eq!(request.shell_type, SHELL_TYPE);
    assert_eq!(request.description, DESCRIPTION);
    assert_eq!(request.operation(), op);
    let request_id = request.request_id.clone();

    expect_pending(&mut allowed, &waker);
    assert_eq!(waker_counter.count(), 0);
    owner
        .respond(&request_id, true, None)
        .expect("first allow response");
    assert_eq!(waker_counter.count(), 1);
    assert!(owner.snapshot().is_empty());
    expect_decision(&mut allowed, &waker, ShellApprovalDecision::Allow);
    assert!(
        owner.respond(&request_id, true, None).is_err(),
        "duplicate response is stale"
    );

    let denied_op = operation(
        ShellOperationKind::Builtin,
        "cd",
        &["src"],
        "/workspace/project",
    );
    let mut denied = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-2",
        "call-deny",
        &denied_op,
    ));
    expect_pending(&mut denied, &waker);
    let denied_request = only_request(&owner);
    assert_ne!(
        denied_request.request_id, request_id,
        "each request gets a fresh identity"
    );
    owner
        .respond(&denied_request.request_id, false, None)
        .expect("deny response");
    expect_decision(&mut denied, &waker, ShellApprovalDecision::Deny(None));
    assert!(owner.snapshot().is_empty());
}

#[test]
fn general_owner_receives_other_sessions_and_child_agents() {
    let broker = ShellApprovalBroker::new();
    let owner = broker.subscribe_general().expect("general opt-in");

    let first_op = operation(ShellOperationKind::Builtin, "pwd", &[], "/workspace");
    let second_op = operation(
        ShellOperationKind::Function,
        "deploy",
        &["prod"],
        "/workspace/sub",
    );
    let mut first = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-1",
        &first_op,
    ));
    let mut second = Box::pin(enqueue(
        &broker,
        "session-b",
        "session-b.agent-1",
        "turn-2",
        "call-2",
        &second_op,
    ));

    let snapshot = owner.snapshot();
    assert_eq!(snapshot.len(), 2);
    assert_eq!(snapshot[0].session_id, SessionId::new("session-a"));
    assert_eq!(snapshot[0].agent_id, AgentId::new("session-a.agent-0"));
    assert_eq!(snapshot[1].session_id, SessionId::new("session-b"));
    assert_eq!(snapshot[1].agent_id, AgentId::new("session-b.agent-1"));
    let first_id = snapshot[0].request_id.clone();
    let second_id = snapshot[1].request_id.clone();
    assert_ne!(first_id, second_id);

    let (_, waker) = counting_waker();
    expect_pending(&mut first, &waker);
    expect_pending(&mut second, &waker);
    owner
        .respond(&second_id, false, None)
        .expect("deny child request");
    owner
        .respond(&first_id, true, None)
        .expect("allow root request");
    expect_decision(&mut first, &waker, ShellApprovalDecision::Allow);
    expect_decision(&mut second, &waker, ShellApprovalDecision::Deny(None));
    assert!(owner.snapshot().is_empty());
}

#[test]
fn session_owner_takes_precedence_and_foreign_responses_are_rejected() {
    let broker = ShellApprovalBroker::new();
    let general = broker.subscribe_general().expect("general owner");
    let session = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session owner");

    let op = operation(ShellOperationKind::Source, "setup.sh", &[], "/workspace");
    let mut session_request = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-a",
        &op,
    ));
    let session_pending = only_request(&session);
    assert!(
        general.snapshot().is_empty(),
        "only one eligible responder receives the request"
    );
    let session_id = session_pending.request_id.clone();

    assert!(
        general.respond(&session_id, true, None).is_err(),
        "foreign owner cannot respond"
    );
    assert_eq!(
        session.snapshot().len(),
        1,
        "failed foreign response leaves pending state"
    );

    let other_op = operation(ShellOperationKind::Redirect, ">out.txt", &[], "/workspace");
    let mut general_request = Box::pin(enqueue(
        &broker,
        "session-b",
        "session-b.agent-0",
        "turn-2",
        "call-b",
        &other_op,
    ));
    assert_eq!(
        session.snapshot().len(),
        1,
        "session owner does not see another session"
    );
    let general_pending = only_request(&general);
    let general_id = general_pending.request_id.clone();
    assert!(
        session.respond(&general_id, true, None).is_err(),
        "session owner cannot answer an unowned request"
    );

    let (_, waker) = counting_waker();
    expect_pending(&mut session_request, &waker);
    expect_pending(&mut general_request, &waker);
    session
        .respond(&session_id, true, None)
        .expect("session owner response");
    general
        .respond(&general_id, false, None)
        .expect("general owner response");
    expect_decision(&mut session_request, &waker, ShellApprovalDecision::Allow);
    expect_decision(&mut general_request, &waker, ShellApprovalDecision::Deny(None));
    assert!(session.snapshot().is_empty());
    assert!(general.snapshot().is_empty());
}

#[test]
fn duplicate_owners_are_rejected_without_disturbing_the_live_owner() {
    let broker = ShellApprovalBroker::new();
    let general = broker.subscribe_general().expect("first general owner");
    let error = broker
        .subscribe_general()
        .err()
        .expect("second general owner must be rejected");
    assert!(matches!(error, CoreError::External { .. }));

    let session = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("first session owner");
    let error = broker
        .subscribe_session(SessionId::new("session-a"))
        .err()
        .expect("second session owner must be rejected");
    assert!(matches!(error, CoreError::External { .. }));

    let op = operation(ShellOperationKind::Builtin, "echo", &["ok"], "/workspace");
    let mut pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-1",
        &op,
    ));
    let request_id = only_request(&session).request_id;
    assert!(general.snapshot().is_empty());
    let (_, waker) = counting_waker();
    expect_pending(&mut pending, &waker);
    session
        .respond(&request_id, true, None)
        .expect("original owner still works");
    expect_decision(&mut pending, &waker, ShellApprovalDecision::Allow);
}

#[test]
fn unknown_and_stale_responses_are_rejected() {
    let broker = ShellApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session owner");
    let error = owner
        .respond("missing-request", true, None)
        .expect_err("unknown request must be rejected");
    assert!(matches!(error, CoreError::External { .. }));

    let op = operation(ShellOperationKind::External, "/bin/ls", &["-l"], "/workspace");
    let mut pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-1",
        &op,
    ));
    let request_id = only_request(&owner).request_id;
    let (_, waker) = counting_waker();
    expect_pending(&mut pending, &waker);
    owner
        .respond(&request_id, true, None)
        .expect("first response succeeds");
    let error = owner
        .respond(&request_id, false, None)
        .expect_err("duplicate response is stale");
    assert!(matches!(error, CoreError::External { .. }));
    assert_eq!(
        owner.snapshot().len(),
        0,
        "stale responses do not re-add pending state"
    );
    expect_decision(&mut pending, &waker, ShellApprovalDecision::Allow);
}

#[test]
fn deny_carries_nonblank_feedback_verbatim_and_allow_carries_none() {
    let broker = ShellApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session owner");
    let op = operation(
        ShellOperationKind::External,
        "/bin/rm",
        &["-rf", "tmp"],
        "/workspace",
    );
    let (_, waker) = counting_waker();

    let mut advised = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-advice",
        &op,
    ));
    let advice_id = only_request(&owner).request_id;
    expect_pending(&mut advised, &waker);
    owner
        .respond(
            &advice_id,
            false,
            Some("  use read_file or a smaller target  ".to_string()),
        )
        .expect("deny with nonblank advice");
    expect_decision(
        &mut advised,
        &waker,
        deny_with("  use read_file or a smaller target  "),
    );
    assert!(owner.snapshot().is_empty());

    let mut plain_deny = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-2",
        "call-deny",
        &op,
    ));
    let plain_id = only_request(&owner).request_id;
    expect_pending(&mut plain_deny, &waker);
    owner
        .respond(&plain_id, false, None)
        .expect("deny without advice");
    expect_decision(&mut plain_deny, &waker, ShellApprovalDecision::Deny(None));

    let mut allowed = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-3",
        "call-allow",
        &op,
    ));
    let allow_id = only_request(&owner).request_id;
    expect_pending(&mut allowed, &waker);
    owner
        .respond(&allow_id, true, None)
        .expect("allow without advice");
    expect_decision(&mut allowed, &waker, ShellApprovalDecision::Allow);
    assert!(owner.snapshot().is_empty());
}

#[test]
fn respond_rejects_invalid_feedback_without_consuming_request() {
    let broker = ShellApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session owner");
    let op = operation(
        ShellOperationKind::External,
        "/bin/rm",
        &["-rf", "tmp"],
        "/workspace",
    );
    let mut pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-invalid",
        &op,
    ));
    let request_id = only_request(&owner).request_id;
    let (_, waker) = counting_waker();
    expect_pending(&mut pending, &waker);

    for (allow, advice) in [
        (true, Some("use another command".to_string())),
        (true, Some(String::new())),
        (false, Some(String::new())),
        (false, Some(" \t\r\n ".to_string())),
    ] {
        let error = owner
            .respond(&request_id, allow, advice)
            .expect_err("invalid advice must be rejected without consuming");
        assert!(matches!(error, CoreError::External { .. }));
        assert_eq!(
            owner.snapshot().len(),
            1,
            "invalid advice leaves the request pending"
        );
        assert!(matches!(poll_once(&mut pending, &waker), Poll::Pending));
    }

    owner
        .respond(
            &request_id,
            false,
            Some("use read_file instead".to_string()),
        )
        .expect("valid deny after rejected attempts");
    expect_decision(
        &mut pending,
        &waker,
        deny_with("use read_file instead"),
    );
}

#[test]
fn dropping_owner_disconnects_pending_and_releases_ownership() {
    let broker = ShellApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session owner");
    let op = operation(
        ShellOperationKind::External,
        "/bin/cat",
        &["/etc/hosts"],
        "/workspace",
    );
    let mut pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-1",
        &op,
    ));
    let request_id = only_request(&owner).request_id;
    let (_, waker) = counting_waker();
    expect_pending(&mut pending, &waker);

    drop(owner);
    expect_decision(
        &mut pending,
        &waker,
        unavailable(ShellApprovalUnavailable::Disconnected),
    );

    let replacement = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("ownership is released on drop");
    assert!(replacement.snapshot().is_empty());
    let error = replacement
        .respond(&request_id, true, None)
        .expect_err("old pending request is gone");
    assert!(matches!(error, CoreError::External { .. }));

    let mut second = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-2",
        "call-2",
        &op,
    ));
    let second_id = only_request(&replacement).request_id;
    expect_pending(&mut second, &waker);
    replacement
        .respond(&second_id, true, None)
        .expect("new owner answers new request");
    expect_decision(&mut second, &waker, ShellApprovalDecision::Allow);
}

#[test]
fn dropping_general_owner_disconnects_all_its_pending_requests() {
    let broker = ShellApprovalBroker::new();
    let owner = broker.subscribe_general().expect("general owner");
    let op = operation(ShellOperationKind::Builtin, "true", &[], "/workspace");
    let mut first = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-1",
        &op,
    ));
    let mut second = Box::pin(enqueue(
        &broker,
        "session-b",
        "session-b.agent-0",
        "turn-2",
        "call-2",
        &op,
    ));
    assert_eq!(owner.snapshot().len(), 2);
    let (_, waker) = counting_waker();
    expect_pending(&mut first, &waker);
    expect_pending(&mut second, &waker);

    drop(owner);
    expect_decision(
        &mut first,
        &waker,
        unavailable(ShellApprovalUnavailable::Disconnected),
    );
    expect_decision(
        &mut second,
        &waker,
        unavailable(ShellApprovalUnavailable::Disconnected),
    );

    assert_eq!(
        block_on(enqueue(
            &broker,
            "session-a",
            "session-a.agent-0",
            "turn-3",
            "call-3",
            &op,
        )),
        unavailable(ShellApprovalUnavailable::NoResponder)
    );
    let _replacement = broker
        .subscribe_general()
        .expect("general ownership is released on drop");
}

#[test]
fn dropping_request_future_retires_pending_state_and_rejects_late_response() {
    let broker = ShellApprovalBroker::new();
    let owner = broker.subscribe_general().expect("general owner");
    let op = operation(
        ShellOperationKind::External,
        "/bin/echo",
        &["pending"],
        "/workspace",
    );
    let mut pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-1",
        &op,
    ));
    let request_id = only_request(&owner).request_id;
    let revision = owner.revision();
    let (_, waker) = counting_waker();
    expect_pending(&mut pending, &waker);

    drop(pending);
    assert!(
        owner.snapshot().is_empty(),
        "cancelled request is removed from the owner's pending list"
    );
    assert!(
        owner.revision() > revision,
        "cancellation is a visible change"
    );
    let error = owner
        .respond(&request_id, true, None)
        .expect_err("late response after cancellation is stale");
    assert!(matches!(error, CoreError::External { .. }));
    let error = owner
        .delivery_failed(&request_id)
        .expect_err("late delivery loss after cancellation is stale");
    assert!(matches!(error, CoreError::External { .. }));
}

#[test]
fn owner_unsubscribe_is_idempotent_and_releases_membership_while_held() {
    let broker = ShellApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session owner");
    let op = operation(
        ShellOperationKind::External,
        "/bin/echo",
        &["unsubscribe"],
        "/workspace",
    );
    let mut pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-unsubscribe",
        &op,
    ));
    let request_id = only_request(&owner).request_id;
    let (_, poll_waker) = counting_waker();
    expect_pending(&mut pending, &poll_waker);

    let (change_counter, change_waker) = counting_waker();
    let mut change = Box::pin(owner.wait_for_change(owner.revision()));
    assert!(matches!(
        poll_once(&mut change, &change_waker),
        Poll::Pending
    ));

    owner.unsubscribe();
    expect_decision(
        &mut pending,
        &poll_waker,
        unavailable(ShellApprovalUnavailable::Unsubscribed),
    );
    assert_eq!(change_counter.count(), 1);
    assert_eq!(
        expect_ready_revision(&mut change, &change_waker),
        None
    );
    drop(change);
    assert!(owner.snapshot().is_empty());
    let error = owner
        .respond(&request_id, true, None)
        .expect_err("unsubscribed owner cannot answer pending requests");
    assert!(matches!(error, CoreError::External { .. }));
    let error = owner
        .delivery_failed(&request_id)
        .expect_err("unsubscribed owner cannot report delivery loss");
    assert!(matches!(error, CoreError::External { .. }));
    let error = owner
        .respond("another-request", true, None)
        .expect_err("unsubscribed owner cannot answer any request");
    assert!(matches!(error, CoreError::External { .. }));

    owner.unsubscribe();
    assert!(owner.snapshot().is_empty());
    assert_eq!(
        block_on(enqueue(
            &broker,
            "session-a",
            "session-a.agent-0",
            "turn-no-owner",
            "call-no-owner",
            &op,
        )),
        unavailable(ShellApprovalUnavailable::NoResponder),
        "unsubscribed membership is not routed even while the handle is held"
    );

    let replacement = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("membership released even while the closed handle is held");
    let mut second = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-2",
        "call-2",
        &op,
    ));
    let second_id = only_request(&replacement).request_id;
    assert!(
        owner.snapshot().is_empty(),
        "stale unsubscribed owner cannot see the new request"
    );
    let error = owner
        .respond(&second_id, true, None)
        .expect_err("stale unsubscribed owner cannot answer the new owner's request");
    assert!(matches!(error, CoreError::External { .. }));

    let (_, second_waker) = counting_waker();
    expect_pending(&mut second, &second_waker);
    replacement
        .respond(&second_id, true, None)
        .expect("replacement owner answers");
    expect_decision(&mut second, &second_waker, ShellApprovalDecision::Allow);
    assert!(owner.snapshot().is_empty());
    drop(owner);
    assert!(replacement.snapshot().is_empty());
}

#[test]
fn unsubscribing_general_owner_releases_general_membership_while_held() {
    let broker = ShellApprovalBroker::new();
    let general = broker.subscribe_general().expect("general owner");
    let op = operation(ShellOperationKind::Builtin, "pwd", &[], "/workspace");
    let mut first = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-1",
        &op,
    ));
    let mut second = Box::pin(enqueue(
        &broker,
        "session-b",
        "session-b.agent-1",
        "turn-2",
        "call-2",
        &op,
    ));
    assert_eq!(general.snapshot().len(), 2);
    let (_, pending_waker) = counting_waker();
    expect_pending(&mut first, &pending_waker);
    expect_pending(&mut second, &pending_waker);

    general.unsubscribe();
    general.unsubscribe();
    expect_decision(
        &mut first,
        &pending_waker,
        unavailable(ShellApprovalUnavailable::Unsubscribed),
    );
    expect_decision(
        &mut second,
        &pending_waker,
        unavailable(ShellApprovalUnavailable::Unsubscribed),
    );
    assert!(general.snapshot().is_empty());

    let replacement = broker
        .subscribe_general()
        .expect("general membership released even while the closed handle is held");
    let mut third = Box::pin(enqueue(
        &broker,
        "session-c",
        "session-c.agent-0",
        "turn-3",
        "call-3",
        &op,
    ));
    let third_id = only_request(&replacement).request_id;
    assert!(general.snapshot().is_empty());
    let error = general
        .respond(&third_id, true, None)
        .expect_err("stale general owner cannot respond");
    assert!(matches!(error, CoreError::External { .. }));

    let (_, third_waker) = counting_waker();
    expect_pending(&mut third, &third_waker);
    replacement
        .respond(&third_id, true, None)
        .expect("replacement general owner answers");
    expect_decision(&mut third, &third_waker, ShellApprovalDecision::Allow);
}

#[test]
fn close_session_closes_dedicated_owner_without_affecting_other_sessions() {
    let broker = ShellApprovalBroker::new();
    let session_a = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session-a owner");
    let session_b = broker
        .subscribe_session(SessionId::new("session-b"))
        .expect("session-b owner");
    let op = operation(ShellOperationKind::Builtin, "pwd", &[], "/workspace");

    let mut a_one = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-1",
        &op,
    ));
    let mut a_two = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-1",
        "turn-2",
        "call-2",
        &op,
    ));
    let mut b_one = Box::pin(enqueue(
        &broker,
        "session-b",
        "session-b.agent-0",
        "turn-3",
        "call-3",
        &op,
    ));
    assert_eq!(session_a.snapshot().len(), 2);
    assert_eq!(session_b.snapshot().len(), 1);
    let old_ids: Vec<String> = session_a
        .snapshot()
        .into_iter()
        .map(|request| request.request_id)
        .collect();

    let (_, waker) = counting_waker();
    expect_pending(&mut a_one, &waker);
    expect_pending(&mut a_two, &waker);
    expect_pending(&mut b_one, &waker);

    let (change_counter, change_waker) = counting_waker();
    let mut close_notice = Box::pin(session_a.wait_for_change(session_a.revision()));
    assert!(matches!(
        poll_once(&mut close_notice, &change_waker),
        Poll::Pending
    ));

    broker.close_session(&SessionId::new("session-a"));
    expect_decision(
        &mut a_one,
        &waker,
        unavailable(ShellApprovalUnavailable::SessionClosed),
    );
    expect_decision(
        &mut a_two,
        &waker,
        unavailable(ShellApprovalUnavailable::SessionClosed),
    );
    assert_eq!(change_counter.count(), 1);
    assert_eq!(
        expect_ready_revision(&mut close_notice, &change_waker),
        None
    );
    drop(close_notice);
    assert!(session_a.snapshot().is_empty());
    let error = session_a
        .respond(&old_ids[0], true, None)
        .expect_err("closed session owner is stale");
    assert!(matches!(error, CoreError::External { .. }));

    let b_id = only_request(&session_b).request_id;
    session_b
        .respond(&b_id, true, None)
        .expect("session-b owner is unaffected");
    expect_decision(&mut b_one, &waker, ShellApprovalDecision::Allow);

    broker.close_session(&SessionId::new("session-a"));
    assert!(session_a.snapshot().is_empty());

    let replacement = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session-a membership was closed");
    let mut new_a = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-4",
        "call-4",
        &op,
    ));
    let new_id = only_request(&replacement).request_id;
    assert!(session_a.snapshot().is_empty());
    let error = session_a
        .respond(&new_id, true, None)
        .expect_err("stale session owner cannot answer the new owner's request");
    assert!(matches!(error, CoreError::External { .. }));
    expect_pending(&mut new_a, &waker);
    replacement
        .respond(&new_id, true, None)
        .expect("replacement session owner answers");
    expect_decision(&mut new_a, &waker, ShellApprovalDecision::Allow);
}

#[test]
fn close_session_fails_only_matching_pending_requests_owned_by_general_owner() {
    let broker = ShellApprovalBroker::new();
    let general = broker.subscribe_general().expect("general owner");
    let op = operation(ShellOperationKind::Builtin, "echo", &["ok"], "/workspace");

    let mut general_a = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-1",
        &op,
    ));
    let mut general_b = Box::pin(enqueue(
        &broker,
        "session-b",
        "session-b.agent-0",
        "turn-2",
        "call-2",
        &op,
    ));
    let session_a = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("dedicated session-a owner");
    let mut dedicated_a = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-1",
        "turn-3",
        "call-3",
        &op,
    ));
    assert_eq!(general.snapshot().len(), 2);
    assert_eq!(session_a.snapshot().len(), 1);

    let (_, waker) = counting_waker();
    expect_pending(&mut general_a, &waker);
    expect_pending(&mut general_b, &waker);
    expect_pending(&mut dedicated_a, &waker);

    let (general_change_counter, general_change_waker) = counting_waker();
    let mut general_notice = Box::pin(general.wait_for_change(general.revision()));
    assert!(matches!(
        poll_once(&mut general_notice, &general_change_waker),
        Poll::Pending
    ));
    let (session_change_counter, session_change_waker) = counting_waker();
    let mut session_notice = Box::pin(session_a.wait_for_change(session_a.revision()));
    assert!(matches!(
        poll_once(&mut session_notice, &session_change_waker),
        Poll::Pending
    ));

    broker.close_session(&SessionId::new("session-a"));
    expect_decision(
        &mut general_a,
        &waker,
        unavailable(ShellApprovalUnavailable::SessionClosed),
    );
    expect_decision(
        &mut dedicated_a,
        &waker,
        unavailable(ShellApprovalUnavailable::SessionClosed),
    );
    assert_eq!(general_change_counter.count(), 1);
    assert_eq!(session_change_counter.count(), 1);
    assert_eq!(
        expect_ready_revision(&mut general_notice, &general_change_waker),
        Some(general.revision())
    );
    assert_eq!(
        expect_ready_revision(&mut session_notice, &session_change_waker),
        None
    );
    drop(general_notice);
    drop(session_notice);

    let remaining = general.snapshot();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].session_id, SessionId::new("session-b"));
    let b_id = remaining[0].request_id.clone();
    assert!(session_a.snapshot().is_empty());
    let error = session_a
        .respond(&b_id, true, None)
        .expect_err("stale session owner cannot answer the general owner's request");
    assert!(matches!(error, CoreError::External { .. }));

    general
        .respond(&b_id, true, None)
        .expect("general owner remains active for session-b");
    expect_decision(&mut general_b, &waker, ShellApprovalDecision::Allow);

    let mut next_a = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-4",
        "call-4",
        &op,
    ));
    let mut next_c = Box::pin(enqueue(
        &broker,
        "session-c",
        "session-c.agent-0",
        "turn-5",
        "call-5",
        &op,
    ));
    assert_eq!(general.snapshot().len(), 2);
    expect_pending(&mut next_a, &waker);
    expect_pending(&mut next_c, &waker);

    broker.close_session(&SessionId::new("session-a"));
    expect_decision(
        &mut next_a,
        &waker,
        unavailable(ShellApprovalUnavailable::SessionClosed),
    );
    let remaining = general.snapshot();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].session_id, SessionId::new("session-c"));
    let c_id = remaining[0].request_id.clone();
    general
        .respond(&c_id, true, None)
        .expect("general owner remains active for session-c");
    expect_decision(&mut next_c, &waker, ShellApprovalDecision::Allow);
}

#[test]
fn owner_change_notification_wakes_on_every_transition_and_shutdown() {
    let broker = ShellApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session owner");
    let op = operation(
        ShellOperationKind::Builtin,
        "export",
        &["A=1"],
        "/workspace",
    );

    let initial = owner.revision();
    let (enqueue_counter, enqueue_waker) = counting_waker();
    let mut change = Box::pin(owner.wait_for_change(initial));
    assert!(matches!(
        poll_once(&mut change, &enqueue_waker),
        Poll::Pending
    ));
    assert_eq!(enqueue_counter.count(), 0);

    let mut pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-1",
        &op,
    ));
    let after_enqueue = owner.revision();
    assert!(after_enqueue > initial);
    assert_eq!(enqueue_counter.count(), 1);
    assert_eq!(
        expect_ready_revision(&mut change, &enqueue_waker),
        Some(after_enqueue)
    );
    drop(change);

    let request_id = only_request(&owner).request_id;
    let (respond_counter, respond_waker) = counting_waker();
    let mut respond_change = Box::pin(owner.wait_for_change(after_enqueue));
    assert!(matches!(
        poll_once(&mut respond_change, &respond_waker),
        Poll::Pending
    ));
    assert_eq!(respond_counter.count(), 0);
    owner
        .respond(&request_id, true, None)
        .expect("respond allow");
    assert_eq!(respond_counter.count(), 1);
    assert_eq!(
        expect_ready_revision(&mut respond_change, &respond_waker),
        Some(owner.revision())
    );
    drop(respond_change);
    expect_decision(&mut pending, &respond_waker, ShellApprovalDecision::Allow);

    let (cancel_counter, cancel_waker) = counting_waker();
    let mut cancelled = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-2",
        "call-2",
        &op,
    ));
    let revision_after_enqueue = owner.revision();
    let mut cancel_change = Box::pin(owner.wait_for_change(revision_after_enqueue));
    assert!(matches!(
        poll_once(&mut cancel_change, &cancel_waker),
        Poll::Pending
    ));
    expect_pending(&mut cancelled, &cancel_waker);
    drop(cancelled);
    assert!(owner.revision() > revision_after_enqueue);
    assert_eq!(cancel_counter.count(), 1);
    assert_eq!(
        expect_ready_revision(&mut cancel_change, &cancel_waker),
        Some(owner.revision())
    );
    drop(cancel_change);

    let (shutdown_change_counter, shutdown_change_waker) = counting_waker();
    let (shutdown_request_counter, shutdown_request_waker) = counting_waker();
    let mut shutdown_pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-3",
        "call-3",
        &op,
    ));
    let at_shutdown = owner.revision();
    let mut shutdown_change = Box::pin(owner.wait_for_change(at_shutdown));
    assert!(matches!(
        poll_once(&mut shutdown_change, &shutdown_change_waker),
        Poll::Pending
    ));
    expect_pending(&mut shutdown_pending, &shutdown_request_waker);
    drop(broker);
    assert_eq!(shutdown_change_counter.count(), 1);
    assert_eq!(shutdown_request_counter.count(), 1);
    assert_eq!(
        expect_ready_revision(&mut shutdown_change, &shutdown_change_waker),
        None
    );
    assert!(owner.snapshot().is_empty());
    assert!(owner.respond("unknown", true, None).is_err());
    expect_decision(
        &mut shutdown_pending,
        &shutdown_request_waker,
        unavailable(ShellApprovalUnavailable::Shutdown),
    );
}

#[test]
fn delivery_failed_resolves_only_the_owned_request_and_rejects_late_or_foreign_replies() {
    let broker = ShellApprovalBroker::new();
    let owner_a = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session-a owner");
    let owner_b = broker
        .subscribe_session(SessionId::new("session-b"))
        .expect("session-b owner");
    let op = operation(
        ShellOperationKind::External,
        "/bin/echo",
        &["loss"],
        "/workspace",
    );

    let mut first = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-1",
        &op,
    ));
    let first_id = only_request(&owner_a).request_id;
    let mut second = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-2",
        "call-2",
        &op,
    ));
    let snapshot = owner_a.snapshot();
    assert_eq!(snapshot.len(), 2);
    let second_id = snapshot[1].request_id.clone();

    let (_, waker) = counting_waker();
    expect_pending(&mut first, &waker);
    expect_pending(&mut second, &waker);
    let (change_counter, change_waker) = counting_waker();
    let mut change = Box::pin(owner_a.wait_for_change(owner_a.revision()));
    assert!(matches!(
        poll_once(&mut change, &change_waker),
        Poll::Pending
    ));

    let error = owner_b
        .delivery_failed(&first_id)
        .expect_err("foreign owner cannot report delivery loss");
    assert!(matches!(error, CoreError::External { .. }));
    assert_eq!(
        owner_a.snapshot().len(),
        2,
        "foreign delivery loss leaves pending state intact"
    );
    assert!(
        matches!(poll_once(&mut first, &waker), Poll::Pending),
        "foreign delivery loss does not resolve the request"
    );

    let error = owner_a
        .delivery_failed("missing-request")
        .expect_err("unknown request cannot fail delivery");
    assert!(matches!(error, CoreError::External { .. }));
    assert_eq!(owner_a.snapshot().len(), 2);

    owner_a
        .delivery_failed(&first_id)
        .expect("report delivery loss");
    expect_decision(
        &mut first,
        &waker,
        unavailable(ShellApprovalUnavailable::DeliveryFailed),
    );
    assert_eq!(change_counter.count(), 1);
    assert_eq!(
        expect_ready_revision(&mut change, &change_waker),
        Some(owner_a.revision())
    );
    drop(change);
    let remaining = owner_a.snapshot();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].request_id, second_id);

    let error = owner_a
        .delivery_failed(&first_id)
        .expect_err("duplicate delivery loss is stale");
    assert!(matches!(error, CoreError::External { .. }));
    let error = owner_a
        .respond(&first_id, true, None)
        .expect_err("late response after delivery loss is stale");
    assert!(matches!(error, CoreError::External { .. }));
    assert!(matches!(poll_once(&mut second, &waker), Poll::Pending));

    owner_a
        .respond(&second_id, true, None)
        .expect("other pending request remains answerable");
    expect_decision(&mut second, &waker, ShellApprovalDecision::Allow);
    assert!(owner_a.snapshot().is_empty());
}

#[test]
fn explicit_decision_is_not_overwritten_by_later_lifecycle_or_delivery_events() {
    let broker = ShellApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session owner");
    let op = operation(
        ShellOperationKind::External,
        "/bin/echo",
        &["allowed"],
        "/workspace",
    );
    let mut allowed = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-allow",
        &op,
    ));
    let allow_id = only_request(&owner).request_id;
    let (_, waker) = counting_waker();
    expect_pending(&mut allowed, &waker);
    owner
        .respond(&allow_id, true, None)
        .expect("explicit allow");
    let error = owner
        .respond(&allow_id, false, Some("too late".to_string()))
        .expect_err("late denial after allow is stale");
    assert!(matches!(error, CoreError::External { .. }));
    let error = owner
        .delivery_failed(&allow_id)
        .expect_err("late delivery loss after allow is stale");
    assert!(matches!(error, CoreError::External { .. }));
    broker.close_session(&SessionId::new("session-a"));
    owner.unsubscribe();
    drop(owner);
    expect_decision(&mut allowed, &waker, ShellApprovalDecision::Allow);

    let broker = ShellApprovalBroker::new();
    let owner = broker.subscribe_general().expect("general owner");
    let mut denied = Box::pin(enqueue(
        &broker,
        "session-b",
        "session-b.agent-0",
        "turn-2",
        "call-deny",
        &op,
    ));
    let deny_id = only_request(&owner).request_id;
    expect_pending(&mut denied, &waker);
    owner
        .respond(&deny_id, false, Some("use a safer command".to_string()))
        .expect("explicit denial");
    drop(owner);
    drop(broker);
    expect_decision(
        &mut denied,
        &waker,
        deny_with("use a safer command"),
    );
}

#[test]
fn first_terminal_cause_is_preserved_across_cleanup() {
    let op = operation(ShellOperationKind::Builtin, "echo", &["ok"], "/workspace");

    let broker = ShellApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("session owner");
    let mut pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-1",
        &op,
    ));
    let (_, waker) = counting_waker();
    expect_pending(&mut pending, &waker);
    broker.close_session(&SessionId::new("session-a"));
    owner.unsubscribe();
    drop(owner);
    expect_decision(
        &mut pending,
        &waker,
        unavailable(ShellApprovalUnavailable::SessionClosed),
    );

    let broker = ShellApprovalBroker::new();
    let owner = broker.subscribe_general().expect("general owner");
    let mut pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-2",
        "call-2",
        &op,
    ));
    expect_pending(&mut pending, &waker);
    owner.unsubscribe();
    drop(owner);
    expect_decision(
        &mut pending,
        &waker,
        unavailable(ShellApprovalUnavailable::Unsubscribed),
    );

    let broker = ShellApprovalBroker::new();
    let owner = broker
        .subscribe_general()
        .expect("general owner for shutdown");
    let mut pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-3",
        "call-3",
        &op,
    ));
    expect_pending(&mut pending, &waker);
    drop(broker);
    owner.unsubscribe();
    let error = owner
        .respond("missing", true, None)
        .expect_err("inactive owner cannot answer after shutdown");
    assert!(matches!(error, CoreError::External { .. }));
    drop(owner);
    expect_decision(
        &mut pending,
        &waker,
        unavailable(ShellApprovalUnavailable::Shutdown),
    );
}

#[test]
fn approval_request_roundtrips_json_and_reconstructs_operation() {
    let broker = ShellApprovalBroker::new();
    let _owner = broker
        .subscribe_session(SessionId::new("session-json"))
        .expect("session owner");
    let op = operation(
        ShellOperationKind::External,
        "/bin/ls",
        &["-la"],
        "/workspace",
    );
    let mut command = String::from("  /bin/ls   -la\n");
    let expected_command = command.clone();
    let mut description = String::from("list workspace");
    let expected_description = description.clone();
    let pending = broker.request(
        SessionId::new("session-json"),
        AgentId::new("session-json.agent-0"),
        TurnId::new("turn-9"),
        "call-9".to_string(),
        &op,
        &command,
        "bash",
        &description,
    );
    command.push_str("mutated after admission");
    description.push_str(" mutated after admission");
    let request = only_request(&_owner);
    assert_eq!(
        request.command, expected_command,
        "admission stores an owned copy of the original command"
    );
    assert_eq!(request.shell_type, "bash");
    assert_eq!(
        request.description, expected_description,
        "admission stores an owned copy of the description"
    );

    let json = serde_json::to_value(&request).expect("serialize request");
    assert_eq!(json["session_id"], "session-json");
    assert_eq!(json["agent_id"], "session-json.agent-0");
    assert_eq!(json["turn_id"], "turn-9");
    assert_eq!(json["call_id"], "call-9");
    assert_eq!(json["kind"], "external");
    assert_eq!(json["target"], "/bin/ls");
    assert_eq!(json["args"], serde_json::json!(["-la"]));
    assert_eq!(json["cwd"], "/workspace");
    assert_eq!(json["command"], expected_command);
    assert_eq!(json["shell_type"], "bash");
    assert_eq!(json["description"], expected_description);

    let decoded: ShellApprovalRequest =
        serde_json::from_value(json).expect("deserialize request");
    assert_eq!(decoded, request);
    assert_eq!(decoded.operation(), op);
    assert_ne!(decoded.command, decoded.args.join(" "));
    drop(pending);
}
