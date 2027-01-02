//! `PROTO-API-04` / `CTR-API-02`: in-memory shell and file approval rendezvous guarantees.
//!
//! CTR-INV-07: these tests use only in-memory broker state; they touch no filesystem paths.

use rcode_core::{ConfigDocument, CoreError, Scope};
use rcode_protocol::{
    keys, AgentId, ApprovalBroker, ApprovalDecision, ApprovalOperation, ApprovalOwner,
    ApprovalPreviewContent, ApprovalRequest, ApprovalUnavailable, ApprovalWaitTracker,
    FileApprovalPreview, FileOperation, SessionId, ShellOperationKind, TextFormat, TurnId,
    VirtualFileVersion, VirtualReadApprovalPreview,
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

fn expect_pending<F: Future<Output = ApprovalDecision>>(
    future: &mut Pin<Box<F>>,
    waker: &Waker,
) {
    assert!(
        matches!(poll_once(future, waker), Poll::Pending),
        "expected the request future to wait for a decision"
    );
}

fn expect_decision<F: Future<Output = ApprovalDecision>>(
    future: &mut Pin<Box<F>>,
    waker: &Waker,
    expected: ApprovalDecision,
) {
    match poll_once(future, waker) {
        Poll::Ready(actual) => assert_eq!(actual, expected, "unexpected approval decision"),
        Poll::Pending => panic!("request future did not resolve"),
    }
}

fn deny_with(advice: &str) -> ApprovalDecision {
    ApprovalDecision::Deny(Some(advice.to_string()))
}

fn unavailable(cause: ApprovalUnavailable) -> ApprovalDecision {
    ApprovalDecision::Unavailable(cause)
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
) -> ApprovalOperation {
    ApprovalOperation::Shell {
        kind,
        target: target.to_string(),
        args: args.iter().map(|arg| (*arg).to_string()).collect(),
        cwd: PathBuf::from(cwd),
        command: ORIGINAL_COMMAND.to_string(),
        shell_type: SHELL_TYPE.to_string(),
    }
}

const ORIGINAL_COMMAND: &str = "  echo 'original command'  \n";
const SHELL_TYPE: &str = "bash";
const DESCRIPTION: &str = "echo original";

fn enqueue(
    broker: &ApprovalBroker,
    session: &str,
    agent: &str,
    turn: &str,
    call: &str,
    operation: &ApprovalOperation,
) -> impl Future<Output = ApprovalDecision> + Send + 'static {
    broker.request(
        SessionId::new(session),
        AgentId::new(agent),
        TurnId::new(turn),
        call.to_string(),
        DESCRIPTION,
        operation.clone(),
    )
}

fn only_request(owner: &ApprovalOwner) -> ApprovalRequest {
    let mut snapshot = owner.snapshot();
    assert_eq!(snapshot.len(), 1, "expected exactly one pending request");
    snapshot.remove(0)
}

#[test]
fn no_responder_is_unavailable_immediately_without_pending_state() {
    let broker = ApprovalBroker::new();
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
        unavailable(ApprovalUnavailable::NoResponder)
    );

    let empty_default = ApprovalBroker::default();
    assert_eq!(
        block_on(empty_default.request(
            SessionId::new("session-b"),
            AgentId::new("session-b.agent-0"),
            TurnId::new("turn-2"),
            "call-2".to_string(),
            DESCRIPTION,
            op.clone(),
        )),
        unavailable(ApprovalUnavailable::NoResponder)
    );
}

#[test]
fn session_owner_grants_or_denies_one_request_once() {
    let broker = ApprovalBroker::new();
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
    assert_eq!(request.description, DESCRIPTION);
    let ApprovalOperation::Shell {
        kind,
        target,
        args,
        cwd,
        command,
        shell_type,
    } = &request.operation
    else {
        panic!("expected a shell approval operation");
    };
    assert_eq!(*kind, ShellOperationKind::External);
    assert_eq!(target, "/usr/bin/printf");
    assert_eq!(*args, vec!["%s".to_string(), "hi".to_string()]);
    assert_eq!(cwd, &PathBuf::from("/workspace/project"));
    assert_eq!(command, ORIGINAL_COMMAND);
    assert_eq!(shell_type, SHELL_TYPE);
    assert_eq!(request.operation, op);
    let request_id = request.request_id.clone();

    expect_pending(&mut allowed, &waker);
    assert_eq!(waker_counter.count(), 0);
    owner
        .respond(&request_id, true, None)
        .expect("first allow response");
    assert_eq!(waker_counter.count(), 1);
    assert!(owner.snapshot().is_empty());
    expect_decision(&mut allowed, &waker, ApprovalDecision::Allow);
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
    expect_decision(&mut denied, &waker, ApprovalDecision::Deny(None));
    assert!(owner.snapshot().is_empty());
}

#[test]
fn general_owner_receives_other_sessions_and_child_agents() {
    let broker = ApprovalBroker::new();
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
    expect_decision(&mut first, &waker, ApprovalDecision::Allow);
    expect_decision(&mut second, &waker, ApprovalDecision::Deny(None));
    assert!(owner.snapshot().is_empty());
}

#[test]
fn session_owner_takes_precedence_and_foreign_responses_are_rejected() {
    let broker = ApprovalBroker::new();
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
    expect_decision(&mut session_request, &waker, ApprovalDecision::Allow);
    expect_decision(&mut general_request, &waker, ApprovalDecision::Deny(None));
    assert!(session.snapshot().is_empty());
    assert!(general.snapshot().is_empty());
}

#[test]
fn duplicate_owners_are_rejected_without_disturbing_the_live_owner() {
    let broker = ApprovalBroker::new();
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
    expect_decision(&mut pending, &waker, ApprovalDecision::Allow);
}

#[test]
fn unknown_and_stale_responses_are_rejected() {
    let broker = ApprovalBroker::new();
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
    expect_decision(&mut pending, &waker, ApprovalDecision::Allow);
}

#[test]
fn deny_carries_nonblank_feedback_verbatim_and_allow_carries_none() {
    let broker = ApprovalBroker::new();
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
    expect_decision(&mut plain_deny, &waker, ApprovalDecision::Deny(None));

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
    expect_decision(&mut allowed, &waker, ApprovalDecision::Allow);
    assert!(owner.snapshot().is_empty());
}

#[test]
fn respond_rejects_invalid_feedback_without_consuming_request() {
    let broker = ApprovalBroker::new();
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
    let broker = ApprovalBroker::new();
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
        unavailable(ApprovalUnavailable::Disconnected),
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
    expect_decision(&mut second, &waker, ApprovalDecision::Allow);
}

#[test]
fn dropping_general_owner_disconnects_all_its_pending_requests() {
    let broker = ApprovalBroker::new();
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
        unavailable(ApprovalUnavailable::Disconnected),
    );
    expect_decision(
        &mut second,
        &waker,
        unavailable(ApprovalUnavailable::Disconnected),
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
        unavailable(ApprovalUnavailable::NoResponder)
    );
    let _replacement = broker
        .subscribe_general()
        .expect("general ownership is released on drop");
}

#[test]
fn dropping_request_future_retires_pending_state_and_rejects_late_response() {
    let broker = ApprovalBroker::new();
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
    let broker = ApprovalBroker::new();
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
        unavailable(ApprovalUnavailable::Unsubscribed),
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
        unavailable(ApprovalUnavailable::NoResponder),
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
    expect_decision(&mut second, &second_waker, ApprovalDecision::Allow);
    assert!(owner.snapshot().is_empty());
    drop(owner);
    assert!(replacement.snapshot().is_empty());
}

#[test]
fn unsubscribing_general_owner_releases_general_membership_while_held() {
    let broker = ApprovalBroker::new();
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
        unavailable(ApprovalUnavailable::Unsubscribed),
    );
    expect_decision(
        &mut second,
        &pending_waker,
        unavailable(ApprovalUnavailable::Unsubscribed),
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
    expect_decision(&mut third, &third_waker, ApprovalDecision::Allow);
}

#[test]
fn close_session_closes_dedicated_owner_without_affecting_other_sessions() {
    let broker = ApprovalBroker::new();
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
        unavailable(ApprovalUnavailable::SessionClosed),
    );
    expect_decision(
        &mut a_two,
        &waker,
        unavailable(ApprovalUnavailable::SessionClosed),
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
    expect_decision(&mut b_one, &waker, ApprovalDecision::Allow);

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
    expect_decision(&mut new_a, &waker, ApprovalDecision::Allow);
}

#[test]
fn close_session_fails_only_matching_pending_requests_owned_by_general_owner() {
    let broker = ApprovalBroker::new();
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
        unavailable(ApprovalUnavailable::SessionClosed),
    );
    expect_decision(
        &mut dedicated_a,
        &waker,
        unavailable(ApprovalUnavailable::SessionClosed),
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
    expect_decision(&mut general_b, &waker, ApprovalDecision::Allow);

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
        unavailable(ApprovalUnavailable::SessionClosed),
    );
    let remaining = general.snapshot();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].session_id, SessionId::new("session-c"));
    let c_id = remaining[0].request_id.clone();
    general
        .respond(&c_id, true, None)
        .expect("general owner remains active for session-c");
    expect_decision(&mut next_c, &waker, ApprovalDecision::Allow);
}

#[test]
fn owner_change_notification_wakes_on_every_transition_and_shutdown() {
    let broker = ApprovalBroker::new();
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
    expect_decision(&mut pending, &respond_waker, ApprovalDecision::Allow);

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
        unavailable(ApprovalUnavailable::Shutdown),
    );
}

#[test]
fn delivery_failed_resolves_only_the_owned_request_and_rejects_late_or_foreign_replies() {
    let broker = ApprovalBroker::new();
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
        unavailable(ApprovalUnavailable::DeliveryFailed),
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
    expect_decision(&mut second, &waker, ApprovalDecision::Allow);
    assert!(owner_a.snapshot().is_empty());
}

#[test]
fn explicit_decision_is_not_overwritten_by_later_lifecycle_or_delivery_events() {
    let broker = ApprovalBroker::new();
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
    expect_decision(&mut allowed, &waker, ApprovalDecision::Allow);

    let broker = ApprovalBroker::new();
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

    let broker = ApprovalBroker::new();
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
        unavailable(ApprovalUnavailable::SessionClosed),
    );

    let broker = ApprovalBroker::new();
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
        unavailable(ApprovalUnavailable::Unsubscribed),
    );

    let broker = ApprovalBroker::new();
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
        unavailable(ApprovalUnavailable::Shutdown),
    );
}

#[test]
fn approval_request_roundtrips_json_with_nested_shell_operation() {
    let broker = ApprovalBroker::new();
    let _owner = broker
        .subscribe_session(SessionId::new("session-json"))
        .expect("session owner");
    let mut command = String::from("  /bin/ls   -la\n");
    let expected_command = command.clone();
    let mut description = String::from("list workspace");
    let expected_description = description.clone();
    let operation = ApprovalOperation::Shell {
        kind: ShellOperationKind::External,
        target: "/bin/ls".to_string(),
        args: vec!["-la".to_string()],
        cwd: PathBuf::from("/workspace"),
        command: command.clone(),
        shell_type: "bash".to_string(),
    };
    let pending = broker.request(
        SessionId::new("session-json"),
        AgentId::new("session-json.agent-0"),
        TurnId::new("turn-9"),
        "call-9".to_string(),
        &description,
        operation.clone(),
    );
    command.push_str("mutated after admission");
    description.push_str(" mutated after admission");
    let request = only_request(&_owner);
    assert_eq!(
        request.operation, operation,
        "admission stores an owned copy of the original operation"
    );
    let ApprovalOperation::Shell {
        command: stored_command,
        shell_type,
        ..
    } = &request.operation
    else {
        panic!("expected a shell approval operation");
    };
    assert_eq!(
        stored_command, &expected_command,
        "admission stores an owned copy of the original command"
    );
    assert_eq!(shell_type, "bash");
    assert_eq!(
        request.description, expected_description,
        "admission stores an owned copy of the description"
    );

    let json = serde_json::to_value(&request).expect("serialize request");
    assert_eq!(json["session_id"], "session-json");
    assert_eq!(json["agent_id"], "session-json.agent-0");
    assert_eq!(json["turn_id"], "turn-9");
    assert_eq!(json["call_id"], "call-9");
    assert_eq!(json["description"], expected_description);
    assert!(json.get("kind").is_none(), "request carries nested operation only");
    assert_eq!(json["operation"]["type"], "shell");
    assert_eq!(json["operation"]["kind"], "external");
    assert_eq!(json["operation"]["target"], "/bin/ls");
    assert_eq!(json["operation"]["args"], serde_json::json!(["-la"]));
    assert_eq!(json["operation"]["cwd"], "/workspace");
    assert_eq!(json["operation"]["command"], expected_command);
    assert_eq!(json["operation"]["shell_type"], "bash");

    let decoded: ApprovalRequest =
        serde_json::from_value(json).expect("deserialize request");
    assert_eq!(decoded, request);
    match &decoded.operation {
        ApprovalOperation::Shell { command, args, .. } => {
            assert_ne!(command, &args.join(" "));
        }
        _ => panic!("expected a shell approval operation"),
    }
    drop(pending);
}

#[test]
fn file_approval_wire_is_tagged_and_omits_absent_destinations() {
    let broker = ApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-file"))
        .expect("session owner");
    let read_operation = ApprovalOperation::File {
        action: FileOperation::Read,
        workspace_root: PathBuf::from("/workspace"),
        path: PathBuf::from("missing.txt"),
        resolved_path: PathBuf::from("/workspace/missing.txt"),
        destination: None,
        resolved_destination: None,
    };
    let pending_read = broker.request(
        SessionId::new("session-file"),
        AgentId::new("session-file.agent-0"),
        TurnId::new("turn-1"),
        "call-read".to_string(),
        "Read a missing file",
        read_operation.clone(),
    );
    let request = only_request(&owner);
    assert_eq!(request.operation, read_operation);
    assert_eq!(request.description, "Read a missing file");
    let json = serde_json::to_value(&request).expect("serialize read request");
    assert_eq!(json["operation"]["type"], "file");
    assert_eq!(json["operation"]["action"], "read");
    assert_eq!(json["operation"]["workspace_root"], "/workspace");
    assert_eq!(json["operation"]["path"], "missing.txt");
    assert_eq!(json["operation"]["resolved_path"], "/workspace/missing.txt");
    assert!(json["operation"].get("destination").is_none());
    assert!(json["operation"].get("resolved_destination").is_none());
    let decoded: ApprovalRequest =
        serde_json::from_value(json).expect("deserialize read request");
    assert_eq!(decoded, request);
    owner
        .respond(&request.request_id, true, None)
        .expect("allow read");
    assert_eq!(
        block_on(pending_read),
        ApprovalDecision::Allow
    );

    let edit_operation = ApprovalOperation::File {
        action: FileOperation::Edit,
        workspace_root: PathBuf::from("/workspace"),
        path: PathBuf::from("source.txt"),
        resolved_path: PathBuf::from("/workspace/source.txt"),
        destination: Some(PathBuf::from("target.txt")),
        resolved_destination: Some(PathBuf::from("/workspace/target.txt")),
    };
    let pending_edit = broker.request(
        SessionId::new("session-file"),
        AgentId::new("session-file.agent-0"),
        TurnId::new("turn-2"),
        "call-edit".to_string(),
        "Move a file",
        edit_operation.clone(),
    );
    let request = only_request(&owner);
    let json = serde_json::to_value(&request).expect("serialize edit request");
    assert_eq!(json["operation"]["type"], "file");
    assert_eq!(json["operation"]["action"], "edit");
    assert_eq!(json["operation"]["destination"], "target.txt");
    assert_eq!(
        json["operation"]["resolved_destination"],
        "/workspace/target.txt"
    );
    let decoded: ApprovalRequest =
        serde_json::from_value(json).expect("deserialize edit request");
    assert_eq!(decoded.operation, edit_operation);
    owner
        .respond(&request.request_id, false, Some("Use another target".to_string()))
        .expect("deny edit");
    assert_eq!(
        block_on(pending_edit),
        deny_with("Use another target")
    );
    assert!(owner.snapshot().is_empty());
}

#[test]
fn mixed_shell_and_file_requests_keep_independent_operations_and_cancel_cleanly() {
    let broker = ApprovalBroker::new();
    let owner = broker.subscribe_general().expect("general owner");
    let shell_operation = operation(
        ShellOperationKind::Builtin,
        "pwd",
        &[],
        "/workspace",
    );
    let file_operation = ApprovalOperation::File {
        action: FileOperation::Write,
        workspace_root: PathBuf::from("/workspace"),
        path: PathBuf::from("out.txt"),
        resolved_path: PathBuf::from("/workspace/out.txt"),
        destination: None,
        resolved_destination: None,
    };
    let mut shell_pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-shell",
        &shell_operation,
    ));
    let mut file_pending = Box::pin(enqueue(
        &broker,
        "session-b",
        "session-b.agent-0",
        "turn-2",
        "call-file",
        &file_operation,
    ));
    let (_, waker) = counting_waker();
    expect_pending(&mut shell_pending, &waker);
    expect_pending(&mut file_pending, &waker);
    let snapshot = owner.snapshot();
    assert_eq!(snapshot.len(), 2);
    let shell_request = snapshot
        .iter()
        .find(|request| matches!(&request.operation, ApprovalOperation::Shell { .. }))
        .expect("shell request");
    let file_request = snapshot
        .iter()
        .find(|request| matches!(&request.operation, ApprovalOperation::File { .. }))
        .expect("file request");
    assert_eq!(shell_request.operation, shell_operation);
    assert_eq!(file_request.operation, file_operation);

    owner
        .respond(&file_request.request_id, true, None)
        .expect("allow file");
    expect_decision(&mut file_pending, &waker, ApprovalDecision::Allow);
    assert!(matches!(
        poll_once(&mut shell_pending, &waker),
        Poll::Pending
    ));
    drop(shell_pending);
    assert!(owner.snapshot().is_empty());
    let error = owner
        .respond(&shell_request.request_id, true, None)
        .expect_err("cancelled shell request is stale");
    assert!(matches!(error, CoreError::External { .. }));
}

#[cfg(unix)]
#[test]
fn non_utf8_file_operation_fails_delivery_without_disturbing_the_queue() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    fn non_utf8_path(prefix: &str) -> PathBuf {
        let mut bytes = prefix.as_bytes().to_vec();
        bytes.push(0xFF);
        PathBuf::from(OsString::from_vec(bytes))
    }

    fn file_operation(
        workspace_root: PathBuf,
        path: PathBuf,
        resolved_path: PathBuf,
        destination: Option<PathBuf>,
        resolved_destination: Option<PathBuf>,
    ) -> ApprovalOperation {
        ApprovalOperation::File {
            action: FileOperation::Read,
            workspace_root,
            path,
            resolved_path,
            destination,
            resolved_destination,
        }
    }

    let broker = ApprovalBroker::new();
    let owner = broker.subscribe_general().expect("general owner");
    let valid_shell = operation(ShellOperationKind::Builtin, "pwd", &[], "/workspace");
    let mut pending = Box::pin(enqueue(
        &broker,
        "session-a",
        "session-a.agent-0",
        "turn-1",
        "call-valid",
        &valid_shell,
    ));
    let (_, waker) = counting_waker();
    expect_pending(&mut pending, &waker);
    let before = owner.snapshot();
    assert_eq!(before.len(), 1);
    let before_revision = owner.revision();

    let cases = [
        (
            "workspace_root",
            file_operation(
                non_utf8_path("/workspace"),
                PathBuf::from("file"),
                PathBuf::from("/workspace/file"),
                None,
                None,
            ),
        ),
        (
            "path",
            file_operation(
                PathBuf::from("/workspace"),
                non_utf8_path("file"),
                PathBuf::from("/workspace/file"),
                None,
                None,
            ),
        ),
        (
            "resolved_path",
            file_operation(
                PathBuf::from("/workspace"),
                PathBuf::from("file"),
                non_utf8_path("/workspace/file"),
                None,
                None,
            ),
        ),
        (
            "destination",
            file_operation(
                PathBuf::from("/workspace"),
                PathBuf::from("file"),
                PathBuf::from("/workspace/file"),
                Some(non_utf8_path("move")),
                Some(PathBuf::from("/workspace/move")),
            ),
        ),
        (
            "resolved_destination",
            file_operation(
                PathBuf::from("/workspace"),
                PathBuf::from("file"),
                PathBuf::from("/workspace/file"),
                Some(PathBuf::from("move")),
                Some(non_utf8_path("/workspace/move")),
            ),
        ),
    ];
    for (field, operation) in cases {
        let decision = block_on(broker.request(
            SessionId::new("session-a"),
            AgentId::new("session-a.agent-0"),
            TurnId::new("turn-bad"),
            format!("call-{field}"),
            "Invalid file operation",
            operation,
        ));
        assert_eq!(
            decision,
            unavailable(ApprovalUnavailable::DeliveryFailed),
            "non-UTF-8 {field} must fail delivery"
        );
        let snapshot = owner.snapshot();
        assert_eq!(
            snapshot.len(),
            1,
            "rejected {field} request must not disturb the queue"
        );
        assert_eq!(snapshot[0], before[0]);
        assert_eq!(
            owner.revision(),
            before_revision,
            "rejected {field} request must not mutate owner state"
        );
    }

    let request_id = before[0].request_id.clone();
    owner
        .respond(&request_id, true, None)
        .expect("allow original request");
    expect_decision(&mut pending, &waker, ApprovalDecision::Allow);
    assert!(owner.snapshot().is_empty());

    let next = broker.request(
        SessionId::new("session-a"),
        AgentId::new("session-a.agent-0"),
        TurnId::new("turn-2"),
        "call-next".to_string(),
        "Read a file",
        file_operation(
            PathBuf::from("/workspace"),
            PathBuf::from("file"),
            PathBuf::from("/workspace/file"),
            None,
            None,
        ),
    );
    let snapshot = owner.snapshot();
    assert_eq!(snapshot.len(), 1, "valid file request still queues");
    owner
        .respond(&snapshot[0].request_id, true, None)
        .expect("allow next request");
    assert_eq!(block_on(next), ApprovalDecision::Allow);
}

#[test]
fn legacy_approval_request_without_preview_decodes_as_none_and_serializes_absent() {
    let legacy = serde_json::json!({
        "request_id": "approval-0000000000000001",
        "session_id": "session-legacy",
        "agent_id": "session-legacy.agent-0",
        "turn_id": "turn-1",
        "call_id": "call-legacy",
        "description": "echo original",
        "operation": {
            "type": "shell",
            "kind": "external",
            "target": "/bin/echo",
            "args": ["hello"],
            "cwd": "/workspace",
            "command": "echo hello",
            "shell_type": "bash"
        }
    });
    let decoded: ApprovalRequest =
        serde_json::from_value(legacy).expect("legacy request without preview must decode");
    assert_eq!(decoded.preview, None, "legacy sender carries no preview");

    let encoded = serde_json::to_value(&decoded).expect("serialize legacy-shaped request");
    assert!(
        encoded.get("preview").is_none(),
        "absent preview is omitted from the wire"
    );
}

#[test]
fn file_approval_preview_round_trips_kind_tagged_variants() {
    let cases = [
        (
            FileApprovalPreview::Read {
                start_line: Some(2),
                end_line: Some(5),
                start_char: None,
                end_char: Some(100),
                default_read_chars: 8000,
                content: None,
            },
            serde_json::json!({
                "kind": "read",
                "start_line": 2,
                "end_line": 5,
                "end_char": 100,
                "default_read_chars": 8000
            }),
        ),
        (
            FileApprovalPreview::Read {
                start_line: None,
                end_line: None,
                start_char: None,
                end_char: None,
                default_read_chars: 0,
                content: None,
            },
            serde_json::json!({ "kind": "read", "default_read_chars": 0 }),
        ),
        (
            FileApprovalPreview::EditPreimage,
            serde_json::json!({ "kind": "edit_preimage" }),
        ),
        (
            FileApprovalPreview::Write {
                content: "line one\nline two\n".to_string(),
            },
            serde_json::json!({
                "kind": "write",
                "content": "line one\nline two\n"
            }),
        ),
        (
            FileApprovalPreview::Edit {
                mode: "replace".to_string(),
                changes: "{\"edits\":[{\"old\":\"a\",\"new\":\"b\"}]}".to_string(),
            },
            serde_json::json!({
                "kind": "edit",
                "mode": "replace",
                "changes": "{\"edits\":[{\"old\":\"a\",\"new\":\"b\"}]}"
            }),
        ),
    ];
    for (preview, expected) in cases {
        let encoded = serde_json::to_value(&preview).expect("serialize preview");
        assert_eq!(encoded, expected);
        let decoded: FileApprovalPreview =
            serde_json::from_value(expected).expect("deserialize preview");
        assert_eq!(decoded, preview);
    }
}

#[test]
fn read_preview_default_read_chars_wire_and_broker_json() {
    for (bounds, count) in [
        ((None, None, None, None), 8000),
        ((None, None, None, None), 0),
        ((None, None, None, None), 12500),
        ((Some(3), Some(9), Some(2), Some(40)), 12500),
    ] {
        let (start_line, end_line, start_char, end_char) = bounds;
        let preview = FileApprovalPreview::Read {
            start_line,
            end_line,
            start_char,
            end_char,
            default_read_chars: count,
            content: None,
        };
        let encoded = serde_json::to_value(&preview).expect("serialize read preview");
        assert_eq!(encoded["kind"], "read");
        assert_eq!(encoded["default_read_chars"], count);
        let decoded: FileApprovalPreview =
            serde_json::from_value(encoded).expect("round-trip read preview");
        assert_eq!(decoded, preview);

        let broker = ApprovalBroker::new();
        let owner = broker
            .subscribe_session(SessionId::new("session-default-chars"))
            .expect("session owner");
        let pending = broker.request_with_preview(
            SessionId::new("session-default-chars"),
            AgentId::new("session-default-chars.agent-0"),
            TurnId::new("turn-1"),
            format!("call-{count}"),
            "Read source.txt",
            ApprovalOperation::File {
                action: FileOperation::Read,
                workspace_root: PathBuf::from("/workspace"),
                path: PathBuf::from("source.txt"),
                resolved_path: PathBuf::from("/workspace/source.txt"),
                destination: None,
                resolved_destination: None,
            },
            preview,
        );
        let request = only_request(&owner);
        let preview_json = owner
            .preview_json(&request.request_id)
            .expect("pending read preview json");
        let value: serde_json::Value =
            serde_json::from_str(&preview_json).expect("parse broker preview json");
        assert_eq!(value["default_read_chars"], count);
        drop(pending);
    }

    let legacy: FileApprovalPreview = serde_json::from_value(serde_json::json!({
        "kind": "read",
        "start_line": 4
    }))
    .expect("legacy read preview without default_read_chars");
    assert_eq!(
        legacy,
        FileApprovalPreview::Read {
            start_line: Some(4),
            end_line: None,
            start_char: None,
            end_char: None,
            default_read_chars: 8000,
            content: None,
        }
    );
}

#[test]
fn file_approval_preview_debug_redacts_preview_data() {
    let previews: [(FileApprovalPreview, &[&str]); 4] = [
        (
            FileApprovalPreview::Read {
                start_line: Some(7),
                end_line: Some(9),
                start_char: Some(11),
                end_char: Some(13),
                default_read_chars: 1234567,
                content: Some(ApprovalPreviewContent {
                    format: TextFormat::Plain,
                    text: "secret-read-preview-content".to_string(),
                }),
            },
            &["7", "9", "11", "13", "1234567", "secret-read-preview-content"],
        ),
        (
            FileApprovalPreview::EditPreimage,
            &["secret-preimage-content"],
        ),
        (
            FileApprovalPreview::Write {
                content: "secret-write-content".to_string(),
            },
            &["secret-write-content"],
        ),
        (
            FileApprovalPreview::Edit {
                mode: "secret-edit-mode".to_string(),
                changes: "secret-edit-changes".to_string(),
            },
            &["secret-edit-mode", "secret-edit-changes"],
        ),
    ];
    for (preview, forbidden) in previews {
        let debug = format!("{preview:?}");
        for &value in forbidden {
            assert!(
                !debug.contains(value),
                "Debug output must not expose preview data: {debug}"
            );
        }
    }
}

#[test]
fn read_preview_content_round_trips_and_keeps_runtime_version_off_wire() {
    assert_eq!(
        serde_json::to_value(TextFormat::Plain).unwrap(),
        serde_json::json!("plain")
    );
    assert_eq!(
        serde_json::to_value(TextFormat::Markdown).unwrap(),
        serde_json::json!("markdown")
    );
    for (wire, format) in [("plain", TextFormat::Plain), ("markdown", TextFormat::Markdown)] {
        let decoded: TextFormat =
            serde_json::from_value(serde_json::json!(wire)).expect("decode text format");
        assert_eq!(decoded, format);
        let copied: TextFormat = decoded;
        assert_eq!(copied, format);
    }

    let legacy: FileApprovalPreview = serde_json::from_value(serde_json::json!({
        "kind": "read",
        "default_read_chars": 8000
    }))
    .expect("legacy read preview without content");
    assert_eq!(
        legacy,
        FileApprovalPreview::Read {
            start_line: None,
            end_line: None,
            start_char: None,
            end_char: None,
            default_read_chars: 8000,
            content: None,
        }
    );
    assert!(serde_json::to_value(&legacy).unwrap().get("content").is_none());

    let runtime = VirtualReadApprovalPreview {
        content: ApprovalPreviewContent {
            format: TextFormat::Plain,
            text: "reviewer-only plain text".to_string(),
        },
        version: Some(VirtualFileVersion("secret-version-token".to_string())),
    };
    let preview = FileApprovalPreview::Read {
        start_line: None,
        end_line: None,
        start_char: None,
        end_char: None,
        default_read_chars: 8000,
        content: Some(runtime.content.clone()),
    };
    let encoded = serde_json::to_value(&preview).expect("serialize read content preview");
    assert_eq!(encoded["content"], serde_json::json!({
        "format": "plain",
        "text": "reviewer-only plain text"
    }));
    assert_eq!(
        serde_json::from_value::<FileApprovalPreview>(encoded.clone()).unwrap(),
        preview
    );
    let encoded_text = serde_json::to_string(&encoded).unwrap();
    assert!(!encoded_text.contains("version"));
    assert!(!encoded_text.contains("secret-version-token"));

    let markdown_content = ApprovalPreviewContent {
        format: TextFormat::Markdown,
        text: "**reviewer**".to_string(),
    };
    assert_eq!(
        serde_json::to_value(&markdown_content).unwrap(),
        serde_json::json!({"format": "markdown", "text": "**reviewer**"})
    );

    for content in [&runtime.content, &markdown_content] {
        let debug = format!("{content:?}");
        assert!(!debug.contains(&content.text), "direct content Debug redacted: {debug}");
    }
    let runtime_debug = format!("{runtime:?}");
    assert!(!runtime_debug.contains("reviewer-only plain text"));
    assert!(!runtime_debug.contains("secret-version-token"));
}

#[test]
fn owner_receives_request_preview_and_decision_binding_is_unchanged() {
    let broker = ApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-preview"))
        .expect("session owner");
    let operation = ApprovalOperation::File {
        action: FileOperation::Edit,
        workspace_root: PathBuf::from("/workspace"),
        path: PathBuf::from("source.txt"),
        resolved_path: PathBuf::from("/workspace/source.txt"),
        destination: None,
        resolved_destination: None,
    };
    let preview = FileApprovalPreview::Edit {
        mode: "replace".to_string(),
        changes: "secret-change-instructions".to_string(),
    };
    let pending = broker.request_with_preview(
        SessionId::new("session-preview"),
        AgentId::new("session-preview.agent-0"),
        TurnId::new("turn-1"),
        "call-preview".to_string(),
        "Edit source.txt",
        operation.clone(),
        preview.clone(),
    );
    let request = only_request(&owner);
    assert_eq!(request.operation, operation);
    assert_eq!(request.preview, Some(preview.clone()));
    let debug = format!("{request:?}");
    assert!(
        !debug.contains("secret-change-instructions"),
        "request Debug output must redact preview data"
    );
    let json = serde_json::to_value(&request).expect("serialize preview request");
    assert_eq!(json["preview"]["kind"], "edit");
    assert_eq!(json["preview"]["mode"], "replace");
    assert_eq!(json["preview"]["changes"], "secret-change-instructions");
    let decoded: ApprovalRequest =
        serde_json::from_value(json).expect("deserialize preview request");
    assert_eq!(decoded, request);

    owner
        .respond(&request.request_id, true, None)
        .expect("allow preview request");
    assert_eq!(block_on(pending), ApprovalDecision::Allow);
    assert!(owner.snapshot().is_empty());

    let ordinary = broker.request(
        SessionId::new("session-preview"),
        AgentId::new("session-preview.agent-0"),
        TurnId::new("turn-2"),
        "call-plain".to_string(),
        "Read source.txt",
        ApprovalOperation::File {
            action: FileOperation::Read,
            workspace_root: PathBuf::from("/workspace"),
            path: PathBuf::from("source.txt"),
            resolved_path: PathBuf::from("/workspace/source.txt"),
            destination: None,
            resolved_destination: None,
        },
    );
    let request = only_request(&owner);
    assert_eq!(request.preview, None);
    let json = serde_json::to_value(&request).expect("serialize ordinary request");
    assert!(json.get("preview").is_none());
    owner
        .respond(&request.request_id, false, Some("Do not read it".to_string()))
        .expect("deny ordinary request");
    assert_eq!(
        block_on(ordinary),
        deny_with("Do not read it")
    );
}

fn tracker_scope() -> (Scope, ApprovalWaitTracker) {
    let scope = Scope::new_root(ConfigDocument::new());
    let tracker = ApprovalWaitTracker::new();
    scope.set_local(&keys::TOOL_APPROVAL_WAIT, tracker.clone());
    (scope, tracker)
}

fn scoped_enqueue(
    broker: &ApprovalBroker,
    scope: &Scope,
    call: &str,
) -> impl Future<Output = ApprovalDecision> + Send + 'static {
    broker.request_scoped(
        scope,
        SessionId::new("session-a"),
        AgentId::new("session-a.agent-0"),
        TurnId::new("turn-1"),
        call.to_string(),
        DESCRIPTION,
        operation(
            ShellOperationKind::External,
            "/bin/echo",
            &["hello"],
            "/workspace",
        ),
    )
}

#[test]
fn bg_wait_scoped_requests_track_invocation_not_public_id_and_isolate_siblings() {
    let broker = ApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("subscribe session owner");
    let (parent_a, tracker_a) = tracker_scope();
    let scope_a = parent_a.fork();
    let (scope_b, tracker_b) = tracker_scope();

    // Same public call_id from two distinct invocation scopes must track each invocation's own clock.
    let mut first_a = Box::pin(scoped_enqueue(&broker, &scope_a, "public-call"));
    let second_a = Box::pin(scoped_enqueue(
        &broker,
        &scope_a.fork(),
        "different-public-call",
    ));
    let mut first_b = Box::pin(scoped_enqueue(&broker, &scope_b, "public-call"));

    assert_eq!(tracker_a.pending_count(), 2);
    assert!(tracker_a.is_pending());
    assert_eq!(tracker_b.pending_count(), 1);
    assert_eq!(owner.snapshot().len(), 3);

    // Ending one decision ends only its own guard immediately, before the future is polled.
    let by_arrival = owner.snapshot();
    let id_a1 = by_arrival[0].request_id.clone();
    let id_a2 = by_arrival[1].request_id.clone();
    let id_b = by_arrival[2].request_id.clone();

    owner
        .respond(&id_a1, true, None)
        .expect("allow first scope-a request");
    assert_eq!(tracker_a.pending_count(), 1);
    assert!(tracker_a.is_pending());
    assert_eq!(tracker_b.pending_count(), 1);

    // Dropping an unresolved request future (cancellation) ends its guard immediately.
    drop(second_a);
    assert!(!tracker_a.is_pending());
    assert_eq!(tracker_a.pending_count(), 0);
    assert!(!owner.contains_request(&id_a2));
    assert!(owner.contains_request(&id_b));

    expect_decision(&mut first_a, &counting_waker().1, ApprovalDecision::Allow);

    owner
        .respond(&id_b, false, Some("Not for sibling".to_string()))
        .expect("deny scope-b request");
    assert!(!tracker_b.is_pending());
    expect_decision(&mut first_b, &counting_waker().1, deny_with("Not for sibling"));
}

#[test]
fn bg_wait_scoped_guards_end_immediately_on_every_removal_path() {
    // 1. allow
    {
        let broker = ApprovalBroker::new();
        let owner = broker
            .subscribe_session(SessionId::new("session-a"))
            .expect("subscribe owner");
        let (scope, tracker) = tracker_scope();
        let mut pending = Box::pin(scoped_enqueue(&broker, &scope, "call-allow"));
        let request = only_request(&owner);
        assert!(tracker.is_pending());
        owner
            .respond(&request.request_id, true, None)
            .expect("allow");
        assert!(!tracker.is_pending());
        expect_decision(&mut pending, &counting_waker().1, ApprovalDecision::Allow);
    }

    // 2. delivery_failed (automatic unavailability via owner)
    {
        let broker = ApprovalBroker::new();
        let owner = broker
            .subscribe_session(SessionId::new("session-a"))
            .expect("subscribe owner");
        let (scope, tracker) = tracker_scope();
        let mut pending = Box::pin(scoped_enqueue(&broker, &scope, "call-delivery"));
        let request = only_request(&owner);
        assert!(tracker.is_pending());
        owner
            .delivery_failed(&request.request_id)
            .expect("delivery failed");
        assert!(!tracker.is_pending());
        expect_decision(
            &mut pending,
            &counting_waker().1,
            unavailable(ApprovalUnavailable::DeliveryFailed),
        );
    }

    // 3. unsubscribe
    {
        let broker = ApprovalBroker::new();
        let owner = broker
            .subscribe_session(SessionId::new("session-a"))
            .expect("subscribe owner");
        let (scope, tracker) = tracker_scope();
        let mut pending = Box::pin(scoped_enqueue(&broker, &scope, "call-unsub"));
        assert!(tracker.is_pending());
        owner.unsubscribe();
        assert!(!tracker.is_pending());
        expect_decision(
            &mut pending,
            &counting_waker().1,
            unavailable(ApprovalUnavailable::Unsubscribed),
        );
    }

    // 4. owner drop (disconnect) with an already-polled, waker-registered future
    {
        let broker = ApprovalBroker::new();
        let owner = broker
            .subscribe_session(SessionId::new("session-a"))
            .expect("subscribe owner");
        let (scope, tracker) = tracker_scope();
        let mut pending = Box::pin(scoped_enqueue(&broker, &scope, "call-drop-owner"));
        let (wake_counter, waker) = counting_waker();
        expect_pending(&mut pending, &waker);
        drop(owner);
        assert!(!tracker.is_pending());
        assert!(wake_counter.count() >= 1);
        expect_decision(
            &mut pending,
            &waker,
            unavailable(ApprovalUnavailable::Disconnected),
        );
    }

    // 5. close_session
    {
        let broker = ApprovalBroker::new();
        let owner = broker
            .subscribe_session(SessionId::new("session-a"))
            .expect("subscribe owner");
        let (scope, tracker) = tracker_scope();
        let mut pending = Box::pin(scoped_enqueue(&broker, &scope, "call-close"));
        assert!(tracker.is_pending());
        broker.close_session(&SessionId::new("session-a"));
        assert!(!tracker.is_pending());
        expect_decision(
            &mut pending,
            &counting_waker().1,
            unavailable(ApprovalUnavailable::SessionClosed),
        );
        drop(owner);
    }

    // 6. broker shutdown on drop while a request is still pending (future dropped afterwards)
    {
        let broker = ApprovalBroker::new();
        let owner = broker
            .subscribe_session(SessionId::new("session-a"))
            .expect("subscribe owner");
        let (scope, tracker) = tracker_scope();
        let mut pending = Box::pin(scoped_enqueue(&broker, &scope, "call-shutdown"));
        assert!(tracker.is_pending());
        drop(broker);
        assert!(!tracker.is_pending());
        assert_eq!(tracker.pending_count(), 0);
        expect_decision(
            &mut pending,
            &counting_waker().1,
            unavailable(ApprovalUnavailable::Shutdown),
        );
        drop(owner);
    }

    // 7. dropping a future after it polled Pending retires pending state immediately
    {
        let broker = ApprovalBroker::new();
        let owner = broker
            .subscribe_session(SessionId::new("session-a"))
            .expect("subscribe owner");
        let (scope, tracker) = tracker_scope();
        let mut pending = Box::pin(scoped_enqueue(&broker, &scope, "call-cancel"));
        let (_wake_counter, waker) = counting_waker();
        expect_pending(&mut pending, &waker);
        assert!(tracker.is_pending());
        drop(pending);
        assert!(!tracker.is_pending());
        assert_eq!(tracker.pending_count(), 0);
        assert!(owner.snapshot().is_empty());
    }
}

#[test]
fn bg_wait_unscoped_immediate_refusal_and_bare_scope_requests_are_untracked() {
    let broker = ApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("subscribe owner");
    let (scope, tracker) = tracker_scope();

    // Unscoped request and request_with_preview stay untracked even when the tracker exists elsewhere.
    let unscoped = broker.request(
        SessionId::new("session-a"),
        AgentId::new("session-a.agent-0"),
        TurnId::new("turn-1"),
        "unscoped-1".to_string(),
        DESCRIPTION,
        operation(
            ShellOperationKind::External,
            "/bin/echo",
            &["one"],
            "/workspace",
        ),
    );
    assert!(!tracker.is_pending());
    let previewed = broker.request_with_preview(
        SessionId::new("session-a"),
        AgentId::new("session-a.agent-0"),
        TurnId::new("turn-1"),
        "unscoped-2".to_string(),
        DESCRIPTION,
        operation(
            ShellOperationKind::External,
            "/bin/echo",
            &["two"],
            "/workspace",
        ),
        FileApprovalPreview::Write {
            content: "preview".to_string(),
        },
    );
    assert!(!tracker.is_pending());
    assert_eq!(owner.snapshot().len(), 2);
    for request in owner.snapshot() {
        owner
            .respond(&request.request_id, true, None)
            .expect("resolve unscoped");
    }
    assert_eq!(block_on(unscoped), ApprovalDecision::Allow);
    assert_eq!(block_on(previewed), ApprovalDecision::Allow);
    assert!(!tracker.is_pending());

    // NoResponder immediate failure creates no pending guard or pause interval.
    let no_responder = broker.request_scoped(
        &scope,
        SessionId::new("session-b"),
        AgentId::new("session-b.agent-0"),
        TurnId::new("turn-1"),
        "no-responder".to_string(),
        DESCRIPTION,
        operation(
            ShellOperationKind::External,
            "/bin/echo",
            &["hi"],
            "/workspace",
        ),
    );
    assert!(!tracker.is_pending());
    assert_eq!(
        block_on(no_responder),
        unavailable(ApprovalUnavailable::NoResponder)
    );
    assert_eq!(tracker.paused_duration(), std::time::Duration::ZERO);

    // Undeliverable request fails with DeliveryFailed before enqueue and stays untracked.
    let undeliverable = broker.request_scoped(
        &scope,
        SessionId::new("session-a"),
        AgentId::new("session-a.agent-0"),
        TurnId::new("turn-1"),
        "undeliverable".to_string(),
        DESCRIPTION,
        ApprovalOperation::McpTool {
            server_id: String::new(),
            tool_name: "search".to_string(),
            reference: "mcp://tools/1".to_string(),
            binding_version: 1,
        },
    );
    assert!(!tracker.is_pending());
    assert_eq!(
        block_on(undeliverable),
        unavailable(ApprovalUnavailable::DeliveryFailed)
    );
    assert_eq!(tracker.paused_duration(), std::time::Duration::ZERO);

    // Scoped request on a scope with no tracker works normally without tracking anything.
    let bare_scope = Scope::new_root(ConfigDocument::new());
    let mut bare = Box::pin(broker.request_scoped(
        &bare_scope,
        SessionId::new("session-a"),
        AgentId::new("session-a.agent-0"),
        TurnId::new("turn-1"),
        "bare-scope".to_string(),
        DESCRIPTION,
        operation(
            ShellOperationKind::External,
            "/bin/echo",
            &["bare"],
            "/workspace",
        ),
    ));
    let request = only_request(&owner);
    assert!(!tracker.is_pending());
    owner
        .respond(&request.request_id, true, None)
        .expect("allow bare scope request");
    expect_decision(&mut bare, &counting_waker().1, ApprovalDecision::Allow);
}

#[test]
fn bg_wait_preview_scoped_request_tracks_and_keeps_preview_and_decision_binding() {
    let broker = ApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("subscribe owner");
    let (scope, tracker) = tracker_scope();
    let preview = FileApprovalPreview::Write {
        content: "scoped preview content".to_string(),
    };
    let operation = ApprovalOperation::File {
        action: FileOperation::Write,
        workspace_root: PathBuf::from("/workspace"),
        path: PathBuf::from("note.txt"),
        resolved_path: PathBuf::from("/workspace/note.txt"),
        destination: None,
        resolved_destination: None,
    };
    let mut pending = Box::pin(broker.request_with_preview_scoped(
        &scope,
        SessionId::new("session-a"),
        AgentId::new("session-a.agent-0"),
        TurnId::new("turn-1"),
        "mcp-independent-public-id".to_string(),
        "Write note.txt",
        operation,
        preview.clone(),
    ));
    let request = only_request(&owner);
    assert_eq!(request.preview, Some(preview));
    assert_eq!(request.call_id, "mcp-independent-public-id");
    assert!(tracker.is_pending());
    let preview_json = owner
        .preview_json(&request.request_id)
        .expect("owner can read preview json");
    assert!(preview_json.contains("scoped preview content"));

    owner
        .respond(&request.request_id, false, Some("Use another file".to_string()))
        .expect("deny scoped preview");
    assert!(!tracker.is_pending());
    assert_eq!(tracker.pending_count(), 0);
    expect_decision(&mut pending, &counting_waker().1, deny_with("Use another file"));
}

struct SnapshotOnWake {
    owner: Arc<ApprovalOwner>,
    calls: AtomicUsize,
}

impl Wake for SnapshotOnWake {
    fn wake(self: Arc<Self>) {
        let _ = self.owner.snapshot();
        self.calls.fetch_add(1, Ordering::SeqCst);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let _ = self.owner.snapshot();
        self.calls.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn bg_wait_tracker_wakers_can_read_broker_without_deadlock() {
    let broker = ApprovalBroker::new();
    let owner = Arc::new(
        broker
            .subscribe_session(SessionId::new("session-a"))
            .expect("subscribe owner"),
    );
    let (scope, tracker) = tracker_scope();
    let reentrant = Arc::new(SnapshotOnWake {
        owner: Arc::clone(&owner),
        calls: AtomicUsize::new(0),
    });
    let thread_waker = Waker::from(Arc::clone(&reentrant));

    let (tx, rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let mut cx = Context::from_waker(&thread_waker);
        assert!(tracker.poll_change(0, &mut cx).is_pending());
        // Enqueue commits tracker pause inside broker lock but dispatches notifications after unlock.
        let pending = broker.request_scoped(
            &scope,
            SessionId::new("session-a"),
            AgentId::new("session-a.agent-0"),
            TurnId::new("turn-1"),
            "call-wake-1".to_string(),
            DESCRIPTION,
            operation(ShellOperationKind::External, "/bin/echo", &["a"], "/workspace"),
        );
        assert_eq!(owner.snapshot().len(), 1);
        assert!(tracker.is_pending());

        // Respond drops the pending guard (tracker end transition) outside broker lock.
        let rev = tracker.revision();
        assert!(tracker.poll_change(rev, &mut cx).is_pending());
        let first_id = owner.snapshot()[0].request_id.clone();
        owner
            .respond(&first_id, true, None)
            .expect("allow tracked request");
        drop(pending);

        // Bulk removal via close_session also drops guards outside broker lock.
        let _second = broker.request_scoped(
            &scope,
            SessionId::new("session-a"),
            AgentId::new("session-a.agent-0"),
            TurnId::new("turn-1"),
            "call-wake-2".to_string(),
            DESCRIPTION,
            operation(ShellOperationKind::External, "/bin/echo", &["b"], "/workspace"),
        );
        assert_eq!(owner.snapshot().len(), 1);
        let rev = tracker.revision();
        assert!(tracker.poll_change(rev, &mut cx).is_pending());
        broker.close_session(&SessionId::new("session-a"));
        assert!(!tracker.is_pending());

        // Drop-based cancellation after re-subscribing owner still wakes outside broker lock.
        let owner2 = broker
            .subscribe_session(SessionId::new("session-b"))
            .expect("resubscribe owner for session b");
        let rev = tracker.revision();
        assert!(tracker.poll_change(rev, &mut cx).is_pending());
        let third = broker.request_scoped(
            &scope,
            SessionId::new("session-b"),
            AgentId::new("session-b.agent-0"),
            TurnId::new("turn-1"),
            "call-wake-3".to_string(),
            DESCRIPTION,
            operation(ShellOperationKind::External, "/bin/echo", &["c"], "/workspace"),
        );
        drop(third);
        drop(owner2);
        tx.send(()).expect("send completion");
    });
    rx.recv_timeout(std::time::Duration::from_secs(5))
        .expect("broker tracker transitions deadlocked on reentrant waker");
    handle.join().expect("worker thread finished cleanly");
    assert!(reentrant.calls.load(Ordering::SeqCst) >= 3);
}

#[test]
fn bg_wait_scoped_already_cancelled_scope_is_refused_without_enqueue() {
    let broker = ApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("subscribe owner");
    let (scope, tracker) = tracker_scope();
    scope.cancel();

    let mut pending = Box::pin(scoped_enqueue(&broker, &scope, "pre-cancelled"));
    assert!(poll_once(&mut pending, &counting_waker().1).is_pending());
    assert!(owner.snapshot().is_empty());
    assert!(!tracker.is_pending());
    assert_eq!(tracker.pending_count(), 0);
    assert_eq!(tracker.paused_duration(), std::time::Duration::ZERO);
    drop(pending);

    let mut preview_pending = Box::pin(broker.request_with_preview_scoped(
        &scope,
        SessionId::new("session-a"),
        AgentId::new("session-a.agent-0"),
        TurnId::new("turn-1"),
        "pre-cancelled-preview".to_string(),
        DESCRIPTION,
        operation(ShellOperationKind::External, "/bin/echo", &["p"], "/workspace"),
        FileApprovalPreview::Write {
            content: "preview".to_string(),
        },
    ));
    assert!(poll_once(&mut preview_pending, &counting_waker().1).is_pending());
    assert!(owner.snapshot().is_empty());
    assert!(!tracker.is_pending());

    // Unscoped requests do not bind scope cancellation and remain untracked.
    let unscoped = broker.request(
        SessionId::new("session-a"),
        AgentId::new("session-a.agent-0"),
        TurnId::new("turn-1"),
        "unscoped-on-cancelled".to_string(),
        DESCRIPTION,
        operation(ShellOperationKind::External, "/bin/echo", &["u"], "/workspace"),
    );
    assert_eq!(owner.snapshot().len(), 1);
    assert!(!tracker.is_pending());
    let id = owner.snapshot()[0].request_id.clone();
    owner.respond(&id, true, None).expect("allow unscoped");
    assert_eq!(block_on(unscoped), ApprovalDecision::Allow);
}

#[test]
fn bg_wait_scoped_cancellation_retires_when_polled_and_drop_cleanup_stays_idempotent() {
    let broker = ApprovalBroker::new();
    let owner = broker
        .subscribe_session(SessionId::new("session-a"))
        .expect("subscribe owner");
    let (scope, tracker) = tracker_scope();
    let (_sibling_scope, sibling_tracker) = tracker_scope();

    let mut pending = Box::pin(scoped_enqueue(&broker, &scope, "cancel-me"));
    let (wake_counter, waker) = counting_waker();
    expect_pending(&mut pending, &waker);
    assert!(tracker.is_pending());
    assert_eq!(owner.snapshot().len(), 1);

    scope.cancel();
    assert!(wake_counter.count() >= 1, "scope token cancellation wakes waiter");
    // Pending state is retired when the request future is polled, not by token cancellation alone.
    assert_eq!(owner.snapshot().len(), 1);
    assert!(tracker.is_pending());

    // Cancellation remains distinct from a decision: poll retires pending state, stays Pending.
    assert!(poll_once(&mut pending, &waker).is_pending());
    assert!(owner.snapshot().is_empty());
    assert!(!tracker.is_pending());
    assert_eq!(tracker.pending_count(), 0);
    assert!(!sibling_tracker.is_pending());

    // Re-polling a retired future is safe and never resumes a completed cancellation future.
    assert!(poll_once(&mut pending, &waker).is_pending());

    let stale_id = "approval-0000000000000000".to_string();
    assert!(owner.respond(&stale_id, true, None).is_err());
    assert!(owner.snapshot().is_empty());

    // Dropping after cancellation retirement performs the same idempotent cleanup once.
    drop(pending);
    assert!(!tracker.is_pending());
    assert_eq!(tracker.pending_count(), 0);

    // Cancel before first poll retires the already-enqueued request on first poll.
    let (scope2, tracker2) = tracker_scope();
    let mut pending2 = Box::pin(scoped_enqueue(&broker, &scope2, "cancel-before-first-poll"));
    assert_eq!(owner.snapshot().len(), 1);
    scope2.cancel();
    assert!(poll_once(&mut pending2, &waker).is_pending());
    assert!(owner.snapshot().is_empty());
    assert!(!tracker2.is_pending());
    drop(pending2);
    assert!(!tracker2.is_pending());
}

