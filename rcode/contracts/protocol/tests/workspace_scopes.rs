//! Workspace Scope lookup and envelope-audience contract tests (`PROTO-API-06`, `PROTO-ACC-31`).

use rcode_core::{CoreError, EventReceiver, Scope, ScopeFilter, ScopeId};
use rcode_protocol::{
    operation_message_kinds, topics, ActivityCompletedEvent, ActivityStatus, OperationIdIssuer,
    OperationMessage, OperationSource, SessionId, WorkspaceScopes,
};
use serde_json::{json, Map};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

const CANONICAL_CWD: &str = "/canonical/workspace-d";

struct NoopWake;

impl Wake for NoopWake {
    fn wake(self: Arc<Self>) {}
}

fn poll_ready<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(NoopWake));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match Future::poll(future.as_mut(), &mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => panic!("in-memory Broadcast publish must complete on first poll"),
        }
    }
}

#[derive(Default)]
struct MockWorkspaceScopes {
    by_directory: Mutex<HashMap<String, Scope>>,
    by_session: Mutex<HashMap<(SessionId, ScopeId), Scope>>,
}

impl WorkspaceScopes for MockWorkspaceScopes {
    fn workspace_for_session(
        &self,
        session_id: &SessionId,
        session_scope: ScopeId,
    ) -> Option<Scope> {
        self.by_session
            .lock()
            .unwrap()
            .get(&(session_id.clone(), session_scope))
            .cloned()
    }

    fn workspace_for_directory(&self, canonical_cwd: &str) -> Option<Scope> {
        self.by_directory.lock().unwrap().get(canonical_cwd).cloned()
    }
}

fn new_root() -> Scope {
    Scope::new_root(Map::new())
}

fn sample_message() -> OperationMessage {
    OperationMessage {
        operation_id: Some(OperationIdIssuer::new().issue().unwrap()),
        kind: operation_message_kinds::CONFIG_SET,
        source: OperationSource::Internal,
        status: ActivityStatus::Succeeded,
        content: "project setting updated".to_string(),
    }
}

fn sample_activity(operation_id: rcode_protocol::OperationId) -> ActivityCompletedEvent {
    ActivityCompletedEvent {
        operation_id,
        kind: operation_message_kinds::CONFIG_SET.to_string(),
        status: ActivityStatus::Succeeded,
        session_id: Some(SessionId::new("session-local-only")),
    }
}

fn drain<T: Send + Sync + 'static>(receiver: &mut EventReceiver<T>) -> Vec<rcode_core::EventEnvelope<T>> {
    receiver.drain_observer_snapshot().expect("observer receiver")
}

// Spec: PROTO-ACC-31(a), PROTO-API-06
#[test]
fn ws_notice_dyn_service_registration_and_ancestor_lookup() {
    fn assert_object_safe(_: &dyn WorkspaceScopes) {}
    let unregistered = new_root();
    assert!(unregistered.service::<dyn WorkspaceScopes>().is_none());

    let root = new_root();
    let ws = root.fork();
    let session = root.fork();
    let mock = Arc::new(MockWorkspaceScopes::default());
    mock.by_directory
        .lock()
        .unwrap()
        .insert(CANONICAL_CWD.to_string(), ws.clone());
    mock.by_session
        .lock()
        .unwrap()
        .insert((SessionId::new("s1"), session.id()), ws.clone());

    let service: Arc<dyn WorkspaceScopes> = mock;
    assert_object_safe(service.as_ref());
    root.register_service::<dyn WorkspaceScopes>(Arc::clone(&service))
        .expect("first root registration succeeds");
    let duplicate = root.register_service::<dyn WorkspaceScopes>(Arc::new(MockWorkspaceScopes::default()));
    assert!(matches!(duplicate, Err(CoreError::DuplicateService(_))));

    let from_root = root.service::<dyn WorkspaceScopes>().expect("root service");
    let from_child = session.service::<dyn WorkspaceScopes>().expect("inherited child service");
    assert!(Arc::ptr_eq(&service, &from_root));
    assert!(Arc::ptr_eq(&service, &from_child));
    assert!(root.service::<dyn WorkspaceScopes>().is_some());

    let resolved = from_child
        .workspace_for_directory(CANONICAL_CWD)
        .expect("bound cwd resolves");
    assert_eq!(resolved.id(), ws.id());
    assert!(from_root
        .workspace_for_directory("/canonical/../canonical/workspace-d")
        .is_none());
    assert!(from_root.workspace_for_directory("").is_none());

    let s1 = SessionId::new("s1");
    assert_eq!(
        from_child.workspace_for_session(&s1, session.id()).map(|s| s.id()),
        Some(ws.id())
    );
    assert!(from_child.workspace_for_session(&s1, root.id()).is_none());
    assert!(from_child
        .workspace_for_session(&SessionId::new("unknown"), session.id())
        .is_none());
}

// Spec: PROTO-ACC-31(b), PROTO-ACC-31(c), PROTO-API-06
#[test]
fn ws_notice_workspace_envelope_scope_filters_and_payload_shape() {
    let root = new_root();
    let ws = root.fork();
    let other_ws = root.fork();
    let session_scope = root.fork();
    assert_eq!(ws.parent_id(), Some(root.id()));
    assert_eq!(ws.lineage().as_ref(), &[root.id(), ws.id()]);
    assert_eq!(session_scope.parent_id(), Some(root.id()));

    let bus = root.event_bus();
    let mut exact_ws_msg = bus
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(ws.id()))
        .unwrap();
    let mut exact_root_msg = bus
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(root.id()))
        .unwrap();
    let mut exact_other_msg = bus
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(other_ws.id()))
        .unwrap();
    let mut subtree_ws_msg = bus
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::Subtree(ws.id()))
        .unwrap();
    let mut all_msg = bus
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .unwrap();
    let mut exact_ws_act = bus
        .subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::Exact(ws.id()))
        .unwrap();
    let mut exact_root_act = bus
        .subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::Exact(root.id()))
        .unwrap();

    let message = sample_message();
    let source_text = message.source.to_string();
    poll_ready(message.clone().publish(&ws)).expect("publish message on ws");

    let issuer = OperationIdIssuer::new();
    let operation_id = issuer.issue().unwrap();
    let activity = sample_activity(operation_id.clone());
    poll_ready(bus.publish(
        &topics::ACTIVITY_COMPLETED,
        &ws,
        source_text.clone(),
        Some(operation_id.as_str().to_string()),
        activity,
    ))
    .expect("publish activity on ws");

    // A Session Scope is a root child and NOT a descendant of the Workspace Scope.
    poll_ready(sample_message().publish(&session_scope)).expect("publish session message");

    let ws_envelopes = drain(&mut exact_ws_msg);
    assert_eq!(ws_envelopes.len(), 1);
    assert_eq!(ws_envelopes[0].scope_id, ws.id());
    assert_eq!(ws_envelopes[0].scope_lineage.as_ref(), &[root.id(), ws.id()]);
    assert_eq!(ws_envelopes[0].source, source_text);
    assert!(!ws_envelopes[0].source.contains(CANONICAL_CWD));

    assert!(drain(&mut exact_root_msg).is_empty());
    assert!(drain(&mut exact_other_msg).is_empty());
    let subtree_envelopes = drain(&mut subtree_ws_msg);
    assert_eq!(subtree_envelopes.len(), 1);
    assert_eq!(subtree_envelopes[0].scope_id, ws.id());
    assert_eq!(drain(&mut all_msg).len(), 2);

    let act_envelopes = drain(&mut exact_ws_act);
    assert_eq!(act_envelopes.len(), 1);
    assert_eq!(act_envelopes[0].scope_id, ws.id());
    assert_eq!(act_envelopes[0].scope_lineage.as_ref(), &[root.id(), ws.id()]);
    assert_eq!(
        act_envelopes[0].correlation_id.as_deref(),
        Some(operation_id.as_str())
    );
    assert!(drain(&mut exact_root_act).is_empty());

    // Payload wire JSON carries no session routing key or canonical cwd.
    let activity_json = serde_json::to_value(&*act_envelopes[0].payload).unwrap();
    assert_eq!(
        activity_json,
        json!({
            "operation_id": operation_id,
            "kind": operation_message_kinds::CONFIG_SET,
            "status": "succeeded",
        })
    );
    assert!(!activity_json.to_string().contains(CANONICAL_CWD));
    assert_eq!(ws_envelopes[0].payload.kind, operation_message_kinds::CONFIG_SET);
    assert_eq!(ws_envelopes[0].payload.content, "project setting updated");
    assert!(!ws_envelopes[0].payload.content.contains(CANONICAL_CWD));
}

// Spec: PROTO-ACC-31(a), PROTO-ACC-31(d), PROTO-API-06
#[test]
fn ws_notice_unbound_lookup_never_downgrades_and_global_stays_root() {
    let root = new_root();
    let ws = root.fork();
    let service: Arc<dyn WorkspaceScopes> = Arc::new(MockWorkspaceScopes::default());
    root.register_service::<dyn WorkspaceScopes>(service).unwrap();

    let mut root_msg = root
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(root.id()))
        .unwrap();
    let mut root_act = root
        .event_bus()
        .subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::Exact(root.id()))
        .unwrap();
    let mut ws_msg = root
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(ws.id()))
        .unwrap();

    // Simulated workspace-targeted operation consuming a one-shot permit once.
    let permits = std::sync::atomic::AtomicUsize::new(1);
    let run_project_op = |root: &Scope, cwd: &str| -> (bool, &'static str) {
        assert_eq!(
            permits.try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |value| value.checked_sub(1),
            ),
            Ok(1),
            "permit consumed once"
        );
        let direct = (true, "unchanged-direct-result");
        let scopes = root.service::<dyn WorkspaceScopes>().unwrap();
        let Some(target) = scopes.workspace_for_directory(cwd) else {
            return direct;
        };
        let message = sample_message();
        let source = message_source(&message);
        let activity = sample_activity(message.operation_id.clone().unwrap());
        poll_ready(message.publish(&target)).unwrap();
        poll_ready(target.event_bus().publish(
            &topics::ACTIVITY_COMPLETED,
            &target,
            source,
            None,
            activity,
        ))
        .unwrap();
        direct
    };
    fn message_source(message: &OperationMessage) -> String {
        message.source.to_string()
    }

    let result = run_project_op(&root, CANONICAL_CWD);
    assert_eq!(result, (true, "unchanged-direct-result"));
    assert_eq!(permits.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(drain(&mut root_msg).is_empty());
    assert!(drain(&mut root_act).is_empty());
    assert!(drain(&mut ws_msg).is_empty());

    // Missing WorkspaceScopes service also never falls back to root.
    let bare_root = new_root();
    assert!(bare_root.service::<dyn WorkspaceScopes>().is_none());

    // A genuinely global operation still publishes on root Scope.
    poll_ready(sample_message().publish(&root)).unwrap();
    assert_eq!(drain(&mut root_msg).len(), 1);
}
