use rcode_core::Scope;
use rcode_protocol::{
    ActivityStatus, OperationContext, OperationId, OperationIdIssuer, ReloadTerminalEvent,
    ReloadTerminalObserver, ReloadTerminalStatus, SessionId,
};
use serde_json::Map;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::thread;

#[test]
fn root_scope_shares_one_issuer_across_frontends_and_concurrent_operations() {
    let root = Scope::new_root(Map::new());
    let first_frontend = root.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    let second_frontend = root.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    assert!(Arc::ptr_eq(&first_frontend, &second_frontend));

    let workers: Vec<_> = (0..4)
        .map(|_| {
            let issuer = Arc::clone(&first_frontend);
            thread::spawn(move || {
                (0..64)
                    .map(|_| issuer.issue().expect("operation ID must be issued"))
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let issued: Vec<OperationId> = workers
        .into_iter()
        .flat_map(|worker| worker.join().expect("issuer worker must finish"))
        .collect();
    let unique: HashSet<OperationId> = issued.iter().cloned().collect();

    assert_eq!(issued.len(), 256);
    assert_eq!(unique.len(), issued.len(), "shared issuance must not reuse IDs");
}

#[test]
fn nested_contexts_share_identity_but_only_the_root_owns_completion() {
    let operation_id = OperationIdIssuer::new()
        .issue()
        .expect("operation ID must be issued");
    let root = OperationContext::new(operation_id.clone());
    assert!(root.is_completion_owner());

    let nested = root.nested();
    let nested_child = nested.nested();
    assert_eq!(nested.operation_id(), &operation_id);
    assert_eq!(nested_child.operation_id(), &operation_id);
    assert!(!nested.is_completion_owner());
    assert!(!nested_child.is_completion_owner());
    assert!(nested.take_completion().is_none());
    assert!(nested_child.take_completion().is_none());

    let session_id = SessionId::new("session-1");
    let event = root
        .take_completion()
        .expect("only the root can take the completion permit")
        .into_event(
            "session.close".to_string(),
            ActivityStatus::Succeeded,
            Some(session_id.clone()),
        );
    assert_eq!(event.operation_id, operation_id);
    assert_eq!(event.session_id, Some(session_id));
}

#[derive(Default)]
struct RecordingReloadObserver {
    events: Mutex<Vec<ReloadTerminalEvent>>,
}

impl ReloadTerminalObserver for RecordingReloadObserver {
    fn deliver_reserved(&self, event: ReloadTerminalEvent) {
        self.events
            .lock()
            .expect("reload event lock must not be poisoned")
            .push(event);
    }
}

#[test]
fn nested_reload_contexts_share_a_one_shot_private_terminal_route() {
    let operation_id = OperationIdIssuer::new()
        .issue()
        .expect("operation ID must be issued");
    let observer = Arc::new(RecordingReloadObserver::default());
    let root = OperationContext::with_reload_terminal_observer(
        operation_id.clone(),
        Arc::clone(&observer) as Arc<dyn ReloadTerminalObserver>,
    );
    let nested = root.nested();

    assert!(nested.notify_reload_terminal(ReloadTerminalStatus::Partial, Some(7)));
    assert!(!root.notify_reload_terminal(ReloadTerminalStatus::Applied, Some(8)));
    assert_eq!(
        observer.events.lock().expect("reload event lock").as_slice(),
        &[ReloadTerminalEvent {
            operation_id,
            status: ReloadTerminalStatus::Partial,
            version: Some(7),
        }]
    );
}
