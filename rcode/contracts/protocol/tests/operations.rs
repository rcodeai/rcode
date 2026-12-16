use rcode_core::Scope;
use rcode_protocol::{
    ActivityStatus, OperationContext, OperationId, OperationIdIssuer, OperationMessage,
    OperationSource, ReloadTerminalEvent, ReloadTerminalObserver, ReloadTerminalStatus, SessionId,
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
fn operation_sources_have_unique_instance_ids_and_stable_kinds() {
    let tui = OperationSource::cli(true);
    let second_tui = OperationSource::cli(true);
    let plain = OperationSource::cli(false);
    let rpc = OperationSource::rpc();
    let second_rpc = OperationSource::rpc();
    let sources = [tui, second_tui, plain, rpc, second_rpc];
    let identities: HashSet<_> = sources
        .iter()
        .map(|source| source.to_string())
        .collect();

    assert_eq!(identities.len(), sources.len());
    assert_eq!(tui.kind(), "tui");
    assert!(tui.to_string().starts_with("tui:"));
    assert_eq!(plain.kind(), "plain");
    assert!(plain.to_string().starts_with("plain:"));
    assert_eq!(rpc.kind(), "rpc");
    assert!(rpc.to_string().starts_with("rpc:"));
    assert_eq!(OperationSource::Watcher.kind(), "watcher");
    assert_eq!(OperationSource::Watcher.to_string(), "watcher");
    assert_eq!(OperationSource::Signal.kind(), "signal");
    assert_eq!(OperationSource::Internal.kind(), "internal");
    assert_eq!(OperationSource::Internal.to_string(), "internal");
    assert_eq!(OperationSource::default(), OperationSource::Internal);

    let background = OperationMessage::background(
        OperationSource::Watcher,
        ActivityStatus::Succeeded,
        "Configuration reloaded".to_string(),
    );
    assert_eq!(background.operation_id, None);
    assert_eq!(background.source, OperationSource::Watcher);
    assert_eq!(background.status, ActivityStatus::Succeeded);
    assert_eq!(background.content, "Configuration reloaded");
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

#[test]
fn source_and_completion_authority_flow_to_the_primary_message() {
    let operation_id = OperationIdIssuer::new()
        .issue()
        .expect("operation ID must be issued");
    let source = OperationSource::rpc();
    let root = OperationContext::new(operation_id.clone()).with_source(source);
    let nested = root.nested().nested();

    assert!(root.is_completion_owner());
    assert_eq!(root.source(), source);
    assert_eq!(nested.source(), source);
    assert!(!nested.is_completion_owner());
    assert!(nested.take_completion().is_none());

    let session_id = SessionId::new("session-1");
    let (message, event) = root
        .take_completion()
        .expect("only the root can take the completion permit")
        .into_message_and_event(
            "session.close".to_string(),
            ActivityStatus::Succeeded,
            Some(session_id.clone()),
            "Closed session session-1".to_string(),
        );

    assert_eq!(message.operation_id, Some(operation_id.clone()));
    assert_eq!(message.source, source);
    assert_eq!(message.status, ActivityStatus::Succeeded);
    assert_eq!(message.content, "Closed session session-1");
    assert_eq!(event.operation_id, operation_id);
    assert_eq!(event.kind, "session.close");
    assert_eq!(event.status, ActivityStatus::Succeeded);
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
