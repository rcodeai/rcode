use rcode_core::{DeliveryMode, Scope};
use rcode_protocol::{
    operation_message_kinds, topics, ActivityStatus, ModelCatalogUpdatedEvent, OperationContext,
    OperationId, OperationIdIssuer, OperationMessage, OperationSource, ReloadTerminalEvent,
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
        operation_message_kinds::CONFIG_RELOAD,
        "Configuration reloaded".to_string(),
    );
    assert_eq!(background.operation_id, None);
    assert_eq!(background.source, OperationSource::Watcher);
    assert_eq!(background.status, ActivityStatus::Succeeded);
    assert_eq!(background.kind, operation_message_kinds::CONFIG_RELOAD);
    assert_eq!(background.content, "Configuration reloaded");
}

#[test]
fn operation_message_kind_ids_are_stable() {
    assert_eq!(
        [
            operation_message_kinds::SESSION_CREATE,
            operation_message_kinds::SESSION_CLOSE,
            operation_message_kinds::SESSION_DELETE,
            operation_message_kinds::SESSION_MODEL_UPDATE,
            operation_message_kinds::CONFIG_RELOAD,
            operation_message_kinds::CONFIG_SET,
            operation_message_kinds::CONFIG_UNSET,
            operation_message_kinds::CONFIG_SAVE,
            operation_message_kinds::CONFIG_EXTENSION_CONFLICT,
            operation_message_kinds::CONFIG_EXTENSION_RESTART_REJECTED,
            operation_message_kinds::SUBAGENT_FAILED,
            operation_message_kinds::SUBAGENT_CANCELLED,
            operation_message_kinds::SUBAGENT_MAX_ITERATIONS,
            operation_message_kinds::MODEL_CATALOG_REFRESH,
            operation_message_kinds::BALANCE_REBALANCE,
            operation_message_kinds::CONTEXT_COMPACT,
            operation_message_kinds::PROVIDER_AUTH_ACTION,
            operation_message_kinds::PROVIDER_AUTH_CHALLENGE,
            operation_message_kinds::PROVIDER_AUTH_RESULT,
            operation_message_kinds::VAULT_KEY_FILE_FALLBACK,
            operation_message_kinds::VAULT_KEY_MIGRATED,
        ],
        [
            "session.create",
            "session.close",
            "session.delete",
            "session.model.update",
            "config.reload",
            "config.set",
            "config.unset",
            "config.save",
            "config.extension.conflict",
            "config.extension.restart_rejected",
            "subagent.failed",
            "subagent.cancelled",
            "subagent.max_iterations",
            "model.catalog.refresh",
            "balance.rebalance",
            "context.compact",
            "provider.auth.action",
            "provider.auth.challenge",
            "provider.auth.result",
            "vault.key_file_fallback",
            "vault.key_migrated",
        ]
    );
}

#[test]
fn model_catalog_update_topic_has_a_strict_typed_broadcast_payload() {
    let topic: &rcode_core::EventTopic<ModelCatalogUpdatedEvent> = &topics::MODELS_UPDATED;
    assert_eq!(topic.name(), "models.updated");
    assert_eq!(topic.delivery(), DeliveryMode::Broadcast);

    let event = ModelCatalogUpdatedEvent {
        provider_id: "configured-provider".to_string(),
        generation: 42,
        count: 3,
    };
    let encoded = serde_json::to_value(&event).expect("catalog update must serialize");
    assert_eq!(
        encoded,
        serde_json::json!({
            "provider_id": "configured-provider",
            "generation": 42,
            "count": 3,
        })
    );
    assert_eq!(
        serde_json::from_value::<ModelCatalogUpdatedEvent>(encoded)
            .expect("catalog update must deserialize"),
        event
    );
    assert!(serde_json::from_value::<ModelCatalogUpdatedEvent>(serde_json::json!({
        "provider_id": "configured-provider",
        "generation": 42,
        "count": 3,
        "operation_id": null,
    }))
    .is_err());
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
            operation_message_kinds::SESSION_CLOSE,
            "Closed session session-1".to_string(),
        );

    assert_eq!(message.operation_id, Some(operation_id.clone()));
    assert_eq!(message.source, source);
    assert_eq!(message.status, ActivityStatus::Succeeded);
    assert_eq!(message.kind, operation_message_kinds::SESSION_CLOSE);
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
