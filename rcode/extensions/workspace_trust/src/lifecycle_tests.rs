//! Extension roots, registration conflicts, DataStore availability, lifecycle, global enabled
//! CQC validation, and non-emission tests (`WTR-ACC-01`, WTR side of `WTR-ACC-06/07`).

use crate::store::NAMESPACE;
use crate::test_support::Harness;
use crate::{create_extension, WorkspaceTrustExtension};
use async_trait::async_trait;
use rcode_config_contract::BindingRegistry;
use rcode_core::{ConfigDocument, CoreError, Extension, QuiescePhase, Scope, ScopeFilter};
use rcode_protocol::{
    topics, CommandContext, CommandInvocation, CommandKind, CommandOutput, CommandRegistry,
    CommandSpec, DataStore, OperationContext, SessionCreatedEvent, SharedCommand,
};
use rcode_workspace_trust_contract::{topics as trust_topics, WorkspaceTrustGate};
use serde_json::json;
use std::sync::Arc;

struct OccupierCommand { spec: CommandSpec }

#[async_trait]
impl SharedCommand for OccupierCommand {
    fn spec(&self) -> &CommandSpec { &self.spec }
    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind { CommandKind::Query }
    async fn execute(&self, _scope: &Scope, _operation: Option<OperationContext>, _ctx: &CommandContext, _invocation: &CommandInvocation) -> rcode_core::CoreResult<CommandOutput> {
        Ok(CommandOutput { content: String::new(), is_error: false, extra: Default::default(), presentation: None })
    }
}

#[tokio::test]
async fn factory_roots_metadata_and_clean_conflicts() {
    let ext = create_extension().expect("factory creates extension");
    assert_eq!(ext.name(), "workspace_trust");
    assert_eq!(ext.depends_on(), &[] as &[&str]);
    assert_eq!(ext.after(), &["config_loader", "data_store"]);

    // Canonical root gate + /trust registered on root Scope.
    let h = Harness::start(true).await;
    assert!(h.root.service::<dyn WorkspaceTrustGate>().is_some());
    assert!(h.root.require_service::<CommandRegistry>().unwrap().get("/trust").is_some());

    // A second WTR instance on the same root fails cleanly on duplicate root gate registration.
    let second = WorkspaceTrustExtension::new();
    assert!(second.init(&h.root).await.is_err());
    assert!(h.root.service::<dyn WorkspaceTrustGate>().is_some());

    // Pre-existing /trust command conflict fails init cleanly and never replaces the owner.
    let h2 = Harness::unstarted(true);
    let registry = h2.root.get_or_init_service(|| Arc::new(CommandRegistry::new()));
    let spec = crate::command::trust_spec();
    registry.register(Arc::new(OccupierCommand { spec })).expect("pre-register occupier /trust");
    assert!(h2.extension.init(&h2.root).await.is_err(), "command conflict must fail init cleanly");
}

#[tokio::test]
async fn absent_datastore_fails_closed_until_available() {
    // DataStore service entirely absent: gate and /trust still register and fail closed.
    let h = Harness::start(false).await;
    let ws = h.workspace("no-ds");
    let gate = h.root.service::<dyn WorkspaceTrustGate>().unwrap();
    assert!(gate.snapshot(&ws).permissions.is_empty());
    assert!(gate.load(&ws).await.is_err());

    let listed = h.run("/trust list", CommandContext::default()).await.unwrap();
    assert!(listed.is_error);
    let refused = h.run(&format!("/trust grant instructions \"{}\"", ws.display()), CommandContext::default()).await.unwrap();
    assert!(refused.is_error);
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Late DataStore registration followed by availability refresh enables storage.
    h.root.register_service::<dyn DataStore>(h.data_store.clone()).unwrap();
    h.extension.post_init(&h.root).await.unwrap();
    let granted = h.run(&format!("/trust grant instructions \"{}\"", ws.display()), CommandContext::default()).await.unwrap();
    assert!(!granted.is_error, "{}", granted.content);

    // data_root() failing at post_init leaves trust disabled without aborting init/post_init.
    let failing = Harness::unstarted(true);
    failing.data_store.available.store(false, std::sync::atomic::Ordering::SeqCst);
    failing.init_and_post_init().await;
    let gate = failing.root.service::<dyn WorkspaceTrustGate>().unwrap();
    assert!(failing.data_store.data_root().is_err());
    assert!(gate.load(&ws).await.is_err());
    assert!(gate.snapshot(&ws).permissions.is_empty());
}

#[tokio::test]
async fn quiesce_phases_run_cancellation_and_memory_only_shutdown() {
    let h = Harness::start(true).await;
    let ws = h.workspace("lifecycle-ws");
    h.run(&format!("/trust grant instructions \"{}\"", ws.display()), CommandContext::default()).await.unwrap();
    assert_eq!(h.data_store.local_entries(NAMESPACE).len(), 1);

    let run_ext = Arc::clone(&h.extension);
    let run_scope = h.root.clone();
    let run_handle = tokio::spawn(async move { run_ext.run(run_scope).await });

    // StopIngress seals new mutations; grant returns non-confirmed error receipt with zero CAS writes.
    h.extension.quiesce(&h.root, QuiescePhase::StopIngress).await.unwrap();
    h.data_store.reset_counters();
    let refused = h.run(&format!("/trust grant config.local \"{}\"", ws.display()), CommandContext::default()).await.unwrap();
    assert!(refused.is_error);
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0);

    // DrainProducers completes promptly with no detached producers.
    h.extension.quiesce(&h.root, QuiescePhase::DrainProducers).await.unwrap();

    // DrainObservers drops transient caches and seals command admission, keeping records.
    h.extension.quiesce(&h.root, QuiescePhase::DrainObservers).await.unwrap();
    let gate = h.root.service::<dyn WorkspaceTrustGate>().unwrap();
    assert!(gate.snapshot(&ws).permissions.is_empty(), "transient cache dropped");
    let drained_list = h.run("/trust list", CommandContext::default()).await;
    assert!(matches!(drained_list, Err(CoreError::Cancelled)));
    assert_eq!(h.data_store.local_entries(NAMESPACE).len(), 1, "records never deleted on drain");

    // run returns after root cancellation; shutdown is idempotent and memory-only.
    h.root.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(5), run_handle)
        .await
        .expect("run exits on cancellation")
        .expect("run task join");
    assert!(joined.is_ok());

    h.extension.shutdown(&h.root).await.unwrap();
    h.extension.shutdown(&h.root).await.unwrap();
    assert_eq!(h.data_store.local_entries(NAMESPACE).len(), 1);
    assert_eq!(h.data_store.removes.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn global_enabled_declaration_validation_and_last_good_kept() {
    let h = Harness::start(true).await;
    assert!(h.root.service::<BindingRegistry>().is_some());
    let registry = h.root.require_service::<BindingRegistry>().unwrap();
    registry.verify().expect("workspace_trust CQC declaration graph verifies");

    // Default true when omitted; hot false -> true switches are live.
    assert!(crate::config::master_enabled(&h.root));

    let mut off = ConfigDocument::new();
    off.insert("workspace_trust".to_string(), json!({"enabled": false}));
    h.authority.propose_reload(&h.root, off).await.unwrap();
    assert!(!crate::config::master_enabled(&h.root));

    for bad_doc in [
        json!({"workspace_trust": {"enabled": "yes"}}),
        json!({"workspace_trust": {"enabled": null}}),
        json!({"workspace_trust": null}),
    ] {
        let doc = bad_doc.as_object().unwrap().clone();
        let err = h.authority.propose_reload(&h.root, doc).await.expect_err("non-bool enabled must reject");
        match &err {
            CoreError::ConfigReloadRejected { reason } => {
                assert_eq!(reason.owner(), "workspace_trust");
                assert_eq!(reason.field(), "workspace_trust.enabled");
                assert!(!reason.to_string().contains("yes"), "diagnostic never leaks raw candidate value");
            }
            other => panic!("expected ConfigReloadRejected, got {other}"),
        }
        // Last-good active snapshot is preserved.
        assert!(!crate::config::master_enabled(&h.root));
        assert_eq!(
            h.root.config_store().current().document()["workspace_trust"]["enabled"],
            json!(false)
        );
    }

    // W06 instruction keys under the same section are not rejected by the enabled leaf validator.
    let mut forward = ConfigDocument::new();
    forward.insert("workspace_trust".to_string(), json!({
        "enabled": true,
        "instructions": {"enabled": false, "filenames": ["AGENTS.md"]}
    }));
    h.authority.propose_reload(&h.root, forward).await.expect("future instruction keys tolerated");
    assert!(crate::config::master_enabled(&h.root));
}

#[tokio::test]
async fn gate3_validated_master_reload_stamps_all_ten_before_reload_returns() {
    let h = Harness::start(true).await;
    let ws = h.workspace("gate3-master-off");
    let gate = h.root.service::<dyn WorkspaceTrustGate>().unwrap();
    h.run(
        &format!("/trust grant config.shared \"{}\"", ws.display()),
        CommandContext::default(),
    )
    .await
    .unwrap();
    let loaded = gate.load(&ws).await.unwrap();
    assert!(loaded.is_granted("config.shared") && loaded.revocations_known);

    let mut disable = ConfigDocument::new();
    disable.insert("workspace_trust".to_string(), json!({"enabled": false}));
    h.authority.propose_reload(&h.root, disable).await.unwrap();
    let off = gate.snapshot(&ws);
    assert!(off.permissions.is_empty());
    assert!(off.revocations_known && off.generation > loaded.generation);
    for id in rcode_workspace_trust_contract::CURRENT_PERMISSIONS {
        assert_eq!(off.revocation_generations.get(id).copied(), Some(off.generation));
    }

    let mut on = ConfigDocument::new();
    on.insert("workspace_trust".to_string(), json!({"enabled": true}));
    h.authority.propose_reload(&h.root, on).await.unwrap();
    let reenabled = gate.snapshot(&ws);
    assert!(reenabled.generation > off.generation);
    for id in rcode_workspace_trust_contract::CURRENT_PERMISSIONS {
        assert_eq!(reenabled.revocation_generations.get(id).copied(), Some(off.generation));
    }
}

#[tokio::test]
async fn wtr_never_observes_session_created_or_broadcasts_summaries_or_outputs() {
    let h = Harness::start(true).await;
    let ws = h.workspace("create-ws");
    let meta = h.add_session("s-created", Some(ws.clone()));

    let mut msg_rx = h.root.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
    let mut pres_rx = h.root.event_bus().subscribe(&topics::FRONTEND_PRESENTATION, ScopeFilter::All).unwrap();
    let mut disp_rx = h.root.event_bus().subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All).unwrap();
    let mut hint_rx = h.root.event_bus().subscribe(&trust_topics::WORKSPACE_TRUST_CHANGED, ScopeFilter::All).unwrap();
    let mut act_rx = h.activity_receiver();

    // Publishing session.created (creation broadcast) provokes zero WTR persistence, hints, or notices.
    h.data_store.reset_counters();
    h.root.event_bus().publish(
        &topics::SESSION_CREATED,
        &h.root,
        "test-host",
        None,
        SessionCreatedEvent {
            meta: meta.clone(),
            scope_id: h.root.id(),
            operation_id: None,
        },
    ).await.unwrap();
    tokio::task::yield_now().await;

    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(h.data_store.gets.load(std::sync::atomic::Ordering::SeqCst), 0, "no session.created observer reads trust store");
    assert!(hint_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(msg_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(pres_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(disp_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(act_rx.drain_observer_snapshot().unwrap().is_empty());

    // Summary never enters SessionMeta metadata/extra, and /trust never broadcasts output or hints.
    assert!(!serde_json::to_string(&meta).unwrap().contains("Manage with /trust"));
    assert!(!serde_json::to_string(&meta).unwrap().contains("workspace_trust_summary"));
    let list = h.run("/trust list", CommandContext::default()).await.unwrap();
    assert!(!list.is_error);
    let _ = &list.presentation;
    assert!(msg_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(pres_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(disp_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(hint_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(act_rx.drain_observer_snapshot().unwrap().is_empty());

    // Host's inline fresh-create load seam works (absent -> current empty summary "none", zero writes),
    // while WTR itself still emits no creation notice/broadcast.
    h.data_store.reset_counters();
    let gate = h.root.service::<dyn WorkspaceTrustGate>().unwrap();
    let loaded = gate.load(&ws).await.unwrap();
    assert_eq!(loaded.summary(), "none");
    assert_eq!(h.data_store.sets.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(msg_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(pres_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(disp_rx.drain_observer_snapshot().unwrap().is_empty());
}
