//! `CORE-ACC-09`, `CORE-ACC-10`: startup-frozen commit observers, the commit gate and
//! synchronous `admit`, terminal observer-panic semantics, and Engine latch propagation.
//!
//! CTR-INV-07: every test owns its scope tree, channels, and synchronization primitives.

use async_trait::async_trait;
use rcode_core::{
    BoxFuture, CheckpointBackend, CheckpointParticipation, ConfigDiagnostic, ConfigDocument, ConfigPath,
    ConfigReloadFailedEvent, ConfigReloadStatus, ConfigReloadedEvent, ConfigRestartRequiredEvent,
    ConfigSourceAuthority, ConfigStore, ConfigValidationPayload, CoreError, CoreResult, Engine,
    EngineBuilder, EventReceiver, Extension, HookOutcome, InMemoryCheckpointBackend, Scope,
    ScopeFilter, HOOK_CONFIG_VALIDATE, TOPIC_CONFIG_RELOAD_FAILED, TOPIC_CONFIG_RELOADED,
    TOPIC_CONFIG_RESTART_REQUIRED,
};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use tokio::sync::{Barrier as AsyncBarrier, Notify};

const PANIC_SENTINEL: &str = "observer-panic-sentinel-7f3a";
const RAW_SENTINEL: &str = "raw-config-value-sentinel-91bc";

fn scope() -> Scope {
    Scope::new_root(ConfigDocument::new())
}

fn source_scope(initial: ConfigDocument) -> (Scope, ConfigSourceAuthority) {
    Scope::new_root_with_config_source(initial)
}

fn builder() -> EngineBuilder {
    EngineBuilder::new().with_root_checkpoint_participation(CheckpointParticipation::Stateless)
}

fn with_backend(engine: Engine) -> Engine {
    let backend: Arc<dyn CheckpointBackend> = Arc::new(InMemoryCheckpointBackend::new());
    engine
        .root_scope()
        .register_service::<dyn CheckpointBackend>(backend)
        .unwrap();
    engine
}

fn document(value: serde_json::Value) -> ConfigDocument {
    value.as_object().cloned().expect("expected a JSON object document")
}

fn path(segments: &[&str]) -> ConfigPath {
    ConfigPath::new(segments.iter().copied()).expect("valid config path")
}

fn subscribe_reloaded(scope: &Scope) -> EventReceiver<ConfigReloadedEvent> {
    scope.event_bus().subscribe(&TOPIC_CONFIG_RELOADED, ScopeFilter::All).unwrap()
}

fn subscribe_failed(scope: &Scope) -> EventReceiver<ConfigReloadFailedEvent> {
    scope.event_bus().subscribe(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All).unwrap()
}

fn subscribe_restart(scope: &Scope) -> EventReceiver<ConfigRestartRequiredEvent> {
    scope.event_bus().subscribe(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All).unwrap()
}

/// Deterministic "no event was published": inject a sentinel on the same topic and require the
/// receiver to observe the sentinel first (per-subscriber delivery order is preserved).
async fn expect_no_failed(scope: &Scope, receiver: &mut EventReceiver<ConfigReloadFailedEvent>) {
    let sentinel =
        ConfigReloadFailedEvent { active_version: u64::MAX, reason: "sentinel".to_string() };
    scope
        .event_bus()
        .publish(&TOPIC_CONFIG_RELOAD_FAILED, scope, "test-sentinel", None, sentinel)
        .await
        .unwrap();
    let envelope = receiver.recv().await.expect("config.reload.failed receiver closed");
    assert_eq!(
        envelope.payload.active_version,
        u64::MAX,
        "unexpected config.reload.failed event: {:?}",
        envelope.payload
    );
}

async fn expect_no_more_reloaded(
    scope: &Scope,
    receiver: &mut EventReceiver<ConfigReloadedEvent>,
) {
    let sentinel = ConfigReloadedEvent {
        previous_version: u64::MAX,
        new_version: u64::MAX,
        changed_sections: vec!["sentinel".to_string()],
    };
    scope
        .event_bus()
        .publish(&TOPIC_CONFIG_RELOADED, scope, "test-sentinel", None, sentinel)
        .await
        .unwrap();
    let envelope = receiver.recv().await.expect("config.reloaded receiver closed");
    assert_eq!(
        envelope.payload.previous_version,
        u64::MAX,
        "unexpected config.reloaded event: {:?}",
        envelope.payload
    );
}

async fn expect_no_more_restart(
    scope: &Scope,
    receiver: &mut EventReceiver<ConfigRestartRequiredEvent>,
) {
    let sentinel = ConfigRestartRequiredEvent {
        version: u64::MAX,
        pending_paths: vec![path(&["sentinel"])],
    };
    scope
        .event_bus()
        .publish(&TOPIC_CONFIG_RESTART_REQUIRED, scope, "test-sentinel", None, sentinel)
        .await
        .unwrap();
    let envelope = receiver.recv().await.expect("config.restart_required receiver closed");
    assert_eq!(
        envelope.payload.version,
        u64::MAX,
        "unexpected config.restart_required event: {:?}",
        envelope.payload
    );
}

/// Signals `entered` and blocks the validation pass until `release` is notified.
fn gate_validation(
    entered: Arc<Notify>,
    release: Arc<Notify>,
) -> impl for<'a> Fn(&'a Scope, &'a mut ConfigValidationPayload) -> BoxFuture<'a, CoreResult<HookOutcome>>
       + Send
       + Sync
       + 'static {
    move |_scope, _payload| {
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        Box::pin(async move {
            entered.notify_one();
            release.notified().await;
            Ok(HookOutcome::Continue)
        })
    }
}

/// Tracks concurrent validation-pass invocations to prove the reload mutex still serializes.
fn track_validation(
    active: Arc<AtomicUsize>,
    max: Arc<AtomicUsize>,
) -> impl for<'a> Fn(&'a Scope, &'a mut ConfigValidationPayload) -> BoxFuture<'a, CoreResult<HookOutcome>>
       + Send
       + Sync
       + 'static {
    move |_scope, _payload| {
        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
        max.fetch_max(now, Ordering::SeqCst);
        let active = Arc::clone(&active);
        Box::pin(async move {
            tokio::task::yield_now().await;
            active.fetch_sub(1, Ordering::SeqCst);
            Ok(HookOutcome::Continue)
        })
    }
}

fn reject_validation(
) -> impl for<'a> Fn(&'a Scope, &'a mut ConfigValidationPayload) -> BoxFuture<'a, CoreResult<HookOutcome>>
       + Send
       + Sync
       + 'static {
    move |_scope, payload| {
        payload.rejection_reason = Some(ConfigDiagnostic::new(
            "test",
            "value",
            "rejected",
            "rejected by test",
        ));
        Box::pin(async { Ok(HookOutcome::ShortCircuit) })
    }
}

#[derive(Debug)]
struct ObserverCall {
    label: &'static str,
    previous_version: u64,
    effective_version: u64,
    previous: ConfigDocument,
    effective: ConfigDocument,
    inside_version: u64,
    inside_document: ConfigDocument,
}

// `CORE-ACC-09(a)`: unique non-empty IDs before freeze; everything else without registry change.
#[tokio::test]
async fn observer_registration_is_unique_and_startup_only() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    let store = scope.config_store();
    let calls: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));

    let first = Arc::clone(&calls);
    store
        .register_observer("feature.first", move |_, _| first.lock().unwrap().push("first"))
        .unwrap();
    let second = Arc::clone(&calls);
    store
        .register_observer("feature.second", move |_, _| second.lock().unwrap().push("second"))
        .unwrap();

    assert!(matches!(store.register_observer("", |_, _| {}), Err(CoreError::Config(_))));
    assert!(matches!(store.register_observer("   ", |_, _| {}), Err(CoreError::Config(_))));
    let duplicate = Arc::clone(&calls);
    assert!(matches!(
        store.register_observer("feature.first", move |_, _| {
            duplicate.lock().unwrap().push("duplicate")
        }),
        Err(CoreError::Config(_))
    ));

    assert!(store.terminal_error().is_none());
    store.freeze_startup().unwrap();
    assert!(matches!(
        store.register_observer("feature.late", |_, _| {}),
        Err(CoreError::ConfigStoreStartupClosed { operation: "register_observer" })
    ));
    assert!(matches!(
        store.register_observer("", |_, _| {}),
        Err(CoreError::ConfigStoreStartupClosed { operation: "register_observer" })
    ));

    let outcome = authority.propose_reload(&scope, document(json!({ "value": 1 }))).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert_eq!(*calls.lock().unwrap(), vec!["first", "second"]);
}

// `CORE-ACC-09(b)`: registration order, previous/effective snapshots, effective `current()`.
#[tokio::test]
async fn observers_receive_previous_and_effective_in_registration_order() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    let store = scope.config_store();
    let captured: Arc<Mutex<Vec<ObserverCall>>> = Arc::new(Mutex::new(Vec::new()));

    for (id, label) in [("feature.first", "first"), ("feature.second", "second")] {
        let captured = Arc::clone(&captured);
        let store_for_observer = store.clone();
        store
            .register_observer(id, move |previous, effective| {
                captured.lock().unwrap().push(ObserverCall {
                    label,
                    previous_version: previous.version(),
                    effective_version: effective.version(),
                    previous: previous.document().clone(),
                    effective: effective.document().clone(),
                    inside_version: store_for_observer.current().version(),
                    inside_document: store_for_observer.current().document().clone(),
                });
            })
            .unwrap();
    }

    store.freeze_startup().unwrap();
    let (outcome, snapshot, differences) = authority
        .propose_reload_with_snapshot(&scope, document(json!({ "value": 1 })))
        .await
        .unwrap();
    assert!(differences.is_empty());
    assert!(Arc::ptr_eq(&snapshot, &store.current()));
    assert_eq!(snapshot.version(), outcome.version);
    assert_eq!(snapshot.document(), &document(json!({ "value": 1 })));
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);

    let captured = captured.lock().unwrap();
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[0].label, "first");
    assert_eq!(captured[1].label, "second");
    for call in captured.iter() {
        assert_eq!(call.previous_version, 1);
        assert_eq!(call.effective_version, 2);
        assert_eq!(call.previous, ConfigDocument::new());
        assert_eq!(call.effective, document(json!({ "value": 1 })));
        assert_eq!(call.inside_version, 2);
        assert_eq!(call.inside_document, call.effective);
    }
}

// `CORE-ACC-09(c)`: no invocation for silent, rejected, no-op, or pending-only transactions.
#[tokio::test]
async fn observers_skip_silent_rejected_and_pending_only_transactions() {
    let (scope, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let store = scope.config_store();
    let calls = Arc::new(AtomicUsize::new(0));
    let observer_calls = Arc::clone(&calls);
    store
        .register_observer("skip", move |_, _| {
            observer_calls.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();

    authority.replace_initial(&scope, document(json!({ "value": 1 }))).unwrap();
    store.declare_restart_required(path(&["restart"])).unwrap();
    store.freeze_startup().unwrap();
    let initial_snapshot = store.current();

    let (outcome, snapshot, differences) = authority
        .propose_reload_with_snapshot(&scope, document(json!({ "value": 1 })))
        .await
        .unwrap();
    assert!(differences.is_empty());
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert!(Arc::ptr_eq(&snapshot, &initial_snapshot));
    assert!(Arc::ptr_eq(&snapshot, &store.current()));
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let (outcome, snapshot, differences) = authority
        .propose_reload_with_snapshot(&scope, document(json!({ "value": 1, "restart": 2 })))
        .await
        .unwrap();
    assert_eq!(differences, vec![path(&["restart"])]);
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, vec![path(&["restart"])]);
    assert!(Arc::ptr_eq(&snapshot, &initial_snapshot));
    assert!(Arc::ptr_eq(&snapshot, &store.current()));
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // A `Partial` whose effective document raw-changed invokes observers exactly once.
    let (outcome, snapshot, differences) = authority
        .propose_reload_with_snapshot(&scope, document(json!({ "value": 2, "restart": 2 })))
        .await
        .unwrap();
    assert_eq!(differences, vec![path(&["restart"])]);
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert!(Arc::ptr_eq(&snapshot, &store.current()));
    assert!(!Arc::ptr_eq(&snapshot, &initial_snapshot));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, reject_validation()).unwrap();
    match authority.propose_reload(&scope, document(json!({ "value": 3 }))).await {
        Err(CoreError::ConfigReloadRejected { reason }) => assert_eq!(
            reason,
            ConfigDiagnostic::new("test", "value", "rejected", "rejected by test")
        ),
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(store.current().version(), 2);
    assert_eq!(store.pending_restart_paths(), vec![path(&["restart"])]);
}

// `CORE-ACC-09(d)`: admission closure observes the pre-commit snapshot and excludes the commit.
#[tokio::test]
async fn admission_excludes_commit_and_observes_pre_commit_snapshot() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    let store = scope.config_store();
    let order: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let observer_order = Arc::clone(&order);
    store
        .register_observer("test.observer", move |_, _| {
            observer_order.lock().unwrap().push("observer");
        })
        .unwrap();
    authority.replace_initial(&scope, document(json!({ "value": 1 }))).unwrap();
    store.freeze_startup().unwrap();
    let mut reloaded = subscribe_reloaded(&scope);

    let validated = Arc::new(Notify::new());
    let proceed = Arc::new(Notify::new());
    scope
        .hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            0,
            gate_validation(Arc::clone(&validated), Arc::clone(&proceed)),
        )
        .unwrap();

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (result_tx, result_rx) = std::sync::mpsc::channel();
    let admission_store = store.clone();
    let admission_order = Arc::clone(&order);
    let admission = std::thread::spawn(move || {
        let version = admission_store
            .admit(|snapshot| {
                admission_order.lock().unwrap().push("admit:start");
                let version = snapshot.version();
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                admission_order.lock().unwrap().push("admit:end");
                version
            })
            .unwrap();
        result_tx.send(version).unwrap();
    });
    entered_rx.await.unwrap();

    let proposal_scope = scope.clone();
    let proposal = tokio::spawn(async move {
        authority.propose_reload(&proposal_scope, document(json!({ "value": 2 }))).await
    });
    validated.notified().await;
    assert!(!proposal.is_finished(), "commit must not complete while an admission is active");
    assert_eq!(*order.lock().unwrap(), vec!["admit:start"]);

    release_tx.send(()).unwrap();
    assert_eq!(result_rx.recv().unwrap(), 1);
    proceed.notify_one();
    let outcome = proposal.await.unwrap().unwrap();
    assert_eq!(outcome.version, 2);
    admission.join().unwrap();

    assert_eq!(*order.lock().unwrap(), vec!["admit:start", "admit:end", "observer"]);
    let envelope = reloaded.recv().await.expect("config.reloaded");
    assert_eq!(envelope.payload.previous_version, 1);
    assert_eq!(envelope.payload.new_version, 2);
    assert_eq!(store.admit(|snapshot| snapshot.version()).unwrap(), 2);
}

#[test]
fn concurrent_admissions_may_overlap() {
    let store = ConfigStore::new(ConfigDocument::new());
    let barrier = Barrier::new(2);
    std::thread::scope(|threads| {
        for _ in 0..2 {
            let store = store.clone();
            let barrier = &barrier;
            threads.spawn(move || {
                store
                    .admit(|snapshot| {
                        assert_eq!(snapshot.version(), 1);
                        barrier.wait();
                    })
                    .unwrap();
            });
        }
    });
}

// `CORE-ACC-09(e)`: validation awaits hold neither the reload mutex for readers nor the gate.
#[tokio::test]
async fn proposal_validation_does_not_gate_snapshot_reads() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    let store = scope.config_store();
    authority.replace_initial(&scope, document(json!({ "value": 1 }))).unwrap();
    store.freeze_startup().unwrap();
    let subscription = store.subscribe();
    let mut reloaded = subscribe_reloaded(&scope);

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    scope
        .hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            0,
            gate_validation(Arc::clone(&entered), Arc::clone(&release)),
        )
        .unwrap();

    let proposal_scope = scope.clone();
    let proposal = tokio::spawn(async move {
        authority.propose_reload(&proposal_scope, document(json!({ "value": 2 }))).await
    });
    entered.notified().await;

    assert_eq!(store.current().version(), 1);
    assert_eq!(scope.config().version(), 1);
    assert_eq!(subscription.borrow().version(), 1);
    assert_eq!(store.admit(|snapshot| snapshot.version()).unwrap(), 1);
    assert!(!proposal.is_finished());

    release.notify_one();
    let outcome = proposal.await.unwrap().unwrap();
    assert_eq!(outcome.version, 2);
    assert_eq!(store.current().version(), 2);
    assert_eq!(reloaded.recv().await.expect("config.reloaded").payload.new_version, 2);
}

// `CORE-ACC-09(f)`: proposals still serialize on the reload mutex with no lost updates.
#[tokio::test]
async fn concurrent_proposals_serialize_without_lost_updates() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    let store = scope.config_store();
    store.freeze_startup().unwrap();

    let active = Arc::new(AtomicUsize::new(0));
    let max = Arc::new(AtomicUsize::new(0));
    scope
        .hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            0,
            track_validation(Arc::clone(&active), Arc::clone(&max)),
        )
        .unwrap();

    let barrier = Arc::new(AsyncBarrier::new(2));
    let first = {
        let authority = authority.clone();
        let scope = scope.clone();
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            barrier.wait().await;
            authority.propose_reload(&scope, document(json!({ "first": 1 }))).await
        })
    };
    let second = {
        let authority = authority.clone();
        let scope = scope.clone();
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            barrier.wait().await;
            authority.propose_reload(&scope, document(json!({ "second": 1 }))).await
        })
    };
    let (first, second) = tokio::join!(first, second);
    let first = first.unwrap().unwrap();
    let second = second.unwrap().unwrap();

    assert_eq!(max.load(Ordering::SeqCst), 1);
    let mut versions = [first.version, second.version];
    versions.sort_unstable();
    assert_eq!(versions, [2, 3]);
    assert_eq!(store.current().version(), 3);
    let winner = if first.version == 3 {
        document(json!({ "first": 1 }))
    } else {
        document(json!({ "second": 1 }))
    };
    assert_eq!(store.current().document(), &winner);
}

// `CORE-ACC-10`: panic stops the chain, preserves the commit/pending/events, latches terminal.
#[tokio::test]
async fn observer_panic_preserves_commit_events_and_root_cancellation() {
    let (scope, authority) =
        Scope::new_root_with_config_source(document(json!({ "restart": 1, "live": 0 })));
    let store = scope.config_store();
    store.declare_restart_required(path(&["restart"])).unwrap();
    store
        .register_observer("panic.first", |_, _| {
            panic!("{}", PANIC_SENTINEL);
        })
        .unwrap();
    let second_calls = Arc::new(AtomicUsize::new(0));
    let second_observer_calls = Arc::clone(&second_calls);
    store
        .register_observer("panic.second", move |_, _| {
            second_observer_calls.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    store.freeze_startup().unwrap();
    let pinned_before = scope.fork_pinned();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);
    let mut failed = subscribe_failed(&scope);

    let error = authority
        .propose_reload(&scope, document(json!({ "restart": 2, "live": RAW_SENTINEL })))
        .await
        .unwrap_err();
    match &error {
        CoreError::ConfigObserverPanicked { observer_id, version } => {
            assert_eq!(*observer_id, "panic.first");
            assert_eq!(*version, 2);
        }
        other => panic!("expected ConfigObserverPanicked, got {other:?}"),
    }
    for rendered in [format!("{error}"), format!("{error:?}")] {
        assert!(!rendered.contains(PANIC_SENTINEL));
        assert!(!rendered.contains(RAW_SENTINEL));
    }
    let terminal = store.terminal_error().expect("terminal latch");
    for rendered in [format!("{terminal}"), format!("{terminal:?}")] {
        assert!(!rendered.contains(PANIC_SENTINEL));
        assert!(!rendered.contains(RAW_SENTINEL));
    }
    assert_eq!(second_calls.load(Ordering::SeqCst), 0);

    let committed = store.current();
    assert_eq!(committed.version(), 2);
    assert_eq!(
        committed.document(),
        &document(json!({ "restart": 1, "live": RAW_SENTINEL }))
    );
    assert_eq!(store.pending_restart_paths(), vec![path(&["restart"])]);
    assert_eq!(pinned_before.config().version(), 1);
    assert_eq!(
        pinned_before.config().document(),
        &document(json!({ "restart": 1, "live": 0 }))
    );
    assert_eq!(scope.fork_pinned().config().version(), 2);
    assert!(scope.cancellation().is_cancelled());
    assert!(!scope.shutdown_signal().is_cancelled());

    let envelope = reloaded.recv().await.expect("config.reloaded");
    assert_eq!(envelope.payload.previous_version, 1);
    assert_eq!(envelope.payload.new_version, 2);
    assert_eq!(envelope.payload.changed_sections, vec!["live".to_string()]);
    expect_no_more_reloaded(&scope, &mut reloaded).await;
    let envelope = restart.recv().await.expect("config.restart_required");
    assert_eq!(envelope.payload.version, 2);
    assert_eq!(envelope.payload.pending_paths, vec![path(&["restart"])]);
    expect_no_more_restart(&scope, &mut restart).await;
    expect_no_failed(&scope, &mut failed).await;

    match authority.propose_reload(&scope, document(json!({ "later": 1 }))).await {
        Err(CoreError::ConfigObserverPanicked { observer_id, version }) => {
            assert_eq!(observer_id, "panic.first");
            assert_eq!(version, 2);
        }
        other => panic!("expected latched ConfigObserverPanicked, got {other:?}"),
    }
    let admission_ran = AtomicBool::new(false);
    match store.admit(|_| admission_ran.store(true, Ordering::SeqCst)) {
        Err(CoreError::ConfigObserverPanicked { observer_id, version }) => {
            assert_eq!(observer_id, "panic.first");
            assert_eq!(version, 2);
        }
        other => panic!("expected latched ConfigObserverPanicked, got {other:?}"),
    }
    assert!(!admission_ran.load(Ordering::SeqCst));
    assert_eq!(store.current().version(), 2);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TerminalPhase {
    PostInit,
    Run,
}

struct TerminalExtension {
    phase: TerminalPhase,
    log: Arc<Mutex<Vec<String>>>,
    desired: ConfigDocument,
    authority: Arc<Mutex<Option<ConfigSourceAuthority>>>,
}

impl TerminalExtension {
    fn new(phase: TerminalPhase, log: Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            phase,
            log,
            desired: document(json!({ "engine": true })),
            authority: Arc::new(Mutex::new(None)),
        }
    }

    fn bound_authority(&self) -> ConfigSourceAuthority {
        self.authority
            .lock()
            .expect("authority slot poisoned")
            .clone()
            .expect("source authority bound before init")
    }
}

#[async_trait]
impl Extension for TerminalExtension {
    fn name(&self) -> &str {
        "terminal-extension"
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    fn bind_config_source(&self, authority: ConfigSourceAuthority) -> CoreResult<()> {
        *self.authority.lock().expect("authority slot poisoned") = Some(authority);
        Ok(())
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        self.log.lock().unwrap().push("init".to_string());
        scope
            .config_store()
            .register_observer("engine.panic", |_, _| {
                panic!("{}", PANIC_SENTINEL);
            })
            .unwrap();
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        if self.phase == TerminalPhase::PostInit {
            let authority = self.bound_authority();
            let _ = authority.propose_reload(scope, self.desired.clone()).await;
        }
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        if self.phase == TerminalPhase::Run {
            let authority = self.bound_authority();
            let _ = authority.propose_reload(&scope, self.desired.clone()).await;
        }
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        self.log.lock().unwrap().push("shutdown".to_string());
        Ok(())
    }
}

// `CORE-ACC-10`: `Engine::init` surfaces a latch even when `post_init` discarded the error.
#[tokio::test]
async fn engine_init_surfaces_discarded_post_init_observer_panic() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let engine = builder()
        .register(TerminalExtension::new(TerminalPhase::PostInit, Arc::clone(&log)))
        .unwrap()
        .with_config_source_coordinator("terminal-extension")
        .build()
        .unwrap();
    let engine = with_backend(engine);
    let root = engine.root_scope();

    match engine.init().await {
        Err(CoreError::ConfigObserverPanicked { observer_id, version }) => {
            assert_eq!(observer_id, "engine.panic");
            assert_eq!(version, 2);
        }
        other => panic!("expected ConfigObserverPanicked, got {other:?}"),
    }
    assert!(root.cancellation().is_cancelled());
    assert!(!root.shutdown_signal().is_cancelled());
    assert!(log.lock().unwrap().contains(&"shutdown".to_string()));
    match engine.run().await {
        Err(CoreError::InvalidLifecycleState { .. }) => {}
        other => panic!("expected InvalidLifecycleState, got {other:?}"),
    }
    match engine.shutdown().await {
        Err(CoreError::ConfigObserverPanicked { .. }) => {}
        other => panic!("expected ConfigObserverPanicked, got {other:?}"),
    }
}

// `CORE-ACC-10`: `Engine::run` prefers the latch over supervised root-cancellation errors.
#[tokio::test]
async fn engine_run_surfaces_discarded_observer_panic() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let engine = builder()
        .register(TerminalExtension::new(TerminalPhase::Run, Arc::clone(&log)))
        .unwrap()
        .with_config_source_coordinator("terminal-extension")
        .build()
        .unwrap();
    let engine = with_backend(engine);
    let root = engine.root_scope();
    engine.init().await.unwrap();

    match engine.run().await {
        Err(CoreError::ConfigObserverPanicked { observer_id, version }) => {
            assert_eq!(observer_id, "engine.panic");
            assert_eq!(version, 2);
        }
        other => panic!("expected ConfigObserverPanicked, got {other:?}"),
    }
    assert!(root.cancellation().is_cancelled());
    assert!(log.lock().unwrap().contains(&"shutdown".to_string()));
    match engine.run().await {
        Err(CoreError::InvalidLifecycleState { .. }) => {}
        other => panic!("expected InvalidLifecycleState, got {other:?}"),
    }
    match engine.shutdown().await {
        Err(CoreError::ConfigObserverPanicked { .. }) => {}
        other => panic!("expected ConfigObserverPanicked, got {other:?}"),
    }
}

struct PostInitRegistrationProbe {
    log: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl Extension for PostInitRegistrationProbe {
    fn name(&self) -> &str {
        "registration-probe"
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        scope
            .config_store()
            .register_observer("probe.init", |_, _| {})
            .unwrap();
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let closed = matches!(
            scope.config_store().register_observer("probe.late", |_, _| {}),
            Err(CoreError::ConfigStoreStartupClosed { operation: "register_observer" })
        );
        self.log.lock().unwrap().push(format!("closed:{closed}"));
        Ok(())
    }
}

// `CORE-ACC-09(a)`: `post_init` runs after freeze and cannot register observers.
#[tokio::test]
async fn post_init_cannot_register_config_observers() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let engine = builder()
        .register(PostInitRegistrationProbe { log: Arc::clone(&log) })
        .unwrap()
        .build()
        .unwrap();
    let engine = with_backend(engine);
    engine.init().await.unwrap();
    assert_eq!(*log.lock().unwrap(), vec!["closed:true"]);
    engine.shutdown().await.unwrap();
}

// `CORE-ACC-10`: bound authority rejects a foreign root and only cancels its bound root.
#[tokio::test]
async fn standalone_authority_rejects_foreign_root_and_latches_bound_root() {
    let (root_a, authority) = source_scope(ConfigDocument::new());
    let root_b = scope();
    let store = root_a.config_store();
    store
        .register_observer("shared.panic", |_, _| {
            panic!("{}", PANIC_SENTINEL);
        })
        .unwrap();
    store.freeze_startup().unwrap();

    match authority.propose_reload(&root_b, document(json!({ "x": 1 }))).await {
        Err(CoreError::Config(_)) => {}
        other => panic!("expected wrong-store Config error, got {other:?}"),
    }
    assert!(!root_a.cancellation().is_cancelled());
    assert!(!root_b.cancellation().is_cancelled());
    assert!(store.terminal_error().is_none());

    match authority.propose_reload(&root_a, document(json!({ "x": 1 }))).await {
        Err(CoreError::ConfigObserverPanicked { observer_id, version }) => {
            assert_eq!(observer_id, "shared.panic");
            assert_eq!(version, 2);
        }
        other => panic!("expected ConfigObserverPanicked, got {other:?}"),
    }
    assert!(root_a.cancellation().is_cancelled());
    assert!(!root_b.cancellation().is_cancelled());

    match authority.propose_reload(&root_a, document(json!({ "y": 1 }))).await {
        Err(CoreError::ConfigObserverPanicked { observer_id, version }) => {
            assert_eq!(observer_id, "shared.panic");
            assert_eq!(version, 2);
        }
        other => panic!("expected latched ConfigObserverPanicked, got {other:?}"),
    }
    assert!(matches!(
        authority.propose_reload(&root_b, document(json!({ "y": 1 }))).await,
        Err(CoreError::Config(_))
    ));
    assert!(matches!(
        store.admit(|_| ()),
        Err(CoreError::ConfigObserverPanicked { observer_id: "shared.panic", version: 2 })
    ));
}
