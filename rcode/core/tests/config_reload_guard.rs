//! `CORE-ACC-13`: deterministic `ConfigStore::with_reload_guard` serialization,
//! post-transaction snapshot visibility, fallible result propagation, lock-independent
//! reads, and terminal-store rejection.
//!
//! CTR-INV-07: every test owns its scope tree, channels, and synchronization primitives.

use rcode_core::{
    BoxFuture, ConfigDiagnostic, ConfigDocument, ConfigReloadStatus, ConfigSnapshot,
    ConfigSourceAuthority, ConfigStore, ConfigValidationPayload, CoreError, CoreResult,
    HookOutcome, Scope, HOOK_CONFIG_VALIDATE,
};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use tokio::sync::Notify;

const PANIC_SENTINEL: &str = "guard-observer-panic-sentinel-4b1e";

fn document(value: serde_json::Value) -> ConfigDocument {
    value.as_object().cloned().expect("expected a JSON object document")
}

fn source_scope(initial: ConfigDocument) -> (Scope, ConfigSourceAuthority) {
    Scope::new_root_with_config_source(initial)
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

/// Signals `entered` and rejects the validation pass only after `release` is notified.
fn gate_rejecting_validation(
    entered: Arc<Notify>,
    release: Arc<Notify>,
) -> impl for<'a> Fn(&'a Scope, &'a mut ConfigValidationPayload) -> BoxFuture<'a, CoreResult<HookOutcome>>
       + Send
       + Sync
       + 'static {
    move |_scope, payload| {
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        Box::pin(async move {
            entered.notify_one();
            release.notified().await;
            payload.rejection_reason = Some(ConfigDiagnostic::new(
                "test",
                "value",
                "rejected",
                "rejected by test",
            ));
            Ok(HookOutcome::ShortCircuit)
        })
    }
}

// `CORE-ACC-13`: a guard waits for a gated reload transaction and then observes the committed
// stable active snapshot.
#[tokio::test]
async fn guard_waits_for_reload_and_observes_committed_snapshot() {
    let (scope, authority) = source_scope(document(json!({ "value": 1 })));
    let store = scope.config_store();
    store.freeze_startup().unwrap();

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
        authority
            .propose_reload(&proposal_scope, document(json!({ "value": 2 })))
            .await
    });
    entered.notified().await;

    let calls = Arc::new(AtomicUsize::new(0));
    let guard_calls = Arc::clone(&calls);
    let guard_store = store.clone();
    let guard = tokio::spawn(async move {
        guard_store
            .with_reload_guard(move |snapshot| {
                guard_calls.fetch_add(1, Ordering::SeqCst);
                let pointer = snapshot as *const ConfigSnapshot as usize;
                Ok((snapshot.version(), snapshot.document().clone(), pointer))
            })
            .await
    });
    tokio::task::yield_now().await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "guard closure must not run while reload validation is pending"
    );
    assert!(!guard.is_finished());
    assert!(!proposal.is_finished());

    release.notify_one();
    let outcome = proposal.await.unwrap().unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);

    let (version, committed_document, pointer) = guard.await.unwrap().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(version, 2);
    assert_eq!(committed_document, document(json!({ "value": 2 })));
    assert_eq!(
        pointer,
        Arc::as_ptr(&store.current()) as usize,
        "guard observes the stable post-transaction active snapshot"
    );
}

// `CORE-ACC-13`: a rejected reload still releases the guard with the unchanged active snapshot
// and the closure's fallible result propagates.
#[tokio::test]
async fn guard_waits_for_rejected_reload_and_propagates_closure_error() {
    let (scope, authority) = source_scope(document(json!({ "value": 1 })));
    let store = scope.config_store();
    store.freeze_startup().unwrap();

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    scope
        .hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            0,
            gate_rejecting_validation(Arc::clone(&entered), Arc::clone(&release)),
        )
        .unwrap();

    let proposal_scope = scope.clone();
    let proposal = tokio::spawn(async move {
        authority
            .propose_reload(&proposal_scope, document(json!({ "value": 2 })))
            .await
    });
    entered.notified().await;

    let calls = Arc::new(AtomicUsize::new(0));
    let guard_calls = Arc::clone(&calls);
    let guard_store = store.clone();
    let guard = tokio::spawn(async move {
        guard_store
            .with_reload_guard(move |snapshot| -> CoreResult<()> {
                guard_calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(snapshot.version(), 1);
                Err(CoreError::Config(format!(
                    "guard failure at version {}",
                    snapshot.version()
                )))
            })
            .await
    });
    tokio::task::yield_now().await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(!guard.is_finished());
    assert!(!proposal.is_finished());

    release.notify_one();
    match proposal.await.unwrap() {
        Err(CoreError::ConfigReloadRejected { reason }) => assert_eq!(
            reason,
            ConfigDiagnostic::new("test", "value", "rejected", "rejected by test")
        ),
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    match guard.await.unwrap() {
        Err(CoreError::Config(message)) => assert_eq!(message, "guard failure at version 1"),
        other => panic!("expected guard closure error, got {other:?}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(store.current().version(), 1);
    assert_eq!(store.current().document(), &document(json!({ "value": 1 })));
}

// `CORE-ACC-13`: a held guard blocks a concurrent reload before validation while ordinary
// snapshot reads and synchronous admission remain non-blocking.
#[tokio::test]
async fn guard_blocks_reload_before_validation_while_reads_stay_non_blocking() {
    let (scope, authority) = source_scope(document(json!({ "value": 1 })));
    let store = scope.config_store();
    store.freeze_startup().unwrap();
    let subscription = store.subscribe();

    let validation_calls = Arc::new(AtomicUsize::new(0));
    let hook_calls = Arc::clone(&validation_calls);
    scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, _payload| {
            hook_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(HookOutcome::Continue) })
        })
        .unwrap();

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let guard_store = store.clone();
    let guard = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("current-thread runtime");
        runtime.block_on(guard_store.with_reload_guard(move |snapshot| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(snapshot.version())
        }))
    });
    entered_rx.recv().expect("guard entered its closure");

    let proposal_scope = scope.clone();
    let proposal = tokio::spawn(async move {
        authority
            .propose_reload(&proposal_scope, document(json!({ "value": 2 })))
            .await
    });
    tokio::task::yield_now().await;
    assert_eq!(
        validation_calls.load(Ordering::SeqCst),
        0,
        "reload must block before validation while the guard holds the reload mutex"
    );
    assert!(!proposal.is_finished());

    assert_eq!(store.current().version(), 1);
    assert_eq!(scope.config().version(), 1);
    assert_eq!(subscription.borrow().version(), 1);
    assert_eq!(store.admit(|snapshot| snapshot.version()).unwrap(), 1);

    release_tx.send(()).unwrap();
    assert_eq!(guard.join().expect("guard thread").unwrap(), 1);
    let outcome = proposal.await.unwrap().unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert_eq!(validation_calls.load(Ordering::SeqCst), 1);
    assert_eq!(store.current().version(), 2);
    assert_eq!(scope.config().version(), 2);
}

// `CORE-ACC-13`: a terminal store rejects the guard with its latched error before invoking the
// closure and stays terminal.
#[tokio::test]
async fn terminal_store_rejects_guard_with_latched_error_before_invoking_closure() {
    let (scope, authority) = source_scope(document(json!({ "value": 1 })));
    let store = scope.config_store();
    store
        .register_observer("guard.panic", |_, _| {
            panic!("{}", PANIC_SENTINEL);
        })
        .unwrap();
    store.freeze_startup().unwrap();

    let error = authority
        .propose_reload(&scope, document(json!({ "value": 2 })))
        .await
        .unwrap_err();
    match &error {
        CoreError::ConfigObserverPanicked { observer_id, version } => {
            assert_eq!(*observer_id, "guard.panic");
            assert_eq!(*version, 2);
        }
        other => panic!("expected ConfigObserverPanicked, got {other:?}"),
    }
    assert!(matches!(
        store.terminal_error(),
        Some(CoreError::ConfigObserverPanicked { observer_id: "guard.panic", version: 2 })
    ));

    let called = Arc::new(AtomicBool::new(false));
    for _ in 0..2 {
        let guard_called = Arc::clone(&called);
        match store
            .with_reload_guard(move |_| {
                guard_called.store(true, Ordering::SeqCst);
                Ok(())
            })
            .await
        {
            Err(CoreError::ConfigObserverPanicked { observer_id, version }) => {
                assert_eq!(observer_id, "guard.panic");
                assert_eq!(version, 2);
            }
            other => panic!("expected latched ConfigObserverPanicked, got {other:?}"),
        }
    }
    assert!(
        !called.load(Ordering::SeqCst),
        "terminal guard must reject before invoking its closure"
    );
    assert!(matches!(
        store.terminal_error(),
        Some(CoreError::ConfigObserverPanicked { observer_id: "guard.panic", version: 2 })
    ));
    assert_eq!(store.current().version(), 2);
}

// `CORE-ACC-13`: sequential and concurrent guard calls serialize without lost updates.
#[test]
fn sequential_and_concurrent_guards_serialize_without_lost_updates() {
    let store = ConfigStore::new(ConfigDocument::new());
    store.freeze_startup().unwrap();
    let increments = Arc::new(AtomicUsize::new(0));

    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("current-thread runtime");
    for _ in 0..3 {
        let guard_increments = Arc::clone(&increments);
        let (version, value) = runtime
            .block_on(store.with_reload_guard(move |snapshot| {
                let current = guard_increments.load(Ordering::SeqCst);
                guard_increments.store(current + 1, Ordering::SeqCst);
                Ok((snapshot.version(), current + 1))
            }))
            .unwrap();
        assert_eq!(version, 1);
        assert_eq!(value, increments.load(Ordering::SeqCst));
    }
    assert_eq!(increments.load(Ordering::SeqCst), 3);

    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(2));
    let workers: Vec<_> = (0..2)
        .map(|_| {
            let store = store.clone();
            let increments = Arc::clone(&increments);
            let active = Arc::clone(&active);
            let max_active = Arc::clone(&max_active);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .expect("current-thread runtime");
                runtime.block_on(async {
                    for _ in 0..50 {
                        store
                            .with_reload_guard(|snapshot| {
                                assert_eq!(snapshot.version(), 1);
                                let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                                max_active.fetch_max(now, Ordering::SeqCst);
                                for _ in 0..8 {
                                    std::thread::yield_now();
                                }
                                let current = increments.load(Ordering::SeqCst);
                                std::thread::yield_now();
                                increments.store(current + 1, Ordering::SeqCst);
                                active.fetch_sub(1, Ordering::SeqCst);
                                Ok(())
                            })
                            .await
                            .unwrap();
                    }
                });
            })
        })
        .collect();
    for worker in workers {
        worker.join().expect("guard worker thread");
    }
    assert_eq!(max_active.load(Ordering::SeqCst), 1, "guard closures must not overlap");
    assert_eq!(
        increments.load(Ordering::SeqCst),
        103,
        "no lost updates across serialized guard calls"
    );
    assert_eq!(store.current().version(), 1);
}
