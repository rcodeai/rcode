//! `CORE-ACC-02`: deterministic hook ordering, payload mutation, short-circuiting, `FailFast`
//! propagation, and `IsolateAndLog` error/panic resilience.
//!
//! CTR-INV-07: each test builds an isolated `Scope`/`HookRegistry`; hooks are plain functions.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use rcode_core::{
    BoxFuture, ConfigDocument, CoreError, CoreResult, HookErrorPolicy, HookKey, HookOutcome,
    HookRegistry, Scope,
};

#[derive(Default)]
struct RecordingPayload {
    order: Vec<i32>,
    total: i32,
    notes: Vec<&'static str>,
}

const ORDER_KEY: HookKey<RecordingPayload> =
    HookKey::new("test.order", HookErrorPolicy::FailFast);
const ISOLATED_KEY: HookKey<RecordingPayload> =
    HookKey::new("test.isolated", HookErrorPolicy::IsolateAndLog);

fn scope() -> Scope {
    Scope::new_root(ConfigDocument::new())
}

fn first<'a>(
    _scope: &'a Scope,
    payload: &'a mut RecordingPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.order.push(1);
        payload.total += 1;
        Ok(HookOutcome::Continue)
    })
}

fn second<'a>(
    _scope: &'a Scope,
    payload: &'a mut RecordingPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.order.push(2);
        payload.total += 10;
        Ok(HookOutcome::Continue)
    })
}

fn third<'a>(
    _scope: &'a Scope,
    payload: &'a mut RecordingPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.order.push(3);
        payload.total += 100;
        Ok(HookOutcome::Continue)
    })
}

fn halt<'a>(
    _scope: &'a Scope,
    payload: &'a mut RecordingPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.order.push(4);
        Ok(HookOutcome::ShortCircuit)
    })
}

fn after_halt<'a>(
    _scope: &'a Scope,
    payload: &'a mut RecordingPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.order.push(5);
        Ok(HookOutcome::Continue)
    })
}

fn fail<'a>(
    _scope: &'a Scope,
    _payload: &'a mut RecordingPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move { Err(CoreError::Config("boom".to_string())) })
}

fn explode<'a>(
    _scope: &'a Scope,
    _payload: &'a mut RecordingPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move { panic!("hook exploded") })
}

fn external_failure<'a>(
    _scope: &'a Scope,
    _payload: &'a mut RecordingPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        Err(CoreError::External {
            extension: "rcode-tool-runtime".to_string(),
            message: "tool failed".to_string(),
        })
    })
}

fn note<'a>(
    _scope: &'a Scope,
    payload: &'a mut RecordingPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.notes.push("reached");
        Ok(HookOutcome::Continue)
    })
}

fn uneven<'a>(
    _scope: &'a Scope,
    payload: &'a mut u64,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        *payload += 1;
        Ok(HookOutcome::Continue)
    })
}

fn narrow<'a>(_scope: &'a Scope, payload: &'a mut u32) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        *payload += 1;
        Ok(HookOutcome::Continue)
    })
}

static PRESENCE_HOOK_CALLS: AtomicUsize = AtomicUsize::new(0);

fn counted_presence<'a>(
    _scope: &'a Scope,
    payload: &'a mut u32,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    PRESENCE_HOOK_CALLS.fetch_add(1, Ordering::SeqCst);
    *payload += 1;
    Box::pin(async { Ok(HookOutcome::Continue) })
}

#[test]
fn has_handlers_matches_names_across_payload_types() {
    const WIDE: HookKey<u64> = HookKey::new("test.presence", HookErrorPolicy::FailFast);
    const NARROW: HookKey<u32> = HookKey::new("test.presence", HookErrorPolicy::FailFast);
    const OTHER_NAME: HookKey<u64> = HookKey::new("test.other_presence", HookErrorPolicy::FailFast);

    let registry = HookRegistry::new();
    assert!(!registry.has_handlers(&WIDE));
    assert!(!registry.has_handlers(&OTHER_NAME));

    registry.register(&WIDE, 0, uneven).unwrap();

    assert!(registry.has_handlers(&WIDE));
    assert!(registry.has_handlers(&NARROW));
    assert!(!registry.has_handlers(&OTHER_NAME));
}

#[tokio::test]
async fn has_handlers_does_not_invoke_callbacks_or_mutate_payloads() {
    const KEY: HookKey<u32> = HookKey::new("test.presence_callback", HookErrorPolicy::FailFast);
    PRESENCE_HOOK_CALLS.store(0, Ordering::SeqCst);
    let scope = scope();
    let registry = scope.hooks();
    registry.register(&KEY, 0, counted_presence).unwrap();
    let mut payload = 41;

    assert!(registry.has_handlers(&KEY));
    assert_eq!(PRESENCE_HOOK_CALLS.load(Ordering::SeqCst), 0);
    assert_eq!(payload, 41);

    assert_eq!(
        registry.trigger(&KEY, &scope, &mut payload).await.unwrap(),
        HookOutcome::Continue
    );
    assert_eq!(PRESENCE_HOOK_CALLS.load(Ordering::SeqCst), 1);
    assert_eq!(payload, 42);
}

#[tokio::test]
async fn hooks_run_in_ascending_priority_with_registration_tie_break() {
    let scope = scope();
    let registry = scope.hooks();
    registry.register(&ORDER_KEY, 10, second).unwrap();
    registry.register(&ORDER_KEY, -5, first).unwrap();
    registry.register(&ORDER_KEY, 10, third).unwrap();

    let mut payload = RecordingPayload::default();
    let outcome = registry
        .trigger(&ORDER_KEY, &scope, &mut payload)
        .await
        .unwrap();
    assert_eq!(outcome, HookOutcome::Continue);
    assert_eq!(payload.order, vec![1, 2, 3]);
    assert_eq!(payload.total, 111);
}

#[tokio::test]
async fn short_circuit_halts_remaining_hooks() {
    let scope = scope();
    let registry = scope.hooks();
    registry.register(&ORDER_KEY, 0, halt).unwrap();
    registry.register(&ORDER_KEY, 1, after_halt).unwrap();

    let mut payload = RecordingPayload::default();
    let outcome = registry
        .trigger(&ORDER_KEY, &scope, &mut payload)
        .await
        .unwrap();
    assert_eq!(outcome, HookOutcome::ShortCircuit);
    assert_eq!(payload.order, vec![4]);
}

#[tokio::test]
async fn fail_fast_propagates_hook_error_and_stops_the_chain() {
    let scope = scope();
    let registry = scope.hooks();
    registry.register(&ORDER_KEY, 0, first).unwrap();
    registry.register(&ORDER_KEY, 1, fail).unwrap();
    registry.register(&ORDER_KEY, 2, note).unwrap();

    let mut payload = RecordingPayload::default();
    let error = registry
        .trigger(&ORDER_KEY, &scope, &mut payload)
        .await
        .unwrap_err();
    match error {
        CoreError::HookExecutionFailed { hook, source } => {
            assert_eq!(hook, "test.order");
            assert!(source.to_string().contains("boom"));
        }
        other => panic!("expected HookExecutionFailed, got {other}"),
    }
    assert!(payload.notes.is_empty());
}

#[tokio::test]
async fn isolate_and_log_survives_errors_and_panics() {
    let scope = scope();
    let registry = scope.hooks();
    registry.register(&ISOLATED_KEY, 0, explode).unwrap();
    registry.register(&ISOLATED_KEY, 1, fail).unwrap();
    registry.register(&ISOLATED_KEY, 2, note).unwrap();

    let mut payload = RecordingPayload::default();
    let outcome = registry
        .trigger(&ISOLATED_KEY, &scope, &mut payload)
        .await
        .unwrap();
    assert_eq!(outcome, HookOutcome::Continue);
    assert_eq!(payload.notes, vec!["reached"]);
}

#[tokio::test]
async fn isolate_and_log_still_honors_short_circuit() {
    let scope = scope();
    let registry = scope.hooks();
    registry.register(&ISOLATED_KEY, 0, halt).unwrap();
    registry.register(&ISOLATED_KEY, 1, after_halt).unwrap();

    let mut payload = RecordingPayload::default();
    let outcome = registry
        .trigger(&ISOLATED_KEY, &scope, &mut payload)
        .await
        .unwrap();
    assert_eq!(outcome, HookOutcome::ShortCircuit);
    assert_eq!(payload.order, vec![4]);
}

#[tokio::test]
async fn hook_payload_type_is_bound_per_name() {
    const WIDE: HookKey<u64> = HookKey::new("test.bound", HookErrorPolicy::FailFast);
    const NARROW: HookKey<u32> = HookKey::new("test.bound", HookErrorPolicy::FailFast);

    let scope = scope();
    let registry = scope.hooks();
    registry.register(&WIDE, 0, uneven).unwrap();
    assert!(registry.has_handlers(&NARROW));

    match registry.register(&NARROW, 0, narrow) {
        Err(CoreError::HookTypeMismatch { hook, expected }) => {
            assert_eq!(hook, "test.bound");
            assert_eq!(expected, "u64");
        }
        other => panic!("expected HookTypeMismatch, got {:?}", other.is_ok()),
    }

    let mut wrong_payload = 0u32;
    let wrong = registry
        .trigger(&NARROW, &scope, &mut wrong_payload)
        .await;
    assert!(matches!(wrong, Err(CoreError::HookTypeMismatch { .. })));

    let mut wide_payload = 5u64;
    registry
        .trigger(&WIDE, &scope, &mut wide_payload)
        .await
        .unwrap();
    assert_eq!(wide_payload, 6);
}

#[tokio::test]
async fn unregistered_hook_key_continues() {
    const UNUSED: HookKey<u32> = HookKey::new("test.unused", HookErrorPolicy::FailFast);
    let scope = scope();
    assert!(!scope.hooks().has_handlers(&UNUSED));
    let mut payload = 1u32;
    let outcome = scope
        .hooks()
        .trigger(&UNUSED, &scope, &mut payload)
        .await
        .unwrap();
    assert_eq!(outcome, HookOutcome::Continue);
}

#[test]
fn standalone_registry_is_independent_of_scope() {
    let registry = HookRegistry::new();
    let scope = scope();
    registry.register(&ORDER_KEY, 0, first).unwrap();
    let mut payload = RecordingPayload::default();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("current-thread runtime");
    runtime.block_on(async {
        let outcome = registry
            .trigger(&ORDER_KEY, &scope, &mut payload)
            .await
            .unwrap();
        assert_eq!(outcome, HookOutcome::Continue);
    });
    assert_eq!(payload.order, vec![1]);
}

#[test]
fn handler_presence_is_shared_by_clones_and_forked_scopes_only() {
    let root = scope();
    let fork = root.fork();
    let nested = fork.fork();
    let sibling = root.fork();
    let independent_root = scope();
    let independent_registry = HookRegistry::new();
    let registry_clone = root.hooks().clone();

    assert!(!root.hooks().has_handlers(&ORDER_KEY));
    assert!(!fork.hooks().has_handlers(&ORDER_KEY));
    assert!(!independent_root.hooks().has_handlers(&ORDER_KEY));
    assert!(!independent_registry.has_handlers(&ORDER_KEY));

    fork.hooks().register(&ORDER_KEY, 0, first).unwrap();

    assert!(root.hooks().has_handlers(&ORDER_KEY));
    assert!(fork.hooks().has_handlers(&ORDER_KEY));
    assert!(nested.hooks().has_handlers(&ORDER_KEY));
    assert!(sibling.hooks().has_handlers(&ORDER_KEY));
    assert!(registry_clone.has_handlers(&ORDER_KEY));
    assert!(!independent_root.hooks().has_handlers(&ORDER_KEY));
    assert!(!independent_registry.has_handlers(&ORDER_KEY));
}

#[tokio::test]
async fn handler_presence_observes_controlled_registration_order_without_a_lease() {
    const KEY: HookKey<u64> = HookKey::new("test.presence_order", HookErrorPolicy::FailFast);
    let registry = HookRegistry::new();
    let observed_before_registration = registry.has_handlers(&KEY);
    assert!(!observed_before_registration);

    let registration_registry = registry.clone();
    let (registered_tx, registered_rx) = std::sync::mpsc::channel();
    let registration_thread = std::thread::spawn(move || {
        registration_registry.register(&KEY, 0, uneven).unwrap();
        registered_tx.send(()).unwrap();
    });
    registered_rx.recv().expect("registration completed");
    registration_thread.join().expect("registration thread");

    assert!(!observed_before_registration);
    assert!(registry.has_handlers(&KEY));
    let mut payload = 5;
    assert_eq!(
        registry.trigger(&KEY, &scope(), &mut payload).await.unwrap(),
        HookOutcome::Continue
    );
    assert_eq!(payload, 6);
}

struct CaptureSubscriber {
    events: Arc<Mutex<Vec<Vec<(String, String)>>>>,
    next_span: AtomicU64,
}

impl tracing::Subscriber for CaptureSubscriber {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(self.next_span.fetch_add(1, Ordering::Relaxed))
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = CaptureVisitor::default();
        event.record(&mut visitor);
        self.events
            .lock()
            .expect("trace capture poisoned")
            .push(visitor.fields);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

#[derive(Default)]
struct CaptureVisitor {
    fields: Vec<(String, String)>,
}

impl tracing::field::Visit for CaptureVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.fields
            .push((field.name().to_string(), format!("{value:?}")));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.fields.push((field.name().to_string(), value.to_string()));
    }
}

#[tokio::test]
async fn isolated_hook_logs_structured_error_with_original_extension_diagnostic_prefix() {
    let scope = scope();
    let registry = scope.hooks();
    registry
        .register(&ISOLATED_KEY, 0, external_failure)
        .unwrap();

    let captured = Arc::new(Mutex::new(Vec::new()));
    let subscriber = CaptureSubscriber {
        events: Arc::clone(&captured),
        next_span: AtomicU64::new(1),
    };
    let guard = tracing::subscriber::set_default(subscriber);

    let mut payload = RecordingPayload::default();
    let outcome = registry
        .trigger(&ISOLATED_KEY, &scope, &mut payload)
        .await
        .unwrap();
    drop(guard);

    assert_eq!(outcome, HookOutcome::Continue);
    let events = captured.lock().expect("trace capture poisoned");
    let error_fields: Vec<&str> = events
        .iter()
        .filter(|fields| {
            fields
                .iter()
                .any(|(name, value)| name == "hook" && value == "test.isolated")
        })
        .filter_map(|fields| {
            fields
                .iter()
                .find(|(name, _)| name == "error")
                .map(|(_, value)| value.as_str())
        })
        .collect();
    assert_eq!(
        error_fields,
        vec!["extension 'rcode-tool-runtime' error: tool failed"]
    );
}
