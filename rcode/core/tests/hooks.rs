//! `CORE-ACC-02`: deterministic hook ordering, payload mutation, short-circuiting, `FailFast`
//! propagation, and `IsolateAndLog` error/panic resilience.
//!
//! CTR-INV-07: each test builds an isolated `Scope`/`HookRegistry`; hooks are plain functions.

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
