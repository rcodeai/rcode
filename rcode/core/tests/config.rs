//! `CORE-ACC-05`, `CORE-ACC-07`, `CORE-ACC-08`: startup freeze, restart registry, dual
//! desired/effective validation, atomic partial apply, pending paths, event ordering, versioning,
//! snapshot pinning, value-free notifications, and interrupt-hook delegation.
//!
//! CTR-INV-07: every test owns its own `Scope` tree; no sleeps or global process state.

use rcode_core::{
    BoxFuture, ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigReloadFailedEvent, ConfigReloadOutcome,
    ConfigReloadStatus, ConfigReloadedEvent, ConfigReloader, ConfigRestartRequiredEvent,
    ConfigSourceAuthority, ConfigValidationPayload, CoreError, CoreResult, EventReceiver,
    HookOutcome, InterruptSignalPayload, Scope, ScopeFilter, HOOK_CONFIG_VALIDATE,
    HOOK_SIGNAL_INTERRUPT, TOPIC_CONFIG_RELOAD_FAILED, TOPIC_CONFIG_RELOADED,
    TOPIC_CONFIG_RESTART_REQUIRED,
};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

const CREDENTIAL_SENTINEL: &str = "sk-sentinel-debug-redaction-71c9f4";

fn scope() -> Scope {
    Scope::new_root(ConfigDocument::new())
}

fn source_scope(initial: ConfigDocument) -> (Scope, ConfigSourceAuthority) {
    Scope::new_root_with_config_source(initial)
}

fn document(value: serde_json::Value) -> ConfigDocument {
    value.as_object().cloned().expect("expected a JSON object document")
}

fn path(segments: &[&str]) -> ConfigPath {
    ConfigPath::new(segments.iter().copied()).expect("valid config path")
}

fn test_value<'a>(
    document: &'a ConfigDocument,
    path: &ConfigPath,
) -> Option<&'a serde_json::Value> {
    let mut segments = path.segments().iter();
    let mut value = document.get(segments.next()?.as_str())?;
    for segment in segments {
        value = value.as_object()?.get(segment.as_str())?;
    }
    Some(value)
}

fn always_equivalent(
    _active: &ConfigDocument,
    _desired: &ConfigDocument,
    _path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(true)
}

fn always_different(
    _active: &ConfigDocument,
    _desired: &ConfigDocument,
    _path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(false)
}

/// Treats an absent value as the explicit `true` schema default for its path.
fn absent_equals_true_default(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    let default = serde_json::Value::Bool(true);
    Ok(test_value(active, path).unwrap_or(&default)
        == test_value(desired, path).unwrap_or(&default))
}

/// Errors whenever the compared values differ, with a value-free message.
fn fail_on_difference(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    if test_value(active, path) == test_value(desired, path) {
        Ok(true)
    } else {
        Err(CoreError::Config("comparator exploded".to_string()))
    }
}

/// Equivalence by boolean projection: `flag: true` with `mode: "a"` is its own class; other
/// settings values share the other class, so reverting a nested mode can change ancestor pending.
fn settings_class_comparator(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    let class = |document: &ConfigDocument| {
        let value = test_value(document, path);
        let flag = value
            .and_then(|value| value.get("flag"))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        let mode = value
            .and_then(|value| value.get("mode"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        flag && mode == "a"
    };
    Ok(class(active) == class(desired))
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
async fn expect_no_reloaded(scope: &Scope, receiver: &mut EventReceiver<ConfigReloadedEvent>) {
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

async fn expect_no_restart(scope: &Scope, receiver: &mut EventReceiver<ConfigRestartRequiredEvent>) {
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

#[derive(Debug, Clone)]
struct ValidationSample {
    current_version: u64,
    candidate_version: u64,
    changed_sections: Vec<String>,
    candidate: ConfigDocument,
}

fn sample_validation(
    samples: Arc<Mutex<Vec<ValidationSample>>>,
) -> impl for<'a> Fn(&'a Scope, &'a mut ConfigValidationPayload) -> BoxFuture<'a, CoreResult<HookOutcome>>
       + Send
       + Sync
       + 'static {
    move |_scope, payload| {
        samples.lock().expect("samples poisoned").push(ValidationSample {
            current_version: payload.current.version(),
            candidate_version: payload.candidate.version(),
            changed_sections: payload.changed_sections.clone(),
            candidate: payload.candidate.document().clone(),
        });
        Box::pin(async { Ok(HookOutcome::Continue) })
    }
}

fn count_validation(
    count: Arc<AtomicUsize>,
) -> impl for<'a> Fn(&'a Scope, &'a mut ConfigValidationPayload) -> BoxFuture<'a, CoreResult<HookOutcome>>
       + Send
       + Sync
       + 'static {
    move |_scope, _payload| {
        count.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(HookOutcome::Continue) })
    }
}

/// Blocks the first validation pass on `release` after signalling `entered`; later passes run freely.
fn gate_first_validation(
    entered: Arc<Notify>,
    release: Arc<Notify>,
    calls: Arc<AtomicUsize>,
) -> impl for<'a> Fn(&'a Scope, &'a mut ConfigValidationPayload) -> BoxFuture<'a, CoreResult<HookOutcome>>
       + Send
       + Sync
       + 'static {
    move |_scope, _payload| {
        let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        Box::pin(async move {
            if first {
                entered.notify_one();
                release.notified().await;
            }
            Ok(HookOutcome::Continue)
        })
    }
}

fn reject_when(
    predicate: fn(&ConfigDocument) -> bool,
    diagnostic: ConfigDiagnostic,
) -> impl for<'a> Fn(&'a Scope, &'a mut ConfigValidationPayload) -> BoxFuture<'a, CoreResult<HookOutcome>>
       + Send
       + Sync
       + 'static {
    move |_scope, payload| {
        if predicate(payload.candidate.document()) {
            payload.rejection_reason = Some(diagnostic.clone());
            Box::pin(async { Ok(HookOutcome::ShortCircuit) })
        } else {
            Box::pin(async { Ok(HookOutcome::Continue) })
        }
    }
}

fn fail_validation<'a>(
    _scope: &'a Scope,
    _payload: &'a mut ConfigValidationPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move { Err(CoreError::Config("validation exploded".to_string())) })
}

fn short_circuit_without_diagnostic<'a>(
    _scope: &'a Scope,
    _payload: &'a mut ConfigValidationPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async { Ok(HookOutcome::ShortCircuit) })
}

fn handle_interrupt<'a>(
    _scope: &'a Scope,
    payload: &'a mut InterruptSignalPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.handled_by = Some("test-handler".to_string());
        Ok(HookOutcome::ShortCircuit)
    })
}

struct StoreReloader {
    scope: Scope,
    authority: ConfigSourceAuthority,
    desired: Mutex<ConfigDocument>,
}

#[async_trait::async_trait]
impl ConfigReloader for StoreReloader {
    async fn reload_now(&self) -> CoreResult<ConfigReloadOutcome> {
        let desired = { self.desired.lock().expect("desired poisoned").clone() };
        self.authority.propose_reload(&self.scope, desired).await
    }
}

#[test]
fn snapshot_sections_deserialize_lazily() {
    let mut document = ConfigDocument::new();
    document.insert("agent".to_string(), json!({ "model": "m1", "retries": 3 }));
    let scope = Scope::new_root(document);
    let snapshot = scope.config();

    assert_eq!(snapshot.version(), 1);
    assert!(snapshot.updated_at_ms > 0);
    assert_eq!(
        snapshot.section::<serde_json::Value>("agent").unwrap(),
        Some(json!({ "model": "m1", "retries": 3 }))
    );
    assert_eq!(snapshot.section::<String>("missing").unwrap(), None);
    assert_eq!(snapshot.section_or_default::<String>("missing").unwrap(), String::new());
    assert!(matches!(snapshot.section::<String>("agent"), Err(CoreError::Config(_))));
    assert_eq!(snapshot.raw_section("agent"), Some(&json!({ "model": "m1", "retries": 3 })));
    assert!(snapshot.document().contains_key("agent"));
}

#[test]
fn debug_rendering_redacts_config_documents() {
    let provider = json!({ "api_key": CREDENTIAL_SENTINEL, "model": "m1" });
    let mut document = ConfigDocument::new();
    document.insert("provider".to_string(), provider.clone());
    let scope = Scope::new_root(document);
    let snapshot = scope.config();

    let snapshot_debug = format!("{snapshot:?}");
    assert!(snapshot_debug.contains("ConfigSnapshot"));
    assert!(snapshot_debug.contains(&format!("version: {}", snapshot.version())));
    assert!(snapshot_debug.contains("updated_at_ms"));
    assert!(!snapshot_debug.contains(CREDENTIAL_SENTINEL));
    assert!(!snapshot_debug.contains("api_key"));

    let mut candidate = (*snapshot).clone();
    candidate.version = 2;
    let payload = ConfigValidationPayload {
        current: Arc::clone(&snapshot),
        candidate: Arc::new(candidate),
        changed_sections: vec!["provider".to_string()],
        rejection_reason: Some(ConfigDiagnostic::new(
            "provider",
            "api_key",
            "credential",
            "rotate credentials",
        )),
    };
    let payload_debug = format!("{payload:?}");
    assert!(payload_debug.contains("changed_sections"));
    assert!(payload_debug.contains("provider"));
    assert!(payload_debug.contains("version: 1"));
    assert!(payload_debug.contains("version: 2"));
    assert!(payload_debug.contains("updated_at_ms"));
    assert!(!payload_debug.contains(CREDENTIAL_SENTINEL));
    assert!(!payload_debug.contains("api_key"));

    // Trusted extension access still reads the raw document (`CORE-API-07`).
    assert_eq!(
        snapshot
            .document()
            .get("provider")
            .and_then(|section| section.get("api_key"))
            .and_then(serde_json::Value::as_str),
        Some(CREDENTIAL_SENTINEL)
    );
    assert_eq!(snapshot.raw_section("provider"), Some(&provider));
    assert_eq!(snapshot.section::<serde_json::Value>("provider").unwrap(), Some(provider));
}

#[test]
fn config_diagnostic_renders_static_labels_and_stable_ids() {
    let owner_rule = ConfigDiagnostic::new("rcode_core", "", "rule", "fix it");
    assert_eq!(owner_rule.to_string(), "rcode_core: fix it");

    let field = ConfigDiagnostic::new(
        "tool_runtime",
        "max_parallel_calls",
        "range",
        "use an integer greater than zero",
    );
    assert_eq!(field.owner(), "tool_runtime");
    assert_eq!(field.field(), "max_parallel_calls");
    assert_eq!(field.code(), "range");
    assert_eq!(field.guidance(), "use an integer greater than zero");
    assert_eq!(
        field.to_string(),
        "tool_runtime.max_parallel_calls: use an integer greater than zero"
    );
    assert!(field.stable_ids().is_empty());

    let with_ids = field.with_stable_ids(["b".to_string(), "a".to_string(), "b".to_string()]);
    assert_eq!(with_ids.stable_ids(), ["a".to_string(), "b".to_string()].as_slice());
    assert_eq!(
        with_ids.to_string(),
        "tool_runtime.max_parallel_calls: use an integer greater than zero (ids: a, b)"
    );
}

#[tokio::test]
async fn startup_store_is_open_until_frozen() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    assert_eq!(scope.config().version(), 1);
    assert!(!scope.config_store().is_startup_frozen());

    let mut failed = subscribe_failed(&scope);
    let mut reloaded = subscribe_reloaded(&scope);
    match authority.propose_reload(&scope, document(json!({ "a": 1 }))).await {
        Err(CoreError::ConfigStoreNotReady) => {}
        other => panic!("expected ConfigStoreNotReady, got {other:?}"),
    }
    expect_no_failed(&scope, &mut failed).await;
    expect_no_reloaded(&scope, &mut reloaded).await;

    authority.replace_initial(&scope, document(json!({ "feature": true }))).unwrap();
    assert_eq!(scope.config().version(), 1);
    assert!(!scope.config_store().is_startup_frozen());
    assert_eq!(scope.config().raw_section("feature"), Some(&json!(true)));
}

#[tokio::test]
async fn config_paths_validate_and_registry_freezes() {
    assert!(matches!(ConfigPath::new(Vec::<String>::new()), Err(CoreError::Config(_))));
    assert!(matches!(ConfigPath::new(["section", ""]), Err(CoreError::Config(_))));
    assert!(ConfigPath::new(["section"]).is_ok());

    let (scope, authority) = source_scope(ConfigDocument::new());
    let store = scope.config_store();
    let nested = path(&["a", "b"]);
    store.declare_restart_required(path(&["b"])).unwrap();
    store.declare_restart_required(nested.clone()).unwrap();
    store.declare_restart_required(path(&["a"])).unwrap();
    store.declare_restart_required(nested.clone()).unwrap();
    assert_eq!(
        store.restart_required_paths(),
        vec![path(&["a"]), nested.clone(), path(&["b"])],
        "registry paths are sorted and duplicate declarations are idempotent"
    );
    assert!(store.pending_restart_paths().is_empty());

    store.freeze_startup().unwrap();
    store.freeze_startup().unwrap();
    assert!(store.is_startup_frozen());

    let mut failed = subscribe_failed(&scope);
    let mut reloaded = subscribe_reloaded(&scope);
    match authority.replace_initial(&scope, document(json!({ "a": 1 }))) {
        Err(CoreError::ConfigStoreStartupClosed { operation }) => {
            assert_eq!(operation, "replace_initial")
        }
        other => panic!("expected ConfigStoreStartupClosed, got {other:?}"),
    }
    match store.declare_restart_required(path(&["late"])) {
        Err(CoreError::ConfigStoreStartupClosed { operation }) => {
            assert_eq!(operation, "declare_restart_required")
        }
        other => panic!("expected ConfigStoreStartupClosed, got {other:?}"),
    }
    assert_eq!(
        store.restart_required_paths(),
        vec![path(&["a"]), nested, path(&["b"])],
        "late declarations never change the frozen registry"
    );
    expect_no_failed(&scope, &mut failed).await;
    expect_no_reloaded(&scope, &mut reloaded).await;
}

#[tokio::test]
async fn replace_initial_is_silent_and_next_reload_emits_one_event() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    let mut reloaded = subscribe_reloaded(&scope);
    let mut watch = scope.config_store().subscribe();

    authority.replace_initial(&scope, document(json!({ "feature": true }))).unwrap();
    assert_eq!(scope.config().version(), 1);
    assert!(!scope.config_store().is_startup_frozen());
    assert_eq!(scope.config().raw_section("feature"), Some(&json!(true)));
    let observed = {
        let borrowed = watch.borrow_and_update();
        Arc::clone(&borrowed)
    };
    assert_eq!(observed.raw_section("feature"), Some(&json!(true)));
    expect_no_reloaded(&scope, &mut reloaded).await;

    scope.config_store().freeze_startup().unwrap();
    let outcome =
        authority.propose_reload(&scope, document(json!({ "next": 1 }))).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());

    let envelope = reloaded.recv().await.unwrap();
    assert_eq!(envelope.topic, "config.reloaded");
    assert_eq!(envelope.source, "rcode-core");
    let ConfigReloadedEvent { previous_version, new_version, changed_sections } = &*envelope.payload;
    assert_eq!(*previous_version, 1);
    assert_eq!(*new_version, 2);
    assert_eq!(changed_sections, &vec!["feature".to_string(), "next".to_string()]);
}

#[tokio::test]
async fn propose_reload_commits_and_broadcasts_new_version() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    let mut reloaded = subscribe_reloaded(&scope);
    let samples = Arc::new(Mutex::new(Vec::new()));
    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, sample_validation(Arc::clone(&samples))).unwrap();
    scope.config_store().freeze_startup().unwrap();

    let outcome = authority
        .propose_reload(&scope, document(json!({ "agent": { "model": "m2" } })))
        .await
        .unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(scope.config().version(), 2);
    assert_eq!(scope.config().raw_section("agent"), Some(&json!({ "model": "m2" })));

    let envelope = reloaded.recv().await.unwrap();
    let ConfigReloadedEvent { previous_version, new_version, changed_sections } = &*envelope.payload;
    assert_eq!(*previous_version, 1);
    assert_eq!(*new_version, 2);
    assert_eq!(changed_sections, &vec!["agent".to_string()]);

    let samples = samples.lock().unwrap();
    assert_eq!(samples.len(), 1, "desired and effective are identical here");
    assert_eq!(samples[0].current_version, 1);
    assert_eq!(samples[0].candidate_version, 2);
    assert_eq!(samples[0].changed_sections, vec!["agent".to_string()]);
    assert_eq!(samples[0].candidate.get("agent"), Some(&json!({ "model": "m2" })));
}

#[tokio::test]
async fn pending_only_reload_is_partial_without_version_bump() {
    let initial = document(json!({ "server": { "port": 1, "name": "core" } }));
    let (scope, authority) = source_scope(initial);
    let port = path(&["server", "port"]);
    scope.config_store().declare_restart_required(port.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();

    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);
    let desired = document(json!({ "server": { "port": 2, "name": "core" } }));
    let outcome = authority.propose_reload(&scope, desired).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, vec![port.clone()]);
    assert_eq!(scope.config_store().pending_restart_paths(), vec![port.clone()]);
    assert_eq!(
        scope.config().raw_section("server"),
        Some(&json!({ "port": 1, "name": "core" })),
        "desired-only restart values never reach the active snapshot"
    );
    expect_no_reloaded(&scope, &mut reloaded).await;

    let envelope = restart.recv().await.unwrap();
    let ConfigRestartRequiredEvent { version, pending_paths } = &*envelope.payload;
    assert_eq!(*version, 1);
    assert_eq!(pending_paths, &vec![port.clone()]);

    let repeated =
        authority.propose_reload(&scope, document(json!({ "server": { "port": 3, "name": "core" } }))).await.unwrap();
    assert_eq!(repeated.status, ConfigReloadStatus::Partial);
    assert_eq!(repeated.version, 1);
    assert_eq!(repeated.pending_paths, vec![port]);
    expect_no_reloaded(&scope, &mut reloaded).await;
    expect_no_restart(&scope, &mut restart).await;
}

#[tokio::test]
async fn reverting_pending_path_clears_it_with_empty_restart_event() {
    let initial = document(json!({ "server": { "port": 1 } }));
    let (scope, authority) = source_scope(initial);
    let port = path(&["server", "port"]);
    scope.config_store().declare_restart_required(port.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();

    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);
    let pending =
        authority.propose_reload(&scope, document(json!({ "server": { "port": 2 } }))).await.unwrap();
    assert_eq!(pending.status, ConfigReloadStatus::Partial);
    let first = restart.recv().await.unwrap();
    assert_eq!(first.payload.pending_paths, vec![port.clone()]);

    let outcome =
        authority.propose_reload(&scope, document(json!({ "server": { "port": 1 } }))).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, 1);
    assert!(outcome.pending_paths.is_empty());
    assert!(scope.config_store().pending_restart_paths().is_empty());
    expect_no_reloaded(&scope, &mut reloaded).await;

    let envelope = restart.recv().await.unwrap();
    let ConfigRestartRequiredEvent { version, pending_paths } = &*envelope.payload;
    assert_eq!(*version, 1);
    assert!(pending_paths.is_empty());
}

#[tokio::test]
async fn marked_and_unmarked_changes_apply_only_unmarked_and_order_events() {
    let initial = document(json!({ "app": { "model": "a", "port": 1 }, "log": "info" }));
    let (scope, authority) = source_scope(initial);
    let port = path(&["app", "port"]);
    scope.config_store().declare_restart_required(port.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();

    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);
    let outcome = authority
        .propose_reload(&scope, document(json!({ "app": { "model": "b", "port": 2 }, "log": "info" })))
        .await
        .unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert_eq!(outcome.pending_paths, vec![port.clone()]);
    assert_eq!(
        scope.config().raw_section("app"),
        Some(&json!({ "model": "b", "port": 1 })),
        "only the unmarked model changed"
    );
    assert_eq!(scope.config().version(), 2);

    let reloaded_envelope = reloaded.recv().await.unwrap();
    let restart_envelope = restart.recv().await.unwrap();
    assert!(
        reloaded_envelope.id < restart_envelope.id,
        "config.reloaded must precede config.restart_required"
    );
    let ConfigReloadedEvent { previous_version, new_version, changed_sections } =
        &*reloaded_envelope.payload;
    assert_eq!(*previous_version, 1);
    assert_eq!(*new_version, 2);
    assert_eq!(changed_sections, &vec!["app".to_string()]);
    let ConfigRestartRequiredEvent { version, pending_paths } = &*restart_envelope.payload;
    assert_eq!(*version, 2);
    assert_eq!(pending_paths, &vec![port]);
}

#[tokio::test]
async fn unmarked_changes_report_applied_or_partial_correctly() {
    let (applied_scope, applied_authority) = source_scope(ConfigDocument::new());
    applied_scope.config_store().freeze_startup().unwrap();
    let mut applied_restart = subscribe_restart(&applied_scope);
    let applied =
        applied_authority.propose_reload(&applied_scope, document(json!({ "x": 1 }))).await.unwrap();
    assert_eq!(applied.status, ConfigReloadStatus::Applied);
    assert_eq!(applied.version, 2);
    expect_no_restart(&applied_scope, &mut applied_restart).await;

    let initial = document(json!({ "x": 1 }));
    let (scope, authority) = source_scope(initial);
    let pending_path = path(&["p"]);
    scope.config_store().declare_restart_required(pending_path.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);

    let partial =
        authority.propose_reload(&scope, document(json!({ "x": 1, "p": 1 }))).await.unwrap();
    assert_eq!(partial.status, ConfigReloadStatus::Partial);
    assert_eq!(partial.version, 1);
    restart.recv().await.unwrap();

    let same_pending = authority
        .propose_reload(&scope, document(json!({ "x": 2, "p": 1 })))
        .await
        .unwrap();
    assert_eq!(same_pending.status, ConfigReloadStatus::Partial);
    assert_eq!(same_pending.version, 2);
    assert_eq!(same_pending.pending_paths, vec![pending_path.clone()]);
    reloaded.recv().await.unwrap();
    expect_no_restart(&scope, &mut restart).await;

    let cleared = authority
        .propose_reload(&scope, document(json!({ "x": 3 })))
        .await
        .unwrap();
    assert_eq!(cleared.status, ConfigReloadStatus::Applied);
    assert_eq!(cleared.version, 3);
    assert!(cleared.pending_paths.is_empty());
    let envelope = restart.recv().await.unwrap();
    assert_eq!(envelope.payload.version, 3);
    assert!(envelope.payload.pending_paths.is_empty());
    expect_no_restart(&scope, &mut restart).await;
}

#[tokio::test]
async fn no_op_desired_is_unchanged_and_validates_once() {
    let initial = document(json!({ "x": 1 }));
    let (scope, authority) = source_scope(initial);
    scope.config_store().freeze_startup().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, count_validation(Arc::clone(&calls))).unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);

    let outcome =
        authority.propose_reload(&scope, document(json!({ "x": 1 }))).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, 1);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    expect_no_reloaded(&scope, &mut reloaded).await;
    expect_no_restart(&scope, &mut restart).await;
}

#[tokio::test]
async fn dual_validation_checks_desired_then_effective() {
    let initial = document(json!({ "app": { "port": 1, "model": "a" } }));
    let (scope, authority) = source_scope(initial);
    let port = path(&["app", "port"]);
    scope.config_store().declare_restart_required(port).unwrap();
    scope.config_store().freeze_startup().unwrap();
    let samples = Arc::new(Mutex::new(Vec::new()));
    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, sample_validation(Arc::clone(&samples))).unwrap();

    let outcome = authority
        .propose_reload(&scope, document(json!({ "app": { "port": 2, "model": "a" } })))
        .await
        .unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    {
        let samples = samples.lock().unwrap();
        assert_eq!(samples.len(), 2, "pending changes validate desired and effective candidates");
        assert_eq!(samples[0].candidate.get("app"), Some(&json!({ "port": 2, "model": "a" })));
        assert_eq!(samples[1].candidate.get("app"), Some(&json!({ "port": 1, "model": "a" })));
        assert_eq!(samples[0].changed_sections, vec!["app".to_string()]);
        assert!(samples[1].changed_sections.is_empty());
        assert_eq!(samples[0].current_version, 1);
        assert_eq!(samples[1].current_version, 1);
    }

    samples.lock().unwrap().clear();
    let outcome = authority
        .propose_reload(&scope, document(json!({ "app": { "port": 1, "model": "b" } })))
        .await
        .unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    {
        let samples = samples.lock().unwrap();
        assert_eq!(samples.len(), 1, "identical desired and effective invoke one pass");
        assert_eq!(samples[0].candidate.get("app"), Some(&json!({ "port": 1, "model": "b" })));
    }

    samples.lock().unwrap().clear();
    let outcome = authority
        .propose_reload(&scope, document(json!({ "app": { "port": 1, "model": "b" } })))
        .await
        .unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(samples.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn nested_and_overlapping_paths_are_independent() {
    let initial = document(json!({ "a": { "b": 1, "c": 2 } }));
    let (scope, authority) = source_scope(initial);
    let parent = path(&["a"]);
    let child = path(&["a", "b"]);
    scope.config_store().declare_restart_required(parent.clone()).unwrap();
    scope.config_store().declare_restart_required(child.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);

    let outcome =
        authority.propose_reload(&scope, document(json!({ "a": { "b": 9, "c": 8 } }))).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, vec![parent.clone(), child.clone()]);
    assert_eq!(scope.config().raw_section("a"), Some(&json!({ "b": 1, "c": 2 })));
    expect_no_reloaded(&scope, &mut reloaded).await;
    let envelope = restart.recv().await.unwrap();
    assert_eq!(envelope.payload.pending_paths, vec![parent, child]);

    let initial = document(json!({ "a": { "b": 1, "c": 2 } }));
    let (scope, authority) = source_scope(initial);
    let child = path(&["a", "b"]);
    scope.config_store().declare_restart_required(child.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();
    let outcome =
        authority.propose_reload(&scope, document(json!({ "a": { "b": 9, "c": 3 } }))).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert_eq!(outcome.pending_paths, vec![child]);
    assert_eq!(
        scope.config().raw_section("a"),
        Some(&json!({ "b": 1, "c": 3 })),
        "a sibling of a marked path is not implicitly marked"
    );
}

#[tokio::test]
async fn absent_versus_null_is_pending_and_reversion_prunes_empty_ancestors() {
    let initial = document(json!({ "section": { "keep": 1 } }));
    let (scope, authority) = source_scope(initial);
    let optional = path(&["section", "optional"]);
    let removed = path(&["section", "removed"]);
    let new_leaf = path(&["new", "leaf"]);
    for declared in [optional.clone(), removed.clone(), new_leaf.clone()] {
        scope.config_store().declare_restart_required(declared).unwrap();
    }
    scope.config_store().freeze_startup().unwrap();
    let mut reloaded = subscribe_reloaded(&scope);

    let outcome = authority
        .propose_reload(
            &scope,
            document(json!({
                "section": { "keep": 1, "optional": null, "removed": { "nested": 2 } },
                "new": { "leaf": 2 }
            })),
        )
        .await
        .unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, vec![new_leaf, optional, removed]);
    assert_eq!(
        scope.config().document(),
        &document(json!({ "section": { "keep": 1 } })),
        "absolute new objects are pruned while active ancestors are kept"
    );
    expect_no_reloaded(&scope, &mut reloaded).await;

    let null_initial = document(json!({ "section": { "optional": null } }));
    let (null_scope, null_authority) = source_scope(null_initial);
    let path_under_test = path(&["section", "optional"]);
    null_scope.config_store().declare_restart_required(path_under_test.clone()).unwrap();
    null_scope.config_store().freeze_startup().unwrap();
    let outcome =
        null_authority.propose_reload(&null_scope, document(json!({ "section": {} }))).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.pending_paths, vec![path_under_test]);
    assert_eq!(
        null_scope.config().raw_section("section"),
        Some(&json!({ "optional": null })),
        "null and absence are distinct values"
    );

    let empty_initial = document(json!({ "new": {} }));
    let (empty_scope, empty_authority) = source_scope(empty_initial);
    let leaf = path(&["new", "leaf"]);
    empty_scope.config_store().declare_restart_required(leaf.clone()).unwrap();
    empty_scope.config_store().freeze_startup().unwrap();
    let outcome =
        empty_authority.propose_reload(&empty_scope, document(json!({ "new": { "leaf": 2 } }))).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.pending_paths, vec![leaf]);
    assert_eq!(
        empty_scope.config().raw_section("new"),
        Some(&json!({})),
        "an ancestor present in the active snapshot is never pruned"
    );
}

#[tokio::test]
async fn rejected_desired_pass_rolls_back_whole_transaction() {
    let initial = document(json!({ "a": 1, "mark": 1 }));
    let (scope, authority) = source_scope(initial);
    let mark = path(&["mark"]);
    scope.config_store().declare_restart_required(mark.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();

    let mut restart = subscribe_restart(&scope);
    let pending =
        authority.propose_reload(&scope, document(json!({ "a": 1, "mark": 2 }))).await.unwrap();
    assert_eq!(pending.status, ConfigReloadStatus::Partial);
    restart.recv().await.unwrap();

    scope
        .hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            0,
            reject_when(
                |candidate| candidate.get("a").and_then(serde_json::Value::as_i64) == Some(9),
                ConfigDiagnostic::new("test_owner", "a", "not_nine", "desired candidate rejected"),
            ),
        )
        .unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut failed = subscribe_failed(&scope);
    let error = authority
        .propose_reload(
            &scope,
            document(json!({ "a": 9, "mark": 2, "secret": CREDENTIAL_SENTINEL })),
        )
        .await
        .unwrap_err();
    let expected = ConfigDiagnostic::new("test_owner", "a", "not_nine", "desired candidate rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason, expected);
            assert_eq!(reason.to_string(), "test_owner.a: desired candidate rejected");
            assert!(!reason.to_string().contains(CREDENTIAL_SENTINEL));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert_eq!(scope.config().version(), 1);
    assert_eq!(scope.config().document(), &document(json!({ "a": 1, "mark": 1 })));
    assert_eq!(scope.config_store().pending_restart_paths(), vec![mark]);
    expect_no_reloaded(&scope, &mut reloaded).await;
    expect_no_restart(&scope, &mut restart).await;

    let envelope = failed.recv().await.unwrap();
    assert_eq!(envelope.payload.active_version, 1);
    assert_eq!(envelope.payload.reason, expected.to_string());
    assert!(!format!("{envelope:?}").contains(CREDENTIAL_SENTINEL));
}

#[tokio::test]
async fn rejected_effective_pass_rolls_back_whole_transaction() {
    let initial = document(json!({ "a": 1, "mark": 1 }));
    let (scope, authority) = source_scope(initial);
    let mark = path(&["mark"]);
    scope.config_store().declare_restart_required(mark.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();

    let mut restart = subscribe_restart(&scope);
    let pending =
        authority.propose_reload(&scope, document(json!({ "a": 1, "mark": 2 }))).await.unwrap();
    assert_eq!(pending.status, ConfigReloadStatus::Partial);
    restart.recv().await.unwrap();

    scope
        .hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            0,
            reject_when(
                |candidate| {
                    candidate.get("a").and_then(serde_json::Value::as_i64) == Some(9)
                        && candidate.get("mark").and_then(serde_json::Value::as_i64) == Some(1)
                },
                ConfigDiagnostic::new("test_owner", "a", "not_nine", "effective candidate rejected"),
            ),
        )
        .unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut failed = subscribe_failed(&scope);
    let error = authority
        .propose_reload(&scope, document(json!({ "a": 9, "mark": 2 })))
        .await
        .unwrap_err();
    let expected = ConfigDiagnostic::new("test_owner", "a", "not_nine", "effective candidate rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => assert_eq!(reason, expected),
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert_eq!(scope.config().version(), 1);
    assert_eq!(scope.config().document(), &document(json!({ "a": 1, "mark": 1 })));
    assert_eq!(scope.config_store().pending_restart_paths(), vec![mark]);
    expect_no_reloaded(&scope, &mut reloaded).await;
    expect_no_restart(&scope, &mut restart).await;

    let envelope = failed.recv().await.unwrap();
    assert_eq!(envelope.payload.active_version, 1);
    assert_eq!(envelope.payload.reason, expected.to_string());
}

#[tokio::test]
async fn failing_validation_hook_rejects_reload_without_swapping() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, fail_validation).unwrap();
    scope.config_store().freeze_startup().unwrap();
    let mut failed = subscribe_failed(&scope);

    let error = authority
        .propose_reload(&scope, ConfigDocument::new())
        .await
        .unwrap_err();
    let contract_failure = match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "rcode-core");
            assert_eq!(reason.field(), "config.validate");
            assert_eq!(reason.code(), "validator_error");
            assert!(!reason.to_string().contains("validation exploded"));
            reason
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    };
    assert_eq!(scope.config().version(), 1);

    let envelope = failed.recv().await.unwrap();
    let ConfigReloadFailedEvent { active_version, reason } = &*envelope.payload;
    assert_eq!(*active_version, 1);
    assert_eq!(reason, &contract_failure.to_string());
    assert!(!reason.contains("validation exploded"));
}

#[tokio::test]
async fn short_circuit_without_diagnostic_reports_validator_contract_failure() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 0, short_circuit_without_diagnostic)
        .unwrap();
    scope.config_store().freeze_startup().unwrap();
    let mut failed = subscribe_failed(&scope);

    let error = authority
        .propose_reload(&scope, ConfigDocument::new())
        .await
        .unwrap_err();
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "rcode-core");
            assert_eq!(reason.field(), "config.validate");
            assert_eq!(reason.code(), "missing_diagnostic");
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert_eq!(scope.config().version(), 1);

    let envelope = failed.recv().await.unwrap();
    assert_eq!(envelope.payload.active_version, 1);
    assert_eq!(
        envelope.payload.reason,
        "rcode-core.config.validate: validator rejected without setting rejection_reason; fix the validator implementation"
    );
}

#[tokio::test]
async fn pinned_child_scope_keeps_snapshot_across_reloads() {
    let initial = document(json!({ "mark": 1, "value": "a" }));
    let (root, authority) = source_scope(initial);
    root.config_store().declare_restart_required(path(&["mark"])).unwrap();
    root.config_store().freeze_startup().unwrap();
    let pinned = root.fork_pinned();
    let live = root.fork();

    let applied =
        authority.propose_reload(&root, document(json!({ "mark": 1, "value": "b" }))).await.unwrap();
    assert_eq!(applied.status, ConfigReloadStatus::Applied);
    assert_eq!(applied.version, 2);
    assert_eq!(root.config().version(), 2);
    assert_eq!(live.config().version(), 2);
    assert_eq!(pinned.config().version(), 1);
    assert_eq!(pinned.config().raw_section("value"), Some(&json!("a")));
    assert_eq!(pinned.fork().config().version(), 1);

    let partial =
        authority.propose_reload(&root, document(json!({ "mark": 2, "value": "b" }))).await.unwrap();
    assert_eq!(partial.status, ConfigReloadStatus::Partial);
    assert_eq!(partial.version, 2);
    assert_eq!(pinned.config().version(), 1);
    assert_eq!(pinned.config().raw_section("value"), Some(&json!("a")));

    root.hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            0,
            reject_when(
                |candidate| candidate.get("value").and_then(serde_json::Value::as_str) == Some("reject"),
                ConfigDiagnostic::new("test_owner", "value", "rejected", "rejected"),
            ),
        )
        .unwrap();
    let rejected = authority
        .propose_reload(&root, document(json!({ "mark": 2, "value": "reject" })))
        .await;
    assert!(rejected.is_err());
    assert_eq!(root.config().version(), 2);
    assert_eq!(root.config().raw_section("value"), Some(&json!("b")));
    assert_eq!(pinned.config().version(), 1);
    assert_eq!(pinned.config().raw_section("value"), Some(&json!("a")));
}

#[tokio::test]
async fn concurrent_reload_proposals_are_serialized_by_the_reload_mutex() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    scope.config_store().freeze_startup().unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    scope
        .hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            0,
            gate_first_validation(Arc::clone(&entered), Arc::clone(&release), Arc::clone(&calls)),
        )
        .unwrap();

    let first_scope = scope.clone();
    let first_authority = authority.clone();
    let first = tokio::spawn(async move {
        first_authority
            .propose_reload(&first_scope, document(json!({ "first": 1 })))
            .await
    });
    entered.notified().await;

    let started = Arc::new(Notify::new());
    let second_scope = scope.clone();
    let second_authority = authority.clone();
    let started_signal = Arc::clone(&started);
    let second = tokio::spawn(async move {
        started_signal.notify_one();
        second_authority
            .propose_reload(&second_scope, document(json!({ "second": 2 })))
            .await
    });
    started.notified().await;
    release.notify_one();

    let first = first.await.unwrap().unwrap();
    let second = second.await.unwrap().unwrap();
    assert_eq!(first.status, ConfigReloadStatus::Applied);
    assert_eq!(second.status, ConfigReloadStatus::Applied);
    let mut versions = [first.version, second.version];
    versions.sort();
    assert_eq!(versions, [2, 3]);
    assert_eq!(scope.config().version(), 3);
    assert!(scope.config().document().contains_key("second"));
    assert!(!scope.config().document().contains_key("first"));
}

#[tokio::test]
async fn config_reloader_returns_same_outcome_and_readiness_errors() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    let pending = path(&["p"]);
    scope.config_store().declare_restart_required(pending.clone()).unwrap();
    let reloader = Arc::new(StoreReloader {
        scope: scope.clone(),
        authority,
        desired: Mutex::new(document(json!({ "value": 1 }))),
    });
    let service: Arc<dyn ConfigReloader> = reloader.clone();
    scope.register_service::<dyn ConfigReloader>(service).unwrap();

    let reloader_service = scope.require_service::<dyn ConfigReloader>().unwrap();
    assert!(matches!(
        reloader_service.reload_now().await.unwrap_err(),
        CoreError::ConfigStoreNotReady
    ));

    scope.config_store().freeze_startup().unwrap();
    let reloader_service = scope.require_service::<dyn ConfigReloader>().unwrap();
    let outcome = reloader_service.reload_now().await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(scope.config().raw_section("value"), Some(&json!(1)));

    *reloader.desired.lock().unwrap() = document(json!({ "value": 1, "p": 1 }));
    let partial = reloader_service.reload_now().await.unwrap();
    assert_eq!(partial.status, ConfigReloadStatus::Partial);
    assert_eq!(partial.version, 2);
    assert_eq!(partial.pending_paths, vec![pending]);
    assert_eq!(scope.config().raw_section("p"), None);
}

#[tokio::test]
async fn restart_events_and_outcomes_never_leak_values() {
    let initial = document(json!({
        "section": { "port": 1, "token": CREDENTIAL_SENTINEL }
    }));
    let (scope, authority) = source_scope(initial);
    let port = path(&["section", "port"]);
    scope.config_store().declare_restart_required(port.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);

    let outcome = authority
        .propose_reload(
            &scope,
            document(json!({
                "section": { "port": 2, "token": CREDENTIAL_SENTINEL },
                "added": CREDENTIAL_SENTINEL
            })),
        )
        .await
        .unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.pending_paths, vec![port]);
    let serialized = serde_json::to_string(&outcome).unwrap();
    assert!(serialized.contains("section"));
    assert!(serialized.contains("port"));
    assert!(!serialized.contains(CREDENTIAL_SENTINEL));

    let reloaded_envelope = reloaded.recv().await.unwrap();
    let restart_envelope = restart.recv().await.unwrap();
    assert!(!format!("{reloaded_envelope:?}").contains(CREDENTIAL_SENTINEL));
    assert!(!format!("{restart_envelope:?}").contains(CREDENTIAL_SENTINEL));
    assert_eq!(restart_envelope.payload.pending_paths, outcome.pending_paths);
}

#[tokio::test]
async fn comparator_registry_accepts_ids_and_freezes() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    let store = scope.config_store();
    let equivalent = path(&["z", "first"]);
    let conflict = path(&["a", "conflict"]);
    let remembered = path(&["remember"]);

    store
        .declare_restart_required_with_comparator(
            equivalent.clone(),
            "test.always-equal",
            always_equivalent,
        )
        .unwrap();
    store.declare_restart_required(remembered.clone()).unwrap();
    store
        .declare_restart_required_with_comparator(conflict.clone(), "test.first", always_equivalent)
        .unwrap();
    // Same `(path, ID)` registration is idempotent and retains the first comparator.
    store
        .declare_restart_required_with_comparator(
            equivalent.clone(),
            "test.always-equal",
            always_different,
        )
        .unwrap();

    let sorted = vec![conflict.clone(), remembered.clone(), equivalent.clone()];
    assert_eq!(store.restart_required_paths(), sorted);
    assert!(store.pending_restart_paths().is_empty());

    let before = store.restart_required_paths();
    match store.declare_restart_required_with_comparator(path(&["empty"]), "", always_equivalent) {
        Err(CoreError::Config(_)) => {}
        other => panic!("expected Config for empty comparator ID, got {other:?}"),
    }
    assert_eq!(store.restart_required_paths(), before, "empty ID never changes the registry");

    match store.declare_restart_required_with_comparator(
        conflict.clone(),
        "test.second",
        always_different,
    ) {
        Err(CoreError::Config(_)) => {}
        other => panic!("expected Config for conflicting comparator ID, got {other:?}"),
    }
    assert_eq!(
        store.restart_required_paths(),
        before,
        "conflicting ID never changes the registry"
    );

    store.freeze_startup().unwrap();
    store.freeze_startup().unwrap();
    assert!(store.is_startup_frozen());
    let mut failed = subscribe_failed(&scope);
    let mut reloaded = subscribe_reloaded(&scope);

    match store.declare_restart_required(path(&["late"])) {
        Err(CoreError::ConfigStoreStartupClosed { operation }) => {
            assert_eq!(operation, "declare_restart_required")
        }
        other => panic!("expected ConfigStoreStartupClosed, got {other:?}"),
    }
    match store
        .declare_restart_required_with_comparator(path(&["late"]), "test.late", always_equivalent)
    {
        Err(CoreError::ConfigStoreStartupClosed { operation }) => {
            assert_eq!(operation, "declare_restart_required_with_comparator")
        }
        other => panic!("expected ConfigStoreStartupClosed, got {other:?}"),
    }
    match store.declare_restart_required_with_comparator(path(&["late"]), "", always_equivalent) {
        Err(CoreError::ConfigStoreStartupClosed { operation }) => {
            assert_eq!(operation, "declare_restart_required_with_comparator")
        }
        other => panic!("expected ConfigStoreStartupClosed, got {other:?}"),
    }
    assert_eq!(
        store.restart_required_paths(),
        before,
        "late declarations never change the registry"
    );
    expect_no_failed(&scope, &mut failed).await;
    expect_no_reloaded(&scope, &mut reloaded).await;

    // The retained first comparator treats a raw change as equivalent, so it applies.
    let outcome = authority
        .propose_reload(
            &scope,
            document(json!({ "z": { "first": 1 }, "a": { "conflict": 1 } })),
        )
        .await
        .unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty(), "the first comparator must be retained");
}

#[tokio::test]
async fn comparator_equivalent_representation_change_applies_desired_raw_document() {
    let (scope, authority) = source_scope(ConfigDocument::new());
    let feature = path(&["feature", "enabled"]);
    scope
        .config_store()
        .declare_restart_required_with_comparator(
            feature,
            "test.default-true",
            absent_equals_true_default,
        )
        .unwrap();
    scope.config_store().freeze_startup().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, count_validation(Arc::clone(&calls))).unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);

    let desired = document(json!({ "feature": { "enabled": true } }));
    let outcome = authority.propose_reload(&scope, desired.clone()).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 1, "desired and effective are raw-identical");
    assert_eq!(scope.config().version(), 2);
    assert_eq!(
        scope.config().document(),
        &desired,
        "the equivalent desired raw representation replaces absence"
    );

    let envelope = reloaded.recv().await.unwrap();
    let ConfigReloadedEvent { previous_version, new_version, changed_sections } = &*envelope.payload;
    assert_eq!(*previous_version, 1);
    assert_eq!(*new_version, 2);
    assert_eq!(changed_sections, &vec!["feature".to_string()]);
    expect_no_restart(&scope, &mut restart).await;
}

#[tokio::test]
async fn comparator_error_rejects_value_free_without_commit() {
    let initial = document(json!({ "target": { "value": 1 }, "pending": 1 }));
    let (scope, authority) = source_scope(initial.clone());
    let target = path(&["target", "value"]);
    let pending = path(&["pending"]);
    scope
        .config_store()
        .declare_restart_required_with_comparator(target, "test.failing", fail_on_difference)
        .unwrap();
    scope.config_store().declare_restart_required(pending.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();
    let mut restart = subscribe_restart(&scope);
    let mut reloaded = subscribe_reloaded(&scope);

    let established = authority
        .propose_reload(&scope, document(json!({ "target": { "value": 1 }, "pending": 2 })))
        .await
        .unwrap();
    assert_eq!(established.status, ConfigReloadStatus::Partial);
    assert_eq!(established.pending_paths, vec![pending.clone()]);
    restart.recv().await.unwrap();

    let mut failed = subscribe_failed(&scope);
    let error = authority
        .propose_reload(
            &scope,
            document(json!({
                "target": { "value": 2, "extra": CREDENTIAL_SENTINEL },
                "pending": 2
            })),
        )
        .await
        .unwrap_err();
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "rcode-core");
            assert_eq!(reason.field(), "restart_required");
            assert_eq!(reason.code(), "comparator_failed");
            assert_eq!(
                reason.stable_ids().iter().map(String::as_str).collect::<Vec<_>>(),
                vec!["target.value", "test.failing"]
            );
            assert!(reason.to_string().contains("test.failing"), "reason names the comparator: {reason}");
            assert!(reason.to_string().contains("target.value"), "reason names the path: {reason}");
            assert!(!reason.to_string().contains("comparator exploded"));
            assert!(!reason.to_string().contains(CREDENTIAL_SENTINEL));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert_eq!(scope.config().version(), 1);
    assert_eq!(scope.config().document(), &initial);
    assert_eq!(scope.config_store().pending_restart_paths(), vec![pending.clone()]);

    let envelope = failed.recv().await.unwrap();
    assert_eq!(envelope.payload.active_version, 1);
    assert!(envelope.payload.reason.contains("test.failing"));
    assert!(!format!("{envelope:?}").contains(CREDENTIAL_SENTINEL));
    expect_no_failed(&scope, &mut failed).await;
    expect_no_reloaded(&scope, &mut reloaded).await;
    expect_no_restart(&scope, &mut restart).await;
}

#[tokio::test]
async fn desired_validation_rejection_precedes_comparator_evaluation() {
    let initial = document(json!({ "target": { "value": 1 } }));
    let (scope, authority) = source_scope(initial.clone());
    let target = path(&["target", "value"]);
    scope
        .config_store()
        .declare_restart_required_with_comparator(target, "test.failing", fail_on_difference)
        .unwrap();
    scope.config_store().freeze_startup().unwrap();
    scope
        .hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            0,
            reject_when(
                |candidate| candidate.get("reject").is_some(),
                ConfigDiagnostic::new(
                    "test_owner",
                    "reject",
                    "present",
                    "desired candidate rejected before comparators",
                ),
            ),
        )
        .unwrap();
    let mut failed = subscribe_failed(&scope);

    let error = authority
        .propose_reload(
            &scope,
            document(json!({ "target": { "value": 2 }, "reject": true })),
        )
        .await
        .unwrap_err();
    let expected = ConfigDiagnostic::new(
        "test_owner",
        "reject",
        "present",
        "desired candidate rejected before comparators",
    );
    match error {
        CoreError::ConfigReloadRejected { reason } => assert_eq!(reason, expected),
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert_eq!(scope.config().version(), 1);
    assert_eq!(scope.config().document(), &initial);
    let envelope = failed.recv().await.unwrap();
    assert_eq!(envelope.payload.reason, expected.to_string());
}

#[tokio::test]
async fn pending_ancestor_reverts_subtree_and_nested_markers_stay_independent() {
    let initial = document(json!({ "svc": { "port": 1, "host": "a", "mode": "a" } }));
    let (scope, authority) = source_scope(initial.clone());
    let ancestor = path(&["svc"]);
    let host = path(&["svc", "host"]);
    let mode = path(&["svc", "mode"]);
    // Declaring the descendant first proves declaration order does not affect classification.
    scope.config_store().declare_restart_required(host.clone()).unwrap();
    scope.config_store().declare_restart_required(ancestor.clone()).unwrap();
    scope
        .config_store()
        .declare_restart_required_with_comparator(mode, "test.always-equal", always_equivalent)
        .unwrap();
    scope.config_store().freeze_startup().unwrap();
    let samples = Arc::new(Mutex::new(Vec::new()));
    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, sample_validation(Arc::clone(&samples))).unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);

    let desired = document(json!({
        "svc": { "port": 2, "host": "b", "mode": "b", "desired_only": CREDENTIAL_SENTINEL }
    }));
    let outcome = authority.propose_reload(&scope, desired.clone()).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, vec![ancestor.clone(), host.clone()]);
    assert_eq!(scope.config().document(), &initial);
    expect_no_reloaded(&scope, &mut reloaded).await;

    {
        let samples = samples.lock().unwrap();
        assert_eq!(samples.len(), 2, "the effective document raw-differs and is validated");
        assert_eq!(samples[0].candidate, desired);
        assert_eq!(
            samples[1].candidate, initial,
            "reverting the ancestor drops desired-only descendants and the equivalent nested value"
        );
    }
    let envelope = restart.recv().await.unwrap();
    assert_eq!(envelope.payload.version, 1);
    assert_eq!(envelope.payload.pending_paths, vec![ancestor, host]);
    assert!(!format!("{envelope:?}").contains(CREDENTIAL_SENTINEL));
}

#[tokio::test]
async fn pending_absent_ancestor_removes_subtree_without_pruning_active_ancestors() {
    let initial = document(json!({ "root": { "keep": 1 } }));
    let (scope, authority) = source_scope(initial.clone());
    let added = path(&["new"]);
    let leaf = path(&["new", "leaf"]);
    scope.config_store().declare_restart_required(leaf.clone()).unwrap();
    scope.config_store().declare_restart_required(added.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();
    let samples = Arc::new(Mutex::new(Vec::new()));
    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, sample_validation(Arc::clone(&samples))).unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);

    let desired = document(json!({ "root": { "keep": 1 }, "new": { "leaf": 2 } }));
    let outcome = authority.propose_reload(&scope, desired).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, vec![added.clone(), leaf.clone()]);
    assert_eq!(scope.config().document(), &initial);
    expect_no_reloaded(&scope, &mut reloaded).await;

    {
        let samples = samples.lock().unwrap();
        assert_eq!(samples.len(), 2);
        assert_eq!(
            samples[1].candidate, initial,
            "the absent pending ancestor is removed entirely while the active ancestor stays"
        );
    }
    let envelope = restart.recv().await.unwrap();
    assert_eq!(envelope.payload.version, 1);
    assert_eq!(envelope.payload.pending_paths, vec![added, leaf]);
}

#[tokio::test]
async fn equivalent_ancestor_keeps_raw_changes_and_reverts_only_nested_pending_value() {
    let initial = document(json!({ "app": { "port": 1, "model": "a", "tuning": { "x": 1 } } }));
    let (scope, authority) = source_scope(initial);
    let app = path(&["app"]);
    let port = path(&["app", "port"]);
    scope
        .config_store()
        .declare_restart_required_with_comparator(app, "test.always-equal", always_equivalent)
        .unwrap();
    scope.config_store().declare_restart_required(port.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();
    let samples = Arc::new(Mutex::new(Vec::new()));
    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, sample_validation(Arc::clone(&samples))).unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);

    let desired = document(json!({ "app": { "port": 2, "model": "b", "tuning": { "x": 2 } } }));
    let outcome = authority.propose_reload(&scope, desired.clone()).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert_eq!(outcome.pending_paths, vec![port.clone()]);
    let effective =
        document(json!({ "app": { "port": 1, "model": "b", "tuning": { "x": 2 } } }));
    assert_eq!(
        scope.config().document(),
        &effective,
        "only the nested pending value is reverted under the equivalent ancestor"
    );
    {
        let samples = samples.lock().unwrap();
        assert_eq!(samples.len(), 2, "effective raw-differs from desired and is validated");
        assert_eq!(samples[0].candidate, desired);
        assert_eq!(samples[1].candidate, effective);
    }
    let reloaded_envelope = reloaded.recv().await.unwrap();
    let restart_envelope = restart.recv().await.unwrap();
    assert!(reloaded_envelope.id < restart_envelope.id);
    assert_eq!(reloaded_envelope.payload.changed_sections, vec!["app".to_string()]);
    assert_eq!(reloaded_envelope.payload.new_version, 2);
    assert_eq!(restart_envelope.payload.version, 2);
    assert_eq!(restart_envelope.payload.pending_paths, vec![port]);
}

#[tokio::test]
async fn comparator_representation_changes_report_raw_sections_and_keep_event_order() {
    let initial = document(json!({ "feature": {}, "other": 1, "mark": 1 }));
    let (scope, authority) = source_scope(initial);
    scope
        .config_store()
        .declare_restart_required_with_comparator(
            path(&["feature", "enabled"]),
            "test.default-true",
            absent_equals_true_default,
        )
        .unwrap();
    let mark = path(&["mark"]);
    scope.config_store().declare_restart_required(mark.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);

    let desired = document(json!({ "feature": { "enabled": true }, "other": 2, "mark": 2 }));
    let outcome = authority.propose_reload(&scope, desired).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert_eq!(outcome.pending_paths, vec![mark.clone()]);
    assert_eq!(scope.config().raw_section("feature"), Some(&json!({ "enabled": true })));
    assert_eq!(scope.config().raw_section("other"), Some(&json!(2)));
    assert_eq!(scope.config().raw_section("mark"), Some(&json!(1)));

    let reloaded_envelope = reloaded.recv().await.unwrap();
    let restart_envelope = restart.recv().await.unwrap();
    assert!(
        reloaded_envelope.id < restart_envelope.id,
        "config.reloaded must precede config.restart_required"
    );
    assert_eq!(
        reloaded_envelope.payload.changed_sections,
        vec!["feature".to_string(), "other".to_string()],
        "raw top-level sections report the representation-only feature change"
    );
    assert_eq!(reloaded_envelope.payload.new_version, 2);
    assert_eq!(restart_envelope.payload.version, 2);
    assert_eq!(restart_envelope.payload.pending_paths, vec![mark]);

    let unchanged = authority
        .propose_reload(&scope, scope.config().document().clone())
        .await
        .unwrap();
    assert_eq!(unchanged.status, ConfigReloadStatus::Unchanged);
    assert_eq!(unchanged.version, 2);
    assert!(unchanged.pending_paths.is_empty());
    expect_no_reloaded(&scope, &mut reloaded).await;
    let cleared = restart.recv().await.unwrap();
    assert_eq!(cleared.payload.version, 2);
    assert!(cleared.payload.pending_paths.is_empty());
}

#[tokio::test]
async fn source_authority_is_bound_to_one_store_and_rejects_other_stores() {
    let initial = document(json!({ "x": 1 }));
    let (scope_a, authority_a) = source_scope(initial.clone());
    let (scope_b, authority_b) = source_scope(initial.clone());
    let x = path(&["x"]);
    for scope in [&scope_a, &scope_b] {
        scope.config_store().declare_restart_required(x.clone()).unwrap();
        scope.config_store().freeze_startup().unwrap();
    }
    let mut failed_b = subscribe_failed(&scope_b);
    let mut reloaded_b = subscribe_reloaded(&scope_b);
    let mut restart_b = subscribe_restart(&scope_b);

    let error = authority_a
        .propose_reload(&scope_b, document(json!({ "x": 2 })))
        .await
        .unwrap_err();
    assert!(matches!(error, CoreError::Config(_)), "wrong store must be a configuration error");
    assert_eq!(scope_b.config().version(), 1);
    assert_eq!(scope_b.config().document(), &initial);
    assert!(scope_b.config_store().pending_restart_paths().is_empty());
    expect_no_failed(&scope_b, &mut failed_b).await;
    expect_no_reloaded(&scope_b, &mut reloaded_b).await;
    expect_no_restart(&scope_b, &mut restart_b).await;

    let fork_a = scope_a.fork();
    let outcome = authority_a
        .propose_reload(&fork_a, document(json!({ "x": 2 })))
        .await
        .unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.pending_paths, vec![x.clone()]);
    let outcome_b = authority_b
        .propose_reload(&scope_b, document(json!({ "x": 9 })))
        .await
        .unwrap();
    assert_eq!(outcome_b.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome_b.pending_paths, vec![x]);
    assert_eq!(scope_a.config().version(), 1);
    assert_eq!(scope_b.config().version(), 1);
}

#[tokio::test]
async fn authority_replace_initial_rejects_wrong_store_without_events() {
    let initial = document(json!({ "port": 1, "hot": "a" }));
    let (scope_a, authority_a) = source_scope(initial.clone());
    let (scope_b, _authority_b) = source_scope(initial.clone());
    let mut failed_b = subscribe_failed(&scope_b);
    let mut reloaded_b = subscribe_reloaded(&scope_b);
    let mut restart_b = subscribe_restart(&scope_b);

    let error = authority_a
        .replace_initial(&scope_b, document(json!({ "port": 2, "secret": CREDENTIAL_SENTINEL })))
        .unwrap_err();
    assert!(matches!(error, CoreError::Config(_)), "wrong store must be a configuration error");
    assert_eq!(scope_b.config().version(), 1);
    assert_eq!(scope_b.config().document(), &initial);
    assert!(scope_b.config_store().pending_restart_paths().is_empty());
    expect_no_failed(&scope_b, &mut failed_b).await;
    expect_no_reloaded(&scope_b, &mut reloaded_b).await;
    expect_no_restart(&scope_b, &mut restart_b).await;

    let replacement = document(json!({ "port": 2, "hot": "b" }));
    authority_a.replace_initial(&scope_a, replacement.clone()).unwrap();
    assert_eq!(scope_a.config().version(), 1);
    assert_eq!(scope_a.config().document(), &replacement);
    scope_a.config_store().freeze_startup().unwrap();
    match authority_a.replace_initial(&scope_a, initial) {
        Err(CoreError::ConfigStoreStartupClosed { operation }) => {
            assert_eq!(operation, "replace_initial")
        }
        other => panic!("expected ConfigStoreStartupClosed, got {other:?}"),
    }
}

#[tokio::test]
async fn source_proposal_comparator_error_preserves_pending_free_state() {
    let initial = document(json!({ "target": { "value": 1 } }));
    let (scope, authority) = source_scope(initial.clone());
    let target = path(&["target", "value"]);
    scope
        .config_store()
        .declare_restart_required_with_comparator(target, "test.failing", fail_on_difference)
        .unwrap();
    scope.config_store().freeze_startup().unwrap();
    let mut failed = subscribe_failed(&scope);
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);

    let error = authority
        .propose_reload(
            &scope,
            document(json!({ "target": { "value": 2, "extra": CREDENTIAL_SENTINEL } })),
        )
        .await
        .unwrap_err();
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.code(), "comparator_failed");
            assert_eq!(
                reason.stable_ids().iter().map(String::as_str).collect::<Vec<_>>(),
                vec!["target.value", "test.failing"]
            );
            assert!(!reason.to_string().contains("comparator exploded"));
            assert!(!reason.to_string().contains(CREDENTIAL_SENTINEL));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert_eq!(scope.config().version(), 1);
    assert_eq!(scope.config().document(), &initial);
    assert!(scope.config_store().pending_restart_paths().is_empty());
    let envelope = failed.recv().await.unwrap();
    assert_eq!(envelope.payload.active_version, 1);
    assert!(!format!("{envelope:?}").contains(CREDENTIAL_SENTINEL));
    expect_no_reloaded(&scope, &mut reloaded).await;
    expect_no_restart(&scope, &mut restart).await;
}

#[tokio::test]
async fn source_proposal_hot_changes_preserve_existing_pending_membership() {
    let initial = document(json!({ "server": { "port": 1, "model": "a" } }));
    let (scope, authority) = source_scope(initial);
    let port = path(&["server", "port"]);
    scope.config_store().declare_restart_required(port.clone()).unwrap();
    scope.config_store().freeze_startup().unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);

    let seeded = authority
        .propose_reload(&scope, document(json!({ "server": { "port": 2, "model": "b" } })))
        .await
        .unwrap();
    assert_eq!(seeded.status, ConfigReloadStatus::Partial);
    assert_eq!(seeded.version, 2);
    assert_eq!(seeded.pending_paths, vec![port.clone()]);
    assert_eq!(scope.config().raw_section("server"), Some(&json!({ "port": 1, "model": "b" })));
    reloaded.recv().await.unwrap();
    restart.recv().await.unwrap();

    let hot = authority
        .propose_reload(&scope, document(json!({ "server": { "port": 2, "model": "c" } })))
        .await
        .unwrap();
    assert_eq!(hot.status, ConfigReloadStatus::Partial);
    assert_eq!(hot.version, 3);
    assert_eq!(hot.pending_paths, vec![port.clone()]);
    assert_eq!(scope.config().raw_section("server"), Some(&json!({ "port": 1, "model": "c" })));
    assert_eq!(reloaded.recv().await.unwrap().payload.new_version, 3);
    expect_no_restart(&scope, &mut restart).await;

    let unchanged = authority
        .propose_reload(&scope, document(json!({ "server": { "port": 2, "model": "c" } })))
        .await
        .unwrap();
    assert_eq!(unchanged.status, ConfigReloadStatus::Partial);
    assert_eq!(unchanged.version, 3);
    assert_eq!(unchanged.pending_paths, vec![port]);
    expect_no_reloaded(&scope, &mut reloaded).await;
    expect_no_restart(&scope, &mut restart).await;
}

#[tokio::test]
async fn overlapping_comparators_report_pre_reversion_differences_separately_from_pending() {
    let initial = document(json!({
        "parent": { "child": 1 },
        "settings": { "mode": "a", "flag": false }
    }));
    let (scope, authority) = source_scope(initial);
    let store = scope.config_store();
    let parent = path(&["parent"]);
    let child = path(&["parent", "child"]);
    let settings = path(&["settings"]);
    let mode = path(&["settings", "mode"]);
    store.declare_restart_required(parent.clone()).unwrap();
    store.declare_restart_required(child.clone()).unwrap();
    store
        .declare_restart_required_with_comparator(settings.clone(), "test.settings-class", settings_class_comparator)
        .unwrap();
    store.declare_restart_required(mode.clone()).unwrap();
    store.freeze_startup().unwrap();
    let mut reloaded = subscribe_reloaded(&scope);
    let mut restart = subscribe_restart(&scope);

    let desired = document(json!({
        "parent": { "child": 2 },
        "settings": { "mode": "b", "flag": true }
    }));
    let (outcome, snapshot, differences) = authority
        .propose_reload_with_snapshot(&scope, desired)
        .await
        .unwrap();
    assert_eq!(differences, vec![parent.clone(), child.clone(), mode.clone()]);
    assert_eq!(outcome.pending_paths, vec![parent, child, settings, mode]);
    assert_ne!(differences, outcome.pending_paths);
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert!(Arc::ptr_eq(&snapshot, &store.current()));
    assert_eq!(
        snapshot.document(),
        &document(json!({
            "parent": { "child": 1 },
            "settings": { "mode": "a", "flag": true }
        }))
    );
    assert_eq!(reloaded.recv().await.unwrap().payload.new_version, 2);
    let restart_event = restart.recv().await.unwrap();
    assert_eq!(restart_event.payload.version, 2);
    assert_eq!(restart_event.payload.pending_paths, outcome.pending_paths);
}

#[tokio::test]
async fn interrupt_hook_short_circuit_suppresses_shutdown() {
    let scope = scope();
    scope.hooks().register(&HOOK_SIGNAL_INTERRUPT, 0, handle_interrupt).unwrap();
    let mut payload = InterruptSignalPayload { count: 1, handled_by: None };

    let outcome = scope.hooks().trigger(&HOOK_SIGNAL_INTERRUPT, &scope, &mut payload).await.unwrap();
    assert_eq!(outcome, HookOutcome::ShortCircuit);
    assert_eq!(payload.handled_by.as_deref(), Some("test-handler"));
    if outcome == HookOutcome::Continue {
        scope.request_shutdown();
    }
    assert!(!scope.cancellation().is_cancelled());
}

#[tokio::test]
async fn interrupt_hook_continue_requests_root_shutdown() {
    let root = scope();
    let child = root.fork();
    let mut payload = InterruptSignalPayload { count: 2, handled_by: None };

    let outcome = child.hooks().trigger(&HOOK_SIGNAL_INTERRUPT, &child, &mut payload).await.unwrap();
    assert_eq!(outcome, HookOutcome::Continue);
    if outcome == HookOutcome::Continue {
        child.request_shutdown();
    }
    assert!(root.shutdown_signal().is_cancelled());
    assert!(child.shutdown_signal().is_cancelled());
    assert!(!root.cancellation().is_cancelled());
    assert!(!child.cancellation().is_cancelled());
}
