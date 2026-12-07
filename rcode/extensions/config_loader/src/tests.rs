//! Focused acceptance tests for `CFG-ACC-01..16` and the watcher/signal/secrecy contracts.
//!
//! CTR-INV-07: every test injects its environment map, uses a unique `tempfile::TempDir`,
//! never mutates process environment/CWD, and synchronizes on `EventBus` envelopes,
//! notification state, or cancellation rather than arbitrary sleeps. The bounded timeouts
//! below are explicit debounce/negative assertions and watcher liveness guards.

use async_trait::async_trait;

use super::{
    merge, CommandRunner, ConfigLoaderConfig, ConfigLoaderExtension, Environment, LoaderCore,
    PresetDefaults, ShellCommandRunner,
};
use rcode_core::{
    BoxFuture, CheckpointBackend, CheckpointParticipation, ConfigDocument, ConfigPath,
    ConfigReloadStatus, ConfigReloadedEvent, ConfigReloader, ConfigResolutionContext,
    ConfigValidationPayload, CoreError, CoreResult, Engine, EngineBuilder, EventEnvelope,
    EventReceiver, Extension, HookOutcome, InMemoryCheckpointBackend, QuiescePhase, Scope,
    ScopeFilter, HOOK_CONFIG_VALIDATE, TOPIC_CONFIG_RELOADED, TOPIC_CONFIG_RELOAD_FAILED,
    TOPIC_CONFIG_RESTART_REQUIRED,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;

#[derive(Clone)]
struct MapEnvironment(Arc<Mutex<BTreeMap<String, String>>>);

impl MapEnvironment {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(BTreeMap::new())))
    }

    fn with(self, key: &str, value: impl Into<String>) -> Self {
        self.set(key, value);
        self
    }

    fn set(&self, key: &str, value: impl Into<String>) {
        let _ = self
            .0
            .lock()
            .expect("test environment map lock")
            .insert(key.to_string(), value.into());
    }

    fn remove(&self, key: &str) {
        let _ = self
            .0
            .lock()
            .expect("test environment map lock")
            .remove(key);
    }
}

impl Environment for MapEnvironment {
    fn get(&self, key: &str) -> Option<String> {
        self.0
            .lock()
            .expect("test environment map lock")
            .get(key)
            .cloned()
    }

    fn prefixed(&self, prefix: &str) -> Vec<(String, String)> {
        self.0
            .lock()
            .expect("test environment map lock")
            .iter()
            .filter(|(name, _)| name.starts_with(prefix))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect()
    }
}

struct Harness {
    extension: Arc<ConfigLoaderExtension>,
    scope: Scope,
    signal: Option<mpsc::UnboundedSender<()>>,
}

async fn init_harness(
    environment: MapEnvironment,
    preset: Value,
    with_signals: bool,
) -> Harness {
    init_harness_full(environment, preset, None, None, with_signals).await
}

async fn init_harness_with_defaults(
    environment: MapEnvironment,
    preset: Value,
    defaults: Value,
    with_signals: bool,
) -> Harness {
    init_harness_full(environment, preset, Some(defaults), None, with_signals).await
}

async fn init_harness_full(
    environment: MapEnvironment,
    preset: Value,
    defaults: Option<Value>,
    default_file: Option<PathBuf>,
    with_signals: bool,
) -> Harness {
    let (signal, receiver) = if with_signals {
        let (sender, receiver) = mpsc::unbounded_channel();
        (Some(sender), Some(receiver))
    } else {
        (None, None)
    };
    let mut core = LoaderCore::for_test(Arc::new(environment), receiver);
    core.default_config_file = default_file;
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(core),
    });
    let scope = Scope::new_root(document(preset));
    if let Some(defaults) = defaults {
        scope
            .register_service::<PresetDefaults>(Arc::new(PresetDefaults::new(document(defaults))))
            .expect("register PresetDefaults");
    }
    extension.init(&scope).await.expect("config loader init");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup after init");
    Harness { extension, scope, signal }
}

async fn try_init(environment: MapEnvironment, preset: Value) -> CoreResult<()> {
    try_init_full(environment, preset, None).await
}

async fn try_init_full(
    environment: MapEnvironment,
    preset: Value,
    defaults: Option<Value>,
) -> CoreResult<()> {
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(LoaderCore::for_test(Arc::new(environment), None)),
    });
    let scope = Scope::new_root(document(preset));
    if let Some(defaults) = defaults {
        scope
            .register_service::<PresetDefaults>(Arc::new(PresetDefaults::new(document(defaults))))
            .expect("register PresetDefaults");
    }
    extension.init(&scope).await
}

async fn start_run(harness: &Harness) -> JoinHandle<CoreResult<()>> {
    let extension = Arc::clone(&harness.extension);
    let scope = harness.scope.clone();
    let task = tokio::spawn(async move { extension.run(scope).await });
    tokio::time::timeout(
        Duration::from_secs(5),
        harness.extension.core.run_ready.notified(),
    )
    .await
    .expect("run loop reaches its select loop");
    task
}

async fn stop_run(harness: &Harness, task: JoinHandle<CoreResult<()>>) {
    // These standalone harnesses have no `Engine` to drive graceful checkpoint preparation,
    // so finish the run task the way `Engine` does after commit: work cancellation.
    harness.scope.request_forced_shutdown();
    let result = tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("run loop exits after cancellation")
        .expect("run task does not panic");
    result.expect("run loop returns Ok on cancellation");
    harness
        .extension
        .shutdown(&harness.scope)
        .await
        .expect("shutdown drops watcher handles");
}

fn has_watcher(harness: &Harness) -> bool {
    super::lock(&harness.extension.core.state).watcher.is_some()
}

fn active_path(harness: &Harness) -> Option<PathBuf> {
    super::lock(&harness.extension.core.state).path.clone()
}

async fn wait_for_watcher(harness: &Harness, expected: bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while has_watcher(harness) != expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("watcher state did not settle");
}

async fn wait_for_debounce(harness: &Harness) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !harness
            .extension
            .core
            .debounce_scheduled
            .load(Ordering::SeqCst)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("debounce was not scheduled");
}

fn demo_value(harness: &Harness) -> Option<String> {
    scope_demo_value(&harness.scope)
}

/// Consumes coalesced reload notifications until the committed snapshot shows `expected`.
///
/// Extra reloads caused by a burst of native events are tolerated; the returned tuple is the
/// snapshot version that first exposed the expected value and the number of reloads observed.
async fn wait_for_demo_value(
    harness: &Harness,
    receiver: &mut EventReceiver<ConfigReloadedEvent>,
    expected: &str,
) -> (u64, usize) {
    let mut observed = 0;
    loop {
        let event = recv_event(receiver).await;
        observed += 1;
        if demo_value(harness).as_deref() == Some(expected) {
            return (event.payload.new_version, observed);
        }
    }
}

fn document(value: Value) -> ConfigDocument {
    value
        .as_object()
        .cloned()
        .expect("test preset must be a JSON object")
}

fn write_file(path: &Path, contents: &str) {
    std::fs::write(path, contents).expect("write configuration fixture");
}

fn path_string(path: &Path) -> String {
    path.to_str().expect("UTF-8 temporary path").to_string()
}

fn default_config_path(home: &Path) -> PathBuf {
    home.join(super::DEFAULT_CONFIG_DIR)
        .join(super::DEFAULT_CONFIG_SUBDIR)
        .join(super::DEFAULT_CONFIG_FILE)
}

fn test_extension(
    environment: MapEnvironment,
    signals: Option<mpsc::UnboundedReceiver<()>>,
) -> Arc<ConfigLoaderExtension> {
    Arc::new(ConfigLoaderExtension {
        core: Arc::new(LoaderCore::for_test(Arc::new(environment), signals)),
    })
}

fn scope_demo_value(scope: &Scope) -> Option<String> {
    scope
        .config()
        .raw_section("demo")
        .and_then(|section| section.get("value"))
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// Isolated `Engine` composition with the mandatory explicit backend and root participation
/// (`EXT-INV-06`, `CTR-INV-08`).
fn engine_with(
    extension: Arc<ConfigLoaderExtension>,
    backend: Arc<InMemoryCheckpointBackend>,
    initial: Value,
) -> Engine {
    let extension: Arc<dyn Extension> = extension;
    let engine = EngineBuilder::new()
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_initial_config(document(initial))
        .register_arc(extension)
        .expect("register config loader extension")
        .build()
        .expect("build isolated engine");
    let backend_service: Arc<dyn CheckpointBackend> = backend;
    engine
        .root_scope()
        .register_service::<dyn CheckpointBackend>(backend_service)
        .expect("register in-memory checkpoint backend");
    engine
}

/// Gate used by the quiescence tests to hold one admitted reload inside validation.
#[derive(Default)]
struct ReloadGate {
    entered: Notify,
    release: Notify,
}

async fn recv_event<T: Send + Sync + 'static>(
    receiver: &mut EventReceiver<T>,
) -> EventEnvelope<T> {
    tokio::time::timeout(Duration::from_secs(20), receiver.recv())
        .await
        .expect("timed out waiting for configuration event")
        .expect("configuration event stream closed")
}

fn reject_poison<'a>(
    _scope: &'a Scope,
    payload: &'a mut ConfigValidationPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let poison = payload
            .candidate
            .raw_section("demo")
            .and_then(|section| section.get("poison"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if poison {
            payload.rejection_reason =
                Some("demo.poison rejected by test validator".to_string());
            Ok(HookOutcome::ShortCircuit)
        } else {
            Ok(HookOutcome::Continue)
        }
    })
}

#[derive(Deserialize)]
struct DemoSection {
    value: String,
    enabled: bool,
    from_toml: bool,
    from_preset: i64,
}

#[test]
fn factory_exposes_expected_identity_and_ordering() {
    let extension = super::create_extension().expect("config loader factory");
    assert_eq!(extension.name(), "config_loader");
    assert!(extension.depends_on().is_empty());
    assert!(
        extension.after().is_empty(),
        "loader initializes earliest so downstream extensions read loaded sections"
    );
}

#[tokio::test]
async fn startup_merges_layers_and_excludes_plaintext_secrets() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(
        &config_path,
        r#"
[demo]
value = "from-toml"
from_toml = true

[demo.nested]
keep = "toml-keep"
replaced = "toml"
"#,
    );
    // RCODE_CONFIG must win over this configured path, which deliberately does not exist.
    let unused_preset_path = directory.path().join("preset-config.toml");
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__VALUE", "from-env")
        .with("RCODE__DEMO__ENABLED", "true")
        .with("RCODE__DEMO__NESTED__LIMIT", "7")
        .with("RCODE__DEMO__NESTED__REPLACED", "\"from-env\"")
        .with("RCODE__DEMO__LIST", "[1,2,3]")
        .with("OPENAI_API_KEY", "sk-live-secret")
        .with("ANTHROPIC_API_KEY", "sk-ant-secret");
    let preset = json!({
        "demo": {
            "value": "from-preset",
            "from_preset": 1,
            "nested": { "replaced": "preset", "preset_keep": true }
        },
        "config_loader": {
            "path": path_string(&unused_preset_path),
            "watch_enabled": false,
            "debounce_ms": 20,
            "env_prefix": "RCODE__"
        }
    });

    let harness = init_harness(environment, preset, false).await;
    let snapshot = harness.scope.config();
    assert_eq!(snapshot.version(), 1, "startup must not spuriously reload");

    let document = snapshot.document();
    let demo = document
        .get("demo")
        .and_then(Value::as_object)
        .expect("demo namespace");
    assert_eq!(
        demo.get("value").and_then(Value::as_str),
        Some("from-env"),
        "environment overrides preset and TOML"
    );
    assert_eq!(
        demo.get("from_preset").and_then(Value::as_i64),
        Some(1),
        "preset overrides TOML while retaining TOML-only keys"
    );
    assert_eq!(demo.get("from_toml").and_then(Value::as_bool), Some(true));
    assert_eq!(demo.get("enabled").and_then(Value::as_bool), Some(true));
    assert_eq!(demo.get("list"), Some(&json!([1, 2, 3])));

    let nested = demo
        .get("nested")
        .and_then(Value::as_object)
        .expect("nested environment namespace");
    assert_eq!(
        nested.get("replaced").and_then(Value::as_str),
        Some("from-env")
    );
    assert_eq!(
        nested.get("keep").and_then(Value::as_str),
        Some("toml-keep")
    );
    assert_eq!(
        nested.get("preset_keep").and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(nested.get("limit").and_then(Value::as_i64), Some(7));

    // Arbitrary user namespaces remain readable through the schema-agnostic snapshot.
    let typed: DemoSection = snapshot
        .section("demo")
        .expect("deserialize user namespace")
        .expect("demo namespace present");
    assert_eq!(typed.value, "from-env");
    assert!(typed.enabled);
    assert!(typed.from_toml);
    assert_eq!(typed.from_preset, 1);

    // CFG-EXC-04 / CTR-INV-06: plaintext provider secrets never enter the snapshot.
    assert!(!document.contains_key("OPENAI_API_KEY"));
    assert!(!document.contains_key("ANTHROPIC_API_KEY"));
    let serialized = serde_json::to_string(document).expect("serialize configuration snapshot");
    assert!(!serialized.contains("sk-live-secret"));
    assert!(!serialized.contains("sk-ant-secret"));
}

#[tokio::test]
async fn configured_path_and_custom_environment_prefix_are_used() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("custom.toml");
    write_file(
        &config_path,
        "[config_loader]\nenv_prefix = \"MYAPP__\"\n\n[demo]\nfrom_file = true\n",
    );
    let environment = MapEnvironment::new()
        .with("MYAPP__DEMO__VALUE", "from-custom-prefix")
        .with("RCODE__DEMO__VALUE", "ignored-prefix")
        // Variables outside the configured prefix are not overrides, protected fields included.
        .with("RCODE__CONFIG_LOADER__ENV_PREFIX", "IGNORED__")
        .with("OPENAI_API_KEY", "sk-not-configuration");
    let preset = json!({
        "config_loader": {
            "path": path_string(&config_path),
            "watch_enabled": false,
            "debounce_ms": 20
        }
    });

    let harness = init_harness(environment, preset, false).await;
    let demo = harness
        .scope
        .config()
        .raw_section("demo")
        .and_then(Value::as_object)
        .cloned()
        .expect("demo namespace");
    assert_eq!(
        demo.get("value").and_then(Value::as_str),
        Some("from-custom-prefix")
    );
    assert_eq!(demo.get("from_file").and_then(Value::as_bool), Some(true));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.env_prefix, "MYAPP__");
}

#[tokio::test]
async fn empty_environment_prefix_disables_merging_and_excludes_secrets() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nfrom_file = true\n");
    let environment = MapEnvironment::new()
        .with("RCODE__DEMO__VALUE", "must-not-merge")
        // Even a would-be protected-field override is ignored when env merging is disabled.
        .with("RCODE__CONFIG_LOADER__ENV_PREFIX", "OTHER__")
        .with("OPENAI_API_KEY", "sk-empty-prefix-secret");
    let preset = json!({
        "config_loader": {
            "path": path_string(&config_path),
            "watch_enabled": false,
            "debounce_ms": 20,
            "env_prefix": ""
        }
    });

    let harness = init_harness(environment, preset, false).await;
    let document = harness.scope.config().document().clone();
    let demo = document
        .get("demo")
        .and_then(Value::as_object)
        .expect("demo namespace");
    assert_eq!(demo.get("from_file").and_then(Value::as_bool), Some(true));
    assert!(
        demo.get("value").is_none(),
        "an empty prefix must disable env merging entirely"
    );
    let serialized = serde_json::to_string(&document).expect("serialize configuration snapshot");
    assert!(!serialized.contains("must-not-merge"));
    assert!(!serialized.contains("sk-empty-prefix-secret"));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert!(loader.env_prefix.is_empty());
}

#[tokio::test]
async fn startup_rejects_environment_override_of_env_prefix() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"kept\"\n");
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__VALUE", "must-not-apply")
        .with("RCODE__CONFIG_LOADER__ENV_PREFIX", "OTHER__");
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });

    let error = try_init(environment, preset)
        .await
        .expect_err("environment overrides cannot choose their own prefix");
    match error {
        CoreError::Config(reason) => assert!(
            reason.contains("config_loader.env_prefix"),
            "unexpected rejection reason: {reason}"
        ),
        other => panic!("expected CoreError::Config, got {other:?}"),
    }
}

#[tokio::test]
async fn custom_environment_prefix_cannot_be_overridden_from_environment() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("custom.toml");
    write_file(&config_path, "[demo]\nvalue = \"kept\"\n");
    let environment = MapEnvironment::new()
        .with("MYAPP__CONFIG_LOADER__ENV_PREFIX", "OTHER__")
        .with("MYAPP__DEMO__VALUE", "must-not-apply");
    let preset = json!({
        "config_loader": {
            "path": path_string(&config_path),
            "watch_enabled": false,
            "debounce_ms": 20,
            "env_prefix": "MYAPP__"
        }
    });

    let error = try_init(environment, preset)
        .await
        .expect_err("custom-prefixed environment overrides cannot replace the prefix");
    match error {
        CoreError::Config(reason) => assert!(
            reason.contains("config_loader.env_prefix"),
            "unexpected rejection reason: {reason}"
        ),
        other => panic!("expected CoreError::Config, got {other:?}"),
    }
}

#[tokio::test]
async fn environment_override_repairs_lower_precedence_type_mismatch() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"kept\"\n");
    let environment = MapEnvironment::new()
        .with("RCODE__CONFIG_LOADER__DEBOUNCE_MS", "50");
    let preset = json!({
        "config_loader": {
            "path": path_string(&config_path),
            "watch_enabled": false,
            "debounce_ms": "not-a-number"
        }
    });

    let harness = init_harness(environment, preset, false).await;
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(
        loader.debounce_ms, 50,
        "environment overrides repair lower-precedence values"
    );
    assert!(!loader.watch_enabled);
    assert_eq!(demo_value(&harness).as_deref(), Some("kept"));
}

#[tokio::test]
async fn reload_service_returns_versions_and_reports_invalid_reloads() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"one\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });
    let harness = init_harness(environment, preset, false).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");

    write_file(&config_path, "[demo]\nvalue = \"two\"\n");
    let outcome = reloader.reload_now().await.expect("reload valid candidate");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.previous_version, 1);
    assert_eq!(event.payload.new_version, 2);
    assert!(event.payload.changed_sections.iter().any(|section| section == "demo"));
    assert_eq!(
        harness
            .scope
            .config()
            .raw_section("demo")
            .and_then(|section| section.get("value"))
            .and_then(Value::as_str),
        Some("two")
    );

    write_file(&config_path, "[demo\nvalue = ");
    let error = reloader
        .reload_now()
        .await
        .err()
        .expect("invalid TOML is rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, 2);
    assert!(event.payload.reason.contains("invalid TOML"));
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(
        harness
            .scope
            .config()
            .raw_section("demo")
            .and_then(|section| section.get("value"))
            .and_then(Value::as_str),
        Some("two"),
        "failed candidate must preserve the active snapshot"
    );

    write_file(&config_path, "[demo]\nvalue = \"three\"\n");
    let outcome = reloader.reload_now().await.expect("recover after invalid file");
    assert_eq!(outcome.version, 3);
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.previous_version, 2);
    assert_eq!(event.payload.new_version, 3);

    std::fs::remove_file(&config_path).expect("remove the active configuration file");
    let error = reloader
        .reload_now()
        .await
        .err()
        .expect("unreadable configuration is rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, 3);
    assert!(
        event.payload.reason.contains("failed to read"),
        "read errors are reported through the failure event: {}",
        event.payload.reason
    );
    assert_eq!(harness.scope.config().version(), 3);
}

#[tokio::test]
async fn reload_rejects_environment_prefix_override_and_recovers() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"initial\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let environment_handle = environment.clone();
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });
    let harness = init_harness(environment, preset, false).await;
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");

    environment_handle.set("RCODE__CONFIG_LOADER__ENV_PREFIX", "OTHER__");
    environment_handle.set("RCODE__DEMO__VALUE", "environment-reload");
    let error = reloader
        .reload_now()
        .await
        .err()
        .expect("environment cannot replace env_prefix during reload");
    match error {
        CoreError::ConfigReloadRejected { reason } => assert!(
            reason.contains("config_loader.env_prefix"),
            "unexpected rejection reason: {reason}"
        ),
        other => panic!("expected CoreError::ConfigReloadRejected, got {other:?}"),
    }
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, 1);
    assert!(event.payload.reason.contains("config_loader.env_prefix"));
    assert_eq!(harness.scope.config().version(), 1);
    assert_eq!(
        demo_value(&harness).as_deref(),
        Some("initial"),
        "rejected candidate must not partially apply normal overrides"
    );

    environment_handle.remove("RCODE__CONFIG_LOADER__ENV_PREFIX");
    let outcome = reloader
        .reload_now()
        .await
        .expect("normal environment overrides still reload");
    assert_eq!(outcome.version, 2);
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("environment-reload"));
}

#[tokio::test]
async fn watcher_reloads_on_modify_and_atomic_rename_then_releases_handles() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"one\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": true, "debounce_ms": 100 }
    });
    let harness = init_harness(environment, preset, true).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");

    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher is installed");
    let active_version = harness.scope.config().version();

    write_file(&config_path, "[demo]\nvalue = \"direct\"\n");
    let (direct_version, _) = wait_for_demo_value(&harness, &mut reloaded, "direct").await;
    assert!(
        direct_version > active_version,
        "modify bumps the snapshot version"
    );

    // Editor-style atomic save: write a sibling file, then rename it over the active path.
    let temporary = directory.path().join("rcode.toml.next");
    write_file(&temporary, "[demo]\nvalue = \"atomic\"\n");
    std::fs::rename(&temporary, &config_path).expect("atomic rename save");
    let (atomic_version, _) = wait_for_demo_value(&harness, &mut reloaded, "atomic").await;
    assert!(
        atomic_version > direct_version,
        "atomic rename bumps the snapshot version again"
    );

    stop_run(&harness, task).await;
    assert!(!has_watcher(&harness), "shutdown drops the watcher handles");
}

#[tokio::test]
async fn watcher_reports_invalid_toml_and_recovers_on_next_edit() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"one\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": true, "debounce_ms": 100 }
    });
    let harness = init_harness(environment, preset, true).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");

    let task = start_run(&harness).await;
    write_file(&config_path, "[demo\nvalue = ");
    let event = recv_event(&mut failed).await;
    let active_version = event.payload.active_version;
    assert!(event.payload.reason.contains("invalid TOML"));
    assert_eq!(harness.scope.config().version(), active_version);
    assert_eq!(
        demo_value(&harness).as_deref(),
        Some("one"),
        "active snapshot retained after a syntax error"
    );
    assert!(has_watcher(&harness), "watcher survives a rejected edit");

    write_file(&config_path, "[demo]\nvalue = \"recovered\"\n");
    let (recovered_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "recovered").await;
    assert!(recovered_version > active_version);

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn watcher_rolls_back_validation_rejection_and_recovers() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"ok\"\npoison = false\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": true, "debounce_ms": 100 }
    });
    let harness = init_harness(environment, preset, true).await;
    harness
        .scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 5, reject_poison)
        .expect("register test validator");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");

    let task = start_run(&harness).await;
    write_file(
        &config_path,
        "[demo]\nvalue = \"poisoned\"\npoison = true\n",
    );
    let event = recv_event(&mut failed).await;
    let active_version = event.payload.active_version;
    assert!(event.payload.reason.contains("test validator"));
    assert_eq!(harness.scope.config().version(), active_version);
    assert_eq!(
        demo_value(&harness).as_deref(),
        Some("ok"),
        "validation rejection leaves the active snapshot untouched"
    );
    assert!(has_watcher(&harness), "watcher survives a validation rejection");

    write_file(
        &config_path,
        "[demo]\nvalue = \"recovered\"\npoison = false\n",
    );
    let (recovered_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "recovered").await;
    assert!(recovered_version > active_version);

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn injected_signal_trigger_reloads_with_watching_disabled() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"one\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });
    let harness = init_harness(environment, preset, true).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");

    let task = start_run(&harness).await;
    assert!(!has_watcher(&harness), "watching is disabled in this preset");
    write_file(&config_path, "[demo]\nvalue = \"via-signal\"\n");
    harness
        .signal
        .as_ref()
        .expect("injected SIGHUP stand-in")
        .send(())
        .expect("deliver reload signal");
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, 2);
    assert_eq!(
        harness
            .scope
            .config()
            .raw_section("demo")
            .and_then(|section| section.get("value"))
            .and_then(Value::as_str),
        Some("via-signal")
    );

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn burst_writes_are_debounced_into_one_reload() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"initial\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": true, "debounce_ms": 400 }
    });
    let harness = init_harness(environment, preset, true).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");

    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher is installed");
    let active_version = harness.scope.config().version();
    for index in 1..=5 {
        write_file(
            &config_path,
            &format!("[demo]\nvalue = \"burst-{index}\"\n"),
        );
    }

    let (burst_version, reloads) =
        wait_for_demo_value(&harness, &mut reloaded, "burst-5").await;
    assert_eq!(reloads, 1, "burst writes coalesce into one propose_reload");
    assert_eq!(
        burst_version,
        active_version + 1,
        "one coalesced snapshot bump"
    );

    // Explicit bounded debounce assertion: no second proposal after the quiet window.
    let extra = tokio::time::timeout(Duration::from_millis(600), reloaded.recv()).await;
    assert!(extra.is_err(), "burst must coalesce into a single reload");
    assert_eq!(harness.scope.config().version(), burst_version);

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn validation_rejects_small_debounce() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"ok\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": false }
    });
    let harness = init_harness(environment, preset, false).await;
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");

    write_file(&config_path, "[config_loader]\ndebounce_ms = 19\n");
    let error = reloader
        .reload_now()
        .await
        .err()
        .expect("debounce below the floor is rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, 1);
    assert!(event.payload.reason.contains("debounce_ms"));
    assert_eq!(harness.scope.config().version(), 1);

    write_file(&config_path, "[config_loader]\ndebounce_ms = 20\n");
    let outcome = reloader.reload_now().await.expect("minimum debounce accepted");
    assert_eq!(outcome.version, 2);
}

#[tokio::test]
async fn validation_rejects_invalid_path_schema_during_reload() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"ok\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let active_version = harness.scope.config().version();

    let mut candidate = harness.scope.config().document().clone();
    candidate
        .get_mut("config_loader")
        .and_then(Value::as_object_mut)
        .expect("config_loader section")
        .insert("path".to_string(), json!(42));
    candidate
        .get_mut("demo")
        .and_then(Value::as_object_mut)
        .expect("demo section")
        .insert("value".to_string(), json!("invalid"));
    let error = harness
        .scope
        .config_store()
        .propose_reload(&harness.scope, candidate)
        .await
        .err()
        .expect("a non-string path schema is rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, active_version);
    assert!(
        event.payload.reason.contains("invalid 'config_loader' configuration"),
        "unexpected rejection reason: {}",
        event.payload.reason
    );

    assert_eq!(harness.scope.config().version(), active_version);
    assert_eq!(demo_value(&harness).as_deref(), Some("ok"));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(config_path.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
}

#[tokio::test]
async fn preset_defaults_layer_and_selected_path_are_applied() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("selected.toml");
    write_file(
        &config_path,
        "toml_only = true\n\n[demo]\nb = \"toml\"\nc = \"toml\"\n",
    );
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__D", "env")
        .with("RCODE__DEMO__E", "env");
    let preset = json!({
        "demo": { "c": "preset", "d": "preset" }
    });
    let defaults = json!({
        "demo": { "a": 1, "b": "defaults" },
        "config_loader": { "debounce_ms": 250 },
        "defaults_only": true
    });

    let harness = init_harness_with_defaults(environment, preset, defaults, false).await;
    let snapshot = harness.scope.config();
    let document = snapshot.document();
    let demo = document
        .get("demo")
        .and_then(Value::as_object)
        .expect("demo namespace");
    assert_eq!(demo.get("a").and_then(Value::as_i64), Some(1));
    assert_eq!(demo.get("b").and_then(Value::as_str), Some("toml"));
    assert_eq!(demo.get("c").and_then(Value::as_str), Some("preset"));
    assert_eq!(demo.get("d").and_then(Value::as_str), Some("env"));
    assert_eq!(demo.get("e").and_then(Value::as_str), Some("env"));
    assert_eq!(document.get("defaults_only"), Some(&json!(true)));
    assert_eq!(document.get("toml_only"), Some(&json!(true)));

    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.debounce_ms, 250);
    assert_eq!(loader.path.as_deref(), Some(config_path.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    assert_eq!(harness.scope.config().version(), 1);
}

#[tokio::test]
async fn no_selected_file_omits_the_path_value() {
    let harness = init_harness(
        MapEnvironment::new(),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;

    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert!(loader.path.is_none());
    assert!(active_path(&harness).is_none());
    assert!(
        harness
            .scope
            .config()
            .raw_section("config_loader")
            .and_then(Value::as_object)
            .is_some_and(|section| !section.contains_key("path"))
    );
}

#[tokio::test]
async fn missing_default_is_created_with_comments_and_watched() {
    let directory = TempDir::new().expect("unique temporary directory");
    let home = directory.path().join("home");
    let config_path = home.join(".rcode").join("shared").join("config.toml");
    assert!(
        !config_path.parent().expect("generated default parent").exists(),
        "the shared parent directory is absent before startup"
    );
    let defaults = json!({
        "demo": { "value": "from-defaults", "retained": true },
        "config_loader": { "watch_enabled": true, "debounce_ms": 20 }
    });
    let harness = init_harness_with_defaults(
        MapEnvironment::new().with(super::HOME_ENV, path_string(&home)),
        json!({}),
        defaults,
        false,
    )
    .await;

    let contents = std::fs::read_to_string(&config_path).expect("default config is created");
    assert_eq!(contents, super::DEFAULT_CONFIG_TEMPLATE);
    assert!(contents
        .lines()
        .all(|line| line.trim().is_empty() || line.trim_start().starts_with('#')));
    assert!(
        merge::parse_toml_document(&contents)
            .expect("comment-only default template parses as TOML")
            .is_empty()
    );
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(config_path.as_path()));
    assert!(loader.watch_enabled);
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    assert_eq!(demo_value(&harness).as_deref(), Some("from-defaults"));

    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "the generated default file is watched");
    write_file(&config_path, "[demo]\nvalue = \"from-file\"\n");
    let (watched_version, _) = wait_for_demo_value(&harness, &mut reloaded, "from-file").await;
    assert!(watched_version > 1);
    let snapshot = harness.scope.config();
    let demo = snapshot
        .document()
        .get("demo")
        .and_then(Value::as_object)
        .expect("merged demo section");
    assert_eq!(demo.get("retained"), Some(&json!(true)));
    stop_run(&harness, task).await;
}

#[tokio::test]
async fn existing_default_file_is_not_overwritten() {
    let directory = TempDir::new().expect("unique temporary directory");
    let home = directory.path().join("home");
    let config_path = default_config_path(&home);
    std::fs::create_dir_all(config_path.parent().expect("default config parent"))
        .expect("create default config parent");
    let original = "# existing user configuration\n[demo]\nfile_only = true\n";
    write_file(&config_path, original);
    let defaults = json!({
        "demo": { "value": "from-defaults", "retained": true },
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });

    let harness = init_harness_with_defaults(
        MapEnvironment::new().with(super::HOME_ENV, path_string(&home)),
        json!({}),
        defaults,
        false,
    )
    .await;

    assert_eq!(
        std::fs::read_to_string(&config_path).expect("read existing file"),
        original
    );
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    assert_eq!(demo_value(&harness).as_deref(), Some("from-defaults"));
    let snapshot = harness.scope.config();
    let demo = snapshot
        .document()
        .get("demo")
        .and_then(Value::as_object)
        .expect("merged demo section");
    assert_eq!(demo.get("retained"), Some(&json!(true)));
    assert_eq!(demo.get("file_only"), Some(&json!(true)));
}

#[tokio::test]
async fn default_creation_failure_leaves_path_unselected() {
    let directory = TempDir::new().expect("unique temporary directory");
    let home = directory.path().join("home-file");
    write_file(&home, "not a directory");
    let config_path = default_config_path(&home);
    let harness = init_harness(
        MapEnvironment::new().with(super::HOME_ENV, path_string(&home)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;

    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert!(loader.path.is_none());
    assert!(active_path(&harness).is_none());
    assert!(!config_path.exists());
    assert!(harness
        .scope
        .config()
        .raw_section("config_loader")
        .and_then(Value::as_object)
        .is_some_and(|section| !section.contains_key("path")));
}

#[tokio::test]
async fn missing_explicit_selector_fails_without_creating_files() {
    let directory = TempDir::new().expect("unique temporary directory");
    let home = directory.path().join("home");
    let default_path = default_config_path(&home);
    let explicit_path = directory.path().join("selected.toml");
    let error = try_init(
        MapEnvironment::new()
            .with(super::HOME_ENV, path_string(&home))
            .with("RCODE_CONFIG", path_string(&explicit_path)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
    )
    .await
    .expect_err("a missing explicit configuration file fails startup");

    assert!(matches!(error, CoreError::Config(_)));
    assert!(!explicit_path.exists());
    assert!(!default_path.exists());
}

#[tokio::test]
async fn reload_does_not_create_a_missing_default_file() {
    let directory = TempDir::new().expect("unique temporary directory");
    let home = directory.path().join("home");
    let config_path = default_config_path(&home);
    let harness = init_harness(
        MapEnvironment::new().with(super::HOME_ENV, path_string(&home)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    assert!(config_path.exists(), "startup creates the default file");
    tokio::fs::remove_file(&config_path)
        .await
        .expect("remove default file before reload");

    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    assert!(reloader.reload_now().await.is_err());
    assert!(
        !config_path.exists(),
        "reload never recreates the missing default"
    );
}

#[tokio::test]
async fn empty_preset_defaults_is_equivalent_to_absence() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("selected.toml");
    write_file(&config_path, "[demo]\nvalue = \"selected\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });

    let absent = init_harness(environment.clone(), preset.clone(), false).await;
    let empty = init_harness_with_defaults(environment, preset, json!({}), false).await;
    assert_eq!(
        absent.scope.config().document(),
        empty.scope.config().document()
    );
    assert_eq!(absent.scope.config().version(), 1);
    assert_eq!(empty.scope.config().version(), 1);
    assert!(absent.scope.config_store().pending_restart_paths().is_empty());
    assert!(empty.scope.config_store().pending_restart_paths().is_empty());
    assert_eq!(active_path(&absent).as_deref(), Some(config_path.as_path()));
    assert_eq!(active_path(&empty).as_deref(), Some(config_path.as_path()));
}

#[tokio::test]
async fn external_selector_priority_and_effective_path_are_consistent() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    let b = directory.path().join("b.toml");
    let c = directory.path().join("c.toml");
    let d = directory.path().join("d.toml");
    let e = directory.path().join("e.toml");
    for (path, value) in [
        (&a, "a"),
        (&b, "b"),
        (&c, "c"),
        (&d, "d"),
        (&e, "e"),
    ] {
        write_file(path, &format!("[demo]\nvalue = \"{value}\"\n"));
    }

    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&a))
        .with("RCODE__CONFIG_LOADER__PATH", path_string(&b));
    let preset = json!({
        "config_loader": {
            "path": path_string(&c),
            "watch_enabled": false,
            "debounce_ms": 20
        }
    });
    let defaults = json!({
        "config_loader": { "path": path_string(&d) }
    });
    let harness = init_harness_full(
        environment,
        preset,
        Some(defaults),
        Some(e.clone()),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(a.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));

    let harness = init_harness_full(
        MapEnvironment::new()
            .with("RCODE_CONFIG", "")
            .with("RCODE__CONFIG_LOADER__PATH", path_string(&b)),
        json!({
            "config_loader": {
                "path": path_string(&c),
                "watch_enabled": false,
                "debounce_ms": 20
            }
        }),
        Some(json!({ "config_loader": { "path": path_string(&d) } })),
        Some(e.clone()),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("b"));
    assert_eq!(active_path(&harness).as_deref(), Some(b.as_path()));

    let harness = init_harness_full(
        MapEnvironment::new(),
        json!({
            "config_loader": {
                "path": path_string(&c),
                "watch_enabled": false,
                "debounce_ms": 20
            }
        }),
        Some(json!({ "config_loader": { "path": path_string(&d) } })),
        Some(e.clone()),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("c"));
    assert_eq!(active_path(&harness).as_deref(), Some(c.as_path()));

    let harness = init_harness_full(
        MapEnvironment::new(),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        Some(json!({ "config_loader": { "path": path_string(&d) } })),
        Some(e.clone()),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("d"));
    assert_eq!(active_path(&harness).as_deref(), Some(d.as_path()));

    let harness = init_harness_full(
        MapEnvironment::new(),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        None,
        Some(e.clone()),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("e"));
    assert_eq!(active_path(&harness).as_deref(), Some(e.as_path()));

    let harness = init_harness_full(
        MapEnvironment::new()
            .with("RCODE_CONFIG", "")
            .with("RCODE__CONFIG_LOADER__PATH", ""),
        json!({
            "config_loader": {
                "path": path_string(&c),
                "watch_enabled": false,
                "debounce_ms": 20
            }
        }),
        Some(json!({ "config_loader": { "path": path_string(&d) } })),
        Some(e),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("c"));
    assert_eq!(active_path(&harness).as_deref(), Some(c.as_path()));
}

#[tokio::test]
async fn empty_selectors_make_preset_path_pending_and_fresh_restart_selects_it() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    let c = directory.path().join("c.toml");
    let d = directory.path().join("d.toml");
    let e = directory.path().join("e.toml");
    for (path, value) in [(&a, "a"), (&c, "c"), (&d, "d"), (&e, "e")] {
        write_file(path, &format!("[demo]\nvalue = \"{value}\"\n"));
    }
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", "")
        .with("RCODE__CONFIG_LOADER__PATH", path_string(&a));
    let environment_handle = environment.clone();
    let preset = json!({
        "config_loader": {
            "path": path_string(&c),
            "watch_enabled": true,
            "debounce_ms": 100
        }
    });
    let defaults = json!({ "config_loader": { "path": path_string(&d) } });
    let harness = init_harness_full(
        environment,
        preset.clone(),
        Some(defaults.clone()),
        Some(e.clone()),
        true,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    let snapshot = harness.scope.config();
    let raw_path = snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("path"))
        .and_then(Value::as_str);
    assert_eq!(raw_path, a.to_str());

    let mut restart = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher starts on active A");
    let active_version = harness.scope.config().version();

    environment_handle.set("RCODE_CONFIG", "");
    environment_handle.set("RCODE__CONFIG_LOADER__PATH", "");
    let outcome = reloader
        .reload_now()
        .await
        .expect("empty selectors fall through to the preset-initial path");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, active_version);
    assert_eq!(outcome.pending_paths.len(), 1);
    assert_eq!(
        outcome.pending_paths[0].segments(),
        &["config_loader".to_string(), "path".to_string()][..]
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(a.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    let snapshot = harness.scope.config();
    let raw_path = snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("path"))
        .and_then(Value::as_str);
    assert_eq!(raw_path, a.to_str());
    assert_ne!(raw_path, Some(""), "an empty selector never becomes a path");
    assert!(has_watcher(&harness), "the active watcher stays on A");

    let event = recv_event(&mut restart).await;
    assert_eq!(event.payload.version, active_version);
    assert_eq!(event.payload.pending_paths.len(), 1);
    let no_reload = tokio::time::timeout(Duration::from_millis(200), reloaded.recv()).await;
    assert!(
        no_reload.is_err(),
        "a pending-only reload must not emit config.reloaded"
    );

    // The reader stays on A while C is merely the desired selector path.
    write_file(&a, "[demo]\nvalue = \"a-after-pending\"\n");
    let (watched_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "a-after-pending").await;
    assert!(watched_version > active_version);
    assert_eq!(demo_value(&harness).as_deref(), Some("a-after-pending"));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    assert_eq!(harness.scope.config_store().pending_restart_paths().len(), 1);

    stop_run(&harness, task).await;

    let fresh = init_harness_full(
        MapEnvironment::new()
            .with("RCODE_CONFIG", "")
            .with("RCODE__CONFIG_LOADER__PATH", ""),
        preset,
        Some(defaults),
        Some(e),
        true,
    )
    .await;
    assert_eq!(demo_value(&fresh).as_deref(), Some("c"));
    assert_eq!(active_path(&fresh).as_deref(), Some(c.as_path()));
    let fresh_snapshot = fresh.scope.config();
    let raw_path = fresh_snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("path"))
        .and_then(Value::as_str);
    assert_eq!(raw_path, c.to_str());
    assert_ne!(raw_path, Some(""), "the fresh startup writes C, not empty");
    assert_eq!(fresh.scope.config().version(), 1);

    let mut fresh_reloaded = fresh
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let fresh_task = start_run(&fresh).await;
    assert!(has_watcher(&fresh), "the fresh watcher targets C");
    write_file(&c, "[demo]\nvalue = \"c-watched\"\n");
    let (fresh_version, _) =
        wait_for_demo_value(&fresh, &mut fresh_reloaded, "c-watched").await;
    assert!(fresh_version > 1);
    stop_run(&fresh, fresh_task).await;
}

#[tokio::test]
async fn empty_rcode_config_falls_through_to_fixed_bootstrap_and_watches_b() {
    let directory = TempDir::new().expect("unique temporary directory");
    let b = directory.path().join("b.toml");
    write_file(&b, "[demo]\nvalue = \"b\"\n");
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", "")
        .with("RCODE__CONFIG_LOADER__PATH", path_string(&b));
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": true, "debounce_ms": 100 } }),
        true,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("b"));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(b.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(b.as_path()));
    let snapshot = harness.scope.config();
    let raw_path = snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("path"))
        .and_then(Value::as_str);
    assert_eq!(raw_path, b.to_str());

    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let task = start_run(&harness).await;
    assert!(
        has_watcher(&harness),
        "the fresh engine watches fixed bootstrap B"
    );
    write_file(&b, "[demo]\nvalue = \"b-watched\"\n");
    let (watched_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "b-watched").await;
    assert!(watched_version > 1);

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn fixed_bootstrap_ignores_prefix_and_rejects_normal_path_overrides() {
    let directory = TempDir::new().expect("unique temporary directory");
    let b = directory.path().join("b.toml");
    let c = directory.path().join("c.toml");
    write_file(&b, "[demo]\nvalue = \"b\"\n");
    write_file(&c, "[demo]\nvalue = \"c\"\n");

    let harness = init_harness_full(
        MapEnvironment::new()
            .with("RCODE__CONFIG_LOADER__PATH", path_string(&b))
            .with("MYAPP__CONFIG_LOADER__PATH", path_string(&c)),
        json!({
            "config_loader": {
                "watch_enabled": false,
                "debounce_ms": 20,
                "env_prefix": ""
            }
        }),
        None,
        None,
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("b"));
    assert_eq!(active_path(&harness).as_deref(), Some(b.as_path()));

    let harness = init_harness_full(
        MapEnvironment::new()
            .with("RCODE__CONFIG_LOADER__PATH", path_string(&b))
            .with("MYAPP__DEMO__VALUE", "from-custom-prefix"),
        json!({
            "config_loader": {
                "watch_enabled": false,
                "debounce_ms": 20,
                "env_prefix": "MYAPP__"
            }
        }),
        None,
        None,
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("from-custom-prefix"));
    assert_eq!(active_path(&harness).as_deref(), Some(b.as_path()));

    let error = try_init_full(
        MapEnvironment::new()
            .with("RCODE__CONFIG_LOADER__PATH", path_string(&b))
            .with("MYAPP__CONFIG_LOADER__PATH", path_string(&c)),
        json!({
            "config_loader": {
                "watch_enabled": false,
                "debounce_ms": 20,
                "env_prefix": "MYAPP__"
            }
        }),
        None,
    )
    .await
    .expect_err("a normal prefixed path override is rejected");
    match error {
        CoreError::Config(reason) => assert!(
            reason.contains("config_loader.path"),
            "unexpected rejection reason: {reason}"
        ),
        other => panic!("expected CoreError::Config, got {other:?}"),
    }
}

#[tokio::test]
async fn selected_toml_path_is_rejected_at_startup_and_reload() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(
        &config_path,
        "[config_loader]\npath = \"forbidden.toml\"\n\n[demo]\nvalue = \"bad\"\n",
    );
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let error = try_init(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
    )
    .await
    .expect_err("TOML cannot select its own path");
    match error {
        CoreError::Config(reason) => assert!(reason.contains("config_loader.path")),
        other => panic!("expected CoreError::Config, got {other:?}"),
    }

    let equal_path = directory.path().join("equal.toml");
    write_file(
        &equal_path,
        &format!(
            "[config_loader]\npath = \"{}\"\n\n[demo]\nvalue = \"bad\"\n",
            path_string(&equal_path)
        ),
    );
    let error = try_init(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&equal_path)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
    )
    .await
    .expect_err("a TOML path equal to the selected path is still forbidden");
    match error {
        CoreError::Config(reason) => assert!(reason.contains("config_loader.path")),
        other => panic!("expected CoreError::Config, got {other:?}"),
    }

    write_file(&config_path, "[demo]\nvalue = \"good\"\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": true, "debounce_ms": 100 } }),
        true,
    )
    .await;
    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher starts on active A");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let active_version = harness.scope.config().version();

    write_file(
        &config_path,
        "[config_loader]\npath = \"forbidden.toml\"\n\n[demo]\nvalue = \"changed\"\n",
    );
    let error = reloader
        .reload_now()
        .await
        .err()
        .expect("TOML path is rejected on reload");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, active_version);
    assert!(event.payload.reason.contains("config_loader.path"));
    assert!(
        !event.payload.reason.contains("forbidden.toml"),
        "failure events must not echo path values"
    );

    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(config_path.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    assert_eq!(
        harness.scope.config().version(),
        active_version,
        "a rejected TOML path must not change the active version"
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("good"));
    assert!(
        has_watcher(&harness),
        "a rejected TOML path must preserve the active watcher"
    );

    write_file(&config_path, "[demo]\nvalue = \"recovered\"\n");
    let (recovered_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "recovered").await;
    assert!(recovered_version > active_version);

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn desired_external_path_is_pending_without_switching_reader() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    let b = directory.path().join("b.toml");
    write_file(&a, "[demo]\nvalue = \"a\"\n");
    write_file(&b, "[demo]\nvalue = \"b\"\n");
    let environment = MapEnvironment::new().with("RCODE__CONFIG_LOADER__PATH", path_string(&a));
    let environment_handle = environment.clone();
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": true, "debounce_ms": 100 } }),
        true,
    )
    .await;
    let task = start_run(&harness).await;
    assert!(
        has_watcher(&harness),
        "the active watcher starts on the selected file"
    );
    let mut restart = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let active_version = harness.scope.config().version();

    environment_handle.set("RCODE__CONFIG_LOADER__PATH", path_string(&b));
    let outcome = reloader
        .reload_now()
        .await
        .expect("desired selector path is accepted as pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, active_version);
    assert_eq!(outcome.pending_paths.len(), 1);
    assert_eq!(
        outcome.pending_paths[0].segments(),
        &["config_loader".to_string(), "path".to_string()][..]
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(a.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    assert!(
        has_watcher(&harness),
        "a pending desired path never switches the active watcher"
    );
    let event = recv_event(&mut restart).await;
    assert_eq!(event.payload.version, active_version);
    assert_eq!(event.payload.pending_paths.len(), 1);
    let no_reload = tokio::time::timeout(Duration::from_millis(200), reloaded.recv()).await;
    assert!(no_reload.is_err(), "pending path must not emit config.reloaded");

    write_file(&b, "[demo]\nvalue = \"b-after-pending\"\n");
    let outcome = reloader
        .reload_now()
        .await
        .expect("pending desired B is accepted without being read");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, active_version);
    assert_eq!(outcome.pending_paths.len(), 1);
    assert_eq!(
        demo_value(&harness).as_deref(),
        Some("a"),
        "reloads rebuild from active A, never pending B"
    );

    environment_handle.set("RCODE__CONFIG_LOADER__PATH", path_string(&a));
    let outcome = reloader
        .reload_now()
        .await
        .expect("reverting the desired path clears pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, active_version);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    let event = recv_event(&mut restart).await;
    assert!(event.payload.pending_paths.is_empty());
    assert_eq!(event.payload.version, active_version);
    let no_reload = tokio::time::timeout(Duration::from_millis(200), reloaded.recv()).await;
    assert!(
        no_reload.is_err(),
        "clearing pending paths must not emit config.reloaded"
    );

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn selector_change_with_hot_debounce_edit_reads_active_file() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    let b = directory.path().join("b.toml");
    write_file(
        &a,
        "[demo]\nvalue = \"a-initial\"\n\n[config_loader]\ndebounce_ms = 5000\n",
    );
    write_file(&b, "[demo]\nvalue = \"b-only\"\n");
    let environment = MapEnvironment::new().with("RCODE__CONFIG_LOADER__PATH", path_string(&a));
    let environment_handle = environment.clone();
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": true } }),
        true,
    )
    .await;
    let mut restart = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher starts on active A");
    let active_version = harness.scope.config().version();

    // The edit also schedules a filesystem event with A's old 5s interval, so the
    // explicit reload wins the race and observes the new hot debounce deterministically.
    write_file(
        &a,
        "[demo]\nvalue = \"a-edited\"\n\n[config_loader]\ndebounce_ms = 250\n",
    );
    environment_handle.set("RCODE__CONFIG_LOADER__PATH", path_string(&b));
    let outcome = reloader
        .reload_now()
        .await
        .expect("selector plus hot setting edit is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, active_version + 1);
    assert_eq!(outcome.pending_paths.len(), 1);
    assert_eq!(
        outcome.pending_paths[0].segments(),
        &["config_loader".to_string(), "path".to_string()][..]
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("a-edited"));
    assert_ne!(
        demo_value(&harness).as_deref(),
        Some("b-only"),
        "the pending desired file B is not read"
    );
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(a.as_path()));
    assert_eq!(loader.debounce_ms, 250);
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    assert_eq!(
        super::lock(&harness.extension.core.state)
            .settings
            .debounce_ms,
        250,
        "the hot debounce edit is applied without a restart"
    );
    assert!(has_watcher(&harness), "the active watcher remains on A");

    let event = recv_event(&mut restart).await;
    assert_eq!(event.payload.version, outcome.version);
    assert_eq!(event.payload.pending_paths.len(), 1);
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, outcome.version);
    assert_eq!(
        event.payload.changed_sections,
        vec!["config_loader".to_string(), "demo".to_string()],
        "the hot debounce edit and A's value take effect"
    );

    // A pending selector must not redirect the watcher: B edits are ignored, A edits reload.
    write_file(&b, "[demo]\nvalue = \"b-after-pending\"\n");
    let b_auto = tokio::time::timeout(Duration::from_millis(300), reloaded.recv()).await;
    assert!(
        b_auto.is_err(),
        "the watcher stays on active A while B is pending"
    );
    write_file(
        &a,
        "[demo]\nvalue = \"a-after-pending\"\n\n[config_loader]\ndebounce_ms = 250\n",
    );
    let (watched_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "a-after-pending").await;
    assert!(watched_version > outcome.version);
    assert_eq!(demo_value(&harness).as_deref(), Some("a-after-pending"));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    assert_eq!(harness.scope.config_store().pending_restart_paths().len(), 1);

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn raw_path_representation_changes_apply_without_pending() {
    let directory = TempDir::new().expect("unique temporary directory");
    let environment = MapEnvironment::new();
    let environment_handle = environment.clone();
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut restart = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let version = harness.scope.config().version();

    // An explicit `null` is schema-equivalent to an omitted `path`, so the raw
    // representation is applied while nothing becomes pending (`CFG-ACC-14`).
    let mut candidate = harness.scope.config().document().clone();
    candidate
        .get_mut("config_loader")
        .and_then(Value::as_object_mut)
        .expect("config_loader section")
        .insert("path".to_string(), Value::Null);
    let outcome = harness
        .scope
        .config_store()
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("an equivalent raw path change is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, version + 1);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(
        harness
            .scope
            .config()
            .raw_section("config_loader")
            .and_then(|section| section.get("path")),
        Some(&Value::Null),
        "the raw representation takes effect in the effective snapshot"
    );
    assert!(active_path(&harness).is_none());
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, version + 1);
    let no_restart = tokio::time::timeout(Duration::from_millis(200), restart.recv()).await;
    assert!(
        no_restart.is_err(),
        "an equivalent raw path change must not report a pending path"
    );

    // The otherwise identical candidate leaves the effective snapshot unchanged.
    let candidate = harness.scope.config().document().clone();
    let outcome = harness
        .scope
        .config_store()
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("an identical candidate is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, version + 1);
    assert!(outcome.pending_paths.is_empty());
    let no_reload = tokio::time::timeout(Duration::from_millis(200), reloaded.recv()).await;
    assert!(
        no_reload.is_err(),
        "an unchanged effective snapshot emits no config.reloaded"
    );

    // Removing a section whose normalized path is `None` is also not pending.
    let mut candidate = harness.scope.config().document().clone();
    candidate
        .remove("config_loader")
        .expect("config_loader section");
    let outcome = harness
        .scope
        .config_store()
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("section removal with no normalized path is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, version + 2);
    assert!(outcome.pending_paths.is_empty());
    assert!(harness.scope.config().raw_section("config_loader").is_none());
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, version + 2);

    // Re-adding a section that omits `path` is schema-equivalent to absence.
    let mut candidate = harness.scope.config().document().clone();
    candidate.insert(
        "config_loader".to_string(),
        json!({ "watch_enabled": false, "debounce_ms": 20 }),
    );
    let outcome = harness
        .scope
        .config_store()
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("a section omitting path is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, version + 3);
    assert!(outcome.pending_paths.is_empty());
    assert!(harness
        .scope
        .config()
        .raw_section("config_loader")
        .is_some_and(|section| !section.as_object().expect("section").contains_key("path")));
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, version + 3);

    // An explicit desired path is distinct from the active `None` value and is
    // never read while pending (`CFG-ACC-14`).
    let desired = directory.path().join("desired.toml");
    environment_handle.set("RCODE_CONFIG", path_string(&desired));
    let outcome = reloader
        .reload_now()
        .await
        .expect("an explicit desired path is accepted as pending without being read");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, version + 3);
    assert_eq!(outcome.pending_paths.len(), 1);
    assert!(active_path(&harness).is_none());
    assert!(harness
        .scope
        .config()
        .raw_section("config_loader")
        .is_some_and(|section| section.get("path").is_none()));
    let event = recv_event(&mut restart).await;
    assert_eq!(event.payload.pending_paths.len(), 1);
    let no_reload = tokio::time::timeout(Duration::from_millis(200), reloaded.recv()).await;
    assert!(
        no_reload.is_err(),
        "a pending explicit path does not change the effective snapshot"
    );
}

#[tokio::test]
async fn lexically_equal_desired_path_applies_without_pending() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    write_file(&a, "[demo]\nvalue = \"a\"\n");
    let environment = MapEnvironment::new().with("RCODE__CONFIG_LOADER__PATH", path_string(&a));
    let environment_handle = environment.clone();
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut restart = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let active_version = harness.scope.config().version();

    // Redundant separators are lexically equal to the active path, so the raw
    // representation applies without a pending path (`CFG-ACC-14`).
    let equivalent = format!("{}//a.toml", directory.path().display());
    environment_handle.set("RCODE__CONFIG_LOADER__PATH", equivalent.as_str());
    let outcome = reloader
        .reload_now()
        .await
        .expect("a lexically equal desired path applies");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, active_version + 1);
    assert!(outcome.pending_paths.is_empty());
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(
        loader.path.as_deref(),
        Some(Path::new(equivalent.as_str()))
    );
    assert_eq!(
        active_path(&harness).as_deref(),
        Some(a.as_path()),
        "the reader and watcher keep the active file"
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, active_version + 1);
    let no_restart = tokio::time::timeout(Duration::from_millis(200), restart.recv()).await;
    assert!(
        no_restart.is_err(),
        "a lexically equal path must not become pending"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_alias_of_active_path_stays_pending() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    let alias = directory.path().join("alias.toml");
    write_file(&a, "[demo]\nvalue = \"a\"\n");
    std::os::unix::fs::symlink(&a, &alias).expect("create symlink alias");
    let environment = MapEnvironment::new().with("RCODE__CONFIG_LOADER__PATH", path_string(&a));
    let environment_handle = environment.clone();
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut restart = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let active_version = harness.scope.config().version();

    environment_handle.set("RCODE__CONFIG_LOADER__PATH", path_string(&alias));
    let outcome = reloader
        .reload_now()
        .await
        .expect("a symlink alias is a valid but restart-pending desired path");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, active_version);
    assert_eq!(outcome.pending_paths.len(), 1);
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    assert_eq!(
        active_path(&harness).as_deref(),
        Some(a.as_path()),
        "the reader and watcher stay on the active file"
    );
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(
        loader.path.as_deref(),
        Some(a.as_path()),
        "the effective snapshot retains the active path"
    );
    let event = recv_event(&mut restart).await;
    assert_eq!(event.payload.pending_paths.len(), 1);
    let no_reload = tokio::time::timeout(Duration::from_millis(200), reloaded.recv()).await;
    assert!(
        no_reload.is_err(),
        "a pending path does not change the effective snapshot"
    );
}

#[tokio::test]
async fn hot_watch_toggle_drops_and_restarts_without_replay() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(
        &config_path,
        "[demo]\nvalue = \"one\"\n\n[config_loader]\nwatch_enabled = true\ndebounce_ms = 100\n",
    );
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let harness = init_harness(environment, json!({}), true).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher starts enabled");
    let active_version = harness.scope.config().version();

    write_file(
        &config_path,
        "[demo]\nvalue = \"disabled\"\n\n[config_loader]\nwatch_enabled = false\ndebounce_ms = 100\n",
    );
    let (disabled_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "disabled").await;
    assert!(disabled_version > active_version);
    wait_for_watcher(&harness, false).await;
    assert!(
        !has_watcher(&harness),
        "committing false drops the active watcher"
    );

    write_file(
        &config_path,
        "[demo]\nvalue = \"hidden-a\"\n\n[config_loader]\nwatch_enabled = false\ndebounce_ms = 100\n",
    );
    let hidden_auto = tokio::time::timeout(Duration::from_secs(2), reloaded.recv()).await;
    assert!(
        hidden_auto.is_err(),
        "disabled watcher must not observe sentinel A within the 2s negative window"
    );
    assert!(!has_watcher(&harness));
    assert!(!harness.extension.core.debounce_scheduled.load(Ordering::SeqCst));

    let outcome = reloader
        .reload_now()
        .await
        .expect("explicit reload still works while disabled");
    assert_eq!(demo_value(&harness).as_deref(), Some("hidden-a"));
    assert!(outcome.version > disabled_version);
    let hidden_a_version = outcome.version;
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, hidden_a_version);

    write_file(
        &config_path,
        "[demo]\nvalue = \"hidden-b\"\n\n[config_loader]\nwatch_enabled = true\ndebounce_ms = 100\n",
    );
    let hidden_auto = tokio::time::timeout(Duration::from_secs(2), reloaded.recv()).await;
    assert!(
        hidden_auto.is_err(),
        "a second disabled-period edit must also stay unobserved"
    );
    assert!(!has_watcher(&harness));

    // Commit the hot enable without reading the file, leaving hidden B unreplayed.
    let mut candidate = harness.scope.config().document().clone();
    candidate
        .get_mut("config_loader")
        .and_then(Value::as_object_mut)
        .expect("config_loader section")
        .insert("watch_enabled".to_string(), json!(true));
    let outcome = harness
        .scope
        .config_store()
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("commit the hot watch enable");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert!(outcome.version > hidden_a_version);
    assert_eq!(
        demo_value(&harness).as_deref(),
        Some("hidden-a"),
        "enabling the watcher does not replay hidden B"
    );
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, outcome.version);
    wait_for_watcher(&harness, true).await;
    let enabled_version = outcome.version;

    let replayed = tokio::time::timeout(Duration::from_secs(2), reloaded.recv()).await;
    assert!(
        replayed.is_err(),
        "the fresh watcher must not replay hidden B within the 2s negative window"
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("hidden-a"));
    assert_eq!(harness.scope.config().version(), enabled_version);

    let outcome = reloader
        .reload_now()
        .await
        .expect("explicit reload applies hidden B after enable");
    assert_eq!(demo_value(&harness).as_deref(), Some("hidden-b"));
    assert!(outcome.version > enabled_version);
    let hidden_b_version = outcome.version;
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, hidden_b_version);

    write_file(
        &config_path,
        "[demo]\nvalue = \"watched-c\"\n\n[config_loader]\nwatch_enabled = true\ndebounce_ms = 100\n",
    );
    let (watched_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "watched-c").await;
    assert!(
        watched_version > hidden_b_version,
        "the enabled watcher observes the next edit"
    );

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn pending_debounce_keeps_old_interval_across_hot_debounce_change() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(
        &config_path,
        "[demo]\nvalue = \"one\"\n\n[config_loader]\nwatch_enabled = true\ndebounce_ms = 1000\n",
    );
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let harness = init_harness(environment, json!({}), false).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let task = start_run(&harness).await;

    write_file(
        &config_path,
        "[demo]\nvalue = \"pending\"\n\n[config_loader]\nwatch_enabled = true\ndebounce_ms = 3000\n",
    );
    wait_for_debounce(&harness).await;

    let mut candidate = harness.scope.config().document().clone();
    candidate
        .get_mut("config_loader")
        .and_then(Value::as_object_mut)
        .expect("config_loader section")
        .insert("debounce_ms".to_string(), json!(3000));
    harness
        .scope
        .config_store()
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("programmatic debounce-only commit");

    let (_, observed) = tokio::time::timeout(
        Duration::from_secs(3),
        wait_for_demo_value(&harness, &mut reloaded, "pending"),
    )
    .await
    .expect("pending event uses its original debounce interval");
    assert!(observed >= 1);

    write_file(
        &config_path,
        "[demo]\nvalue = \"after\"\n\n[config_loader]\nwatch_enabled = true\ndebounce_ms = 3000\n",
    );
    wait_for_debounce(&harness).await;
    let early = tokio::time::timeout(Duration::from_millis(1500), reloaded.recv()).await;
    assert!(early.is_err(), "new debounce must delay the next event");
    let _ = tokio::time::timeout(
        Duration::from_secs(8),
        wait_for_demo_value(&harness, &mut reloaded, "after"),
    )
    .await
    .expect("later event uses the committed debounce interval");

    stop_run(&harness, task).await;
}

#[test]
fn config_section_defaults_and_partial_overrides_deserialize() {
    let defaults = ConfigLoaderConfig::default();
    assert!(defaults.path.is_none());
    assert!(defaults.watch_enabled);
    assert_eq!(defaults.debounce_ms, 200);
    assert_eq!(defaults.env_prefix, "RCODE__");

    let partial: ConfigLoaderConfig =
        serde_json::from_value(json!({ "debounce_ms": 50 })).expect("partial section");
    assert!(partial.watch_enabled);
    assert_eq!(partial.debounce_ms, 50);
    assert_eq!(partial.env_prefix, "RCODE__");

    let error = merge::loader_config_from(
        &document(json!({ "config_loader": "not-a-table" })),
        &ConfigResolutionContext::new(None),
    )
    .expect_err("malformed loader section is rejected");
    assert!(matches!(error, CoreError::Config(_)));
}

#[test]
fn env_prefix_extraction_uses_only_the_prefix_field() {
    let malformed_other_field = document(json!({
        "config_loader": { "env_prefix": "MYAPP__", "debounce_ms": "invalid" }
    }));
    assert_eq!(
        merge::env_prefix_from(&malformed_other_field).expect("prefix is readable"),
        "MYAPP__"
    );

    assert_eq!(
        merge::env_prefix_from(&document(json!({ "config_loader": "not-a-table" })))
            .expect("non-object section falls back to the default prefix until env repair"),
        "RCODE__"
    );
    assert!(
        merge::env_prefix_from(&document(json!({
            "config_loader": { "env_prefix": 5 }
        })))
        .is_err(),
        "a non-string prefix is rejected before env merging"
    );
}

#[test]
fn loader_settings_apply_strict_duration_forms() {
    let context = ConfigResolutionContext::new(None);
    for (raw, expected) in [
        (json!(20), 20u64),
        (json!("20ms"), 20u64),
        (json!("1s"), 1_000u64),
        (json!("2m"), 120_000u64),
        (json!("1h"), 3_600_000u64),
        (json!("1d"), 86_400_000u64),
    ] {
        let config = merge::loader_config_from(
            &document(json!({ "config_loader": { "debounce_ms": raw } })),
            &context,
        )
        .expect("strict duration form resolves");
        assert_eq!(config.debounce_ms, expected);
    }

    for raw in [
        json!("1.5s"),
        json!("1 s"),
        json!("+1s"),
        json!("1S"),
        json!("1x"),
        json!("20"),
        json!("1d2h"),
        json!(-1),
    ] {
        assert!(
            merge::loader_config_from(
                &document(json!({ "config_loader": { "debounce_ms": raw } })),
                &context,
            )
            .is_err(),
            "a malformed or unsupported duration was accepted"
        );
    }
}

#[tokio::test]
async fn duration_strings_are_validated_before_commit() {
    let harness = init_harness(
        MapEnvironment::new(),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut candidate = harness.scope.config().document().clone();
    candidate
        .get_mut("config_loader")
        .and_then(Value::as_object_mut)
        .expect("config_loader section")
        .insert("debounce_ms".to_string(), json!("19ms"));
    let error = harness
        .scope
        .config_store()
        .propose_reload(&harness.scope, candidate)
        .await
        .expect_err("a duration below the floor is rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => assert!(reason.contains("debounce_ms")),
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }

    let harness = init_harness(
        MapEnvironment::new(),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": "50ms" } }),
        false,
    )
    .await;
    let resolved = merge::loader_config_from(
        harness.scope.config().document(),
        &ConfigResolutionContext::new(None),
    )
    .expect("committed duration string resolves");
    assert_eq!(resolved.debounce_ms, 50);
}

#[tokio::test]
async fn preset_tilde_selector_expands_for_reading_but_stays_raw_in_snapshot() {
    let directory = TempDir::new().expect("unique temporary directory");
    let home = directory.path().join("home");
    std::fs::create_dir_all(&home).expect("create injected home");
    let config_path = home.join("selected.toml");
    write_file(&config_path, "[demo]\nvalue = \"tilde\"\n");
    let environment = MapEnvironment::new().with(super::HOME_ENV, path_string(&home));
    let preset = json!({
        "config_loader": {
            "path": "~/selected.toml",
            "watch_enabled": false,
            "debounce_ms": "1s"
        }
    });

    let harness = init_harness(environment, preset, false).await;
    assert_eq!(demo_value(&harness).as_deref(), Some("tilde"));
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    let snapshot = harness.scope.config();
    let raw_path = snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("path"))
        .and_then(Value::as_str);
    assert_eq!(raw_path, Some("~/selected.toml"));
    let raw_debounce = snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("debounce_ms"))
        .and_then(Value::as_str);
    assert_eq!(raw_debounce, Some("1s"), "raw duration representation is preserved");
    let resolved = merge::loader_config_from(
        snapshot.document(),
        &ConfigResolutionContext::new(Some(home)),
    )
    .expect("resolved loader settings");
    assert_eq!(resolved.path.as_deref(), Some(config_path.as_path()));
    assert_eq!(resolved.debounce_ms, 1_000);
}

#[tokio::test]
async fn tilde_selector_requires_home_before_startup_commit() {
    let error = try_init(
        MapEnvironment::new(),
        json!({
            "config_loader": {
                "path": "~/selected.toml",
                "watch_enabled": false,
                "debounce_ms": 20
            }
        }),
    )
    .await
    .expect_err("a tilde selector requires the injected home");
    match error {
        CoreError::Config(reason) => {
            assert!(reason.contains("config_loader.path"));
            assert!(!reason.contains("selected.toml"));
        }
        other => panic!("expected CoreError::Config, got {other:?}"),
    }
}

#[test]
fn configured_path_extraction_uses_only_the_path_field() {
    let context = ConfigResolutionContext::new(None);
    let mixed = document(json!({
        "config_loader": { "path": "/tmp/rcode.toml", "debounce_ms": "invalid" }
    }));
    let selected = merge::configured_path_from(&mixed, &context)
        .expect("path is readable")
        .expect("configured path present");
    assert_eq!(selected.raw, PathBuf::from("/tmp/rcode.toml"));
    assert_eq!(selected.resolved, PathBuf::from("/tmp/rcode.toml"));
    assert!(merge::configured_path_from(
        &document(json!({ "config_loader": "not-a-table" })),
        &context,
    )
    .expect("non-object section has no configured path")
    .is_none());
    assert!(
        merge::configured_path_from(
            &document(json!({ "config_loader": { "path": 5 } })),
            &context,
        )
        .is_err(),
        "a non-string path is rejected before env merging"
    );
}

#[test]
fn path_comparator_is_schema_normalized_and_lexical() {
    let path = ConfigPath::new(["config_loader", "path"]).expect("config path");
    let compare = |active: Value, desired: Value| {
        super::compare_path_setting(&document(active), &document(desired), &path)
            .expect("path values normalize")
    };

    assert!(compare(
        json!({}),
        json!({ "config_loader": { "path": null } })
    ));
    assert!(compare(
        json!({ "config_loader": {} }),
        json!({ "config_loader": { "path": null } })
    ));
    assert!(compare(
        json!({ "config_loader": { "path": "/tmp/rcode/a.toml" } }),
        json!({ "config_loader": { "path": "/tmp/rcode//a.toml" } })
    ));
    assert!(compare(
        json!({ "config_loader": { "path": "/tmp/rcode/a.toml" } }),
        json!({ "config_loader": { "path": "/tmp/rcode/./a.toml" } })
    ));
    assert!(!compare(
        json!({ "config_loader": { "path": "/tmp/rcode/a.toml" } }),
        json!({ "config_loader": { "path": "/tmp/rcode/../rcode/a.toml" } })
    ));
    assert!(!compare(
        json!({ "config_loader": { "path": "/tmp/rcode/alias.toml" } }),
        json!({ "config_loader": { "path": "/tmp/rcode/real.toml" } })
    ));
    assert!(
        !compare(json!({}), json!({ "config_loader": { "path": "" } })),
        "an explicit empty path is distinct from no path"
    );
    assert!(
        !compare(
            json!({}),
            json!({ "config_loader": { "path": "/tmp/rcode/a.toml" } })
        ),
        "an explicit path is distinct from no path"
    );
    assert!(!compare(
        json!({ "config_loader": { "path": null } }),
        json!({ "config_loader": { "path": "" } })
    ));

    let error = super::compare_path_setting(
        &document(json!({ "config_loader": { "path": 5 } })),
        &document(json!({})),
        &path,
    )
    .expect_err("a non-string path is rejected");
    assert!(
        error.to_string().contains("config_loader.path")
            && !error.to_string().contains('5'),
        "comparator errors name the path but never echo values"
    );
}

#[test]
fn toml_conversion_preserves_nested_values_and_datetimes() {
    let document = merge::parse_toml_document(
        r#"
title = "demo"
count = 3
ratio = 0.5
enabled = true
when = 2020-01-02T03:04:05Z
items = [1, 2, 3]
[owner]
name = "Ada"
"#,
    )
    .expect("valid TOML document");
    assert_eq!(document.get("title").and_then(Value::as_str), Some("demo"));
    assert_eq!(document.get("count").and_then(Value::as_i64), Some(3));
    assert_eq!(document.get("enabled").and_then(Value::as_bool), Some(true));
    assert!(
        document
            .get("when")
            .and_then(Value::as_str)
            .is_some_and(|value| value.starts_with("2020-01-02T03:04:05")),
        "TOML datetimes become canonical strings in JSON"
    );
    assert_eq!(document.get("items"), Some(&json!([1, 2, 3])));
    assert_eq!(
        document
            .get("owner")
            .and_then(|owner| owner.get("name"))
            .and_then(Value::as_str),
        Some("Ada")
    );
    assert!(merge::parse_toml_document("not = [valid").is_err());
}

#[test]
fn toml_path_detection_rejects_presence_only() {
    let parsed = merge::parse_toml_document(
        "[config_loader]\npath = \"anything.toml\"\ndebounce_ms = 100\n",
    )
    .expect("valid TOML");
    assert!(merge::toml_defines_path(&parsed));

    let parsed = merge::parse_toml_document("[config_loader]\ndebounce_ms = 100\n")
        .expect("valid TOML");
    assert!(!merge::toml_defines_path(&parsed));

    let parsed = merge::parse_toml_document("config_loader = \"not-a-table\"\n")
        .expect("valid TOML");
    assert!(!merge::toml_defines_path(&parsed));
}

#[test]
fn environment_path_override_detection_is_prefix_relative() {
    let default = vec![
        ("RCODE__CONFIG_LOADER__PATH".to_string(), "a".to_string()),
        ("RCODE__CONFIG_LOADER__PATH__NESTED".to_string(), "b".to_string()),
        ("RCODE__Config_Loader__Path".to_string(), "c".to_string()),
    ];
    assert!(
        merge::env_attempts_path_override(&default, "RCODE__"),
        "normal prefixed path spellings are rejected"
    );
    assert!(!merge::env_attempts_path_override(&default, "MYAPP__"));
    assert!(!merge::env_attempts_path_override(&default, ""));
}

#[test]
fn env_prefix_override_detection_is_prefix_relative() {
    let custom = vec![
        (
            "MYAPP__Config_Loader__Env_Prefix".to_string(),
            "OTHER__".to_string(),
        ),
        (
            "MYAPP__CONFIG_LOADER__ENV_PREFIX__NESTED".to_string(),
            "x".to_string(),
        ),
    ];
    assert!(
        merge::env_attempts_env_prefix_override(&custom, "MYAPP__"),
        "detection follows the configured prefix and ASCII case normalization"
    );
    assert!(!merge::env_attempts_env_prefix_override(&custom, "RCODE__"));
    assert!(!merge::env_attempts_env_prefix_override(&custom, ""));

    let default_prefixed = vec![(
        "RCODE__CONFIG_LOADER__ENV_PREFIX".to_string(),
        "OTHER__".to_string(),
    )];
    assert!(merge::env_attempts_env_prefix_override(
        &default_prefixed,
        "RCODE__"
    ));

    let allowed = vec![
        ("RCODE__DEMO__VALUE".to_string(), "ok".to_string()),
        (
            "RCODE__CONFIG_LOADER__ENV_PREFIX_EXTRA".to_string(),
            "allowed".to_string(),
        ),
        (
            "RCODE__CONFIG_LOADER____ENV_PREFIX".to_string(),
            "malformed".to_string(),
        ),
    ];
    assert!(
        !merge::env_attempts_env_prefix_override(&allowed, "RCODE__"),
        "other fields and malformed paths are not overrides"
    );
}

// ---------------------------------------------------------------------------------------
// CFG-ACC-15: stateless checkpoint participation and graceful reload quiescence
// ---------------------------------------------------------------------------------------

#[tokio::test]
async fn stateless_generation_has_no_loader_payload_and_restore_uses_current_sources() {
    let directory_a = TempDir::new().expect("unique temporary directory");
    let path_a = directory_a.path().join("rcode.toml");
    write_file(&path_a, "[demo]\nvalue = \"from-a\"\n");
    let directory_b = TempDir::new().expect("unique temporary directory");
    let path_b = directory_b.path().join("rcode.toml");
    write_file(&path_b, "[demo]\nvalue = \"from-b\"\n");

    let backend = Arc::new(InMemoryCheckpointBackend::new());
    let initial = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });

    let environment_a = MapEnvironment::new().with("RCODE_CONFIG", path_string(&path_a));
    let (_signal_a, signal_receiver_a) = mpsc::unbounded_channel();
    let extension_a = test_extension(environment_a, Some(signal_receiver_a));
    assert!(
        matches!(
            extension_a.checkpoint_participation(),
            CheckpointParticipation::Stateless
        ),
        "config_loader must declare Stateless participation"
    );
    let engine = engine_with(
        Arc::clone(&extension_a),
        Arc::clone(&backend),
        initial.clone(),
    );
    engine.init().await.expect("initialize engine");
    let root = engine.root_scope();
    assert_eq!(scope_demo_value(&root).as_deref(), Some("from-a"));

    root.request_shutdown();
    engine.run().await.expect("graceful shutdown commits a checkpoint");
    assert_eq!(backend.latest_generation(), Some(1));
    let committed = backend
        .load_latest()
        .await
        .expect("load committed generation")
        .expect("generation exists");
    assert!(
        committed.participants.is_empty(),
        "a stateless composition must not emit participant payloads: {committed:?}"
    );
    assert!(
        !committed
            .participants
            .iter()
            .any(|participant| participant.participant_id == "config_loader"),
        "config_loader must never contribute a snapshot"
    );

    // Every phase after the run task returned `Ok` stays prompt and side-effect free.
    for phase in [
        QuiescePhase::StopIngress,
        QuiescePhase::DrainProducers,
        QuiescePhase::DrainObservers,
    ] {
        tokio::time::timeout(Duration::from_secs(1), extension_a.quiesce(&root, phase))
            .await
            .expect("post-run quiesce phase must not block")
            .expect("post-run quiesce phase returns Ok");
    }
    let reloader = root
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    assert!(
        matches!(reloader.reload_now().await, Err(CoreError::Cancelled)),
        "a sealed loader rejects reloads even after shutdown"
    );
    assert_eq!(backend.latest_generation(), Some(1));
    assert_eq!(root.config().version(), 1);
    assert_eq!(scope_demo_value(&root).as_deref(), Some("from-a"));

    // A restart is an ordinary fresh startup: the prior effective document is not replayed
    // and no configuration value travels through the generation.
    let environment_b = MapEnvironment::new().with("RCODE_CONFIG", path_string(&path_b));
    let extension_b = test_extension(environment_b, None);
    let engine_b = engine_with(extension_b, Arc::clone(&backend), initial);
    engine_b.init().await.expect("restore finds no payload to apply");
    let root_b = engine_b.root_scope();
    assert_eq!(
        scope_demo_value(&root_b).as_deref(),
        Some("from-b"),
        "restore must not replay the previous process's effective document"
    );
    assert_eq!(root_b.config().version(), 1);
    assert_eq!(backend.latest_generation(), Some(1));
    engine_b.shutdown().await.expect("shutdown second engine");
}

#[tokio::test]
async fn stop_ingress_keeps_manual_reload_admitted_through_drain_window() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"initial\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });
    let harness = init_harness(environment, preset, false).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let pending_before = harness.scope.config_store().pending_restart_paths();

    // StopIngress seals external ingress and returns promptly; the programmatic gate stays
    // open through the trusted-producer drain window.
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::StopIngress),
    )
    .await
    .expect("StopIngress must not wait on admitted reloads")
    .expect("StopIngress returns Ok");
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::DrainProducers),
    )
    .await
    .expect("DrainProducers must not wait on admitted reloads")
    .expect("DrainProducers returns Ok");

    // A real manual reload remains admitted after StopIngress and commits normally.
    write_file(&config_path, "[demo]\nvalue = \"manual\"\n");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let outcome = reloader
        .reload_now()
        .await
        .expect("a manual reload admitted in the drain window must commit");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, 2);
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("manual"));

    // DrainObservers installs the programmatic seal; no transaction is in flight, so it
    // returns promptly.
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::DrainObservers),
    )
    .await
    .expect("DrainObservers must not wait for settled reloads")
    .expect("DrainObservers returns Ok");

    // The final seal rejects every later reload before reading the (now invalid) file, with no
    // version/snapshot/pending/event side effect.
    write_file(&config_path, "this is not = valid toml [");
    let error = reloader
        .reload_now()
        .await
        .expect_err("the sealed programmatic gate rejects reload_now");
    assert!(matches!(error, CoreError::Cancelled), "{error:?}");
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("manual"));
    assert_eq!(
        harness.scope.config_store().pending_restart_paths(),
        pending_before,
        "a refused reload must not change the pending restart-required set"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(250), reloaded.recv())
            .await
            .is_err(),
        "a refused reload must not publish config.reloaded"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), failed.recv())
            .await
            .is_err(),
        "a refused reload must not publish config.reload.failed"
    );
}

#[tokio::test]
async fn drain_observers_awaits_a_stalled_admitted_reload_then_seals() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"initial\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });
    let harness = init_harness(environment, preset, false).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");

    let gate = Arc::new(ReloadGate::default());
    let hook_gate = Arc::clone(&gate);
    harness
        .scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 5, move |_scope, payload| {
            let gate = Arc::clone(&hook_gate);
            Box::pin(async move {
                let blocked = payload
                    .candidate
                    .raw_section("demo")
                    .and_then(|section| section.get("value"))
                    .and_then(Value::as_str)
                    == Some("blocked");
                if blocked {
                    gate.entered.notify_one();
                    gate.release.notified().await;
                }
                Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
            })
        })
        .expect("register gated validator");

    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    write_file(&config_path, "[demo]\nvalue = \"blocked\"\n");
    let reload_task = tokio::spawn(async move { reloader.reload_now().await });
    gate.entered.notified().await;

    // StopIngress and DrainProducers both return promptly while the admitted reload is
    // stalled; neither may wait for it or cancel it.
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::StopIngress),
    )
    .await
    .expect("StopIngress must not wait on an admitted reload")
    .expect("StopIngress returns Ok");
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::DrainProducers),
    )
    .await
    .expect("DrainProducers must not wait on an admitted reload")
    .expect("DrainProducers returns Ok");

    let extension = Arc::clone(&harness.extension);
    let scope = harness.scope.clone();
    let mut drain_task = tokio::spawn(async move {
        extension.quiesce(&scope, QuiescePhase::DrainObservers).await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !super::lock(&harness.extension.core.state).reload_gate_closed {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("DrainObservers installs the programmatic seal");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut drain_task)
            .await
            .is_err(),
        "DrainObservers must await the stalled admitted reload"
    );

    // Once the seal is installed, a concurrent reload_now is refused without touching the
    // file or the effective snapshot even while the earlier reload is still stalled.
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let error = tokio::time::timeout(Duration::from_secs(1), reloader.reload_now())
        .await
        .expect("a post-seal reload must not enter the gated transaction")
        .expect_err("a post-seal reload is refused");
    assert!(matches!(error, CoreError::Cancelled), "{error:?}");
    assert_eq!(harness.scope.config().version(), 1);
    assert_eq!(demo_value(&harness).as_deref(), Some("initial"));

    gate.release.notify_one();
    let outcome = reload_task
        .await
        .expect("reload task does not panic")
        .expect("admitted reload commits");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    drain_task
        .await
        .expect("drain task does not panic")
        .expect("DrainObservers returns Ok");

    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, 2);
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("blocked"));

    // Post-seal reloads stay refused with an unchanged effective snapshot and no event.
    write_file(&config_path, "[demo]\nvalue = \"after-seal\"\n");
    let error = reloader
        .reload_now()
        .await
        .expect_err("the sealed loader rejects reload_now");
    assert!(matches!(error, CoreError::Cancelled), "{error:?}");
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("blocked"));
    assert!(
        tokio::time::timeout(Duration::from_millis(250), reloaded.recv())
            .await
            .is_err(),
        "no config.reloaded may follow the programmatic seal"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), failed.recv())
            .await
            .is_err(),
        "a refused reload is not a reload failure"
    );
}

#[tokio::test]
async fn stop_ingress_drops_watcher_clears_debounce_and_ignores_late_ingress() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"one\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": true, "debounce_ms": 5000 }
    });
    let harness = init_harness(environment, preset, true).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");

    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher is installed");
    let initial_version = harness.scope.config().version();

    write_file(&config_path, "[demo]\nvalue = \"pending\"\n");
    wait_for_debounce(&harness).await;
    harness
        .extension
        .quiesce(&harness.scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress returns Ok");
    assert!(!has_watcher(&harness), "StopIngress drops the native watcher");
    assert!(
        super::lock(&harness.extension.core.state)
            .debounce_deadline
            .is_none(),
        "StopIngress clears the pending debounce deadline before returning"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while harness
            .extension
            .core
            .debounce_scheduled
            .load(Ordering::SeqCst)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("StopIngress clears the pending debounce deadline");

    // A post-latch edit must not be observed by any surviving watcher.
    write_file(&config_path, "[demo]\nvalue = \"after-latch\"\n");

    // The injected SIGHUP stand-in may already be disconnected; either way it must not reload.
    if let Some(signal) = harness.signal.as_ref() {
        let _ = signal.send(());
    }

    // A hot settings change committed before the run loop observes the latch must not revive
    // filesystem ingress.
    let mut candidate = harness.scope.config().document().clone();
    let section = candidate
        .get_mut("config_loader")
        .and_then(Value::as_object_mut)
        .expect("config_loader section in the active snapshot");
    section.insert("watch_enabled".to_string(), Value::Bool(true));
    section.insert("debounce_ms".to_string(), json!(21));
    harness
        .scope
        .config_store()
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("commit hot settings after the latch");
    let hot_version = harness.scope.config().version();
    assert!(hot_version > initial_version);
    let event = recv_event(&mut reloaded).await;
    assert_eq!(
        event.payload.new_version, hot_version,
        "the hot settings commit is the only expected reload event"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if super::lock(&harness.extension.core.state).settings.debounce_ms == 21 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("run loop observes the hot settings change");
    assert!(
        !has_watcher(&harness),
        "a late watch_enabled = true must not start a watcher after StopIngress"
    );

    // Neither the pending pre-latch edit, the post-latch signal, nor the hot re-enable may
    // produce a reload or an event.
    assert!(
        tokio::time::timeout(Duration::from_millis(1500), reloaded.recv())
            .await
            .is_err(),
        "no watcher-driven reload may follow StopIngress"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), failed.recv())
            .await
            .is_err(),
        "quiescence itself is not a reload failure"
    );
    assert_eq!(harness.scope.config().version(), hot_version);
    assert_eq!(demo_value(&harness).as_deref(), Some("one"));

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn drain_observers_awaits_a_watcher_reload_admitted_before_stop_ingress() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"one\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": true, "debounce_ms": 20 }
    });
    let harness = init_harness(environment, preset, false).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");

    let gate = Arc::new(ReloadGate::default());
    let hook_gate = Arc::clone(&gate);
    harness
        .scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 5, move |_scope, payload| {
            let gate = Arc::clone(&hook_gate);
            Box::pin(async move {
                let blocked = payload
                    .candidate
                    .raw_section("demo")
                    .and_then(|section| section.get("value"))
                    .and_then(Value::as_str)
                    == Some("blocked");
                if blocked {
                    gate.entered.notify_one();
                    gate.release.notified().await;
                }
                Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
            })
        })
        .expect("register gated validator");

    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher is installed");
    write_file(&config_path, "[demo]\nvalue = \"blocked\"\n");
    wait_for_debounce(&harness).await;
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("watcher reload reaches the gated validation");

    // The watcher transaction was admitted before the latch; StopIngress returns promptly
    // without cancelling it, and DrainProducers must not wait for it either.
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::StopIngress),
    )
    .await
    .expect("StopIngress must not wait on an admitted watcher reload")
    .expect("StopIngress returns Ok");
    assert!(!has_watcher(&harness), "StopIngress drops the native watcher");
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::DrainProducers),
    )
    .await
    .expect("DrainProducers must not wait on an admitted watcher reload")
    .expect("DrainProducers returns Ok");

    let extension = Arc::clone(&harness.extension);
    let scope = harness.scope.clone();
    let mut drain_task = tokio::spawn(async move {
        extension.quiesce(&scope, QuiescePhase::DrainObservers).await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !super::lock(&harness.extension.core.state).reload_gate_closed {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("DrainObservers installs the programmatic seal");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut drain_task)
            .await
            .is_err(),
        "DrainObservers must await the admitted watcher reload"
    );

    gate.release.notify_one();
    drain_task
        .await
        .expect("drain task does not panic")
        .expect("DrainObservers returns Ok");
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, 2);
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("blocked"));

    // A post-latch edit never reaches a watcher-driven reload.
    write_file(&config_path, "[demo]\nvalue = \"after-latch\"\n");
    assert!(
        tokio::time::timeout(Duration::from_millis(500), reloaded.recv())
            .await
            .is_err(),
        "no watcher-driven reload may follow the external ingress latch"
    );
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("blocked"));

    stop_run(&harness, task).await;
}

#[test]
fn environment_overrides_are_schema_agnostic_and_secret_safe() {
    let mut document = ConfigDocument::new();
    let variables = vec![
        ("RCODE__DEMO__ENABLED".to_string(), "true".to_string()),
        ("RCODE__DEMO__LIMIT".to_string(), "5".to_string()),
        (
            "RCODE__DEMO__NESTED__LABEL".to_string(),
            "\"quoted\"".to_string(),
        ),
        ("RCODE__DEMO__PLAIN__TEXT".to_string(), "plain".to_string()),
        (
            "RCODE__DEMO__OBJECT".to_string(),
            "{\"a\":1}".to_string(),
        ),
        ("OPENAI_API_KEY".to_string(), "sk-secret".to_string()),
        ("RCODE__INVALID".to_string(), "ignored".to_string()),
    ];
    merge::apply_env_overrides(&mut document, &variables, "RCODE__");
    let demo = document
        .get("demo")
        .and_then(Value::as_object)
        .expect("demo namespace");
    assert_eq!(demo.get("enabled").and_then(Value::as_bool), Some(true));
    assert_eq!(demo.get("limit").and_then(Value::as_i64), Some(5));
    assert_eq!(
        demo.get("nested")
            .and_then(|nested| nested.get("label"))
            .and_then(Value::as_str),
        Some("quoted")
    );
    assert_eq!(
        demo.get("plain").and_then(|plain| plain.get("text")),
        Some(&json!("plain"))
    );
    assert_eq!(demo.get("object"), Some(&json!({"a": 1})));
    assert!(!document.contains_key("OPENAI_API_KEY"));
    assert!(!document.contains_key("invalid"));

    // An empty prefix must never copy the whole environment into configuration.
    let mut untouched = ConfigDocument::new();
    merge::apply_env_overrides(&mut untouched, &variables, "");
    assert!(untouched.is_empty());
}

// ---------------------------------------------------------------------------------------
// CFG-ACC-16: universal command value resolution
// ---------------------------------------------------------------------------------------

const TEST_RUNNER_SECRET_OUTPUT: &str = "runner-private-output";

#[derive(Default)]
struct TestCommandRunner {
    calls: AtomicUsize,
}

impl TestCommandRunner {
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl CommandRunner for TestCommandRunner {
    async fn run(&self, command: &str) -> CoreResult<String> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if command == "failing-secret-command" {
            return Err(CoreError::Config(format!(
                "{TEST_RUNNER_SECRET_OUTPUT} from command '{command}'"
            )));
        }
        Ok(format!("{command}-output-{call}"))
    }
}

async fn init_harness_with_command_runner(
    environment: MapEnvironment,
    preset: Value,
    defaults: Option<Value>,
    command_runner: Arc<dyn CommandRunner>,
) -> Harness {
    let core = LoaderCore::for_test_with_runner(Arc::new(environment), None, command_runner);
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(core),
    });
    let scope = Scope::new_root(document(preset));
    if let Some(defaults) = defaults {
        scope
            .register_service::<PresetDefaults>(Arc::new(PresetDefaults::new(document(defaults))))
            .expect("register PresetDefaults");
    }
    extension.init(&scope).await.expect("config loader init");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup after init");
    Harness {
        extension,
        scope,
        signal: None,
    }
}

async fn try_init_with_command_runner(
    environment: MapEnvironment,
    preset: Value,
    command_runner: Arc<dyn CommandRunner>,
) -> CoreResult<()> {
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(LoaderCore::for_test_with_runner(
            Arc::new(environment),
            None,
            command_runner,
        )),
    });
    let scope = Scope::new_root(document(preset));
    extension.init(&scope).await
}

fn command_snapshot_string(scope: &Scope, path: &[&str]) -> Option<String> {
    let config = scope.config();
    let mut value = config.document().get(*path.first()?)?;
    for segment in path.iter().skip(1) {
        value = value.get(*segment)?;
    }
    value.as_str().map(str::to_owned)
}

fn command_snapshot_array_string(scope: &Scope, path: &[&str], index: usize) -> Option<String> {
    let config = scope.config();
    let mut value = config.document().get(*path.first()?)?;
    for segment in path.iter().skip(1) {
        value = value.get(*segment)?;
    }
    value.as_array()?.get(index)?.as_str().map(str::to_owned)
}

#[tokio::test]
async fn command_values_resolve_across_layers_cache_and_reload() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(
        &config_path,
        r#"[demo]
toml_value = '!toml-command'
env_value = '!file-env-command'
nested = { value = '!nested-command' }
items = ['!array-command', '\!literal', '\\!stays']
"#,
    );
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__ENV_VALUE", "!environment-command");
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 },
        "demo": { "preset_value": "!preset-command" }
    });
    let defaults = json!({ "demo": { "default_value": "!default-command" } });
    let runner = Arc::new(TestCommandRunner::default());
    let harness = init_harness_with_command_runner(
        environment,
        preset,
        Some(defaults),
        runner.clone(),
    )
    .await;

    let before = [
        command_snapshot_string(&harness.scope, &["demo", "default_value"])
            .expect("preset default command result"),
        command_snapshot_string(&harness.scope, &["demo", "toml_value"])
            .expect("TOML command result"),
        command_snapshot_string(&harness.scope, &["demo", "nested", "value"])
            .expect("nested command result"),
        command_snapshot_array_string(&harness.scope, &["demo", "items"], 0)
            .expect("array command result"),
        command_snapshot_string(&harness.scope, &["demo", "preset_value"])
            .expect("preset override command result"),
        command_snapshot_string(&harness.scope, &["demo", "env_value"])
            .expect("environment command result"),
    ];
    assert!(before[0].starts_with("default-command-output-"));
    assert!(before[1].starts_with("toml-command-output-"));
    assert!(before[2].starts_with("nested-command-output-"));
    assert!(before[3].starts_with("array-command-output-"));
    assert!(before[4].starts_with("preset-command-output-"));
    assert!(before[5].starts_with("environment-command-output-"));
    assert_eq!(runner.calls(), 6);
    assert_eq!(
        command_snapshot_array_string(&harness.scope, &["demo", "items"], 1).as_deref(),
        Some("!literal")
    );
    assert_eq!(
        command_snapshot_array_string(&harness.scope, &["demo", "items"], 2).as_deref(),
        Some("\\\\!stays")
    );

    for _ in 0..3 {
        assert_eq!(
            command_snapshot_string(&harness.scope, &["demo", "toml_value"]).as_deref(),
            Some(before[1].as_str())
        );
    }
    assert_eq!(runner.calls(), 6, "snapshot reads must not rerun commands");

    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let outcome = reloader.reload_now().await.expect("reload command values");
    assert_eq!(outcome.version, 2);
    assert_eq!(runner.calls(), 12);
    let after = [
        command_snapshot_string(&harness.scope, &["demo", "default_value"])
            .expect("reloaded preset default command result"),
        command_snapshot_string(&harness.scope, &["demo", "toml_value"])
            .expect("reloaded TOML command result"),
        command_snapshot_string(&harness.scope, &["demo", "nested", "value"])
            .expect("reloaded nested command result"),
        command_snapshot_array_string(&harness.scope, &["demo", "items"], 0)
            .expect("reloaded array command result"),
        command_snapshot_string(&harness.scope, &["demo", "preset_value"])
            .expect("reloaded preset override command result"),
        command_snapshot_string(&harness.scope, &["demo", "env_value"])
            .expect("reloaded environment command result"),
    ];
    for (old, new) in before.iter().zip(after.iter()) {
        assert_ne!(old, new, "reload must execute each command again");
    }
}

#[tokio::test]
async fn shell_command_runner_uses_shell_and_strips_only_line_endings() {
    let runner = ShellCommandRunner;
    #[cfg(windows)]
    let output = runner
        .run("echo quoted value")
        .await
        .expect("cmd shell command succeeds");
    #[cfg(not(windows))]
    let output = runner
        .run("printf '%s\\n' 'quoted value  ' | tr '[:lower:]' '[:upper:]'")
        .await
        .expect("sh pipeline succeeds");

    #[cfg(windows)]
    assert_eq!(output, "quoted value");
    #[cfg(not(windows))]
    assert_eq!(output, "QUOTED VALUE  ");

    #[cfg(not(windows))]
    assert_eq!(
        runner
            .run("printf 'val\\r\\n'")
            .await
            .expect("CRLF output succeeds"),
        "val"
    );

    #[cfg(not(windows))]
    {
        let invalid_utf8_command = "printf '\\377'";
        let error = runner
            .run(invalid_utf8_command)
            .await
            .expect_err("invalid UTF-8 stdout is rejected");
        assert!(matches!(&error, CoreError::Config(_)));
        assert!(!error.to_string().contains(invalid_utf8_command));
    }

    #[cfg(windows)]
    let failing_command = "echo private-output 1>&2 & echo private-error 1>&2 & exit /b 7";
    #[cfg(not(windows))]
    let failing_command = "printf private-output; printf private-error >&2; exit 7";
    let error = runner
        .run(failing_command)
        .await
        .expect_err("non-zero exit status is rejected");
    assert!(matches!(&error, CoreError::Config(_)));
    let diagnostic = error.to_string();
    assert!(!diagnostic.contains(failing_command));
    assert!(!diagnostic.contains("private-output"));
    assert!(!diagnostic.contains("private-error"));
}

#[tokio::test]
async fn command_resolution_rejects_empty_and_failed_commands_at_startup() {
    for (value, forbidden) in [
        ("!", "!"),
        ("!failing-secret-command", "failing-secret-command"),
    ] {
        let directory = TempDir::new().expect("unique temporary directory");
        let config_path = directory.path().join("rcode.toml");
        write_file(&config_path, &format!("[demo]\nvalue = '{value}'\n"));
        let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
        let runner = Arc::new(TestCommandRunner::default());
        let error = try_init_with_command_runner(
            environment,
            json!({ "config_loader": { "watch_enabled": false } }),
            runner.clone(),
        )
        .await
        .expect_err("invalid command value must reject startup");

        assert!(matches!(&error, CoreError::Config(_)));
        let diagnostic = error.to_string();
        assert!(diagnostic.contains("demo.value"));
        assert!(!diagnostic.contains(TEST_RUNNER_SECRET_OUTPUT));
        assert!(!diagnostic.contains(forbidden));
        assert_eq!(runner.calls(), if value == "!" { 0 } else { 1 });
    }
}

#[tokio::test]
async fn command_resolution_rejects_empty_and_failed_commands_on_reload() {
    for (value, forbidden) in [
        ("!", "!"),
        ("!failing-secret-command", "failing-secret-command"),
    ] {
        let directory = TempDir::new().expect("unique temporary directory");
        let config_path = directory.path().join("rcode.toml");
        write_file(&config_path, "[demo]\nvalue = 'active'\n");
        let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
        let runner = Arc::new(TestCommandRunner::default());
        let harness = init_harness_with_command_runner(
            environment,
            json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
            None,
            runner.clone(),
        )
        .await;
        let mut failed = harness
            .scope
            .event_bus()
            .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
            .expect("subscribe config.reload.failed");
        let reloader = harness
            .scope
            .require_service::<dyn ConfigReloader>()
            .expect("ConfigReloader service registered");

        write_file(&config_path, &format!("[demo]\nvalue = '{value}'\n"));
        let error = reloader
            .reload_now()
            .await
            .err()
            .expect("invalid command value must reject reload");
        let CoreError::ConfigReloadRejected { reason } = &error else {
            panic!("expected CoreError::ConfigReloadRejected");
        };
        let diagnostic = error.to_string();
        assert!(diagnostic.contains("demo.value"));
        assert!(!diagnostic.contains(TEST_RUNNER_SECRET_OUTPUT));
        assert!(!diagnostic.contains(forbidden));

        let event = recv_event(&mut failed).await;
        assert_eq!(event.payload.active_version, 1);
        assert!(event.payload.reason.contains("demo.value"));
        assert!(!event.payload.reason.contains(TEST_RUNNER_SECRET_OUTPUT));
        assert!(!event.payload.reason.contains(forbidden));
        assert_eq!(&event.payload.reason, reason);
        assert_eq!(harness.scope.config().version(), 1);
        assert_eq!(demo_value(&harness).as_deref(), Some("active"));
        assert_eq!(runner.calls(), if value == "!" { 0 } else { 1 });
    }
}

#[cfg(unix)]
#[tokio::test]
async fn command_timeout_rejects_startup_and_reload_without_disclosure() {
    let command = "printf private-command-output; exec sleep 30";

    let startup_directory = TempDir::new().expect("unique startup directory");
    let startup_path = startup_directory.path().join("rcode.toml");
    write_file(&startup_path, &format!("[demo]\nvalue = '!{command}'\n"));
    let startup_environment =
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&startup_path));
    let startup = try_init_with_command_runner(
        startup_environment,
        json!({ "config_loader": { "watch_enabled": false } }),
        Arc::new(ShellCommandRunner),
    );

    let reload_directory = TempDir::new().expect("unique reload directory");
    let reload_path = reload_directory.path().join("rcode.toml");
    write_file(&reload_path, "[demo]\nvalue = 'active'\n");
    let reload_environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&reload_path));
    let harness = init_harness_with_command_runner(
        reload_environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        None,
        Arc::new(ShellCommandRunner),
    )
    .await;
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    write_file(&reload_path, &format!("[demo]\nvalue = '!{command}'\n"));

    let (startup_result, reload_result) = tokio::join!(startup, reloader.reload_now());
    let startup_error = startup_result.expect_err("timed-out startup command is rejected");
    assert!(matches!(&startup_error, CoreError::Config(_)));
    let startup_diagnostic = startup_error.to_string();
    assert!(startup_diagnostic.contains("demo.value"));
    assert!(!startup_diagnostic.contains(command));
    assert!(!startup_diagnostic.contains("private-command-output"));

    let reload_error = reload_result
        .err()
        .expect("timed-out reload command is rejected");
    let CoreError::ConfigReloadRejected { reason } = &reload_error else {
        panic!("expected CoreError::ConfigReloadRejected");
    };
    let reload_diagnostic = reload_error.to_string();
    assert!(reload_diagnostic.contains("demo.value"));
    assert!(!reload_diagnostic.contains(command));
    assert!(!reload_diagnostic.contains("private-command-output"));

    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, 1);
    assert!(event.payload.reason.contains("demo.value"));
    assert!(!event.payload.reason.contains(command));
    assert!(!event.payload.reason.contains("private-command-output"));
    assert_eq!(&event.payload.reason, reason);
    assert_eq!(harness.scope.config().version(), 1);
    assert_eq!(demo_value(&harness).as_deref(), Some("active"));
}
