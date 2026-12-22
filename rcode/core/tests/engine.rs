//! `CORE-ACC-03`: registry/builder validation, DAG ordering with hard and soft constraints,
//! startup validation and post-init passes, init/post-init rollback, concurrent run supervision,
//! and guaranteed shutdown.
//!
//! CTR-INV-07: every test owns its log, scope tree, and synchronisation primitives.

use async_trait::async_trait;
use rcode_core::{
    BoxFuture, CheckpointBackend, CheckpointParticipation, ConfigDiagnostic, ConfigDocument, ConfigPath,
    ConfigReloadStatus, ConfigSourceAuthority, ConfigValidationPayload, CoreError, CoreResult,
    Engine, EngineBuilder, Extension, ExtensionRegistry, HookOutcome, InMemoryCheckpointBackend,
    Scope, StateKey, HOOK_CONFIG_VALIDATE,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Barrier;

type Log = Arc<Mutex<Vec<String>>>;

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

const VALIDATED_VERSION: StateKey<u64> = StateKey::new("test.engine.validated_version");
const CONSUMED_SERVICE: StateKey<u32> = StateKey::new("test.engine.consumed_service");

fn log() -> Log {
    Arc::new(Mutex::new(Vec::new()))
}

fn record(log: &Log, entry: impl Into<String>) {
    log.lock().expect("test log poisoned").push(entry.into());
}

fn entries(log: &Log) -> Vec<String> {
    log.lock().expect("test log poisoned").clone()
}

fn ordered(entries: &[String], prefix: &str) -> Vec<String> {
    entries
        .iter()
        .filter(|entry| entry.starts_with(prefix))
        .cloned()
        .collect()
}

struct ProbeExtension {
    name: &'static str,
    label: &'static str,
    log: Log,
    required: &'static [&'static str],
    hinted_after: &'static [&'static str],
    fail_init: bool,
}

impl ProbeExtension {
    fn new(name: &'static str, label: &'static str, log: &Log) -> Self {
        Self {
            name,
            label,
            log: Arc::clone(log),
            required: &[],
            hinted_after: &[],
            fail_init: false,
        }
    }

    fn requires(mut self, required: &'static [&'static str]) -> Self {
        self.required = required;
        self
    }

    fn ordered_after(mut self, hinted_after: &'static [&'static str]) -> Self {
        self.hinted_after = hinted_after;
        self
    }

    fn failing_init(mut self) -> Self {
        self.fail_init = true;
        self
    }
}

#[async_trait]
impl Extension for ProbeExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    fn depends_on(&self) -> &[&str] {
        self.required
    }

    fn after(&self) -> &[&str] {
        self.hinted_after
    }

    async fn init(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("init:{}", self.label));
        if self.fail_init {
            return Err(CoreError::External {
                extension: self.name.to_string(),
                message: "init failed".to_string(),
            });
        }
        Ok(())
    }

    async fn run(&self, _scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.label));
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.label));
        Ok(())
    }
}

struct ConfigSourceCarrier {
    name: &'static str,
    log: Log,
    authority: Arc<Mutex<Option<ConfigSourceAuthority>>>,
    restart_path: Option<ConfigPath>,
}

impl ConfigSourceCarrier {
    fn new(
        name: &'static str,
        log: &Log,
    ) -> (Self, Arc<Mutex<Option<ConfigSourceAuthority>>>) {
        let authority = Arc::new(Mutex::new(None));
        (
            Self {
                name,
                log: Arc::clone(log),
                authority: Arc::clone(&authority),
                restart_path: None,
            },
            authority,
        )
    }

    fn declaring(mut self, path: ConfigPath) -> Self {
        self.restart_path = Some(path);
        self
    }
}

#[async_trait]
impl Extension for ConfigSourceCarrier {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    fn bind_config_source(&self, authority: ConfigSourceAuthority) -> CoreResult<()> {
        record(&self.log, format!("bind:{}", self.name));
        let mut slot = self.authority.lock().expect("authority slot poisoned");
        if slot.is_some() {
            return Err(CoreError::Config("source authority already bound".to_string()));
        }
        *slot = Some(authority);
        Ok(())
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let bound = self.authority.lock().expect("authority slot poisoned").is_some();
        record(&self.log, format!("init:{}:bound:{bound}", self.name));
        if let Some(path) = &self.restart_path {
            scope.config_store().declare_restart_required(path.clone())?;
        }
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct WaitingExtension {
    name: &'static str,
    log: Log,
}

impl WaitingExtension {
    fn new(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            log: Arc::clone(log),
        }
    }
}

#[async_trait]
impl Extension for WaitingExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("init:{}", self.name));
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        scope.cancellation().cancelled().await;
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct FailingRunExtension {
    name: &'static str,
    log: Log,
}

impl FailingRunExtension {
    fn new(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            log: Arc::clone(log),
        }
    }
}

#[async_trait]
impl Extension for FailingRunExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("init:{}", self.name));
        Ok(())
    }

    async fn run(&self, _scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        Err(CoreError::External {
            extension: self.name.to_string(),
            message: "run failed".to_string(),
        })
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct BarrierExtension {
    name: &'static str,
    log: Log,
    barrier: Arc<Barrier>,
    request_shutdown: bool,
}

impl BarrierExtension {
    fn new(name: &'static str, log: &Log, barrier: Arc<Barrier>, request_shutdown: bool) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            barrier,
            request_shutdown,
        }
    }
}

#[async_trait]
impl Extension for BarrierExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("init:{}", self.name));
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        let _ = self.barrier.wait().await;
        record(&self.log, format!("barrier:{}", self.name));
        if self.request_shutdown {
            scope.request_shutdown();
        }
        scope.cancellation().cancelled().await;
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct ValidatorExtension {
    name: &'static str,
    log: Log,
    reject: bool,
}

impl ValidatorExtension {
    fn accepting(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            reject: false,
        }
    }

    fn rejecting(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            reject: true,
        }
    }
}

fn observe_startup_validation<'a>(
    scope: &'a Scope,
    payload: &'a mut ConfigValidationPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        scope.set_local(&VALIDATED_VERSION, payload.current.version());
        Ok(HookOutcome::Continue)
    })
}

fn startup_rejection() -> ConfigDiagnostic {
    ConfigDiagnostic::new("test_validator", "startup", "rejected", "startup rejected")
}

fn reject_startup_validation<'a>(
    _scope: &'a Scope,
    payload: &'a mut ConfigValidationPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.rejection_reason = Some(startup_rejection());
        Ok(HookOutcome::ShortCircuit)
    })
}

#[async_trait]
impl Extension for ValidatorExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        if self.reject {
            scope
                .hooks()
                .register(&HOOK_CONFIG_VALIDATE, 0, reject_startup_validation)?;
        } else {
            scope
                .hooks()
                .register(&HOOK_CONFIG_VALIDATE, 0, observe_startup_validation)?;
        }
        record(&self.log, format!("init:{}", self.name));
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        scope.cancellation().cancelled().await;
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct ServiceProvider {
    name: &'static str,
    log: Log,
}

fn log_validation(
    log: Log,
) -> impl for<'a> Fn(&'a Scope, &'a mut ConfigValidationPayload) -> BoxFuture<'a, CoreResult<HookOutcome>>
       + Send
       + Sync
       + 'static {
    move |_scope, _payload| {
        record(&log, "validate");
        Box::pin(async { Ok(HookOutcome::Continue) })
    }
}

struct RegistrarExtension {
    name: &'static str,
    log: Log,
    path: ConfigPath,
}

#[async_trait]
impl Extension for RegistrarExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        scope.config_store().declare_restart_required(self.path.clone())?;
        record(&self.log, format!("init:{}", self.name));
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        record(
            &self.log,
            format!("post_init:{}:frozen={}", self.name, scope.config_store().is_startup_frozen()),
        );
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        scope.cancellation().cancelled().await;
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct PostInitDeclarer {
    name: &'static str,
    log: Log,
    path: ConfigPath,
    propagate: bool,
}

#[async_trait]
impl Extension for PostInitDeclarer {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("init:{}", self.name));
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let result = scope.config_store().declare_restart_required(self.path.clone());
        let outcome = match &result {
            Ok(()) => "ok".to_string(),
            Err(CoreError::ConfigStoreStartupClosed { operation }) => format!("closed:{operation}"),
            Err(error) => format!("error:{error}"),
        };
        record(&self.log, format!("post_init:{}:{outcome}", self.name));
        if self.propagate {
            result?;
        }
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        scope.cancellation().cancelled().await;
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct ServiceConsumer {
    name: &'static str,
    log: Log,
}

#[async_trait]
impl Extension for ServiceProvider {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        scope.register_service::<u32>(Arc::new(7))?;
        record(&self.log, format!("init:{}", self.name));
        Ok(())
    }
}

#[async_trait]
impl Extension for ServiceConsumer {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    fn depends_on(&self) -> &[&str] {
        &["provider"]
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let value = scope.require_service::<u32>()?;
        scope.set_local(&CONSUMED_SERVICE, *value);
        record(&self.log, format!("init:{}", self.name));
        Ok(())
    }
}

struct PostInitProbe {
    name: &'static str,
    log: Log,
    required: &'static [&'static str],
    fail: bool,
}

impl PostInitProbe {
    fn new(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            required: &[],
            fail: false,
        }
    }

    fn requires(mut self, required: &'static [&'static str]) -> Self {
        self.required = required;
        self
    }

    fn failing(mut self) -> Self {
        self.fail = true;
        self
    }
}

#[async_trait]
impl Extension for PostInitProbe {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    fn depends_on(&self) -> &[&str] {
        self.required
    }

    async fn init(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("init:{}", self.name));
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let validated = scope.get_local(&VALIDATED_VERSION).unwrap_or(None);
        let service = scope.require_service::<u32>().ok().map(|value| *value);
        let runs = entries(&self.log)
            .iter()
            .filter(|entry| entry.starts_with("run:"))
            .count();
        record(
            &self.log,
            format!("post_init:{}:{validated:?}:{service:?}:{runs}", self.name),
        );
        if self.fail {
            return Err(CoreError::External {
                extension: self.name.to_string(),
                message: "post_init failed".to_string(),
            });
        }
        Ok(())
    }

    async fn run(&self, _scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

#[test]
fn extension_registry_rejects_duplicates_and_replaces_in_order() {
    let log = log();
    let mut registry = ExtensionRegistry::new();
    registry
        .register(Arc::new(ProbeExtension::new("a", "a", &log)))
        .unwrap();
    let duplicate = registry.register(Arc::new(ProbeExtension::new("a", "a", &log)));
    match duplicate {
        Err(CoreError::DuplicateExtension(name)) => assert_eq!(name, "a"),
        other => panic!("expected DuplicateExtension, got {:?}", other.is_ok()),
    }
    registry.replace(Arc::new(ProbeExtension::new("a", "replaced", &log)));
    registry
        .register(Arc::new(ProbeExtension::new("b", "b", &log)))
        .unwrap();
    registry
        .register(Arc::new(ProbeExtension::new("c", "c", &log)))
        .unwrap();

    assert_eq!(
        registry
            .iter()
            .map(|extension| extension.name())
            .collect::<Vec<_>>(),
        vec!["a", "b", "c"]
    );
    assert!(registry.get("a").is_some());
    assert!(registry.get("missing").is_none());
    assert_eq!(registry.iter().count(), 3);
}

#[test]
fn builder_rejects_duplicate_registration() {
    let log = log();
    let builder = builder()
        .register(ProbeExtension::new("dup", "dup", &log))
        .unwrap();
    let duplicate = builder.register(ProbeExtension::new("dup", "dup", &log));
    match duplicate {
        Err(CoreError::DuplicateExtension(name)) => assert_eq!(name, "dup"),
        other => panic!("expected DuplicateExtension, got {:?}", other.is_ok()),
    }
}

#[tokio::test]
async fn builder_merges_registry_and_keeps_deterministic_order() {
    let log = log();
    let mut registry = ExtensionRegistry::new();
    registry
        .register(Arc::new(ProbeExtension::new("registry", "registry", &log)))
        .unwrap();
    let engine = builder()
        .register(ProbeExtension::new("local", "local", &log))
        .unwrap()
        .with_registry(registry)
        .unwrap()
        .build()
        .unwrap();
    let engine = with_backend(engine);

    engine.run_lifecycle().await.unwrap();
    let entries = entries(&log);
    assert_eq!(
        ordered(&entries, "init:"),
        vec!["init:local", "init:registry"]
    );
    assert_eq!(
        ordered(&entries, "shutdown:"),
        vec!["shutdown:registry", "shutdown:local"]
    );
    assert_eq!(ordered(&entries, "run:").len(), 2);
}

#[tokio::test]
async fn builder_replace_overrides_extensions_with_the_same_name() {
    let log = log();
    let engine = builder()
        .register(ProbeExtension::new("target", "original", &log))
        .unwrap()
        .register(ProbeExtension::new("other", "other-original", &log))
        .unwrap()
        .replace(ProbeExtension::new("target", "replacement", &log))
        .replace_arc(Arc::new(ProbeExtension::new(
            "other",
            "other-replacement",
            &log,
        )))
        .build()
        .unwrap();
    let engine = with_backend(engine);

    engine.run_lifecycle().await.unwrap();
    let entries = entries(&log);
    assert_eq!(
        ordered(&entries, "init:"),
        vec!["init:replacement", "init:other-replacement"]
    );
    assert!(!entries.contains(&"init:original".to_string()));
    assert!(!entries.contains(&"init:other-original".to_string()));
}

#[tokio::test]
async fn lifecycle_follows_dependencies_and_after_hints() {
    let log = log();
    let engine = builder()
        .register(
            ProbeExtension::new("c", "c", &log).ordered_after(&["b"]),
        )
        .unwrap()
        .register(ProbeExtension::new("b", "b", &log).requires(&["a"]))
        .unwrap()
        .register(
            ProbeExtension::new("a", "a", &log).ordered_after(&["absent-hint"]),
        )
        .unwrap()
        .build()
        .unwrap();
    let engine = with_backend(engine);

    engine.run_lifecycle().await.unwrap();
    let entries = entries(&log);
    assert_eq!(ordered(&entries, "init:"), vec!["init:a", "init:b", "init:c"]);
    assert_eq!(
        ordered(&entries, "shutdown:"),
        vec!["shutdown:c", "shutdown:b", "shutdown:a"]
    );
    assert_eq!(ordered(&entries, "run:").len(), 3);
}

#[test]
fn build_rejects_missing_hard_dependency() {
    let log = log();
    let result = builder()
        .register(ProbeExtension::new("needy", "needy", &log).requires(&["ghost"]))
        .unwrap()
        .build();
    match result {
        Err(CoreError::MissingDependency {
            extension,
            dependency,
        }) => {
            assert_eq!(extension, "needy");
            assert_eq!(dependency, "ghost");
        }
        Err(other) => panic!("expected MissingDependency, got {other}"),
        Ok(_) => panic!("missing hard dependency was accepted"),
    }
}

#[test]
fn build_rejects_dependency_cycles() {
    let log = log();

    let hard = builder()
        .register(ProbeExtension::new("x", "x", &log).requires(&["y"]))
        .unwrap()
        .register(ProbeExtension::new("y", "y", &log).requires(&["x"]))
        .unwrap()
        .build();
    match hard {
        Err(CoreError::DependencyCycle(names)) => {
            assert!(names.contains(&"x".to_string()));
            assert!(names.contains(&"y".to_string()));
        }
        Err(other) => panic!("expected DependencyCycle, got {other}"),
        Ok(_) => panic!("hard dependency cycle was accepted"),
    }

    let soft = builder()
        .register(ProbeExtension::new("p", "p", &log).ordered_after(&["q"]))
        .unwrap()
        .register(ProbeExtension::new("q", "q", &log).ordered_after(&["p"]))
        .unwrap()
        .build();
    assert!(matches!(soft, Err(CoreError::DependencyCycle(_))));

    let mixed = builder()
        .register(ProbeExtension::new("m", "m", &log).requires(&["n"]))
        .unwrap()
        .register(ProbeExtension::new("n", "n", &log).ordered_after(&["m"]))
        .unwrap()
        .build();
    assert!(matches!(mixed, Err(CoreError::DependencyCycle(_))));
}

#[tokio::test]
async fn init_failure_rolls_back_initialized_extensions_in_reverse_order() {
    let log = log();
    let engine = builder()
        .register(ProbeExtension::new("a", "a", &log))
        .unwrap()
        .register(ProbeExtension::new("b", "b", &log))
        .unwrap()
        .register(ProbeExtension::new("c", "c", &log).failing_init())
        .unwrap()
        .build()
        .unwrap();
    let engine = with_backend(engine);

    assert!(engine.init().await.is_err());
    assert_eq!(
        entries(&log),
        vec!["init:a", "init:b", "init:c", "shutdown:b", "shutdown:a"]
    );
    assert!(engine.root_scope().cancellation().is_cancelled());

    match engine.run().await {
        Err(CoreError::InvalidLifecycleState { expected, actual }) => {
            assert_eq!(expected, "Initialized");
            assert_eq!(actual, "ShutDown");
        }
        other => panic!("expected InvalidLifecycleState, got {:?}", other.is_ok()),
    }
}

#[tokio::test]
async fn startup_validation_runs_after_all_inits() {
    let log = log();
    let mut config = ConfigDocument::new();
    config.insert("startup".to_string(), serde_json::json!({ "ok": true }));
    let engine = builder()
        .register(ProbeExtension::new("worker", "worker", &log))
        .unwrap()
        .register(ValidatorExtension::accepting("validator", &log))
        .unwrap()
        .with_initial_config(config)
        .build()
        .unwrap();
    let engine = with_backend(engine);

    engine.init().await.unwrap();
    assert_eq!(entries(&log), vec!["init:worker", "init:validator"]);
    let root = engine.root_scope();
    assert_eq!(root.get_local(&VALIDATED_VERSION).unwrap(), Some(1));
    assert_eq!(root.config().raw_section("startup"), Some(&serde_json::json!({ "ok": true })));
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn startup_validation_rejection_rolls_back_every_extension() {
    let log = log();
    let engine = builder()
        .register(ProbeExtension::new("first", "first", &log))
        .unwrap()
        .register(ValidatorExtension::rejecting("validator", &log))
        .unwrap()
        .build()
        .unwrap();
    let engine = with_backend(engine);

    let error = engine.init().await.unwrap_err();
    match error {
        CoreError::ConfigReloadRejected { reason } => assert_eq!(reason, startup_rejection()),
        other => panic!("expected ConfigReloadRejected, got {other}"),
    }
    assert_eq!(
        entries(&log),
        vec![
            "init:first",
            "init:validator",
            "shutdown:validator",
            "shutdown:first"
        ]
    );
    assert!(engine.root_scope().cancellation().is_cancelled());
}

#[tokio::test]
async fn startup_freezes_registry_after_validation_before_post_init() {
    let log = log();
    let declared = ConfigPath::new(["server", "port"]).unwrap();
    let (carrier, authority_slot) = ConfigSourceCarrier::new("source", &log);
    let engine = builder()
        .register(RegistrarExtension {
            name: "registrar",
            log: Arc::clone(&log),
            path: declared.clone(),
        })
        .unwrap()
        .register(PostInitDeclarer {
            name: "declarer",
            log: Arc::clone(&log),
            path: ConfigPath::new(["late"]).unwrap(),
            propagate: false,
        })
        .unwrap()
        .register(carrier)
        .unwrap()
        .with_config_source_coordinator("source")
        .build()
        .unwrap();
    let engine = with_backend(engine);
    engine
        .root_scope()
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 0, log_validation(Arc::clone(&log)))
        .unwrap();

    engine.init().await.unwrap();
    let root = engine.root_scope();
    assert!(root.config_store().is_startup_frozen());
    assert_eq!(root.config_store().restart_required_paths(), vec![declared.clone()]);

    let entries = entries(&log);
    let last_init = entries.iter().rposition(|entry| entry.starts_with("init:")).unwrap();
    let validated = entries.iter().position(|entry| entry == "validate").unwrap();
    let first_post = entries.iter().position(|entry| entry.starts_with("post_init:")).unwrap();
    assert!(last_init < validated, "validation must run after every init: {entries:?}");
    assert!(validated < first_post, "validation must run before post_init: {entries:?}");
    assert!(entries.contains(&"post_init:declarer:closed:declare_restart_required".to_string()));
    assert_eq!(
        root.config_store().restart_required_paths(),
        vec![declared.clone()],
        "the rejected post-init declaration leaves the frozen registry unchanged"
    );

    let authority = authority_slot
        .lock()
        .expect("authority slot poisoned")
        .clone()
        .expect("selected coordinator received the source authority");
    assert!(root.service::<ConfigSourceAuthority>().is_none(), "authority stays private");
    let mut desired = ConfigDocument::new();
    desired.insert("server".to_string(), serde_json::json!({ "port": 2 }));
    let outcome = authority.propose_reload(&root, desired).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.pending_paths, vec![declared]);
    engine.shutdown().await.unwrap();
}

#[test]
fn build_rejects_invalid_config_source_coordinator_selection() {
    let log = log();
    let missing = builder()
        .register(ProbeExtension::new("probe", "probe", &log))
        .unwrap()
        .with_config_source_coordinator("ghost")
        .build();
    match missing {
        Err(CoreError::ExtensionNotFound(name)) => assert_eq!(name, "ghost"),
        Err(other) => panic!("expected ExtensionNotFound, got {other}"),
        Ok(_) => panic!("missing coordinator target was accepted"),
    }

    let duplicate = builder()
        .register(ProbeExtension::new("probe", "probe", &log))
        .unwrap()
        .with_config_source_coordinator("probe")
        .with_config_source_coordinator("probe")
        .build();
    assert!(matches!(duplicate, Err(CoreError::Config(_))));

    let unsupported = builder()
        .register(ProbeExtension::new("probe", "probe", &log))
        .unwrap()
        .with_config_source_coordinator("probe")
        .build();
    assert!(matches!(unsupported, Err(CoreError::Config(_))));
    assert!(entries(&log).is_empty(), "failed construction never runs init");
}

#[tokio::test]
async fn engine_builder_binds_source_authority_privately_before_init() {
    let log = log();
    let declared = ConfigPath::new(["restart"]).unwrap();
    let (carrier, authority_slot) = ConfigSourceCarrier::new("source", &log);
    let carrier = carrier.declaring(declared.clone());
    let engine = builder()
        .register(carrier)
        .unwrap()
        .with_config_source_coordinator("source")
        .build()
        .unwrap();
    let engine = with_backend(engine);
    let root = engine.root_scope();
    assert_eq!(entries(&log), vec!["bind:source"], "binding occurs during build before init");
    assert!(root.service::<ConfigSourceAuthority>().is_none(), "authority is never a service");

    engine.init().await.unwrap();
    let sequence = entries(&log);
    assert_eq!(
        ordered(&sequence, "init:"),
        vec!["init:source:bound:true"],
        "bind precedes init"
    );
    assert!(root.service::<ConfigSourceAuthority>().is_none());

    let authority = authority_slot
        .lock()
        .expect("authority slot poisoned")
        .clone()
        .expect("coordinator received the bound authority");
    let mut desired = ConfigDocument::new();
    desired.insert("restart".to_string(), serde_json::json!(2));
    desired.insert("hot".to_string(), serde_json::json!(1));
    let outcome = authority.propose_reload(&root, desired).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.pending_paths, vec![declared]);
    assert_eq!(root.config().raw_section("hot"), Some(&serde_json::json!(1)));
    assert_eq!(root.config().raw_section("restart"), None);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn no_coordinator_selection_grants_no_source_authority() {
    let log = log();
    let (carrier, authority_slot) = ConfigSourceCarrier::new("source", &log);
    let engine = builder().register(carrier).unwrap().build().unwrap();
    let engine = with_backend(engine);
    let root = engine.root_scope();
    assert!(root.service::<ConfigSourceAuthority>().is_none());
    engine.init().await.unwrap();
    assert!(
        authority_slot.lock().expect("authority slot poisoned").is_none(),
        "unselected extension receives no authority"
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_startup_validation_leaves_registry_unfrozen() {
    let log = log();
    let declared = ConfigPath::new(["server", "port"]).unwrap();
    let (carrier, authority_slot) = ConfigSourceCarrier::new("source", &log);
    let engine = builder()
        .register(RegistrarExtension {
            name: "registrar",
            log: Arc::clone(&log),
            path: declared.clone(),
        })
        .unwrap()
        .register(ValidatorExtension::rejecting("validator", &log))
        .unwrap()
        .register(carrier)
        .unwrap()
        .with_config_source_coordinator("source")
        .build()
        .unwrap();
    let engine = with_backend(engine);

    let error = engine.init().await.unwrap_err();
    match error {
        CoreError::ConfigReloadRejected { reason } => assert_eq!(reason, startup_rejection()),
        other => panic!("expected ConfigReloadRejected, got {other}"),
    }
    let root = engine.root_scope();
    assert!(!root.config_store().is_startup_frozen());
    assert_eq!(root.config_store().restart_required_paths(), vec![declared]);
    let authority = authority_slot
        .lock()
        .expect("authority slot poisoned")
        .clone()
        .expect("selected coordinator received the source authority");
    assert!(matches!(
        authority.propose_reload(&root, ConfigDocument::new()).await.unwrap_err(),
        CoreError::ConfigStoreNotReady
    ));
    match engine.run().await {
        Err(CoreError::InvalidLifecycleState { expected, actual }) => {
            assert_eq!(expected, "Initialized");
            assert_eq!(actual, "ShutDown");
        }
        other => panic!("expected InvalidLifecycleState, got {:?}", other.is_ok()),
    }
}

#[tokio::test]
async fn engine_freezes_empty_registry_and_allows_reload() {
    let log = log();
    let (carrier, authority_slot) = ConfigSourceCarrier::new("source", &log);
    let engine = builder()
        .register(ProbeExtension::new("solo", "solo", &log))
        .unwrap()
        .register(carrier)
        .unwrap()
        .with_config_source_coordinator("source")
        .build()
        .unwrap();
    let engine = with_backend(engine);

    engine.init().await.unwrap();
    let root = engine.root_scope();
    assert!(root.config_store().is_startup_frozen());
    assert!(root.config_store().restart_required_paths().is_empty());
    let authority = authority_slot
        .lock()
        .expect("authority slot poisoned")
        .clone()
        .expect("selected coordinator received the source authority");
    let mut desired = ConfigDocument::new();
    desired.insert("value".to_string(), serde_json::json!(1));
    let outcome = authority.propose_reload(&root, desired).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn post_init_declaration_failure_rolls_back_after_freeze() {
    let log = log();
    let engine = builder()
        .register(ProbeExtension::new("first", "first", &log))
        .unwrap()
        .register(PostInitDeclarer {
            name: "declarer",
            log: Arc::clone(&log),
            path: ConfigPath::new(["late"]).unwrap(),
            propagate: true,
        })
        .unwrap()
        .build()
        .unwrap();
    let engine = with_backend(engine);

    let error = engine.init().await.unwrap_err();
    match error {
        CoreError::ConfigStoreStartupClosed { operation } => {
            assert_eq!(operation, "declare_restart_required")
        }
        other => panic!("expected ConfigStoreStartupClosed, got {other}"),
    }
    assert!(engine.root_scope().config_store().is_startup_frozen());
    assert!(engine.root_scope().config_store().restart_required_paths().is_empty());
    assert_eq!(
        entries(&log),
        vec![
            "init:first",
            "init:declarer",
            "post_init:declarer:closed:declare_restart_required",
            "shutdown:declarer",
            "shutdown:first",
        ]
    );
    match engine.run().await {
        Err(CoreError::InvalidLifecycleState { expected, actual }) => {
            assert_eq!(expected, "Initialized");
            assert_eq!(actual, "ShutDown");
        }
        other => panic!("expected InvalidLifecycleState, got {:?}", other.is_ok()),
    }
}

#[tokio::test]
async fn post_init_runs_after_all_inits_and_startup_validation_in_topological_order() {
    let log = log();
    let engine = builder()
        .register(PostInitProbe::new("consumer", &log).requires(&["provider", "validator"]))
        .unwrap()
        .register(PostInitProbe::new("observer", &log).requires(&["consumer"]))
        .unwrap()
        .register(ServiceProvider {
            name: "provider",
            log: Arc::clone(&log),
        })
        .unwrap()
        .register(ValidatorExtension::accepting("validator", &log))
        .unwrap()
        .build()
        .unwrap();
    let engine = with_backend(engine);

    engine.init().await.unwrap();
    assert_eq!(
        entries(&log),
        vec![
            "init:provider",
            "init:validator",
            "init:consumer",
            "init:observer",
            "post_init:consumer:Some(1):Some(7):0",
            "post_init:observer:Some(1):Some(7):0",
        ]
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn post_init_success_completes_before_any_run_starts() {
    let log = log();
    let engine = builder()
        .register(PostInitProbe::new("beta", &log).requires(&["alpha"]))
        .unwrap()
        .register(PostInitProbe::new("alpha", &log))
        .unwrap()
        .build()
        .unwrap();
    let engine = with_backend(engine);

    engine.run_lifecycle().await.unwrap();
    let entries = entries(&log);
    assert_eq!(
        ordered(&entries, "init:"),
        vec!["init:alpha", "init:beta"]
    );
    assert_eq!(
        ordered(&entries, "post_init:"),
        vec![
            "post_init:alpha:None:None:0",
            "post_init:beta:None:None:0",
        ]
    );
    assert_eq!(ordered(&entries, "run:").len(), 2);
    assert_eq!(
        ordered(&entries, "shutdown:"),
        vec!["shutdown:beta", "shutdown:alpha"]
    );
    let last_post_init = entries
        .iter()
        .rposition(|entry| entry.starts_with("post_init:"))
        .unwrap();
    let first_run = entries
        .iter()
        .position(|entry| entry.starts_with("run:"))
        .unwrap();
    assert!(
        last_post_init < first_run,
        "post_init must complete before any run starts: {entries:?}"
    );
}

#[tokio::test]
async fn post_init_failure_rolls_back_cancels_root_and_prevents_run() {
    let log = log();
    let engine = builder()
        .register(PostInitProbe::new("first", &log))
        .unwrap()
        .register(
            PostInitProbe::new("boom", &log)
                .requires(&["first"])
                .failing(),
        )
        .unwrap()
        .register(ValidatorExtension::accepting("validator", &log))
        .unwrap()
        .build()
        .unwrap();
    let engine = with_backend(engine);

    let error = engine.init().await.unwrap_err();
    match error {
        CoreError::External {
            extension,
            message,
        } => {
            assert_eq!(extension, "boom");
            assert_eq!(message, "post_init failed");
        }
        other => panic!("expected External, got {other}"),
    }
    assert!(engine.root_scope().cancellation().is_cancelled());
    assert_eq!(
        entries(&log),
        vec![
            "init:first",
            "init:boom",
            "init:validator",
            "post_init:first:Some(1):None:0",
            "post_init:boom:Some(1):None:0",
            "shutdown:validator",
            "shutdown:boom",
            "shutdown:first",
        ]
    );

    match engine.run().await {
        Err(CoreError::InvalidLifecycleState { expected, actual }) => {
            assert_eq!(expected, "Initialized");
            assert_eq!(actual, "ShutDown");
        }
        other => panic!("expected InvalidLifecycleState, got {:?}", other.is_ok()),
    }
    let before_shutdown = entries(&log);
    assert!(!before_shutdown.iter().any(|entry| entry.starts_with("run:")));

    engine.shutdown().await.unwrap();
    assert_eq!(entries(&log), before_shutdown);
}

#[tokio::test]
async fn run_is_concurrent_and_shutdown_is_guaranteed() {
    let log = log();
    let barrier = Arc::new(Barrier::new(2));
    let engine = builder()
        .register(BarrierExtension::new(
            "left",
            &log,
            Arc::clone(&barrier),
            false,
        ))
        .unwrap()
        .register(BarrierExtension::new("right", &log, barrier, true))
        .unwrap()
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let engine = with_backend(engine);

    engine.run_lifecycle().await.unwrap();
    let entries = entries(&log);
    assert_eq!(
        ordered(&entries, "barrier:").len(),
        2,
        "both extensions must be running concurrently: {entries:?}"
    );
    assert_eq!(
        ordered(&entries, "shutdown:"),
        vec!["shutdown:right", "shutdown:left"]
    );
    assert!(engine.root_scope().cancellation().is_cancelled());
}

#[tokio::test]
async fn run_failure_cancels_root_and_still_shuts_down() {
    let log = log();
    let engine = builder()
        .register(WaitingExtension::new("waiter", &log))
        .unwrap()
        .register(FailingRunExtension::new("crasher", &log))
        .unwrap()
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let engine = with_backend(engine);

    engine.init().await.unwrap();
    let error = engine.run().await.unwrap_err();
    match error {
        CoreError::External { extension, message } => {
            assert_eq!(extension, "crasher");
            assert!(message.contains("run failed"));
        }
        other => panic!("expected External, got {other}"),
    }
    assert!(engine.root_scope().cancellation().is_cancelled());
    let entries = entries(&log);
    assert!(entries.contains(&"run:waiter".to_string()));
    assert!(entries.contains(&"run:crasher".to_string()));
    assert_eq!(
        ordered(&entries, "shutdown:"),
        vec!["shutdown:crasher", "shutdown:waiter"]
    );
}

#[tokio::test]
async fn lifecycle_transitions_are_strictly_checked() {
    let log = log();
    let engine = builder()
        .register(ProbeExtension::new("only", "only", &log))
        .unwrap()
        .build()
        .unwrap();
    let engine = with_backend(engine);

    match engine.run().await {
        Err(CoreError::InvalidLifecycleState { expected, actual }) => {
            assert_eq!(expected, "Initialized");
            assert_eq!(actual, "Created");
        }
        other => panic!("expected InvalidLifecycleState, got {:?}", other.is_ok()),
    }
    engine.init().await.unwrap();
    match engine.init().await {
        Err(CoreError::InvalidLifecycleState { expected, actual }) => {
            assert_eq!(expected, "Created");
            assert_eq!(actual, "Initialized");
        }
        other => panic!("expected InvalidLifecycleState, got {:?}", other.is_ok()),
    }
    engine.run().await.unwrap();
    match engine.run().await {
        Err(CoreError::InvalidLifecycleState { expected, actual }) => {
            assert_eq!(expected, "Initialized");
            assert_eq!(actual, "ShutDown");
        }
        other => panic!("expected InvalidLifecycleState, got {:?}", other.is_ok()),
    }
    engine.shutdown().await.unwrap();
    match engine.init().await {
        Err(CoreError::InvalidLifecycleState { expected, actual }) => {
            assert_eq!(expected, "Created");
            assert_eq!(actual, "ShutDown");
        }
        other => panic!("expected InvalidLifecycleState, got {:?}", other.is_ok()),
    }
}

#[tokio::test]
async fn run_lifecycle_runs_init_run_shutdown() {
    let log = log();
    let engine = builder()
        .register(ProbeExtension::new("solo", "solo", &log))
        .unwrap()
        .build()
        .unwrap();
    let engine = with_backend(engine);

    engine.run_lifecycle().await.unwrap();
    assert_eq!(entries(&log), vec!["init:solo", "run:solo", "shutdown:solo"]);
}

#[tokio::test]
async fn dependent_init_sees_services_registered_by_dependency() {
    let log = log();
    let engine = builder()
        .register(ServiceConsumer {
            name: "consumer",
            log: Arc::clone(&log),
        })
        .unwrap()
        .register(ServiceProvider {
            name: "provider",
            log: Arc::clone(&log),
        })
        .unwrap()
        .build()
        .unwrap();
    let engine = with_backend(engine);

    engine.init().await.unwrap();
    let root = engine.root_scope();
    assert_eq!(*root.require_service::<u32>().unwrap(), 7);
    assert_eq!(root.get_local(&CONSUMED_SERVICE).unwrap(), Some(7));
    assert_eq!(entries(&log), vec!["init:provider", "init:consumer"]);
    engine.shutdown().await.unwrap();
}
