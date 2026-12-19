//! Focused integration coverage for `CFG-API-10`, `CQC-API-04`, and `CFG-ACC-15`.

use async_trait::async_trait;
use rcode_config_contract::{
    ConfigEditor, ConfigLayer, ConfigOverrides, LowerConfig, OverrideOp, SaveOutcome, SaveWarning,
};
use rcode_config_loader::PresetDefaults;
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, ConfigDocument, ConfigPath, ConfigReloadStatus,
    ConfigReloader, ConfigValidationPayload, CoreResult, Engine, EngineBuilder, Extension,
    HookOutcome, InMemoryCheckpointBackend, Scope, ScopeFilter, SourceContext,
    HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::{operation_message_kinds, topics, ActivityStatus, OperationSource};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::timeout;

const AFTER_LOADER: &[&str] = &["config_loader"];

#[derive(Clone, Debug, PartialEq)]
struct LowerObservation {
    toml_hidden: Option<Value>,
    toml_lower: Option<Value>,
    toml_command: Option<Value>,
    preset_only: Option<Value>,
    preset_null: Option<Value>,
    missing: Option<Value>,
    merged_hidden: Option<Value>,
}

fn read_lower_layer(
    lower: &LowerConfig,
    layer: ConfigLayer,
    segments: &[&str],
) -> Option<Value> {
    lower.layer(layer, &path(segments)).cloned()
}

fn observe_lower(lower: &LowerConfig) -> LowerObservation {
    LowerObservation {
        toml_hidden: read_lower_layer(lower, ConfigLayer::Toml, &["demo", "hidden"]),
        toml_lower: read_lower_layer(lower, ConfigLayer::Toml, &["demo", "lower"]),
        toml_command: read_lower_layer(lower, ConfigLayer::Toml, &["demo", "command"]),
        preset_only: read_lower_layer(lower, ConfigLayer::PresetDefaults, &["demo", "preset_only"]),
        preset_null: read_lower_layer(lower, ConfigLayer::PresetDefaults, &["demo", "preset_null"]),
        missing: lower
            .merged(&path(&["demo", "missing"]))
            .map(|(value, _)| value.clone()),
        merged_hidden: lower
            .merged(&path(&["demo", "hidden"]))
            .map(|(value, _)| value.clone()),
    }
}

struct OverrideSource {
    name: &'static str,
    initial_ops: Mutex<Option<Vec<OverrideOp>>>,
    reload_ops: Mutex<Option<Vec<OverrideOp>>>,
    restart_paths: Vec<ConfigPath>,
    preparations: AtomicUsize,
    lower_observations: Mutex<Vec<LowerObservation>>,
    handle: Mutex<Option<ConfigOverrides>>,
}

impl OverrideSource {
    fn new(
        name: &'static str,
        initial_ops: Option<Vec<OverrideOp>>,
        restart_paths: Vec<ConfigPath>,
    ) -> Arc<Self> {
        Arc::new(Self {
            name,
            initial_ops: Mutex::new(initial_ops),
            reload_ops: Mutex::new(None),
            restart_paths,
            preparations: AtomicUsize::new(0),
            lower_observations: Mutex::new(Vec::new()),
            handle: Mutex::new(None),
        })
    }

    fn handle(&self) -> ConfigOverrides {
        self.handle
            .lock()
            .expect("override handle lock")
            .as_ref()
            .expect("source preparation acquired the runtime handle")
            .clone()
    }

    fn set_reload_ops(&self, ops: Vec<OverrideOp>) {
        *self.reload_ops.lock().expect("reload operations lock") = Some(ops);
    }

    fn preparation_count(&self) -> usize {
        self.preparations.load(Ordering::SeqCst)
    }

    fn lower_observations(&self) -> Vec<LowerObservation> {
        self.lower_observations
            .lock()
            .expect("lower observation lock")
            .clone()
    }
}


#[async_trait]
impl Extension for OverrideSource {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn prepare_sources(&self, ctx: &mut SourceContext<'_>) -> CoreResult<()> {
        let pass = self.preparations.fetch_add(1, Ordering::SeqCst);
        let lower = LowerConfig::for_source(ctx).expect("loader lower view is available");
        self.lower_observations
            .lock()
            .expect("lower observation lock")
            .push(observe_lower(&lower));
        tokio::task::yield_now().await;
        let handle = ConfigOverrides::for_source(ctx)?;
        *self.handle.lock().expect("override handle lock") = Some(handle);

        let ops = if pass == 0 {
            self.initial_ops.lock().expect("initial operations lock").take()
        } else {
            self.reload_ops.lock().expect("reload operations lock").take()
        };
        if let Some(ops) = ops {
            ConfigOverrides::stage(ctx, ops);
        }
        Ok(())
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        for path in &self.restart_paths {
            scope.config_store().declare_restart_required(path.clone())?;
        }
        Ok(())
    }
}

struct TestSupport {
    observation: Option<(Vec<&'static str>, Arc<Mutex<Option<Value>>>)>,
    early_write: Option<(Arc<OverrideSource>, Arc<AtomicBool>)>,
    lower_observation: Option<Arc<Mutex<Option<LowerObservation>>>>,
}

impl TestSupport {
    fn new() -> Self {
        Self {
            observation: None,
            early_write: None,
            lower_observation: None,
        }
    }
}

#[async_trait]
impl Extension for TestSupport {
    fn name(&self) -> &str {
        "override_integration_support"
    }

    fn after(&self) -> &[&str] {
        AFTER_LOADER
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        if let Some((path, observed)) = &self.observation {
            *observed.lock().expect("startup observation lock") = read_path(scope, path);
        }
        if let Some((source, rejected)) = &self.early_write {
            let result = source
                .handle()
                .set(path(&["demo", "before_freeze"]), json!(true))
                .await;
            rejected.store(result.is_err(), Ordering::SeqCst);
        }
        if let Some(observed) = &self.lower_observation {
            let lower = LowerConfig::current(scope).expect("loader lower view is available");
            *observed.lock().expect("current lower observation lock") =
                Some(observe_lower(&lower));
        }

        let backend: Arc<dyn CheckpointBackend> = Arc::new(InMemoryCheckpointBackend::new());
        scope.register_service::<dyn CheckpointBackend>(backend)?;
        Ok(())
    }
}

struct GateValidator {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl Extension for GateValidator {
    fn name(&self) -> &str {
        "override_transaction_gate"
    }

    fn after(&self) -> &[&str] {
        AFTER_LOADER
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let entered = Arc::clone(&self.entered);
        let release = Arc::clone(&self.release);
        scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload: &mut ConfigValidationPayload| {
            let should_block = payload
                .candidate
                .raw_section("demo")
                .and_then(|section| section.get("blocked"))
                .and_then(Value::as_bool)
                == Some(true);
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            Box::pin(async move {
                if should_block {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(HookOutcome::Continue)
            })
        })?;
        Ok(())
    }
}

struct RejectingValidator;

#[async_trait]
impl Extension for RejectingValidator {
    fn name(&self) -> &str {
        "override_rejecting_validator"
    }

    fn after(&self) -> &[&str] {
        AFTER_LOADER
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        scope.hooks().register(
            &HOOK_CONFIG_VALIDATE,
            0,
            move |_scope, payload: &mut ConfigValidationPayload| {
                Box::pin(async move {
                    let reject = payload
                        .candidate
                        .raw_section("demo")
                        .and_then(|section| section.get("reject"))
                        .and_then(Value::as_bool)
                        == Some(true);
                    if reject {
                        payload.rejection_reason =
                            Some("reload rejected by override integration validator".to_string());
                        Ok(HookOutcome::ShortCircuit)
                    } else {
                        Ok(HookOutcome::Continue)
                    }
                })
            },
        )?;
        Ok(())
    }
}

fn path(segments: &[&str]) -> ConfigPath {
    ConfigPath::new(segments.iter().copied()).expect("valid test configuration path")
}

fn set(segments: &[&str], value: Value) -> OverrideOp {
    OverrideOp::Set(path(segments), value)
}

fn read_path(scope: &Scope, segments: &[&str]) -> Option<Value> {
    let (first, rest) = segments.split_first()?;
    let snapshot = scope.config();
    let mut value = snapshot.document().get(*first)?;
    for segment in rest {
        value = value.get(*segment)?;
    }
    Some(value.clone())
}

fn write_config(directory: &Path, contents: &str) -> std::path::PathBuf {
    let path = directory.join("config.toml");
    std::fs::write(&path, contents).expect("write isolated test configuration");
    path
}

fn build_engine(
    config_path: &Path,
    sources: Vec<Arc<OverrideSource>>,
    support: TestSupport,
    extras: Vec<Arc<dyn Extension>>,
) -> Engine {
    let mut config = ConfigDocument::new();
    config.insert(
        "config_loader".to_string(),
        json!({
            "path": config_path.to_string_lossy(),
            "watch_enabled": false
        }),
    );

    let mut builder = EngineBuilder::new()
        .with_initial_config(config)
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless);
    for source in sources {
        builder = builder
            .register_arc(source)
            .expect("register source extension");
    }
    builder = builder
        .register_arc(rcode_config_loader::create_extension().expect("config loader factory"))
        .expect("register config loader");
    for extension in extras {
        builder = builder
            .register_arc(extension)
            .expect("register test extension");
    }
    builder
        .register(support)
        .expect("register test support")
        .build()
        .expect("build isolated test engine")
}

#[tokio::test]
async fn async_startup_sources_install_before_freeze_and_empty_sources_get_runtime_handles() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let config_path = write_config(directory.path(), "[demo]\nlower = 1\n");
    let prepared = OverrideSource::new(
        "prepared_owner",
        Some(vec![set(&["demo", "prepared"], json!("startup"))]),
        Vec::new(),
    );
    let empty = OverrideSource::new("empty_owner", None, Vec::new());
    let observed = Arc::new(Mutex::new(None));
    let rejected_early_write = Arc::new(AtomicBool::new(false));
    let mut support = TestSupport::new();
    support.observation = Some((vec!["demo", "prepared"], Arc::clone(&observed)));
    support.early_write = Some((Arc::clone(&empty), Arc::clone(&rejected_early_write)));

    let engine = build_engine(
        &config_path,
        vec![Arc::clone(&prepared), Arc::clone(&empty)],
        support,
        Vec::new(),
    );
    engine.init().await.expect("initialize with prepared source batch");

    let scope = engine.root_scope();
    assert_eq!(
        *observed.lock().expect("startup observation lock"),
        Some(json!("startup"))
    );
    assert_eq!(scope.config().version(), 1);
    assert!(rejected_early_write.load(Ordering::SeqCst));
    assert_eq!(read_path(&scope, &["demo", "before_freeze"]), None);
    assert_eq!(empty.preparation_count(), 1);

    let outcome = empty
        .handle()
        .set(path(&["demo", "deferred"]), json!(7))
        .await
        .expect("runtime handle becomes available after startup freeze");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(read_path(&scope, &["demo", "deferred"]), Some(json!(7)));
    assert_eq!(empty.preparation_count(), 1);

    engine.shutdown().await.expect("shutdown engine");
}

#[tokio::test]
async fn writers_and_init_observe_raw_lower_layers_and_masked_commands_stay_unexecuted() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let command_marker = directory.path().join("command-ran");
    let raw_command = format!(
        "!echo should-not-run > \"{}\"",
        command_marker.to_string_lossy()
    );
    let config_path = write_config(
        directory.path(),
        &format!(
            "[demo]\nhidden = \"toml-hidden\"\nlower = 1\ncommand = {:?}\n",
            raw_command
        ),
    );
    let owner = OverrideSource::new(
        "lower_view_owner",
        Some(vec![
            set(&["demo", "hidden"], json!("extension-hidden")),
            set(&["demo", "command"], json!("safe-literal")),
        ]),
        Vec::new(),
    );
    let startup_observation = Arc::new(Mutex::new(None));
    let mut support = TestSupport::new();
    support.lower_observation = Some(Arc::clone(&startup_observation));
    let engine = build_engine(
        &config_path,
        vec![Arc::clone(&owner)],
        support,
        Vec::new(),
    );
    let mut defaults = ConfigDocument::new();
    defaults.insert(
        "demo".to_string(),
        json!({"preset_only": "preset", "preset_null": null}),
    );
    engine
        .root_scope()
        .register_service::<PresetDefaults>(Arc::new(PresetDefaults::new(defaults)))
        .expect("register preset defaults");

    engine.init().await.expect("initialize extensions");
    let scope = engine.root_scope();
    let expected = LowerObservation {
        toml_hidden: Some(json!("toml-hidden")),
        toml_lower: Some(json!(1)),
        toml_command: Some(json!(raw_command)),
        preset_only: Some(json!("preset")),
        preset_null: Some(Value::Null),
        missing: None,
        merged_hidden: Some(json!("toml-hidden")),
    };
    assert_eq!(owner.lower_observations(), vec![expected.clone()]);
    assert_eq!(
        *startup_observation
            .lock()
            .expect("current lower observation lock"),
        Some(expected)
    );
    assert_eq!(
        read_path(&scope, &["demo", "hidden"]),
        Some(json!("extension-hidden"))
    );
    assert_eq!(
        read_path(&scope, &["demo", "command"]),
        Some(json!("safe-literal"))
    );
    assert!(!command_marker.exists());

    engine.shutdown().await.expect("shutdown engine");
}
#[tokio::test]
async fn startup_owner_override_cannot_replace_a_config_loader_selector_prefix() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let config_path = write_config(directory.path(), "[demo]\nsource = \"file\"\n");
    let alternate_config_path = directory.path().join("owner-config.toml");
    std::fs::write(&alternate_config_path, "[demo]\nsource = \"owner\"\n")
        .expect("write alternate owner-selected config");
    let owner = OverrideSource::new(
        "selector_prefix_owner",
        Some(vec![set(
            &["config_loader"],
            json!({
                "path": alternate_config_path.to_string_lossy(),
                "env_prefix": "OWNER__",
                "watch_enabled": false
            }),
        )]),
        Vec::new(),
    );
    let engine = build_engine(
        &config_path,
        vec![Arc::clone(&owner)],
        TestSupport::new(),
        Vec::new(),
    );
    let scope = engine.root_scope();

    assert!(
        engine.init().await.is_err(),
        "a startup owner override of the config_loader selector prefix must be rejected"
    );
    assert_eq!(owner.preparation_count(), 1);
    assert_eq!(
        read_path(&scope, &["config_loader", "path"]),
        Some(json!(config_path.to_string_lossy().into_owned()))
    );
}


#[tokio::test]
async fn runtime_batches_are_atomic_and_preserve_pending_and_owner_scoped_clear() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let config_path = write_config(
        directory.path(),
        "[demo]\nowned = \"file-owned\"\nremove_me = \"file-remove\"\nkeep = \"file-keep\"\nscalar = 9\nrestart = \"active\"\nother = \"file-other\"\n",
    );
    let restart_path = path(&["demo", "restart"]);
    let owner = OverrideSource::new(
        "runtime_owner",
        Some(vec![
            set(&["demo", "owned"], json!("extension-owned")),
            set(&["demo", "remove_me"], json!("extension-remove")),
            set(&["demo", "keep"], json!("extension-keep")),
            set(&["demo", "owned_scalar"], json!(5)),
            set(&["demo", "restart"], json!("active")),
        ]),
        vec![restart_path.clone()],
    );
    let other = OverrideSource::new(
        "other_owner",
        Some(vec![set(&["demo", "other"], json!("other-extension"))]),
        Vec::new(),
    );
    let engine = build_engine(
        &config_path,
        vec![Arc::clone(&owner), Arc::clone(&other)],
        TestSupport::new(),
        Vec::new(),
    );
    engine.init().await.expect("initialize extensions");
    let scope = engine.root_scope();
    let handle = owner.handle();
    let editor = scope
        .require_service::<dyn ConfigEditor>()
        .expect("root config editor service");


    handle
        .set(path(&["demo", "branch", "leaf"]), json!(1))
        .await
        .expect("set creates missing object parents");
    assert_eq!(read_path(&scope, &["demo", "branch", "leaf"]), Some(json!(1)));
    handle
        .remove(path(&["demo", "branch", "leaf"]))
        .await
        .expect("remove staged leaf");
    assert_eq!(read_path(&scope, &["demo", "branch"]), None);

    handle
        .remove(path(&["demo", "remove_me"]))
        .await
        .expect("remove only this owner's contribution");
    assert_eq!(read_path(&scope, &["demo", "remove_me"]), Some(json!("file-remove")));
    assert_eq!(read_path(&scope, &["demo", "keep"]), Some(json!("extension-keep")));
    assert_eq!(read_path(&scope, &["demo", "other"]), Some(json!("other-extension")));
    let missing = handle
        .remove(path(&["demo", "missing"]))
        .await
        .expect("removing a missing contribution is a no-op");
    assert_eq!(missing.status, ConfigReloadStatus::Unchanged);

    let invalid_path = ConfigPath::new(["demo", "bad\nsegment"])
        .expect("core path constructor accepts the segment for loader validation");
    let invalid_path_result = handle
        .apply_batch(vec![
            set(&["demo", "atomic_path"], json!(true)),
            OverrideOp::Set(invalid_path, json!(1)),
        ])
        .await;
    assert!(invalid_path_result.is_err());
    assert_eq!(read_path(&scope, &["demo", "atomic_path"]), None);

    let traversal_result = handle
        .apply_batch(vec![
            set(&["demo", "atomic_traversal"], json!(true)),
            set(&["demo", "owned_scalar", "child"], json!(1)),
        ])
        .await;
    assert!(traversal_result.is_err());
    assert_eq!(read_path(&scope, &["demo", "atomic_traversal"]), None);
    assert_eq!(read_path(&scope, &["demo", "owned_scalar"]), Some(json!(5)));

    let executable_result = handle
        .apply_batch(vec![
            set(&["demo", "atomic_value"], json!(true)),
            set(&["demo", "bad_value"], json!(["!printf forbidden"])),
            set(&["demo", "bad_value"], json!("later overwrite")),
        ])
        .await;
    assert!(executable_result.is_err());
    assert_eq!(read_path(&scope, &["demo", "atomic_value"]), None);
    assert_eq!(read_path(&scope, &["demo", "bad_value"]), None);
    assert!(handle.apply_batch(Vec::new()).await.is_err());

    let pending = handle
        .set(path(&["demo", "restart"]), json!("desired"))
        .await
        .expect("restart-required source change is accepted as pending");
    assert_eq!(pending.status, ConfigReloadStatus::Partial);
    assert_eq!(pending.pending_paths, vec![restart_path.clone()]);
    let status = editor.status().await.expect("read pending editor status");
    assert_eq!(status.pending_paths, vec![restart_path.clone()]);

    assert_eq!(read_path(&scope, &["demo", "restart"]), Some(json!("active")));
    let restored = handle
        .set(path(&["demo", "restart"]), json!("active"))
        .await
        .expect("restoring the active restart value clears pending state");
    assert_eq!(restored.status, ConfigReloadStatus::Unchanged);
    assert!(restored.pending_paths.is_empty());
    let status = editor.status().await.expect("read cleared editor status");
    assert!(status.pending_paths.is_empty());

    let cleared = handle.clear().await.expect("clear only this owner's layer");
    assert_eq!(cleared.status, ConfigReloadStatus::Applied);
    assert_eq!(read_path(&scope, &["demo", "owned"]), Some(json!("file-owned")));
    assert_eq!(read_path(&scope, &["demo", "keep"]), Some(json!("file-keep")));
    assert_eq!(read_path(&scope, &["demo", "other"]), Some(json!("other-extension")));
    assert_eq!(read_path(&scope, &["demo", "owned_scalar"]), None);
    assert!(cleared.pending_paths.is_empty());

    engine.shutdown().await.expect("shutdown engine");
}

#[tokio::test]
async fn dropped_runtime_proposal_does_not_accept_partial_owner_state() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let config_path = write_config(directory.path(), "[demo]\nstable = 1\n");
    let owner = OverrideSource::new(
        "drop_owner",
        Some(vec![set(&["demo", "stable"], json!(1))]),
        Vec::new(),
    );
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let gate: Arc<dyn Extension> = Arc::new(GateValidator {
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    let engine = build_engine(
        &config_path,
        vec![Arc::clone(&owner)],
        TestSupport::new(),
        vec![gate],
    );
    engine.init().await.expect("initialize extensions");
    let scope = engine.root_scope();
    let handle = owner.handle();

    let pending = tokio::spawn(async move {
        handle
            .set(path(&["demo", "blocked"]), json!(true))
            .await
    });
    timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("runtime candidate reaches the validation gate");
    pending.abort();
    assert!(pending.await.expect_err("proposal was cancelled").is_cancelled());
    release.notify_one();

    let outcome = owner
        .handle()
        .set(path(&["demo", "after_drop"]), json!(true))
        .await
        .expect("a later transaction remains admissible");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(read_path(&scope, &["demo", "blocked"]), None);
    assert_eq!(read_path(&scope, &["demo", "after_drop"]), Some(json!(true)));
    assert_eq!(read_path(&scope, &["demo", "stable"]), Some(json!(1)));

    engine.shutdown().await.expect("shutdown engine");
}

#[tokio::test]
async fn full_reload_preserves_unwritten_owners_and_runtime_writes_skip_source_reads() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let config_path = write_config(
        directory.path(),
        "[demo]\nfile_value = 1\nlower_value = 1\n",
    );
    let owner_a = OverrideSource::new(
        "reload_owner_a",
        Some(vec![set(&["demo", "owner_a"], json!(1))]),
        Vec::new(),
    );
    let owner_b = OverrideSource::new("reload_owner_b", None, Vec::new());
    let engine = build_engine(
        &config_path,
        vec![Arc::clone(&owner_a), Arc::clone(&owner_b)],
        TestSupport::new(),
        Vec::new(),
    );
    engine.init().await.expect("initialize extensions");
    let scope = engine.root_scope();

    std::fs::write(
        &config_path,
        "[demo]\nfile_value = 2\nlower_value = 2\n",
    )
    .expect("change selected temporary config file");
    owner_b
        .handle()
        .set(path(&["demo", "runtime_value"]), json!(2))
        .await
        .expect("runtime override rebuilds accepted data without rereading sources");
    assert_eq!(read_path(&scope, &["demo", "file_value"]), Some(json!(1)));
    assert_eq!(read_path(&scope, &["demo", "runtime_value"]), Some(json!(2)));
    assert_eq!(owner_a.preparation_count(), 1);
    assert_eq!(owner_b.preparation_count(), 1);

    owner_b.set_reload_ops(vec![set(&["demo", "reload_value"], json!(3))]);
    let reloader = scope
        .require_service::<dyn ConfigReloader>()
        .expect("config reloader service");
    let outcome = reloader.reload_now().await.expect("full source reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(read_path(&scope, &["demo", "file_value"]), Some(json!(2)));
    assert_eq!(read_path(&scope, &["demo", "lower_value"]), Some(json!(2)));
    assert_eq!(read_path(&scope, &["demo", "owner_a"]), Some(json!(1)));
    assert_eq!(read_path(&scope, &["demo", "runtime_value"]), Some(json!(2)));
    assert_eq!(read_path(&scope, &["demo", "reload_value"]), Some(json!(3)));
    assert_eq!(owner_a.preparation_count(), 2);
    assert_eq!(owner_b.preparation_count(), 2);

    engine.shutdown().await.expect("shutdown engine");
}

#[tokio::test]
async fn full_reload_refreshes_lower_views_and_failed_candidates_keep_the_accepted_view() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let config_path = write_config(directory.path(), "[demo]\nlower = 1\n");
    let owner = OverrideSource::new(
        "reload_lower_owner",
        Some(vec![set(&["demo", "owner_value"], json!(1))]),
        Vec::new(),
    );
    let validator: Arc<dyn Extension> = Arc::new(RejectingValidator);
    let engine = build_engine(
        &config_path,
        vec![Arc::clone(&owner)],
        TestSupport::new(),
        vec![validator],
    );
    engine.init().await.expect("initialize extensions");
    let scope = engine.root_scope();
    let reloader = scope
        .require_service::<dyn ConfigReloader>()
        .expect("config reloader service");
    assert_eq!(
        observe_lower(&LowerConfig::current(&scope).expect("startup lower view")).toml_lower,
        Some(json!(1))
    );

    std::fs::write(&config_path, "[demo]\nlower = 2\n")
        .expect("change selected config before rejected reload");
    owner.set_reload_ops(vec![
        set(&["demo", "owner_value"], json!(2)),
        set(&["demo", "reject"], json!(true)),
    ]);
    assert!(reloader.reload_now().await.is_err());
    let observations = owner.lower_observations();
    assert_eq!(observations.len(), 2);
    assert_eq!(observations[1].toml_lower, Some(json!(2)));
    assert_eq!(
        observe_lower(&LowerConfig::current(&scope).expect("accepted lower view after failure"))
            .toml_lower,
        Some(json!(1))
    );
    assert_eq!(read_path(&scope, &["demo", "lower"]), Some(json!(1)));
    assert_eq!(read_path(&scope, &["demo", "owner_value"]), Some(json!(1)));
    assert_eq!(read_path(&scope, &["demo", "reject"]), None);

    std::fs::write(&config_path, "[demo]\nlower = 3\n")
        .expect("change selected config before accepted reload");
    owner.set_reload_ops(vec![set(&["demo", "owner_value"], json!(3))]);
    let outcome = reloader
        .reload_now()
        .await
        .expect("accept fresh source pass");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    let observations = owner.lower_observations();
    assert_eq!(observations.len(), 3);
    assert_eq!(observations[2].toml_lower, Some(json!(3)));
    assert_eq!(
        observe_lower(&LowerConfig::current(&scope).expect("runtime lower view after reload"))
            .toml_lower,
        Some(json!(3))
    );
    assert_eq!(read_path(&scope, &["demo", "lower"]), Some(json!(3)));
    assert_eq!(read_path(&scope, &["demo", "owner_value"]), Some(json!(3)));

    engine.shutdown().await.expect("shutdown engine");
}


#[tokio::test]
async fn extension_conflicts_aggregate_and_withdrawing_a_source_restores_the_remaining_value() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let config_path = write_config(
        directory.path(),
        "[demo]\nfirst = \"file-first\"\nsecond = \"file-second\"\n",
    );
    let owner_a = OverrideSource::new(
        "conflict_owner_a",
        Some(vec![
            set(&["demo", "first"], json!("agreed")),
            set(&["demo", "second"], json!("owner-a")),
        ]),
        Vec::new(),
    );
    let owner_b = OverrideSource::new("conflict_owner_b", None, Vec::new());
    let owner_c = OverrideSource::new(
        "conflict_owner_c",
        Some(vec![set(&["demo", "first"], json!("agreed"))]),
        Vec::new(),
    );
    let engine = build_engine(
        &config_path,
        vec![Arc::clone(&owner_a), Arc::clone(&owner_b), Arc::clone(&owner_c)],
        TestSupport::new(),
        Vec::new(),
    );
    engine.init().await.expect("initialize extensions");
    let scope = engine.root_scope();
    let mut messages = scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe to global operation messages");

    owner_b
        .handle()
        .apply_batch(vec![
            set(&["demo", "first"], json!("owner-b-first")),
            set(&["demo", "second"], json!("owner-b-second")),
        ])
        .await
        .expect("accept conflicting source contribution");
    assert_eq!(read_path(&scope, &["demo", "first"]), Some(json!("file-first")));
    assert_eq!(read_path(&scope, &["demo", "second"]), Some(json!("file-second")));

    let warning = timeout(Duration::from_secs(2), messages.recv())
        .await
        .expect("conflict warning is published")
        .expect("operation message event");
    assert_eq!(warning.payload.kind, operation_message_kinds::CONFIG_EXTENSION_CONFLICT);
    assert_eq!(warning.payload.status, ActivityStatus::Partial);
    assert_eq!(warning.payload.source.kind(), "internal");
    assert!(warning.payload.operation_id.is_none());
    let first = warning.payload.content.find("demo.first").expect("first conflict path");
    let second = warning.payload.content.find("demo.second").expect("second conflict path");
    assert!(first < second);
    assert_eq!(warning.payload.content.matches("demo.first").count(), 1);
    assert_eq!(warning.payload.content.matches("demo.second").count(), 1);
    assert!(!warning.payload.content.contains("owner-a"));
    assert!(!warning.payload.content.contains("owner-b"));
    assert!(messages
        .drain_observer_snapshot()
        .expect("observer receiver")
        .is_empty());

    owner_b
        .handle()
        .clear()
        .await
        .expect("withdraw only the conflicting owner's data");
    assert_eq!(read_path(&scope, &["demo", "first"]), Some(json!("agreed")));
    assert_eq!(read_path(&scope, &["demo", "second"]), Some(json!("owner-a")));

    engine.shutdown().await.expect("shutdown engine");
}

#[tokio::test]
async fn temporary_overlay_wins_but_confirmed_save_excludes_extension_data() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let config_path = write_config(directory.path(), "[demo]\nvalue = \"file\"\n");
    let extension = OverrideSource::new(
        "save_owner",
        Some(vec![
            set(&["demo", "value"], json!("extension")),
            set(&["demo", "extension_only"], json!("not persisted")),
        ]),
        Vec::new(),
    );
    let engine = build_engine(
        &config_path,
        vec![Arc::clone(&extension)],
        TestSupport::new(),
        Vec::new(),
    );
    engine.init().await.expect("initialize extensions");
    let scope = engine.root_scope();
    let editor = scope
        .require_service::<dyn ConfigEditor>()
        .expect("root config editor service");

    let expected_paths = vec![path(&["demo", "additional"]), path(&["demo", "value"])];
    editor
        .set(
            "demo.value".to_string(),
            "\"temporary\"".to_string(),
            OperationSource::Internal,
        )
        .await
        .outcome
        .expect("stage temporary overlay value");
    editor
        .set(
            "demo.additional".to_string(),
            "\"overlay\"".to_string(),
            OperationSource::Internal,
        )
        .await
        .outcome
        .expect("stage unmasked overlay value");
    assert_eq!(read_path(&scope, &["demo", "value"]), Some(json!("temporary")));
    assert_eq!(read_path(&scope, &["demo", "additional"]), Some(json!("overlay")));
    let staged = editor.status().await.expect("read staged editor status");
    assert_eq!(staged.save.unsaved_paths, expected_paths);
    assert!(staged.save.saved_but_masked_paths.is_empty());

    let confirmation = editor
        .save(None, OperationSource::Internal)
        .await
        .outcome
        .expect("first save returns its safety warnings");
    let SaveOutcome::ConfirmationRequired {
        token,
        warnings,
        paths,
        masked_paths,
    } = confirmation
    else {
        panic!("overlapping unowned overlay entry requires confirmation")
    };
    assert!(warnings.contains(&SaveWarning::MaskedEntry));
    assert!(warnings.contains(&SaveWarning::UnknownSetting));
    assert_eq!(paths, expected_paths);
    assert_eq!(masked_paths, vec![path(&["demo", "value"])]);

    let version_before_no_op = scope.config().version();
    let no_op = editor
        .unset("demo.missing".to_string(), OperationSource::Internal)
        .await
        .outcome
        .expect("unsetting an absent overlay entry is a no-op");
    assert_eq!(no_op.reload.status, ConfigReloadStatus::Unchanged);
    assert_eq!(scope.config().version(), version_before_no_op);

    let saved = editor
        .save(Some(token), OperationSource::Internal)
        .await
        .outcome
        .expect("confirm the exact save plan after the no-op");
    assert!(matches!(
        saved,
        SaveOutcome::Saved {
            entry_count: 2,
            saved_but_masked: 1
        }
    ));
    let status = editor.status().await.expect("read editor status");
    assert_eq!(status.save.unsaved_entries, 0);
    assert!(status.save.unsaved_paths.is_empty());
    assert_eq!(status.save.saved_but_masked_entries, 1);
    assert_eq!(
        status.save.saved_but_masked_paths,
        vec![path(&["demo", "value"])]
    );

    let saved_document: toml::Value = toml::from_str(
        &std::fs::read_to_string(&config_path).expect("read saved temporary config"),
    )
    .expect("parse saved temporary config");
    assert_eq!(saved_document["demo"]["value"].as_str(), Some("temporary"));
    assert_eq!(saved_document["demo"]["additional"].as_str(), Some("overlay"));
    assert!(saved_document["demo"].get("extension_only").is_none());
    let saved_lower = LowerConfig::current(&scope).expect("lower view after confirmed save");
    assert_eq!(
        read_lower_layer(&saved_lower, ConfigLayer::Toml, &["demo", "value"]),
        Some(json!("temporary"))
    );
    assert_eq!(
        read_lower_layer(&saved_lower, ConfigLayer::Toml, &["demo", "additional"]),
        Some(json!("overlay"))
    );
    assert_eq!(read_path(&scope, &["demo", "value"]), Some(json!("temporary")));

    editor
        .unset("demo.value".to_string(), OperationSource::Internal)
        .await
        .outcome
        .expect("unset saved-but-masked overlay entry");
    assert_eq!(read_path(&scope, &["demo", "value"]), Some(json!("extension")));
    assert_eq!(read_path(&scope, &["demo", "extension_only"]), Some(json!("not persisted")));
    let status = editor.status().await.expect("read editor status after unset");
    assert_eq!(status.save.saved_but_masked_entries, 0);
    assert!(status.save.saved_but_masked_paths.is_empty());

    engine.shutdown().await.expect("shutdown engine");
}
