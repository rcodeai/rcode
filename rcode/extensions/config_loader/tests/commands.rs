//! `CFG-ACC-17` and `CFG-ACC-30`: Loader registers no slash command; its owner
//! `OperationReloader` service reports reload outcomes with correlated, value-free feedback.

use async_trait::async_trait;
use rcode_core::{
    ConfigDocument, ConfigPath, ConfigReloadStatus, CoreResult, Engine, EngineBuilder, Extension,
    Scope, ScopeFilter,
};
use rcode_protocol::{
    operation_message_kinds, topics, ActivityStatus, CommandRegistry, OperationContext,
    OperationIdIssuer, OperationReloader, OperationSource, ReloadTerminalEvent,
    ReloadTerminalObserver, ReloadTerminalStatus, StatusBarRegistry, StatusDisplayInput,
    StatusValueKind,
};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::timeout;

struct DeclareRestartPath {
    path: ConfigPath,
}

#[async_trait]
impl Extension for DeclareRestartPath {
    fn name(&self) -> &str {
        "test_restart_path_declarer"
    }

    fn after(&self) -> &[&str] {
        &["config_loader"]
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        scope
            .config_store()
            .declare_restart_required(self.path.clone())
    }
}

#[derive(Default)]
struct ReloadTerminalProbe(Mutex<Vec<ReloadTerminalEvent>>);

impl ReloadTerminalObserver for ReloadTerminalProbe {
    fn deliver_reserved(&self, event: ReloadTerminalEvent) {
        self.0
            .lock()
            .expect("reload terminal probe lock")
            .push(event);
    }
}

impl ReloadTerminalProbe {
    fn events(&self) -> Vec<ReloadTerminalEvent> {
        self.0
            .lock()
            .expect("reload terminal probe lock")
            .clone()
    }
}

fn initial_config(config_path: &std::path::Path) -> ConfigDocument {
    let mut initial_config = ConfigDocument::new();
    initial_config.insert(
        "config_loader".to_string(),
        json!({
            "path": config_path.to_string_lossy().to_string(),
            "watch_enabled": false
        }),
    );
    initial_config
}

fn build_engine(initial_config: ConfigDocument, restart_path: Option<ConfigPath>) -> Engine {
    let loader = rcode_config_loader::create_extension().expect("extension factory");
    let mut builder = EngineBuilder::new()
        .with_config_source_coordinator("config_loader")
        .with_initial_config(initial_config)
        .register_arc(loader)
        .expect("register config loader extension");
    if let Some(path) = restart_path {
        builder = builder
            .register(DeclareRestartPath { path })
            .expect("register restart path declarer");
    }
    builder.build().expect("build isolated engine")
}

async fn init_engine(
    config_path: &std::path::Path,
    contents: &str,
    restart_path: Option<ConfigPath>,
) -> Engine {
    std::fs::write(config_path, contents).expect("write initial config");
    let engine = build_engine(initial_config(config_path), restart_path);
    engine.init().await.expect("initialize engine");
    engine
}

#[tokio::test]
async fn operation_reloader_reports_partial_outcome_and_owns_feedback() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let config_path = directory.path().join("config.toml");
    let restart_path = ConfigPath::new(["example", "value"]).expect("restart-required path");
    let engine = init_engine(
        &config_path,
        "[example]\nvalue = 1\n[ordinary]\nvalue = 1\n",
        Some(restart_path.clone()),
    )
    .await;
    let scope = engine.root_scope();
    let reloader = scope
        .require_service::<dyn OperationReloader>()
        .expect("owner OperationReloader service registered");
    assert!(
        scope.service::<CommandRegistry>().map_or(true, |registry| {
            registry.get("reload").is_none() && registry.get("config").is_none()
        }),
        "config_loader registers no slash command"
    );

    std::fs::write(
        &config_path,
        "[example]\nvalue = 2\n[ordinary]\nvalue = 2\n",
    )
    .expect("write changed config");
    let mut messages = scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation messages");
    let mut activity = scope
        .event_bus()
        .subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::All)
        .expect("subscribe activity completion");
    let probe = Arc::new(ReloadTerminalProbe::default());
    let terminal_observer: Arc<dyn ReloadTerminalObserver> = probe.clone();
    let operation_id = OperationIdIssuer::new()
        .issue()
        .expect("issue reload operation ID");
    let source = OperationSource::cli(false);
    let operation =
        OperationContext::with_reload_terminal_observer(operation_id.clone(), terminal_observer)
            .with_source(source);

    let result = reloader
        .reload_operation(operation)
        .await
        .expect("reload operation succeeds");

    assert_eq!(result.operation_id, operation_id);
    assert_eq!(result.outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(result.outcome.version, 2);
    assert_eq!(result.outcome.pending_paths, vec![restart_path]);
    assert_eq!(scope.config().version(), 2);

    let message = timeout(Duration::from_secs(2), messages.recv())
        .await
        .expect("operation message is published")
        .expect("operation message event");
    assert_eq!(message.payload.kind, operation_message_kinds::CONFIG_RELOAD);
    assert_eq!(message.payload.operation_id, Some(operation_id.clone()));
    assert_eq!(message.payload.source, source);
    assert_eq!(message.payload.status, ActivityStatus::Partial);
    assert!(message.payload.content.contains("version 2"));
    assert!(message.payload.content.contains("1 restart-required paths pending"));
    assert!(!message.payload.content.contains("example.value"));
    assert!(!message.payload.content.contains("value = 2"));

    let completion = timeout(Duration::from_secs(2), activity.recv())
        .await
        .expect("activity completion is published")
        .expect("activity completion event");
    assert_eq!(completion.payload.operation_id, operation_id);
    assert_eq!(completion.payload.kind, "config.reload");
    assert_eq!(completion.payload.status, ActivityStatus::Partial);

    assert_eq!(
        probe.events(),
        vec![ReloadTerminalEvent {
            operation_id: result.operation_id,
            status: ReloadTerminalStatus::Partial,
            version: Some(2),
        }]
    );
    engine.shutdown().await.expect("shutdown engine");
}

#[tokio::test]
async fn config_version_status_bar_item_reports_effective_version() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let config_path = directory.path().join("config.toml");
    let engine = init_engine(&config_path, "[example]\nvalue = 1\n", None).await;
    let scope = engine.root_scope();

    let registry = scope
        .require_service::<StatusBarRegistry>()
        .expect("shared status bar registry");
    let expected_version = scope.config().version();
    let declarations = registry.declarations();
    let declaration = declarations
        .iter()
        .find(|declaration| declaration.key == "config_version")
        .expect("config_version declaration is registered");
    assert!(matches!(declaration.kind, StatusValueKind::Count));
    assert!(declaration.demand.config_version);
    assert!(!declaration.description.trim().is_empty());

    let selection = registry.select(["config v{config_version}"]);
    assert!(selection.demand().config_version);
    let values = selection.values(&StatusDisplayInput {
        config_version: Some(expected_version),
        ..Default::default()
    });
    assert_eq!(
        values.get("config_version"),
        Some(&expected_version.to_string())
    );
    let unavailable = selection.values(&StatusDisplayInput::default());
    assert!(
        unavailable.get("config_version").is_none(),
        "unavailable config version is omitted"
    );

    engine.shutdown().await.expect("shutdown engine");
}
