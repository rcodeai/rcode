//! `CFG-ACC-17`: `/reload` is registered as a shared command and reports reload outcomes.

use rcode_core::{ConfigDocument, ConfigPath, Scope};
use rcode_protocol::{
    CommandContext, CommandKind, CommandRegistry, CommandTerminal, OperationContext,
    OperationIdIssuer, StatusBarRegistry,
};

use serde_json::json;

#[tokio::test]
async fn reload_command_triggers_reload_and_formats_pending_restart_paths() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let config_path = directory.path().join("config.toml");
    std::fs::write(
        &config_path,
        "[example]\nvalue = 1\n[ordinary]\nvalue = 1\n",
    )
    .expect("write initial config");
    let mut initial_config = ConfigDocument::new();
    initial_config.insert(
        "config_loader".to_string(),
        json!({"path": config_path.to_string_lossy().to_string()}),
    );
    let scope = Scope::new_root(initial_config);
    scope
        .config_store()
        .declare_restart_required(
            ConfigPath::new(["example", "value"]).expect("restart-required path"),
        )
        .expect("declare restart-required path");

    let extension = rcode_config_loader::create_extension().expect("extension factory");
    extension.init(&scope).await.expect("initialize config loader");
    scope
        .require_service::<dyn rcode_config_contract::ConfigEditor>()
        .expect("root ConfigEditor service registered");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup configuration");

    std::fs::write(
        &config_path,
        "[example]\nvalue = 2\n[ordinary]\nvalue = 2\n",
    )
    .expect("write changed config");
    let registry = scope
        .require_service::<CommandRegistry>()
        .expect("shared command registry");
    assert!(registry.get("config").is_none());

    let rejected = registry.prepare("/reload unexpected");
    assert!(rejected.is_err());
    assert_eq!(scope.config().version(), 1);
    assert_eq!(
        scope
            .config()
            .document()
            .get("ordinary")
            .and_then(|value| value.get("value")),
        Some(&json!(1))
    );
    let prepared = registry.prepare("/reload").expect("prepare reload command");
    assert_eq!(prepared.kind(), CommandKind::Action);
    assert_eq!(prepared.terminal(), CommandTerminal::Reload);
    let operation_id = OperationIdIssuer::new()
        .issue()
        .expect("issue reload operation ID");
    let output = registry
        .execute(
            &scope,
            Some(OperationContext::new(operation_id)),
            &CommandContext::default(),
            prepared,
        )
        .await
        .expect("reload command succeeds");

    assert_eq!(
        output.content,
        "config reloaded: Partial (version 2); pending restart-required paths: example.value"
    );
    assert!(!output.is_error);
    extension.shutdown(&scope).await.expect("shutdown config loader");
}

#[tokio::test]
async fn config_version_status_bar_item_reports_effective_version() {
    let directory = tempfile::tempdir().expect("temporary config directory");
    let config_path = directory.path().join("config.toml");
    std::fs::write(&config_path, "[example]\nvalue = 1\n").expect("write initial config");

    let mut initial_config = ConfigDocument::new();
    initial_config.insert(
        "config_loader".to_string(),
        json!({"path": config_path.to_string_lossy().to_string()}),
    );
    let scope = Scope::new_root(initial_config);
    let extension = rcode_config_loader::create_extension().expect("extension factory");
    extension.init(&scope).await.expect("initialize config loader");

    let registry = scope
        .require_service::<StatusBarRegistry>()
        .expect("shared status bar registry");
    let expected_version = scope.config().version().to_string();
    let items = registry.items(&scope, None);
    assert_eq!(items.get("config_version"), Some(&expected_version));

    extension.shutdown(&scope).await.expect("shutdown config loader");
}
