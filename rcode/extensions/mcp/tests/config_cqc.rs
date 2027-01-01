//! Integration checks for extension metadata, CQC registration, startup validation hook, and
//! pure config-reload observer reconciliation (`MCP-API-01`, `MCP-API-02`, `MCP-API-05`).
//!
//! Isolated: every test uses its own `Scope`; `McpExtension::with_home(None)` never reads the
//! real home directory (`CTR-INV-07`).

use rcode_config_contract::{BindingRegistry, InputSyntax, MapKeyCompletion};
use rcode_core::{
    ConfigDocument, ConfigSourceAuthority, ConfigValidationPayload, CoreError, Extension,
    HookOutcome, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_mcp::{create_extension, McpExtension};
use rcode_protocol::keys;
use rcode_protocol::{
    CommandKind, CommandRegistry, DeferredToolMode, DeferredToolPresentationPolicy,
    DeferredToolSelectionAuthority, DeferredToolSet, ToolRegistry, VirtualFileRegistry,
};
use serde_json::{json, Value};
use std::sync::Arc;

fn document(value: Value) -> ConfigDocument {
    value.as_object().expect("json object").clone()
}

async fn start(scope: &Scope) -> Arc<McpExtension> {
    let extension = Arc::new(McpExtension::with_home(None));
    extension.init(scope).await.expect("mcp init");
    scope.config_store().freeze_startup().expect("freeze startup");
    extension.post_init(scope).await.expect("mcp post_init");
    extension
}

async fn validate(scope: &Scope) -> Result<(), CoreError> {
    let snapshot = scope.config();
    let mut payload = ConfigValidationPayload {
        current: Arc::clone(&snapshot),
        candidate: snapshot,
        changed_sections: Vec::new(),
        rejection_reason: None,
    };
    match scope
        .hooks()
        .trigger(&HOOK_CONFIG_VALIDATE, scope, &mut payload)
        .await
        .expect("hook trigger")
    {
        HookOutcome::Continue => Ok(()),
        HookOutcome::ShortCircuit => Err(CoreError::ConfigReloadRejected {
            reason: payload.rejection_reason.expect("rejection sets diagnostic"),
        }),
    }
}

async fn set_candidate(
    scope: &Scope,
    authority: &ConfigSourceAuthority,
    value: Value,
) -> Result<(), CoreError> {
    authority
        .replace_initial(scope, document(value))
        .expect("startup-open replace_initial");
    validate(scope).await
}

#[tokio::test]
async fn factory_metadata_and_init_registrations() {
    let factory = create_extension().expect("create_extension");
    assert_eq!(factory.name(), "mcp");
    assert!(factory.depends_on().is_empty());
    assert_eq!(factory.after(), &["config_loader", "tool_runtime", "data_store"]);

    let scope = Scope::new_root(ConfigDocument::new());
    let extension = start(&scope).await;
    assert_eq!(extension.name(), "mcp");

    // Missing-only root DeferredToolSet installed at keys::TOOL_DEFERRED.
    assert!(scope.get_local(&keys::TOOL_DEFERRED).unwrap().is_some());

    // Presentation policy + selection authority services registered.
    let policy = scope
        .service::<dyn DeferredToolPresentationPolicy>()
        .expect("presentation policy service");
    assert!(!policy.always_show_schema());
    assert_eq!(policy.tool_mode("unknown"), DeferredToolMode::Auto);
    assert!(scope.service::<dyn DeferredToolSelectionAuthority>().is_some());

    // Virtual provider registered under prefix "mcp".
    let vfs = scope.require_service::<VirtualFileRegistry>().unwrap();
    assert!(vfs.prefixes().iter().any(|prefix| prefix.as_str() == "mcp"));

    // /mcp command registered as an action.
    let commands = scope.require_service::<CommandRegistry>().unwrap();
    assert!(commands.specs().iter().any(|spec| spec.name == "/mcp"));
    assert_eq!(commands.prepare("/mcp enable my_srv").unwrap().kind(), CommandKind::Action);

    // CQC presentation metadata exposed with ConfiguredIds key completion.
    let bindings = scope.require_service::<BindingRegistry>().unwrap();
    let metadata = bindings.presentation_metadata().expect("verified presentation metadata");
    assert_eq!(metadata.len(), 6);
    let servers = metadata
        .iter()
        .find(|item| item.key().name() == "mcp.servers")
        .expect("mcp.servers presentation");
    assert!(
        matches!(servers.syntax(), Some(InputSyntax::Map(map)) if map.key_completion == MapKeyCompletion::ConfiguredIds)
    );
}

#[tokio::test]
async fn init_preserves_preexisting_root_deferred_set() {
    let scope = Scope::new_root(ConfigDocument::new());
    let existing = DeferredToolSet::new();
    let owner = existing.create_owner();
    scope.set_local(&keys::TOOL_DEFERRED, existing.clone());

    let _extension = start(&scope).await;

    // The pre-existing set (and its owner token identity) must be reused, not replaced.
    let installed = scope.get_local(&keys::TOOL_DEFERRED).unwrap().expect("root deferred set");
    let registry = ToolRegistry::new();
    assert!(installed.replace_owner(&registry, &owner, Vec::new()).is_ok());
    // A foreign set's token is rejected by the installed set.
    let foreign = DeferredToolSet::new().create_owner();
    assert!(installed.replace_owner(&registry, &foreign, Vec::new()).is_err());
}

#[tokio::test]
async fn validation_hook_rejects_forbidden_invalid_and_accepts_valid_config() {
    let (scope, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    // init registers the HOOK_CONFIG_VALIDATE hook; startup stays open so fixtures can use
    // silent replace_initial before freezing.
    let _extension = McpExtension::with_home(None);
    _extension.init(&scope).await.expect("mcp init");

    let invalid = [
        json!({"mcp": {"enabled": true}}),
        json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "x", "url": "https://example.test"}}}}),
        json!({"mcp": {"servers": {"a": {"transport": "streamable_http", "url": "http://example.test"}}}}),
        json!({"mcp": {"servers": {"a": {"transport": "streamable_http", "url": "https://user:pass@example.test/"}}}}),
        json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "x", "timeout_ms": 10}}}}),
        json!({"mcp": {"servers": {"a": {"transport": "stdio"}}}}),
        json!({"mcp": {"servers": {"Bad Id": {"transport": "stdio", "command": "x"}}}}),
        json!({"mcp": {"index_page_size": 0}}),
    ];
    for case in invalid {
        let result = set_candidate(&scope, &authority, case.clone()).await;
        assert!(result.is_err(), "expected rejection for {case}");
    }

    let valid_fixtures = [
        json!({"mcp": {"servers": {"a": {"transport": "streamable_http", "url": "http://127.0.0.1:8080/mcp"}}}}),
        json!({
            "mcp": {
                "tool_mode": "native",
                "always_show_schema": true,
                "servers": {
                    "local_tool": {"transport": "stdio", "command": "srv-bin", "args": ["--flag"]},
                    "http_tool": {"transport": "streamable_http", "url": "http://localhost:9000/mcp"}
                }
            }
        }),
    ];
    for case in valid_fixtures {
        set_candidate(&scope, &authority, case.clone())
            .await
            .unwrap_or_else(|error| panic!("expected acceptance for {case}: {error:?}"));
    }
}

#[tokio::test]
async fn observer_applies_valid_reloads_and_ignores_invalid_snapshots() {
    let (scope, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let _extension = start(&scope).await;
    let policy = scope.service::<dyn DeferredToolPresentationPolicy>().unwrap();
    assert!(!policy.always_show_schema());
    assert_eq!(policy.tool_mode("unknown"), DeferredToolMode::Auto);

    let outcome = authority
        .propose_reload(
            &scope,
            document(json!({"mcp": {"tool_mode": "dynamic", "always_show_schema": true}})),
        )
        .await
        .expect("valid reload applied");
    assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Applied);
    assert!(policy.always_show_schema());
    assert_eq!(policy.tool_mode("unknown"), DeferredToolMode::Dynamic);

    let rejected = authority
        .propose_reload(&scope, document(json!({"mcp": {"enabled": true}})))
        .await;
    assert!(matches!(rejected, Err(CoreError::ConfigReloadRejected { .. })));
    assert!(policy.always_show_schema());
    assert_eq!(policy.tool_mode("unknown"), DeferredToolMode::Dynamic);

    authority
        .propose_reload(&scope, ConfigDocument::new())
        .await
        .expect("reload clearing mcp section");
    assert!(!policy.always_show_schema());
    assert_eq!(policy.tool_mode("unknown"), DeferredToolMode::Auto);
}
