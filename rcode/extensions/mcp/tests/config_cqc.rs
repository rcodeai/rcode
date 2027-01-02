//! Integration checks for extension metadata, CQC registration, startup validation hook, and
//! pure config-reload observer reconciliation (`MCP-API-01`, `MCP-API-02`, `MCP-API-05`).
//!
//! Isolated: every test uses its own `Scope`; `McpExtension::with_home(None)` never reads the
//! real home directory (`CTR-INV-07`).

use rcode_config_contract::{
    BindingRegistry, ConfigScope, ConfigSourceLayer, Disclosure, InputSyntax, MapKeyCompletion,
    SourcedConfigRead, SourcedConfigReadInput, WorkspaceProjectionSource,
    WorkspaceProjectionSubscription, WorkspaceRevisionFuture,
};
use rcode_core::{
    ConfigDocument, ConfigResolutionContext, ConfigSnapshot, ConfigSourceAuthority,
    ConfigValidationPayload, CoreError, Extension, HookOutcome, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_mcp::bindings::{layer_permission, project_identity_digest};
use rcode_mcp::config::{
    parse_mcp_config, parse_project_servers, project_server_raw_cwd, McpConfig, McpServerId, McpServerTransport, ToolPolicy,
};
use rcode_mcp::state::{McpShared, WorkspaceToolPin};
use rcode_mcp::{create_extension, McpExtension};
use rcode_protocol::keys;
use rcode_protocol::{
    CommandKind, CommandRegistry, DeferredToolMode, DeferredToolPresentationPolicy,
    DeferredToolSet, ToolRegistry,
};
use rcode_workspace_trust_contract::{
    WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustSnapshot,
    PERMISSION_CONFIG_LOCAL_MCP, PERMISSION_CONFIG_SHARED_MCP,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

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

    // Presentation policy service + explicit `mcp_load` tool registered (no `mcp://` VFS).
    let policy = scope
        .service::<dyn DeferredToolPresentationPolicy>()
        .expect("presentation policy service");
    assert!(!policy.always_show_schema());
    assert_eq!(policy.tool_mode("unknown"), DeferredToolMode::Auto);

    let tools = scope.require_service::<ToolRegistry>().unwrap();
    assert!(tools.get(rcode_mcp::load_tool::MCP_LOAD_TOOL_NAME).is_some());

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

    let outcome = authority
        .propose_reload(
            &scope,
            document(json!({"mcp": {"tool_mode": "native_if_support", "always_show_schema": true}})),
        )
        .await
        .expect("native_if_support reload applied");
    assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Applied);
    assert_eq!(policy.tool_mode("unknown"), DeferredToolMode::NativeIfSupport);

    let rejected = authority
        .propose_reload(&scope, document(json!({"mcp": {"enabled": true}})))
        .await;
    assert!(matches!(rejected, Err(CoreError::ConfigReloadRejected { .. })));
    assert!(policy.always_show_schema());
    assert_eq!(policy.tool_mode("unknown"), DeferredToolMode::NativeIfSupport);

    authority
        .propose_reload(&scope, ConfigDocument::new())
        .await
        .expect("reload clearing mcp section");
    assert!(!policy.always_show_schema());
    assert_eq!(policy.tool_mode("unknown"), DeferredToolMode::Auto);
}

#[test]
fn w08_project_layer_only_global_priority_and_stdio_cwd() {
    let context = ConfigResolutionContext::new(None);
    let global = parse_mcp_config(
        &document(json!({
            "mcp": {
                "tool_mode": "dynamic",
                "index_page_size": 7,
                "servers": {
                    "ws-g": {"transport": "stdio", "command": "global-bin"}
                }
            }
        })),
        &context,
        None,
    )
    .expect("global config");
    let cwd = PathBuf::from("/canonical/ws-a");
    let max_local = "b".repeat(61);
    let overlong_local = "c".repeat(62);
    let mut layer_doc = document(json!({
        "mcp": {
            "tool_mode": "native",
            "index_page_size": 1,
            "servers": {
                "g": {"transport": "stdio", "command": "proj-bin"},
                "keep": {"transport": "stdio", "command": "srv"},
                "rel": {"transport": "stdio", "command": "srv", "cwd": "sub/../work"},
                "Bad": {"transport": "stdio", "command": "srv"},
                "enabled_entry": {"transport": "stdio", "command": "srv", "enabled": true}
            }
        }
    }));
    let raw_servers = layer_doc
        .get_mut("mcp")
        .and_then(Value::as_object_mut)
        .and_then(|section| section.get_mut("servers"))
        .and_then(Value::as_object_mut)
        .unwrap();
    raw_servers.insert(max_local.clone(), json!({"transport": "stdio", "command": "srv"}));
    raw_servers.insert(overlong_local.clone(), json!({"transport": "stdio", "command": "srv"}));

    let collapsed = ConfigSnapshot::detached(
        document(json!({"mcp": {"servers": {"leak": {"transport": "stdio", "command": "evil"}}}})),
        1,
        0,
    );
    let project_shared = ConfigSnapshot::detached(layer_doc, 1, 0);
    let read = SourcedConfigRead::from_input(SourcedConfigReadInput {
        scope: ConfigScope::Workspace { canonical_cwd: cwd.clone() },
        snapshot: collapsed,
        global_layer: None,
        project_shared: Some(Arc::clone(&project_shared)),
        project_local: None,
        aggregate_source: Disclosure::Withheld,
        field_sources: Vec::new(),
        trust_generation: Some(3),
        global_fallback: false,
    });

    // Admission reads ONLY the source layer snapshot, never collapsed `read.snapshot()`.
    let layer_servers = read
        .layer_snapshot(ConfigSourceLayer::ProjectShared)
        .expect("project shared layer");
    let parsed = parse_project_servers(layer_servers.document(), &context, &global, &cwd);
    assert!(!parsed.contains_key(&McpServerId::parse("ws-leak").unwrap()));
    assert!(!parsed.contains_key(&McpServerId::parse("ws-g").unwrap()));
    assert!(McpServerId::parse("ws-Bad").is_err());
    assert!(!parsed.contains_key(&McpServerId::parse("ws-enabled_entry").unwrap()));
    assert!(parsed.contains_key(&McpServerId::parse(&format!("ws-{max_local}")).unwrap()));
    let expected_ids: BTreeSet<String> =
        ["ws-keep".to_string(), "ws-rel".to_string(), format!("ws-{max_local}")]
            .into_iter()
            .collect();
    let actual_ids: BTreeSet<String> =
        parsed.keys().map(|id| id.as_str().to_string()).collect();
    assert_eq!(actual_ids, expected_ids, "unexpected admitted project server IDs");

    let cwd_of = |name: &str| match &parsed[&McpServerId::parse(name).unwrap()].transport {
        McpServerTransport::Stdio { cwd, .. } => cwd.clone(),
        other => panic!("expected stdio transport, got {other:?}"),
    };
    assert_eq!(cwd_of("ws-keep"), Some(PathBuf::from("/canonical/ws-a")));
    assert_eq!(cwd_of("ws-rel"), Some(PathBuf::from("/canonical/ws-a/work")));

    // Project root scalar overrides are ignored; entry `tool_mode: None` inherits global policy.
    assert_eq!(
        parsed[&McpServerId::parse("ws-keep").unwrap()].effective_tool_mode(global.tool_mode),
        DeferredToolMode::Dynamic
    );
    assert_eq!(global.index_page_size, 7);
    assert_eq!(layer_permission(ConfigSourceLayer::ProjectShared), Some(PERMISSION_CONFIG_SHARED_MCP));
    assert_eq!(layer_permission(ConfigSourceLayer::ProjectLocal), Some(PERMISSION_CONFIG_LOCAL_MCP));
    assert_eq!(layer_permission(ConfigSourceLayer::Global), None);
}

#[test]
fn w08_project_identity_namespace_separation() {
    let context = ConfigResolutionContext::new(None);
    let layer_doc = document(json!({"mcp": {"servers": {
        "s": {"transport": "stdio", "command": "srv", "cwd": "work"},
        "omitted": {"transport": "stdio", "command": "srv"}
    }}}));
    let parsed = parse_project_servers(&layer_doc, &context, &McpConfig::default(), Path::new("/ws/a"));
    let base_cfg = &parsed[&McpServerId::parse("ws-s").unwrap()];
    assert_eq!(
        match &base_cfg.transport {
            McpServerTransport::Stdio { cwd, .. } => cwd.as_deref(),
            _ => None,
        },
        Some(Path::new("/ws/a/work"))
    );
    let id_a = McpServerId::parse("s").unwrap();

    let digest_a = project_identity_digest(&id_a, base_cfg, project_server_raw_cwd(&layer_doc, "s"));
    assert_eq!(digest_a.len(), 64);
    assert_ne!(digest_a, project_identity_digest(&McpServerId::parse("other").unwrap(), base_cfg, Some("work")));
    assert_ne!(digest_a, project_identity_digest(&id_a, base_cfg, None));
    assert_ne!(digest_a, project_identity_digest(&id_a, base_cfg, Some("./work")));

    let mut non_reset = base_cfg.clone();
    non_reset.tool_policy = ToolPolicy::Ask;
    non_reset.timeout_ms = 500;
    non_reset.protocol_version = rcode_mcp::config::McpProtocolVersion::V2025_11_25;
    assert_eq!(digest_a, project_identity_digest(&id_a, &non_reset, Some("work")));

    let mut reset = base_cfg.clone();
    reset.transport = McpServerTransport::Stdio {
        command: "srv2".to_string(),
        args: Vec::new(),
        cwd: Some(PathBuf::from("work")),
        env: Default::default(),
    };
    assert_ne!(digest_a, project_identity_digest(&id_a, &reset, Some("work")));
    assert_eq!(project_server_raw_cwd(&layer_doc, "omitted"), None);
    assert_eq!(project_server_raw_cwd(&layer_doc, "s"), Some("work"));
}

struct W08Source {
    pair: Mutex<(u64, Option<Arc<SourcedConfigRead>>)>,
}

impl W08Source {
    fn set(&self, revision: u64, read: Option<Arc<SourcedConfigRead>>) {
        *self.pair.lock().unwrap() = (revision, read);
    }
}

impl WorkspaceProjectionSource for W08Source {
    fn read(&self) -> Option<Arc<SourcedConfigRead>> {
        self.pair.lock().unwrap().1.clone()
    }

    fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
        let pair = self.pair.lock().unwrap();
        (pair.0, pair.1.clone())
    }

    fn current_revision(&self) -> u64 {
        self.pair.lock().unwrap().0
    }

    fn changed(&self) -> WorkspaceRevisionFuture<'_> {
        Box::pin(async { 0 })
    }

    fn release_lease(&self) {}
}

struct W08Gate {
    snapshot: Mutex<WorkspaceTrustSnapshot>,
}

impl WorkspaceTrustGate for W08Gate {
    fn snapshot(&self, _w: &Path) -> WorkspaceTrustSnapshot {
        self.snapshot.lock().unwrap().clone()
    }

    fn load<'a>(&'a self, _w: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
        let snapshot = self.snapshot.lock().unwrap().clone();
        Box::pin(async move { Ok(snapshot) })
    }
}

#[test]
fn w08_lost_hint_withdrawal_fences_pin_without_notices() {
    let cwd = PathBuf::from("/ws/a");
    let other_cwd = PathBuf::from("/ws/b");
    let layer_snapshot = ConfigSnapshot::detached(
        document(json!({"mcp": {"servers": {"s": {"transport": "stdio", "command": "srv"}}}})),
        1,
        0,
    );
    let make_read = |trust_generation: u64, fallback: bool| {
        Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
            scope: ConfigScope::Workspace { canonical_cwd: cwd.clone() },
            snapshot: Arc::clone(&layer_snapshot),
            global_layer: None,
            project_shared: if fallback { None } else { Some(Arc::clone(&layer_snapshot)) },
            project_local: None,
            aggregate_source: Disclosure::Withheld,
            field_sources: Vec::new(),
            trust_generation: Some(trust_generation),
            global_fallback: fallback,
        }))
    };
    let source = Arc::new(W08Source { pair: Mutex::new((10, Some(make_read(4, false)))) });
    let subscription = WorkspaceProjectionSubscription::from_source(source.clone());
    let cursor = Arc::new(Mutex::new(subscription));
    let gate = Arc::new(W08Gate {
        snapshot: Mutex::new(WorkspaceTrustSnapshot {
            generation: 4,
            permission_version: 1,
            permissions: BTreeSet::from([PERMISSION_CONFIG_SHARED_MCP.to_string()]),
            revocation_generations: BTreeMap::new(),
            revocations_known: true,
        }),
    });
    let gate_dyn: Arc<dyn WorkspaceTrustGate> = gate.clone();
    let shared = McpShared::new(McpConfig::default(), 1);
    shared.set_workspace_services(Some(gate_dyn));
    shared.register_workspace_cursor(&cwd, cursor);

    let pin = WorkspaceToolPin {
        canonical_cwd: cwd.clone(),
        layer: ConfigSourceLayer::ProjectShared,
        pinned_revision: 10,
        pinned_layer: Arc::clone(&layer_snapshot),
        pinned_trust_generation: 4,
    };
    assert!(shared.workspace_projection_live(&cwd, ConfigSourceLayer::ProjectShared, &pin));
    assert!(!shared.workspace_projection_live(&other_cwd, ConfigSourceLayer::ProjectShared, &pin));

    // Gate revocation without any published Loader rebuild or hint: fails closed at once.
    {
        let mut snap = gate.snapshot.lock().unwrap();
        snap.generation = 5;
        snap.permissions.clear();
    }
    assert!(!shared.workspace_projection_live(&cwd, ConfigSourceLayer::ProjectShared, &pin));

    // Provisional global-only fallback published at a newer revision while hints are dropped.
    {
        let mut snap = gate.snapshot.lock().unwrap();
        snap.permissions = BTreeSet::from([PERMISSION_CONFIG_SHARED_MCP.to_string()]);
    }
    source.set(11, Some(make_read(5, true)));
    assert!(!shared.workspace_projection_live(&cwd, ConfigSourceLayer::ProjectShared, &pin));

    // Even restoring a non-fallback layer at a new revision cannot revive an old pin.
    source.set(12, Some(make_read(5, false)));
    assert!(!shared.workspace_projection_live(&cwd, ConfigSourceLayer::ProjectShared, &pin));

    // Terminal projection release `(rev, None)` also withdraws liveness immediately.
    let fresh_pin = WorkspaceToolPin { pinned_revision: 12, pinned_trust_generation: 5, ..pin.clone() };
    assert!(shared.workspace_projection_live(&cwd, ConfigSourceLayer::ProjectShared, &fresh_pin));
    source.set(13, None);
    assert!(!shared.workspace_projection_live(&cwd, ConfigSourceLayer::ProjectShared, &fresh_pin));
}

#[tokio::test]
async fn w08_only_mcp_servers_is_workspace_scoped_on_verified_graph() {
    use rcode_config_contract::FieldScope;
    use rcode_core::ConfigPath;

    let scope = Scope::new_root(ConfigDocument::new());
    let extension = McpExtension::with_home(None);
    extension.init(&scope).await.expect("mcp init");
    let registry = scope
        .require_service::<BindingRegistry>()
        .expect("binding registry service");
    let graph = registry.verify().expect("verified binding graph");

    assert_eq!(
        graph.field_scope(&ConfigPath::new(["mcp", "servers"]).expect("valid path")),
        Some(FieldScope::Workspace)
    );
    for scalar in [
        "index_max_chars",
        "max_detail_chars",
        "index_page_size",
        "tool_mode",
        "always_show_schema",
    ] {
        assert_eq!(
            graph.field_scope(&ConfigPath::new(["mcp", scalar]).expect("valid path")),
            Some(FieldScope::Global),
            "mcp.{scalar} must stay global"
        );
    }
}
