//! Narrow W08 state-slice proofs: key namespace, isolated enable/fence, lost-hint and revoke
//! withdrawal, and both-order global literal precedence (`MCP-API-01`, `MCP-ACC-12..13`).

use super::{DataStoreRecordState, McpShared, WorkspaceServerEntry, WorkspaceToolPin};
use crate::config::{McpConfig, McpProtocolVersion, McpServerConfig, McpServerId, McpServerTransport, ToolPolicy};
use rcode_config_contract::{
    ConfigScope, ConfigSourceLayer, Disclosure, SourcedConfigRead, SourcedConfigReadInput,
    WorkspaceProjectionSource, WorkspaceProjectionSubscription,
};
use rcode_core::{ConfigSnapshot, Scope};
use rcode_protocol::{keys, SessionId, SessionMeta};
use rcode_workspace_trust_contract::{
    WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustSnapshot,
    PERMISSION_CONFIG_SHARED_MCP,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

struct FakeProjectionSource {
    current: Mutex<(u64, Option<Arc<SourcedConfigRead>>)>,
}

impl WorkspaceProjectionSource for FakeProjectionSource {
    fn read(&self) -> Option<Arc<SourcedConfigRead>> {
        self.current.lock().unwrap().1.clone()
    }

    fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
        let guard = self.current.lock().unwrap();
        (guard.0, guard.1.clone())
    }

    fn current_revision(&self) -> u64 {
        self.current.lock().unwrap().0
    }

    fn changed(&self) -> rcode_config_contract::WorkspaceRevisionFuture<'_> {
        Box::pin(std::future::pending())
    }

    fn release_lease(&self) {}
}

struct FakeGate {
    snapshot: Mutex<WorkspaceTrustSnapshot>,
}

impl FakeGate {
    fn new(generation: u64, permissions: &[&str]) -> Self {
        Self {
            snapshot: Mutex::new(WorkspaceTrustSnapshot {
                generation,
                permission_version: 1,
                permissions: permissions.iter().map(|id| (*id).to_string()).collect::<BTreeSet<String>>(),
                revocation_generations: BTreeMap::new(),
                revocations_known: true,
            }),
        }
    }

    fn set(&self, generation: u64, permissions: &[&str]) {
        *self.snapshot.lock().unwrap() = WorkspaceTrustSnapshot {
            generation,
            permission_version: 1,
            permissions: permissions.iter().map(|id| (*id).to_string()).collect(),
            revocation_generations: BTreeMap::new(),
            revocations_known: true,
        };
    }
}

impl WorkspaceTrustGate for FakeGate {
    fn snapshot(&self, _cwd: &Path) -> WorkspaceTrustSnapshot {
        self.snapshot.lock().unwrap().clone()
    }

    fn load<'a>(&'a self, _cwd: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
        let snapshot = self.snapshot.lock().unwrap().clone();
        Box::pin(async move { Ok(snapshot) })
    }
}

fn project_config(port: u16) -> McpServerConfig {
    McpServerConfig {
        transport: McpServerTransport::StreamableHttp {
            url: format!("http://127.0.0.1:{port}/mcp"),
            headers: BTreeMap::new(),
            auth: None,
        },
        tool_policy: ToolPolicy::Allow,
        tool_mode: None,
        timeout_ms: 5_000,
        protocol_version: McpProtocolVersion::default(),
        instructions: crate::config::InstructionMode::Disabled,
        custom_instructions: None,
    }
}

fn sourced_read(
    cwd: &Path,
    layer: ConfigSourceLayer,
    layer_snapshot: &Arc<ConfigSnapshot>,
    trust_generation: u64,
    fallback: bool,
) -> Arc<SourcedConfigRead> {
    Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
        scope: ConfigScope::Workspace { canonical_cwd: cwd.to_path_buf() },
        snapshot: Arc::clone(layer_snapshot),
        global_layer: None,
        project_shared: (layer == ConfigSourceLayer::ProjectShared).then(|| Arc::clone(layer_snapshot)),
        project_local: (layer == ConfigSourceLayer::ProjectLocal).then(|| Arc::clone(layer_snapshot)),
        aggregate_source: Disclosure::Withheld,
        field_sources: Vec::new(),
        trust_generation: Some(trust_generation),
        global_fallback: fallback,
    }))
}

struct WorkspaceFixture {
    cwd: PathBuf,
    layer: ConfigSourceLayer,
    layer_snapshot: Arc<ConfigSnapshot>,
    source: Arc<FakeProjectionSource>,
    pin: WorkspaceToolPin,
}

fn setup_fixture(
    shared: &McpShared,
    cwd: &str,
    layer: ConfigSourceLayer,
    gate: &Arc<FakeGate>,
) -> WorkspaceFixture {
    let cwd_path = PathBuf::from(cwd);
    let layer_snapshot = ConfigSnapshot::detached(serde_json::Map::new(), 1, 0);
    let trust_gen = gate.snapshot(&cwd_path).generation;
    let read = sourced_read(&cwd_path, layer, &layer_snapshot, trust_gen, false);
    let source = Arc::new(FakeProjectionSource { current: Mutex::new((7, Some(read))) });
    let subscription = WorkspaceProjectionSubscription::from_source(source.clone());
    shared.register_workspace_cursor(&cwd_path, Arc::new(Mutex::new(subscription)));
    let pin = WorkspaceToolPin {
        canonical_cwd: cwd_path.clone(),
        layer,
        pinned_revision: 7,
        pinned_layer: layer_snapshot.clone(),
        pinned_trust_generation: trust_gen,
    };
    WorkspaceFixture { cwd: cwd_path, layer, layer_snapshot, source, pin }
}

fn install_project(shared: &McpShared, fx: &WorkspaceFixture, local_id: &str, effective_id: &str) -> String {
    let config = project_config(4321);
    let digest = crate::bindings::project_identity_digest(
        &McpServerId::parse(local_id).unwrap(),
        &config,
        None,
    );
    let entry = WorkspaceServerEntry {
        local_id: local_id.to_string(),
        config,
        identity_digest: digest.clone(),
        pin: fx.pin.clone(),
    };
    // `apply_workspace_servers` replaces the workspace's full desired map; carry existing siblings.
    let mut desired: BTreeMap<String, WorkspaceServerEntry> = shared
        .project_server_bindings(&fx.cwd)
        .into_iter()
        .filter(|binding| binding.server_id != effective_id)
        .map(|binding| {
            (binding.server_id, WorkspaceServerEntry {
                local_id: binding.local_id,
                config: binding.config,
                identity_digest: binding.identity_digest,
                pin: binding.pin,
            })
        })
        .collect();
    desired.insert(effective_id.to_string(), entry);
    shared.apply_workspace_servers(&fx.cwd, desired);
    digest
}

fn enable_project(shared: &McpShared, fx: &WorkspaceFixture, effective_id: &str, digest: &str) -> bool {
    let epoch = shared.workspace_server_fence_epoch(&fx.cwd, effective_id);
    shared.apply_workspace_verified_datastore_state(
        &fx.cwd,
        effective_id,
        DataStoreRecordState::Enabled(digest),
        epoch,
    )
}

fn scope_for(cwd: Option<&Path>) -> Scope {
    let scope = Scope::new_root(serde_json::Map::new());
    if let Some(cwd) = cwd {
        scope.set_local(
            &keys::SESSION_META,
            SessionMeta {
                session_id: SessionId("s-test".into()),
                title: None,
                directory: Some(cwd.to_path_buf()),
                created_at_ms: 0,
                tags: Vec::new(),
                metadata: BTreeMap::new(),
                extra: serde_json::Map::new(),
            },
        );
    }
    scope
}

#[test]
fn ws02_project_identity_is_bound_to_local_id_and_raw_cwd() {
    let config = project_config(4321);
    let id = McpServerId::parse("srv").unwrap();
    let other = McpServerId::parse("other").unwrap();
    let a = crate::bindings::project_identity_digest(&id, &config, None);
    assert_eq!(a, crate::bindings::project_identity_digest(&id, &config, None));
    assert_ne!(a, crate::bindings::project_identity_digest(&other, &config, None));
    let layer = ConfigSnapshot::detached(serde_json::from_value(serde_json::json!({"mcp":{"servers":{"srv":{"transport":"stdio","command":"x","cwd":"rel/../bin"}}}})).unwrap(), 1, 0);
    let raw = crate::config::project_server_raw_cwd(&layer.document(), "srv");
    assert_eq!(raw, Some("rel/../bin"));
    let (_, stdio_cfg) = crate::config::parse_project_servers(&layer.document(), &rcode_core::ConfigResolutionContext::new(None), &McpConfig::default(), Path::new("/ws/a")).into_iter().next().unwrap();
    assert_ne!(crate::bindings::project_identity_digest(&id, &stdio_cfg, raw), crate::bindings::project_identity_digest(&id, &stdio_cfg, Some("bin")));
    assert_ne!(crate::bindings::project_identity_digest(&id, &stdio_cfg, raw), crate::bindings::project_identity_digest(&id, &stdio_cfg, None));
}


#[test]
fn w08_manual_enable_and_local_disable_isolated_per_workspace() {
    let gate = Arc::new(FakeGate::new(3, &[PERMISSION_CONFIG_SHARED_MCP]));
    let shared = McpShared::new(McpConfig::default(), 1);
    shared.set_workspace_services(Some(gate.clone() as Arc<dyn WorkspaceTrustGate>));
    let a = setup_fixture(&shared, "/ws/a", ConfigSourceLayer::ProjectShared, &gate);
    let b = setup_fixture(&shared, "/ws/b", ConfigSourceLayer::ProjectShared, &gate);
    let da = install_project(&shared, &a, "srv", "ws-srv");
    install_project(&shared, &b, "srv", "ws-srv");

    assert!(enable_project(&shared, &a, "ws-srv", &da));
    assert!(shared.is_workspace_server_enabled(&a.cwd, "ws-srv"));
    assert!(!shared.is_workspace_server_enabled(&b.cwd, "ws-srv"));
    assert!(!shared.is_server_enabled("ws-srv"), "workspace enable never enables global ID");

    let stale_epoch = shared.workspace_server_fence_epoch(&a.cwd, "ws-srv");
    assert!(shared.local_disable_workspace_first(&a.cwd, "ws-srv").is_none());
    assert!(!shared.is_workspace_server_enabled(&a.cwd, "ws-srv"));
    assert!(!shared.apply_workspace_verified_datastore_state(
        &a.cwd,
        "ws-srv",
        DataStoreRecordState::Enabled(&da),
        stale_epoch,
    ));
    assert!(!shared.confirm_workspace_local_enable_if_current(&a.cwd, "ws-srv", &da, stale_epoch));
    assert_eq!(da.len(), 64);
}

#[test]
fn w08_lost_hint_fallback_and_grant_revoke_withdraw_without_hint() {
    let gate = Arc::new(FakeGate::new(5, &[PERMISSION_CONFIG_SHARED_MCP]));
    let shared = McpShared::new(McpConfig::default(), 1);
    shared.set_workspace_services(Some(gate.clone() as Arc<dyn WorkspaceTrustGate>));
    let a = setup_fixture(&shared, "/ws/a", ConfigSourceLayer::ProjectShared, &gate);
    let digest = install_project(&shared, &a, "srv", "ws-srv");
    assert!(enable_project(&shared, &a, "ws-srv", &digest));
    assert!(shared.workspace_projection_live(&a.cwd, a.layer, &a.pin));

    let fallback = sourced_read(&a.cwd, a.layer, &a.layer_snapshot, 5, true);
    *a.source.current.lock().unwrap() = (7, Some(fallback));
    assert!(!shared.workspace_projection_live(&a.cwd, a.layer, &a.pin));
    assert!(!shared.is_workspace_server_enabled(&a.cwd, "ws-srv"));
    assert!(shared.command_workspace_target(&a.cwd, "ws-srv").is_none());

    let normal = sourced_read(&a.cwd, a.layer, &a.layer_snapshot, 5, false);
    *a.source.current.lock().unwrap() = (7, Some(normal));
    assert!(shared.is_workspace_server_enabled(&a.cwd, "ws-srv"));
    gate.set(6, &[]);
    assert!(!shared.workspace_projection_live(&a.cwd, a.layer, &a.pin));
    assert!(!shared.is_workspace_server_enabled(&a.cwd, "ws-srv"));
    assert!(shared.command_workspace_target(&a.cwd, "ws-srv").is_none());

    gate.set(7, &[PERMISSION_CONFIG_SHARED_MCP]);
    assert!(!shared.is_workspace_server_enabled(&a.cwd, "ws-srv"));

    shared.release_workspace_servers(&a.cwd);
    assert!(shared.workspace_server_ids(&a.cwd).is_empty());
    assert!(!shared.workspace_projection_live(&a.cwd, a.layer, &a.pin));
}

#[test]
fn w08_global_literal_precedence_both_orders_and_caller_scope_guard() {
    let gate = Arc::new(FakeGate::new(2, &[PERMISSION_CONFIG_SHARED_MCP]));
    let global_id = McpServerId::parse("ws-g").unwrap();
    let mut global_cfg = McpConfig::default();
    global_cfg.servers.insert(global_id, project_config(4401));

    // Order 1: global literal `ws-g` configured first -> project `ws-g` omitted, `ws-keep` kept.
    let shared = McpShared::new(global_cfg.clone(), 1);
    shared.set_workspace_services(Some(gate.clone() as Arc<dyn WorkspaceTrustGate>));
    let a = setup_fixture(&shared, "/ws/a", ConfigSourceLayer::ProjectShared, &gate);
    install_project(&shared, &a, "g", "ws-g");
    let digest_keep = install_project(&shared, &a, "keep", "ws-keep");
    assert!(shared.project_server_binding(&a.cwd, "ws-g").is_none());
    assert!(shared.project_server_binding(&a.cwd, "ws-keep").is_some());
    assert_eq!(shared.workspace_command_server_ids(&a.cwd), vec!["ws-keep".to_string()]);

    // Order 2: remove global claimant, admit+enable project `ws-g`, then late global `ws-g` cutover.
    assert!(shared.apply_config(McpConfig::default()));
    let digest_g = install_project(&shared, &a, "g", "ws-g");
    assert!(enable_project(&shared, &a, "ws-g", &digest_g));
    assert!(enable_project(&shared, &a, "ws-keep", &digest_keep));
    assert!(shared.apply_config(global_cfg));
    assert!(shared.project_server_binding(&a.cwd, "ws-g").is_none());
    assert!(!shared.is_workspace_server_enabled(&a.cwd, "ws-g"));
    assert!(shared.is_workspace_server_enabled(&a.cwd, "ws-keep"), "non-colliding project server survives global cutover");
    assert!(shared.command_global_target("ws-g").is_some());

    // Caller SESSION_META guard: only exact inherited canonical directory admits the binding.
    let binding = shared.project_server_binding(&a.cwd, "ws-keep").unwrap();
    let scope_a = scope_for(Some(&a.cwd));
    let scope_b = scope_for(Some(Path::new("/ws/b")));
    let scope_none = scope_for(None);
    assert!(shared.project_binding_live(&binding, Some(&scope_a)));
    assert!(!shared.project_binding_live(&binding, Some(&scope_b)));
    assert!(!shared.project_binding_live(&binding, Some(&scope_none)));
    assert!(shared.project_scope_binding(&scope_a, "ws-keep").is_some());
    assert!(shared.project_scope_binding(&scope_b, "ws-keep").is_none());
}
