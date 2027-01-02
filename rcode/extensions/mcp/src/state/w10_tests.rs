//! W10 gate proofs for project MCP manual opt-in across revoke/re-grant and missed hints
//! (`MCP-API-01`, `MCP-API-06`, `WTC-API-01` `revocation_generations`).

use super::{McpShared, WorkspaceServerEntry, WorkspaceToolPin};
use super::workspace_storage_fixture::TestWorkspaceStorage;
use crate::config::{McpConfig, McpServerConfig};
use crate::server::reconcile_workspace_datastore_entry;
use crate::state::enable_namespace;
use rcode_config_contract::{
    ConfigScope, ConfigSourceLayer, Disclosure, SourcedConfigRead, SourcedConfigReadInput,
    WorkspaceProjectionSource, WorkspaceProjectionSubscription,
};
use rcode_core::{ConfigResolutionContext, ConfigSnapshot, Scope};
use rcode_protocol::{DataExpectation, WorkspaceStorage};
use rcode_workspace_trust_contract::{
    WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustSnapshot, PERMISSION_CONFIG_SHARED_MCP,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};


struct FakeGate {
    snapshot: Mutex<WorkspaceTrustSnapshot>,
}

impl FakeGate {
    fn new(generation: u64, permissions: &[&str]) -> Self {
        Self {
            snapshot: Mutex::new(Self::make(generation, permissions, &[])),
        }
    }

    fn make(generation: u64, permissions: &[&str], stamps: &[(&str, u64)]) -> WorkspaceTrustSnapshot {
        WorkspaceTrustSnapshot {
            generation,
            permission_version: 1,
            permissions: permissions.iter().map(|id| (*id).to_string()).collect::<BTreeSet<_>>(),
            revocation_generations: stamps.iter().map(|(id, s)| ((*id).to_string(), *s)).collect(),
            revocations_known: true,
        }
    }

    fn set(&self, snapshot: WorkspaceTrustSnapshot) {
        *self.snapshot.lock().unwrap() = snapshot;
    }
}

impl WorkspaceTrustGate for FakeGate {
    fn snapshot(&self, _w: &Path) -> WorkspaceTrustSnapshot {
        self.snapshot.lock().unwrap().clone()
    }

    fn load<'a>(&'a self, _cwd: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
        let snapshot = self.snapshot.lock().unwrap().clone();
        Box::pin(async move { Ok(snapshot) })
    }
}

struct FakeSource {
    current: Mutex<(u64, Option<Arc<SourcedConfigRead>>)>,
}

impl WorkspaceProjectionSource for FakeSource {
    fn read(&self) -> Option<Arc<SourcedConfigRead>> {
        self.current.lock().unwrap().1.clone()
    }

    fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
        self.current.lock().unwrap().clone()
    }

    fn current_revision(&self) -> u64 {
        self.current.lock().unwrap().0
    }

    fn changed(&self) -> rcode_config_contract::WorkspaceRevisionFuture<'_> {
        Box::pin(std::future::pending())
    }

    fn release_lease(&self) {}
}

struct Fx {
    cwd: PathBuf,
    layer_snapshot: Arc<ConfigSnapshot>,
    source: Arc<FakeSource>,
    shared: Arc<McpShared>,
    gate: Arc<FakeGate>,
    scope: Scope,
    store: Arc<TestWorkspaceStorage>,
    digest: String,
    config: McpServerConfig,
}

fn sourced_read(cwd: &Path, layer: &Arc<ConfigSnapshot>, trust_gen: u64) -> Arc<SourcedConfigRead> {
    Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
        scope: ConfigScope::Workspace { canonical_cwd: cwd.to_path_buf() },
        snapshot: Arc::clone(layer),
        global_layer: None,
        project_shared: Some(Arc::clone(layer)),
        project_local: None,
        aggregate_source: Disclosure::Withheld,
        field_sources: Vec::new(),
        trust_generation: Some(trust_gen),
        global_fallback: false,
    }))
}

fn fixture(revision: u64) -> Fx {
    let cwd = PathBuf::from("/tmp/w10-gate-ws");
    let doc = serde_json::json!({
        "mcp": { "servers": { "srv": { "transport": "stdio", "command": "ws-bin" } } }
    });
    let layer_snapshot = ConfigSnapshot::detached(doc.as_object().unwrap().clone(), 1, 0);
    let global_cfg = McpConfig::default();
    let parsed = crate::config::parse_project_servers(
        layer_snapshot.document(),
        &ConfigResolutionContext::new(None),
        &global_cfg,
        &cwd,
    );
    let (_, config) = parsed.into_iter().next().unwrap();
    let digest = crate::bindings::project_identity_digest(&crate::config::McpServerId::parse("srv").unwrap(), &config, crate::config::project_server_raw_cwd(layer_snapshot.document(), "srv"));

    let gate = Arc::new(FakeGate::new(1, &[PERMISSION_CONFIG_SHARED_MCP]));
    let source = Arc::new(FakeSource {
        current: Mutex::new((revision, Some(sourced_read(&cwd, &layer_snapshot, 1)))),
    });
    let shared = Arc::new(McpShared::new(global_cfg, 1));
    shared.set_trust_gate(Some(gate.clone() as Arc<dyn WorkspaceTrustGate>));
    shared.register_workspace_cursor(
        &cwd,
        Arc::new(Mutex::new(WorkspaceProjectionSubscription::from_source(source.clone()))),
    );
    let store = Arc::new(TestWorkspaceStorage::default());
    let scope = Scope::new_root(serde_json::Map::new());
    scope.register_service::<dyn WorkspaceStorage>(store.clone()).unwrap();

    let fx = Fx { cwd, layer_snapshot, source, shared, gate, scope, store, digest, config };
    fx.apply_with_pin(1, revision);
    fx
}

impl Fx {
    fn entry(&self, trust_gen: u64, revision: u64) -> BTreeMap<String, WorkspaceServerEntry> {
        BTreeMap::from([(
            "ws-srv".to_string(),
            WorkspaceServerEntry {
                local_id: "srv".to_string(),
                config: self.config.clone(),
                identity_digest: self.digest.clone(),
                pin: WorkspaceToolPin {
                    canonical_cwd: self.cwd.clone(),
                    layer: ConfigSourceLayer::ProjectShared,
                    pinned_revision: revision,
                    pinned_layer: Arc::clone(&self.layer_snapshot),
                    pinned_trust_generation: trust_gen,
                },
            },
        )])
    }

    fn apply_with_pin(&self, trust_gen: u64, revision: u64) {
        *self.source.current.lock().unwrap() = (revision, Some(sourced_read(&self.cwd, &self.layer_snapshot, trust_gen)));
        let entries = self.entry(trust_gen, revision);
        self.shared.apply_workspace_servers(&self.cwd, entries);
    }


    async fn seed_datastore_opt_in(&self) {
        let entry = self.store.ensure(&self.cwd).await.unwrap();
        self.store.workspace_namespaces(&entry).unwrap()
            .set(&enable_namespace(), "srv", DataExpectation::Any,
                serde_json::json!({"v": 1, "enabled": true, "identity": self.digest}))
            .await.unwrap();
    }

    async fn has_datastore_record(&self) -> bool {
        let Some(entry) = self.store.lookup(&self.cwd).await.unwrap() else { return false; };
        self.store.workspace_namespaces(&entry).unwrap()
            .get(&enable_namespace(), "srv").await.unwrap().is_some()
    }

    async fn explicit_enable(&self) {
        self.seed_datastore_opt_in().await;
        let epoch = self.shared.workspace_server_fence_epoch(&self.cwd, "ws-srv");
        assert!(self.shared.confirm_workspace_local_enable_if_current(&self.cwd, "ws-srv", &self.digest, epoch));
    }
}

#[tokio::test]
async fn ws02_gate_revoke_retains_workspace_record_and_regrant_revalidates() {
    let fx = fixture(7);
    fx.explicit_enable().await;
    reconcile_workspace_datastore_entry(&fx.shared, &fx.scope, &fx.cwd, "ws-srv").await;
    assert!(fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));

    // Revoke `.mcp`: projection drops the server and live gate reports the grant removed.
    fx.gate.set(FakeGate::make(
        2,
        &[],
        &[(PERMISSION_CONFIG_SHARED_MCP, 2)],
    ));
    fx.shared.apply_workspace_servers(&fx.cwd, BTreeMap::new());
    assert!(fx.has_datastore_record().await, "revoke must retain the workspace enable record");

    // Re-grant with refreshed pin/read revalidates the retained opt-in.
    fx.gate.set(FakeGate::make(3, &[PERMISSION_CONFIG_SHARED_MCP], &[(PERMISSION_CONFIG_SHARED_MCP, 2)]));
    fx.apply_with_pin(3, 8);
    assert!(!fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));
    reconcile_workspace_datastore_entry(&fx.shared, &fx.scope, &fx.cwd, "ws-srv").await;
    assert!(fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));
    assert!(fx.has_datastore_record().await);
}

#[tokio::test]
async fn ws02_gate_missed_revoke_regrant_hints_revalidate_retained_opt_in() {
    let fx = fixture(7);
    fx.explicit_enable().await;
    assert!(fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));

    // Revoke (stamp 0 -> 4) then re-grant happen entirely between two observations.
    fx.gate.set(FakeGate::make(4, &[], &[(PERMISSION_CONFIG_SHARED_MCP, 4)]));
    fx.gate.set(FakeGate::make(5, &[PERMISSION_CONFIG_SHARED_MCP], &[(PERMISSION_CONFIG_SHARED_MCP, 4)]));

    // Even before any projection update or latch, stale opt-in fails closed immediately.
    assert!(!fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));

    // A current projection can revalidate the retained record.
    fx.apply_with_pin(5, 9);
    assert!(!fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));
    reconcile_workspace_datastore_entry(&fx.shared, &fx.scope, &fx.cwd, "ws-srv").await;
    assert!(fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));
    assert!(fx.has_datastore_record().await);
}

#[tokio::test]
async fn w10_gate_ordinary_projection_updates_and_unrelated_revokes_preserve_opt_in() {
    let fx = fixture(7);
    fx.explicit_enable().await;
    assert!(fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));

    // Ordinary config-layer update (new revision/layer pin) with unchanged `.mcp` grant/stamp.
    fx.apply_with_pin(1, 8);
    assert!(fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));
    assert!(fx.has_datastore_record().await);

    // Unrelated permission revocation advances only its own stamp; `.mcp` opt-in survives.
    fx.gate.set(FakeGate::make(
        2,
        &[PERMISSION_CONFIG_SHARED_MCP],
        &[("config.shared.skills", 2)],
    ));
    fx.apply_with_pin(2, 9);
    assert!(fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));
    assert!(fx.has_datastore_record().await);

    // Temporary omission from desired map while `.mcp` grant stays intact is not a revoke.
    fx.shared.apply_workspace_servers(&fx.cwd, BTreeMap::new());
    assert!(fx.has_datastore_record().await);
    fx.apply_with_pin(2, 10);
    reconcile_workspace_datastore_entry(&fx.shared, &fx.scope, &fx.cwd, "ws-srv").await;
    assert!(fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));
}

#[tokio::test]
async fn ws02_passive_digest_mismatch_disables_without_mutating_record() {
    let fx = fixture(7);
    fx.explicit_enable().await;
    reconcile_workspace_datastore_entry(&fx.shared, &fx.scope, &fx.cwd, "ws-srv").await;
    assert!(fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));

    let mut changed = fx.config.clone();
    changed.timeout_ms = 5_000;
    if let crate::config::McpServerTransport::Stdio { command, .. } = &mut changed.transport { *command = "other-bin".into(); }
    let other_digest = crate::bindings::project_identity_digest(&crate::config::McpServerId::parse("srv").unwrap(), &changed, crate::config::project_server_raw_cwd(fx.layer_snapshot.document(), "srv"));
    let mut entries = fx.entry(1, 11);
    entries.get_mut("ws-srv").unwrap().identity_digest = other_digest;
    fx.shared.apply_workspace_servers(&fx.cwd, entries);
    reconcile_workspace_datastore_entry(&fx.shared, &fx.scope, &fx.cwd, "ws-srv").await;
    assert!(!fx.shared.is_workspace_server_enabled(&fx.cwd, "ws-srv"));
    assert!(fx.has_datastore_record().await, "passive mismatch must leave the stored record untouched");
}

#[tokio::test]
async fn ws02_relocated_workspace_revalidates_same_record_under_live_trust() {
    let from = Path::new("/tmp/ws02-reloc-from");
    let to = Path::new("/tmp/ws02-reloc-to");
    let store = Arc::new(TestWorkspaceStorage::default());
    let scope = Scope::new_root(serde_json::Map::new());
    scope.register_service::<dyn WorkspaceStorage>(store.clone()).unwrap();

    let gate = Arc::new(FakeGate::new(1, &[PERMISSION_CONFIG_SHARED_MCP]));
    let shared = Arc::new(McpShared::new(McpConfig::default(), 1));
    shared.set_trust_gate(Some(gate.clone() as Arc<dyn WorkspaceTrustGate>));
    let doc = serde_json::json!({"mcp": {"servers": {"srv": {"transport": "stdio", "command": "ws-bin", "cwd": "rel/../bin"}}}});
    let layer = ConfigSnapshot::detached(doc.as_object().unwrap().clone(), 1, 0);
    let ctx = ConfigResolutionContext::new(None);
    let (_, config) = crate::config::parse_project_servers(layer.document(), &ctx, &McpConfig::default(), from).into_iter().next().unwrap();
    let entries = |cwd: &Path, generation: u64, revision: u64| {
        let digest = crate::bindings::project_identity_digest(&crate::config::McpServerId::parse("srv").unwrap(), &config, crate::config::project_server_raw_cwd(layer.document(), "srv"));
        BTreeMap::from([("ws-srv".to_string(), WorkspaceServerEntry {
            local_id: "srv".into(),
            identity_digest: digest,
            config: config.clone(),
            pin: WorkspaceToolPin { canonical_cwd: cwd.to_path_buf(), layer: ConfigSourceLayer::ProjectShared, pinned_revision: revision, pinned_layer: layer.clone(), pinned_trust_generation: generation },
        })])
    };
    let old_entries = entries(from, 1, 1);
    let digest = old_entries["ws-srv"].identity_digest.clone();
    let source = Arc::new(FakeSource { current: Mutex::new((1, Some(sourced_read(from, &layer, 1)))) });
    shared.register_workspace_cursor(from, Arc::new(Mutex::new(WorkspaceProjectionSubscription::from_source(source.clone()))));
    shared.apply_workspace_servers(from, old_entries);
    let ns = store.workspace_namespaces(&store.ensure(from).await.unwrap()).unwrap();
    ns.set(&enable_namespace(), "srv", DataExpectation::Any, serde_json::json!({"v": 1, "enabled": true, "identity": digest})).await.unwrap();
    reconcile_workspace_datastore_entry(&shared, &scope, from, "ws-srv").await;
    assert!(shared.is_workspace_server_enabled(from, "ws-srv"));

    let outcome = store.transaction().await.unwrap().relocate(from, to).await.unwrap();
    assert_eq!(outcome.value.id, store.lookup(to).await.unwrap().unwrap().id);
    assert_eq!(entries(to, 1, 2)["ws-srv"].identity_digest, digest);
    shared.register_workspace_cursor(to, Arc::new(Mutex::new(WorkspaceProjectionSubscription::from_source(Arc::new(FakeSource { current: Mutex::new((2, Some(sourced_read(to, &layer, 1)))) })))));
    shared.apply_workspace_servers(to, entries(to, 1, 2));

    // Live trust denied at destination stays off with zero record mutation.
    gate.set(FakeGate::make(2, &[], &[(PERMISSION_CONFIG_SHARED_MCP, 2)]));
    reconcile_workspace_datastore_entry(&shared, &scope, to, "ws-srv").await;
    assert!(!shared.is_workspace_server_enabled(to, "ws-srv"));
    let relocated_entry = store.lookup(to).await.unwrap().unwrap();
    let moved_ns = store.workspace_namespaces(&relocated_entry).unwrap();
    assert_eq!(relocated_entry.id, outcome.value.id);
    assert!(moved_ns.get(&enable_namespace(), "srv").await.unwrap().is_some());
    assert!(ns.get(&enable_namespace(), "srv").await.is_err(), "pre-relocation handle must fail binding revalidation");

    // Restored live trust with refreshed projection pin resumes the retained record without a new explicit enable.
    gate.set(FakeGate::make(3, &[PERMISSION_CONFIG_SHARED_MCP], &[(PERMISSION_CONFIG_SHARED_MCP, 2)]));
    shared.register_workspace_cursor(to, Arc::new(Mutex::new(WorkspaceProjectionSubscription::from_source(Arc::new(FakeSource { current: Mutex::new((3, Some(sourced_read(to, &layer, 3)))) })))));
    shared.apply_workspace_servers(to, entries(to, 3, 3));
    reconcile_workspace_datastore_entry(&shared, &scope, to, "ws-srv").await;
    assert!(shared.is_workspace_server_enabled(to, "ws-srv"));
}

#[tokio::test]
async fn ws02_workspace_handles_are_isolated_and_revalidate_after_relocation() {
    let store = TestWorkspaceStorage::default();
    let a = Path::new("/tmp/ws02-a");
    let b = Path::new("/tmp/ws02-b");
    let moved = Path::new("/tmp/ws02-moved");
    let entry_a = store.ensure(a).await.unwrap();
    let entry_b = store.ensure(b).await.unwrap();
    let handle_a = store.workspace_namespaces(&entry_a).unwrap();
    let handle_b = store.workspace_namespaces(&entry_b).unwrap();
    handle_a.set(&enable_namespace(), "srv", DataExpectation::Absent, serde_json::json!({"enabled": true})).await.unwrap();
    assert!(handle_a.get(&enable_namespace(), "srv").await.unwrap().is_some());
    assert!(handle_b.get(&enable_namespace(), "srv").await.unwrap().is_none());
    let outcome = store.transaction().await.unwrap().relocate(a, moved).await.unwrap();
    assert!(handle_a.get(&enable_namespace(), "srv").await.is_err());
    let moved_handle = store.workspace_namespaces(&outcome.value).unwrap();
    assert!(moved_handle.get(&enable_namespace(), "srv").await.unwrap().is_some());
}
