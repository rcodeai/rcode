//! Per-canonical-cwd project MCP registries, enable/fence state, connections and pin guards.

use super::{
    lock, read, write, DataStoreRecordState, LiveConnectionSlot, McpShared,
    ServerEnableState, WorkspaceToolPin,
};
use crate::config::{McpAuthConfig, McpServerConfig, McpServerTransport, ToolPolicy};
use crate::transport::{CancellationToken, McpConnection};
use rcode_config_contract::{ConfigSourceLayer, WorkspaceProjectionSubscription};
use rcode_core::Scope;
use rcode_protocol::{DeferredToolMode, SessionController, SessionId};
use rcode_workspace_trust_contract::{
    WorkspaceTrustGate, WorkspaceTrustSnapshot, PERMISSION_CONFIG_LOCAL_MCP,
    PERMISSION_CONFIG_SHARED_MCP,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

pub type WorkspaceProjectionPin = WorkspaceToolPin;


/// Target-workspace selector resolution from currently live sessions only (never trust proof).
pub async fn live_session_cwd(scope: &Scope, session_id: Option<&SessionId>) -> Option<PathBuf> {
    let id = session_id?;
    let controller = scope.service::<dyn SessionController>()?;
    let active = controller.list_active_sessions().await.ok()?;
    active
        .into_iter()
        .find(|meta| &meta.session_id == id)
        .and_then(|meta| meta.directory)
}

fn project_permission(layer: ConfigSourceLayer) -> Option<&'static str> {
    match layer {
        ConfigSourceLayer::ProjectShared => Some(PERMISSION_CONFIG_SHARED_MCP),
        ConfigSourceLayer::ProjectLocal => Some(PERMISSION_CONFIG_LOCAL_MCP),
        ConfigSourceLayer::Global => None,
    }
}

fn layer_admission_stamp(trust: &WorkspaceTrustSnapshot, layer: ConfigSourceLayer) -> u64 {
    project_permission(layer)
        .map(|permission| trust.revocation_generations.get(permission).copied().unwrap_or(0))
        .unwrap_or(0)
}

/// Positive revoke or intervening revoke+regrant for this layer since `admission_stamp`.
/// Ordinary projection updates (permission still granted, stamp unchanged) never match.
fn layer_revoked_since(
    trust: &WorkspaceTrustSnapshot,
    layer: ConfigSourceLayer,
    admission_stamp: u64,
) -> bool {
    let Some(permission) = project_permission(layer) else {
        return true;
    };
    if !trust.is_granted(permission) {
        return true;
    }
    trust.revocations_known && layer_admission_stamp(trust, layer) > admission_stamp
}

#[derive(Clone)]
pub struct WorkspaceServerEntry {
    pub local_id: String,
    pub config: McpServerConfig,
    pub identity_digest: String,
    pub pin: WorkspaceToolPin,
}

impl WorkspaceServerEntry {
    pub fn enable_key(&self, _canonical_cwd: &Path) -> String {
        self.local_id.clone()
    }
}

#[derive(Clone)]
struct StoredProjectServer {
    local_id: String,
    config: McpServerConfig,
    identity_digest: String,
    pin: WorkspaceToolPin,
    config_generation: u64,
    connection_epoch: u64,
    revocation_stamp: u64,
}

pub(super) struct WorkspaceSlot {
    next_generation: u64,
    next_connection_epoch: u64,
    servers: BTreeMap<String, StoredProjectServer>,
    enable: HashMap<String, ServerEnableState>,
    sequences: HashMap<String, Arc<tokio::sync::Mutex<()>>>,
}

impl Default for WorkspaceSlot {
    fn default() -> Self {
        Self {
            next_generation: 1,
            next_connection_epoch: 1,
            servers: BTreeMap::new(),
            enable: HashMap::new(),
            sequences: HashMap::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpCommandTarget {
    pub data_key: String,
    pub server_id: String,
    pub canonical_cwd: Option<PathBuf>,
}

#[derive(Clone, Debug)]
pub struct ProjectServerBinding {
    pub canonical_cwd: PathBuf,
    pub local_id: String,
    pub server_id: String,
    pub layer: ConfigSourceLayer,
    pub config: McpServerConfig,
    pub identity_digest: String,
    pub pin: WorkspaceToolPin,
    pub config_generation: u64,
    pub connection_epoch: u64,
}

impl ProjectServerBinding {
    pub fn datastore_key(&self) -> String {
        self.local_id.clone()
    }

    pub fn effective_server_id(&self) -> &str {
        &self.server_id
    }
}

fn binding_from_stored(cwd: &Path, server_id: &str, stored: &StoredProjectServer) -> ProjectServerBinding {
    ProjectServerBinding {
        canonical_cwd: cwd.to_path_buf(),
        local_id: stored.local_id.clone(),
        server_id: server_id.to_string(),
        layer: stored.pin.layer,
        config: stored.config.clone(),
        identity_digest: stored.identity_digest.clone(),
        pin: stored.pin.clone(),
        config_generation: stored.config_generation,
        connection_epoch: stored.connection_epoch,
    }
}

fn local_id_from_ws_id(effective_or_local: &str) -> &str {
    effective_or_local.strip_prefix("ws-").unwrap_or(effective_or_local)
}

fn cursor_snapshot(
    subscription: &Arc<Mutex<WorkspaceProjectionSubscription>>,
) -> (u64, Option<Arc<rcode_config_contract::SourcedConfigRead>>) {
    lock(subscription).snapshot_read()
}

fn pin_live_with_cursor(
    canonical_cwd: &Path,
    layer: ConfigSourceLayer,
    pin: &WorkspaceToolPin,
    cursor: &Arc<Mutex<WorkspaceProjectionSubscription>>,
    gate: &dyn WorkspaceTrustGate,
) -> bool {
    if pin.canonical_cwd != canonical_cwd || pin.layer != layer {
        return false;
    }
    let Some(permission) = project_permission(layer) else {
        return false;
    };
    let (revision, read_opt) = cursor_snapshot(cursor);
    if revision != pin.pinned_revision {
        return false;
    }
    let Some(read) = read_opt else {
        return false;
    };
    if read.is_global_fallback() {
        return false;
    }
    let Some(layer_snapshot) = read.layer_snapshot(layer) else {
        return false;
    };
    if !Arc::ptr_eq(&layer_snapshot, &pin.pinned_layer) {
        return false;
    }
    let trust = gate.snapshot(canonical_cwd);
    trust.generation == pin.pinned_trust_generation
        && trust.is_granted(permission)
        && read.trust_generation() == Some(trust.generation)
}

impl McpShared {
    pub fn set_trust_gate(&self, gate: Option<Arc<dyn WorkspaceTrustGate>>) {
        *write(&self.trust_gate) = gate;
    }

    pub fn set_workspace_trust_gate(&self, gate: Option<Arc<dyn WorkspaceTrustGate>>) {
        self.set_trust_gate(gate);
    }

    pub fn set_workspace_services(&self, gate: Option<Arc<dyn WorkspaceTrustGate>>) {
        self.set_trust_gate(gate);
    }

    pub fn attach_root_scope(&self, scope: Scope) {
        self.set_trust_gate(scope.service::<dyn WorkspaceTrustGate>());
        *write(&self.root_scope) = Some(scope);
    }

    pub fn attach_services_from_scope(&self, scope: &Scope) {
        self.attach_root_scope(scope.clone());
    }

    pub fn trust_gate(&self) -> Option<Arc<dyn WorkspaceTrustGate>> {
        read(&self.trust_gate)
            .clone()
            .or_else(|| read(&self.root_scope).as_ref().and_then(|scope| scope.service::<dyn WorkspaceTrustGate>()))
    }

    pub fn register_workspace_cursor(
        &self,
        cwd: &Path,
        cursor: Arc<Mutex<WorkspaceProjectionSubscription>>,
    ) {
        lock(&self.workspace_cursors).insert(cwd.to_path_buf(), cursor);
    }

    pub fn remove_workspace_cursor(&self, cwd: &Path) {
        lock(&self.workspace_cursors).remove(cwd);
    }

    /// Zero-I/O level projection pin check against the registered workspace cursor and live gate.
    pub fn workspace_projection_live(
        &self,
        canonical_cwd: &Path,
        layer: ConfigSourceLayer,
        pin: &WorkspaceToolPin,
    ) -> bool {
        let Some(gate) = self.trust_gate() else {
            return false;
        };
        let cursor = lock(&self.workspace_cursors).get(canonical_cwd).cloned();
        match cursor {
            Some(cursor) => pin_live_with_cursor(canonical_cwd, layer, pin, &cursor, gate.as_ref()),
            None => false,
        }
    }

    fn workspace_pin_live(&self, canonical_cwd: &Path, layer: ConfigSourceLayer, pin: &WorkspaceToolPin) -> bool {
        self.workspace_projection_live(canonical_cwd, layer, pin)
    }

    fn global_has_server(&self, server_id: &str) -> bool {
        read(&self.live).config.servers.keys().any(|id| id.as_str() == server_id)
    }

    pub fn apply_workspace_servers(&self, cwd: &Path, servers: BTreeMap<String, WorkspaceServerEntry>) {
        let global_ids: HashSet<String> = read(&self.live)
            .config
            .servers
            .keys()
            .map(|id| id.as_str().to_string())
            .collect();
        let filtered: BTreeMap<String, WorkspaceServerEntry> = servers
            .into_iter()
            .filter(|(id, _)| !global_ids.contains(id.as_str()))
            .collect();

        let mut unpublish: BTreeSet<(PathBuf, String)> = BTreeSet::new();
        let mut cancelled: Vec<LiveConnectionSlot> = Vec::new();
        let trust_now = self.trust_gate().map(|gate| gate.snapshot(cwd));
        let mut changed = false;
        {
            let _fence = self.mutation_fence();
            let mut slots = lock(&self.workspace_slots);
            let mut conns = lock(&self.workspace_connections);
            let slot = slots.entry(cwd.to_path_buf()).or_default();
            let mut next_servers = slot.servers.clone();
            let ids: BTreeSet<String> = slot.servers.keys().chain(filtered.keys()).cloned().collect();

            for id in ids {
                let old = slot.servers.get(&id).cloned();
                let new = filtered.get(&id);
                match (old, new) {
                    (Some(_old), None) => {
                        next_servers.remove(&id);
                        let state = slot.enable.entry(id.clone()).or_default();
                        state.verified_digest = None;
                        state.fence_epoch = state.fence_epoch.wrapping_add(1);
                        if let Some(conn) = conns.remove(&(cwd.to_path_buf(), id.clone())) {
                            cancelled.push(conn);
                        }
                        unpublish.insert((cwd.to_path_buf(), id));
                        changed = true;
                    }
                    (None, Some(new)) => {
                        let generation = slot.next_generation;
                        slot.next_generation = slot.next_generation.wrapping_add(1);
                        let connection_epoch = slot.next_connection_epoch;
                        slot.next_connection_epoch = slot.next_connection_epoch.wrapping_add(1);
                        let revocation_stamp = trust_now
                            .as_ref()
                            .map(|t| layer_admission_stamp(t, new.pin.layer))
                            .unwrap_or(0);
                        next_servers.insert(
                            id.clone(),
                            StoredProjectServer {
                                local_id: new.local_id.clone(),
                                config: new.config.clone(),
                                identity_digest: new.identity_digest.clone(),
                                pin: new.pin.clone(),
                                config_generation: generation,
                                connection_epoch,
                                revocation_stamp,
                            },
                        );
                        slot.enable.entry(id.clone()).or_default();
                        changed = true;
                    }
                    (Some(old), Some(new)) => {
                        let identity_changed = old.identity_digest != new.identity_digest;
                        let reconnect_changed = identity_changed
                            || old.config.timeout_ms != new.config.timeout_ms
                            || old.config.protocol_version != new.config.protocol_version
                            || !same_transport(&old.config, &new.config);
                        let pin_changed = old.pin.pinned_revision != new.pin.pinned_revision
                            || old.pin.pinned_trust_generation != new.pin.pinned_trust_generation
                            || old.pin.layer != new.pin.layer
                            || !Arc::ptr_eq(&old.pin.pinned_layer, &new.pin.pinned_layer);
                        let revoked_now = trust_now
                            .as_ref()
                            .is_some_and(|t| layer_revoked_since(t, old.pin.layer, old.revocation_stamp));
                        let next_revocation_stamp = trust_now
                            .as_ref()
                            .map(|t| layer_admission_stamp(t, new.pin.layer))
                            .unwrap_or(old.revocation_stamp);
                        let config_generation = if identity_changed
                            || reconnect_changed
                            || pin_changed
                            || revoked_now
                            || old.config != new.config
                        {
                            let generation = slot.next_generation;
                            slot.next_generation = slot.next_generation.wrapping_add(1);
                            changed = true;
                            generation
                        } else {
                            old.config_generation
                        };
                        let mut connection_epoch = if reconnect_changed {
                            let epoch = slot.next_connection_epoch;
                            slot.next_connection_epoch = slot.next_connection_epoch.wrapping_add(1);
                            epoch
                        } else {
                            old.connection_epoch
                        };
                        if identity_changed {
                            let state = slot.enable.entry(id.clone()).or_default();
                            state.verified_digest = None;
                            state.fence_epoch = state.fence_epoch.wrapping_add(1);
                        }
                        if revoked_now {
                            let state = slot.enable.entry(id.clone()).or_default();
                            state.verified_digest = None;
                            state.fence_epoch = state.fence_epoch.wrapping_add(1);
                            if let Some(conn) = conns.remove(&(cwd.to_path_buf(), id.clone())) {
                                cancelled.push(conn);
                            }
                            unpublish.insert((cwd.to_path_buf(), id.clone()));
                            if !reconnect_changed {
                                let epoch = slot.next_connection_epoch;
                                slot.next_connection_epoch = slot.next_connection_epoch.wrapping_add(1);
                                connection_epoch = epoch;
                            }
                        }
                        if reconnect_changed {
                            if let Some(conn) = conns.remove(&(cwd.to_path_buf(), id.clone())) {
                                cancelled.push(conn);
                            }
                            unpublish.insert((cwd.to_path_buf(), id.clone()));
                        } else if config_generation != old.config_generation {
                            if let Some(conn) = conns.get_mut(&(cwd.to_path_buf(), id.clone())) {
                                conn.config_generation = config_generation;
                            }
                        }
                        next_servers.insert(
                            id,
                            StoredProjectServer {
                                local_id: new.local_id.clone(),
                                config: new.config.clone(),
                                identity_digest: new.identity_digest.clone(),
                                pin: new.pin.clone(),
                                config_generation,
                                connection_epoch,
                                revocation_stamp: next_revocation_stamp,
                            },
                        );
                    }
                    (None, None) => {}
                }
            }
            slot.servers = next_servers;
        }
        for conn in cancelled {
            conn.cancel.cancel();
        }
        self.clear_project_unpublished(unpublish);
        if changed {
            self.wake_reconcile();
        }
    }

    pub fn install_workspace_servers(&self, cwd: &Path, servers: BTreeMap<String, WorkspaceServerEntry>) {
        self.apply_workspace_servers(cwd, servers);
    }

    pub fn workspace_worker_ids(&self) -> Vec<(PathBuf, String)> {
        let mut out = Vec::new();
        for (cwd, slot) in lock(&self.workspace_slots).iter() {
            for id in slot.servers.keys() {
                if !self.global_has_server(id) {
                    out.push((cwd.clone(), id.clone()));
                }
            }
        }
        out
    }

    pub fn workspace_server_ids(&self, cwd: &Path) -> Vec<String> {
        lock(&self.workspace_slots)
            .get(cwd)
            .map(|slot| {
                slot.servers
                    .keys()
                    .filter(|id| !self.global_has_server(id))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn workspace_command_server_ids(&self, canonical_cwd: &Path) -> Vec<String> {
        self.workspace_server_ids(canonical_cwd)
    }

    pub fn scoped_command_server_ids(&self, cwd: Option<&Path>) -> Vec<String> {
        let mut ids: BTreeSet<String> = read(&self.live)
            .config
            .servers
            .keys()
            .map(|id| id.as_str().to_string())
            .collect();
        if let Some(cwd) = cwd {
            ids.extend(self.workspace_server_ids(cwd));
        }
        ids.into_iter().collect()
    }

    pub fn workspace_server_pin(&self, cwd: &Path, server_id: &str) -> Option<WorkspaceToolPin> {
        let slots = lock(&self.workspace_slots);
        slots.get(cwd)?.servers.get(server_id).map(|stored| stored.pin.clone())
    }

    pub fn project_server_binding(&self, canonical_cwd: &Path, effective_server_id: &str) -> Option<ProjectServerBinding> {
        if self.global_has_server(effective_server_id) {
            return None;
        }
        let slots = lock(&self.workspace_slots);
        let stored = slots.get(canonical_cwd)?.servers.get(effective_server_id)?;
        Some(binding_from_stored(canonical_cwd, effective_server_id, stored))
    }

    pub fn project_server_bindings(&self, canonical_cwd: &Path) -> Vec<ProjectServerBinding> {
        self.workspace_server_ids(canonical_cwd)
            .into_iter()
            .filter_map(|id| self.project_server_binding(canonical_cwd, &id))
            .collect()
    }

    pub fn command_project_binding(&self, canonical_cwd: &Path, effective_server_id: &str) -> Option<ProjectServerBinding> {
        self.project_server_binding(canonical_cwd, effective_server_id)
    }

    pub fn project_scope_binding(&self, scope: &Scope, effective_server_id: &str) -> Option<ProjectServerBinding> {
        let meta = scope.get_inherited(&rcode_protocol::keys::SESSION_META).ok().flatten()?;
        let cwd = meta.directory?;
        let binding = self.project_server_binding(&cwd, effective_server_id)?;
        self.project_binding_live(&binding, Some(scope)).then_some(binding)
    }

    pub fn project_binding_live(&self, binding: &ProjectServerBinding, scope: Option<&Scope>) -> bool {
        if self.is_stop_ingress() {
            return false;
        }
        if let Some(scope) = scope {
            let directory = scope
                .get_inherited(&rcode_protocol::keys::SESSION_META)
                .ok()
                .flatten()
                .and_then(|meta| meta.directory);
            if directory.as_deref() != Some(binding.canonical_cwd.as_path()) {
                return false;
            }
        }
        let current = self.project_server_binding(&binding.canonical_cwd, &binding.server_id);
        let Some(current) = current else {
            return false;
        };
        if current.config_generation != binding.config_generation
            || current.identity_digest != binding.identity_digest
            || current.pin.pinned_revision != binding.pin.pinned_revision
            || current.pin.pinned_trust_generation != binding.pin.pinned_trust_generation
            || !Arc::ptr_eq(&current.pin.pinned_layer, &binding.pin.pinned_layer)
        {
            return false;
        }
        self.is_workspace_server_enabled(&binding.canonical_cwd, &binding.server_id)
    }

    pub fn project_worker_specs(&self, cwd: Option<&Path>) -> Vec<ProjectServerBinding> {
        let paths: Vec<PathBuf> = match cwd {
            Some(cwd) => vec![cwd.to_path_buf()],
            None => lock(&self.workspace_slots).keys().cloned().collect(),
        };
        let mut out = Vec::new();
        for path in paths {
            out.extend(self.project_server_bindings(&path));
        }
        out
    }

    pub fn workspace_server_connect_snapshot(&self, cwd: &Path, server_id: &str) -> Option<(u64, u64, String, McpServerConfig)> {
        if self.global_has_server(server_id) {
            return None;
        }
        let slots = lock(&self.workspace_slots);
        let stored = slots.get(cwd)?.servers.get(server_id)?;
        Some((
            stored.config_generation,
            stored.connection_epoch,
            stored.identity_digest.clone(),
            stored.config.clone(),
        ))
    }

    pub fn is_workspace_server_enabled(&self, cwd: &Path, server_id: &str) -> bool {
        if self.is_stop_ingress() || self.global_has_server(server_id) {
            return false;
        }
        let (pin, revocation_stamp) = {
            let slots = lock(&self.workspace_slots);
            let Some(slot) = slots.get(cwd) else {
                return false;
            };
            let Some(stored) = slot.servers.get(server_id) else {
                return false;
            };
            let enabled = slot
                .enable
                .get(server_id)
                .is_some_and(|state| {
                    !state.local_disabled
                        && state.verified_digest.as_deref() == Some(stored.identity_digest.as_str())
                });
            if !enabled {
                return false;
            }
            (stored.pin.clone(), stored.revocation_stamp)
        };
        if let Some(gate) = self.trust_gate() {
            let trust = gate.snapshot(cwd);
            if !trust.revocations_known || layer_revoked_since(&trust, pin.layer, revocation_stamp) {
                return false;
            }
        }
        self.workspace_pin_live(cwd, pin.layer, &pin)
    }

    pub fn workspace_is_server_enabled(&self, cwd: &Path, server_id: &str) -> bool {
        self.is_workspace_server_enabled(cwd, server_id)
    }

    pub fn is_workspace_server_unfenced(&self, cwd: &Path, server_id: &str) -> bool {
        !self.is_stop_ingress() && self.is_workspace_server_enabled(cwd, server_id)
    }

    pub fn workspace_server_fence_epoch(&self, cwd: &Path, server_id: &str) -> u64 {
        lock(&self.workspace_slots)
            .get(cwd)
            .and_then(|slot| slot.enable.get(server_id))
            .map(|state| state.fence_epoch)
            .unwrap_or(0)
    }

    pub fn workspace_server_operation_sequence(&self, cwd: &Path, server_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        lock(&self.workspace_slots)
            .entry(cwd.to_path_buf())
            .or_default()
            .sequences
            .entry(server_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    pub fn workspace_enable_key(&self, cwd: &Path, server_id_or_local_id: &str) -> String {
        let local = {
            let slots = lock(&self.workspace_slots);
            slots
                .get(cwd)
                .and_then(|slot| slot.servers.get(server_id_or_local_id))
                .map(|stored| stored.local_id.clone())
        }
        .unwrap_or_else(|| local_id_from_ws_id(server_id_or_local_id).to_string());
        local
    }


    pub fn apply_workspace_verified_datastore_state(
        &self,
        cwd: &Path,
        server_id: &str,
        record_state: DataStoreRecordState<'_>,
        expected_epoch: u64,
    ) -> bool {
        let trust_now = self.trust_gate().map(|gate| gate.snapshot(cwd));
        let outcome = {
            let _fence = self.mutation_fence();
            if !self.is_workspace_server_admitted_inner(cwd, server_id) {
                None
            } else {
                let current = {
                    let slots = lock(&self.workspace_slots);
                    slots.get(cwd).and_then(|slot| slot.servers.get(server_id)).map(|stored| (stored.identity_digest.clone(), stored.pin.clone(), stored.revocation_stamp))
                };
                match current {
                    None => None,
                    Some((_, pin, _)) if !self.workspace_pin_live(cwd, pin.layer, &pin) => {
                        let mut slots = lock(&self.workspace_slots);
                        let slot = slots.get_mut(cwd).expect("workspace checked above");
                        let state = slot.enable.entry(server_id.to_string()).or_default();
                        if state.fence_epoch == expected_epoch {
                            let changed = state.verified_digest.take().is_some();
                            Some((true, changed))
                        } else {
                            Some((false, false))
                        }
                    }
                    Some((digest, pin, revocation_stamp)) => {
                        let revoked_now = trust_now
                            .as_ref()
                            .is_none_or(|t| !t.revocations_known || layer_revoked_since(t, pin.layer, revocation_stamp));
                        let mut slots = lock(&self.workspace_slots);
                        let slot = slots.get_mut(cwd).expect("workspace checked above");
                        let state = slot.enable.entry(server_id.to_string()).or_default();
                        if state.fence_epoch != expected_epoch {
                            Some((false, false))
                        } else {
                            let before = (state.verified_digest.clone(), state.local_disabled);
                            match record_state {
                                DataStoreRecordState::Enabled(record_digest)
                                    if record_digest == digest && !revoked_now && !state.local_disabled =>
                                {
                                    state.verified_digest = Some(digest);
                                }
                                _ => state.verified_digest = None,
                            }
                            Some((true, before != (state.verified_digest.clone(), state.local_disabled)))
                        }
                    }
                }
            }
        };
        let Some((applied, changed)) = outcome else {
            return false;
        };
        if applied && changed {
            self.wake_reconcile();
        }
        applied
    }

    fn is_workspace_server_admitted_inner(&self, cwd: &Path, server_id: &str) -> bool {
        if self.is_stop_ingress() || self.global_has_server(server_id) {
            return false;
        }
        lock(&self.workspace_slots)
            .get(cwd)
            .is_some_and(|slot| slot.servers.contains_key(server_id))
    }

    pub fn confirm_workspace_local_enable_if_current(
        &self,
        cwd: &Path,
        server_id: &str,
        digest: &str,
        expected_epoch: u64,
    ) -> bool {
        let trust_now = self.trust_gate().map(|gate| gate.snapshot(cwd));
        let applied = {
            let _fence = self.mutation_fence();
            if !self.is_workspace_server_admitted_inner(cwd, server_id) {
                false
            } else {
                let current = {
                    let slots = lock(&self.workspace_slots);
                    slots.get(cwd).and_then(|slot| slot.servers.get(server_id)).map(|stored| (stored.identity_digest.clone(), stored.pin.clone()))
                };
                match current {
                    Some((current_digest, pin)) if current_digest == digest && self.workspace_pin_live(cwd, pin.layer, &pin) => {
                        let stamp_now = trust_now
                            .as_ref()
                            .map(|t| layer_admission_stamp(t, pin.layer))
                            .unwrap_or(0);
                        let mut slots = lock(&self.workspace_slots);
                        let slot = slots.get_mut(cwd).expect("workspace checked above");
                        let state = slot.enable.entry(server_id.to_string()).or_default();
                        if state.fence_epoch != expected_epoch {
                            false
                        } else {
                            state.local_disabled = false;
                            state.verified_digest = Some(digest.to_string());
                            if let Some(stored) = slot.servers.get_mut(server_id) {
                                stored.revocation_stamp = stamp_now;
                            }
                            true
                        }
                    }
                    _ => false,
                }
            }
        };
        if applied {
            self.wake_reconcile();
        }
        applied
    }

    pub fn install_workspace_live_connection(
        &self,
        cwd: &Path,
        server_id: &str,
        generation: u64,
        connection_epoch: u64,
        attempt_id: u64,
        conn: Arc<McpConnection>,
        cancel: CancellationToken,
    ) -> bool {
        let _fence = self.mutation_fence();
        if !self.is_workspace_server_enabled(cwd, server_id) {
            return false;
        }
        {
            let slots = lock(&self.workspace_slots);
            let matches = slots
                .get(cwd)
                .and_then(|slot| slot.servers.get(server_id))
                .is_some_and(|stored| stored.config_generation == generation && stored.connection_epoch == connection_epoch);
            if !matches {
                return false;
            }
        }
        lock(&self.workspace_connections).insert(
            (cwd.to_path_buf(), server_id.to_string()),
            LiveConnectionSlot { config_generation: generation, attempt_id, connection: conn, cancel },
        );
        true
    }

    pub fn remove_workspace_live_connection(&self, cwd: &Path, server_id: &str, attempt_id: u64) {
        let removed = {
            let _fence = self.mutation_fence();
            let mut conns = lock(&self.workspace_connections);
            let key = (cwd.to_path_buf(), server_id.to_string());
            if conns.get(&key).is_some_and(|slot| slot.attempt_id == attempt_id) {
                conns.remove(&key)
            } else {
                None
            }
        };
        if let Some(slot) = removed {
            slot.cancel.cancel();
        }
    }

    pub fn take_workspace_live_connection(&self, cwd: &Path, server_id: &str) -> Option<Arc<McpConnection>> {
        let slot = {
            let _fence = self.mutation_fence();
            lock(&self.workspace_connections).remove(&(cwd.to_path_buf(), server_id.to_string()))
        };
        slot.map(|slot| {
            slot.cancel.cancel();
            slot.connection
        })
    }

    pub fn current_workspace_connection(&self, cwd: &Path, server_id: &str) -> Option<(u64, u64, Arc<McpConnection>)> {
        if !self.is_workspace_server_enabled(cwd, server_id) {
            return None;
        }
        let current_gen = {
            let slots = lock(&self.workspace_slots);
            slots.get(cwd)?.servers.get(server_id)?.config_generation
        };
        let conns = lock(&self.workspace_connections);
        let slot = conns.get(&(cwd.to_path_buf(), server_id.to_string()))?;
        if slot.config_generation == current_gen {
            Some((slot.config_generation, slot.attempt_id, Arc::clone(&slot.connection)))
        } else {
            None
        }
    }

    pub fn workspace_connection_epoch(&self, cwd: &Path, server_id: &str) -> u64 {
        lock(&self.workspace_slots)
            .get(cwd)
            .and_then(|slot| slot.servers.get(server_id))
            .map(|stored| stored.connection_epoch)
            .unwrap_or(0)
    }

    pub fn local_disable_workspace_first(&self, cwd: &Path, server_id: &str) -> Option<Arc<McpConnection>> {
        self.disable_workspace_first_inner(cwd, server_id, true)
    }

    pub fn fence_workspace_server(&self, cwd: &Path, server_id: &str) -> Option<Arc<McpConnection>> {
        self.disable_workspace_first_inner(cwd, server_id, false)
    }

    fn disable_workspace_first_inner(&self, cwd: &Path, server_id: &str, latch: bool) -> Option<Arc<McpConnection>> {
        let removed = {
            let _fence = self.mutation_fence();
            if let Some(slot) = lock(&self.workspace_slots).get_mut(cwd) {
                let state = slot.enable.entry(server_id.to_string()).or_default();
                state.local_disabled = latch;
                state.verified_digest = None;
                state.fence_epoch = state.fence_epoch.wrapping_add(1);
            }
            lock(&self.workspace_connections).remove(&(cwd.to_path_buf(), server_id.to_string()))
        };
        self.clear_project_unpublished([(cwd.to_path_buf(), server_id.to_string())].into_iter().collect());
        self.wake_reconcile();
        removed.map(|slot| {
            slot.cancel.cancel();
            slot.connection
        })
    }

    pub fn release_workspace_servers(&self, cwd: &Path) {
        self.release_one_workspace(cwd);
    }

    pub fn release_workspace(&self, cwd: &Path) -> Vec<String> {
        self.release_one_workspace(cwd)
    }

    fn release_one_workspace(&self, cwd: &Path) -> Vec<String> {
        let (removed_ids, cancelled) = {
            let _fence = self.mutation_fence();
            let removed_ids: Vec<String> = {
                let mut slots = lock(&self.workspace_slots);
                let Some(slot) = slots.get_mut(cwd) else {
                    return Vec::new();
                };
                let ids: Vec<String> = slot.servers.keys().cloned().collect();
                for id in slot.servers.keys() {
                    let state = slot.enable.entry(id.clone()).or_default();
                    state.verified_digest = None;
                    state.local_disabled = false;
                    state.fence_epoch = state.fence_epoch.wrapping_add(1);
                }
                slot.servers.clear();
                ids
            };
            let mut conns = lock(&self.workspace_connections);
            let mut cancelled: Vec<LiveConnectionSlot> = Vec::new();
            for id in &removed_ids {
                if let Some(conn) = conns.remove(&(cwd.to_path_buf(), id.clone())) {
                    cancelled.push(conn);
                }
            }
            (removed_ids, cancelled)
        };
        lock(&self.workspace_cursors).remove(cwd);
        for conn in cancelled {
            conn.cancel.cancel();
        }
        self.clear_project_unpublished(removed_ids.iter().map(|id| (cwd.to_path_buf(), id.clone())).collect());
        self.wake_reconcile();
        removed_ids
    }

    pub fn release_all_workspace_servers(&self) {
        let cwds: Vec<PathBuf> = lock(&self.workspace_slots).keys().cloned().collect();
        for cwd in cwds {
            self.release_one_workspace(&cwd);
        }
        lock(&self.workspace_cursors).clear();
    }

    pub(super) fn enforce_global_server_precedence(&self) {
        let global_ids: HashSet<String> = read(&self.live)
            .config
            .servers
            .keys()
            .map(|id| id.as_str().to_string())
            .collect();
        if global_ids.is_empty() {
            return;
        }
        let mut unpublish: BTreeSet<(PathBuf, String)> = BTreeSet::new();
        let mut cancelled: Vec<CancellationToken> = Vec::new();
        {
            let _fence = self.mutation_fence();
            let mut slots = lock(&self.workspace_slots);
            let mut conns = lock(&self.workspace_connections);
            for (cwd, slot) in slots.iter_mut() {
                let colliding: Vec<String> = slot.servers.keys().filter(|id| global_ids.contains(*id)).cloned().collect();
                for id in colliding {
                    slot.servers.remove(&id);
                    let state = slot.enable.entry(id.clone()).or_default();
                    state.verified_digest = None;
                    state.fence_epoch = state.fence_epoch.wrapping_add(1);
                    if let Some(conn) = conns.remove(&(cwd.clone(), id.clone())) {
                        cancelled.push(conn.cancel);
                    }
                    unpublish.insert((cwd.clone(), id));
                }
            }
        }
        for token in cancelled {
            token.cancel();
        }
        self.clear_project_unpublished(unpublish);
    }

    fn clear_project_unpublished(&self, ids: BTreeSet<(PathBuf, String)>) {
        if ids.is_empty() {
            return;
        }
        if let Some(discovery) = self.attached_discovery() {
            for (cwd, id) in ids {
                discovery.clear_workspace_server(&cwd, &id);
            }
        }
    }

    pub fn workspace_server_tool_policy(&self, canonical_cwd: &Path, server_id: &str) -> Option<ToolPolicy> {
        self.scoped_server_tool_policy(Some(canonical_cwd), server_id)
    }

    pub fn workspace_server_effective_tool_mode(&self, canonical_cwd: &Path, server_id: &str) -> Option<DeferredToolMode> {
        self.scoped_server_effective_tool_mode(Some(canonical_cwd), server_id)
    }

    pub fn workspace_server_identity_digest(&self, canonical_cwd: &Path, server_id: &str) -> Option<String> {
        self.scoped_server_identity_digest(Some(canonical_cwd), server_id)
    }

    pub fn server_tool_policy_for(&self, workspace: Option<&Path>, server_id: &str) -> Option<ToolPolicy> {
        self.scoped_server_tool_policy(workspace, server_id)
    }

    pub fn server_effective_tool_mode_for(&self, workspace: Option<&Path>, server_id: &str) -> Option<DeferredToolMode> {
        self.scoped_server_effective_tool_mode(workspace, server_id)
    }

    pub fn server_auth_for(&self, workspace: Option<&Path>, server_id: &str) -> Option<McpAuthConfig> {
        self.scoped_server_auth(workspace, server_id)
    }

    pub fn server_config_for(&self, workspace: Option<&Path>, server_id: &str) -> Option<McpServerConfig> {
        self.scoped_server_config(workspace, server_id)
    }

    pub fn server_identity_digest_for(&self, workspace: Option<&Path>, server_id: &str) -> Option<String> {
        self.scoped_server_identity_digest(workspace, server_id)
    }

    pub fn server_timeout_ms_for(&self, workspace: Option<&Path>, server_id: &str) -> Option<u64> {
        self.scoped_server_timeout_ms(workspace, server_id)
    }

    pub fn is_server_enabled_for(&self, workspace: Option<&Path>, server_id: &str) -> bool {
        self.scoped_server_is_enabled(workspace, server_id)
    }

    pub fn is_server_unfenced_for(&self, workspace: Option<&Path>, server_id: &str) -> bool {
        self.scoped_server_unfenced(workspace, server_id)
    }

    pub fn live_connection_for(&self, workspace: Option<&Path>, server_id: &str, config_generation: u64, attempt_id: u64) -> Option<Arc<McpConnection>> {
        self.scoped_live_connection(workspace, server_id, config_generation, attempt_id)
    }

    pub fn current_connection_for(&self, workspace: Option<&Path>, server_id: &str) -> Option<(u64, u64, Arc<McpConnection>)> {
        self.scoped_current_connection(workspace, server_id)
    }

    pub fn scoped_server_config(&self, workspace: Option<&Path>, server_id: &str) -> Option<McpServerConfig> {
        if self.global_has_server(server_id) {
            return self.server_config(server_id);
        }
        let cwd = workspace?;
        lock(&self.workspace_slots).get(cwd)?.servers.get(server_id).map(|stored| stored.config.clone())
    }

    pub fn scoped_server_identity_digest(&self, workspace: Option<&Path>, server_id: &str) -> Option<String> {
        if self.global_has_server(server_id) {
            return self.server_identity_digest(server_id);
        }
        let cwd = workspace?;
        lock(&self.workspace_slots).get(cwd)?.servers.get(server_id).map(|stored| stored.identity_digest.clone())
    }

    pub fn scoped_server_tool_policy(&self, workspace: Option<&Path>, server_id: &str) -> Option<ToolPolicy> {
        self.scoped_server_config(workspace, server_id).map(|config| config.tool_policy)
    }

    pub fn scoped_server_effective_tool_mode(&self, workspace: Option<&Path>, server_id: &str) -> Option<DeferredToolMode> {
        let config = self.scoped_server_config(workspace, server_id)?;
        Some(config.effective_tool_mode(self.tool_mode()))
    }

    pub fn scoped_server_auth(&self, workspace: Option<&Path>, server_id: &str) -> Option<McpAuthConfig> {
        match self.scoped_server_config(workspace, server_id)?.transport {
            McpServerTransport::StreamableHttp { auth, .. } => auth,
            McpServerTransport::Stdio { .. } => None,
        }
    }

    pub fn scoped_server_timeout_ms(&self, workspace: Option<&Path>, server_id: &str) -> Option<u64> {
        self.scoped_server_config(workspace, server_id).map(|config| config.timeout_ms)
    }

    pub fn scoped_server_is_enabled(&self, workspace: Option<&Path>, server_id: &str) -> bool {
        if self.global_has_server(server_id) {
            return self.is_server_enabled(server_id);
        }
        workspace.is_some_and(|cwd| self.is_workspace_server_enabled(cwd, server_id))
    }

    pub fn scoped_server_unfenced(&self, workspace: Option<&Path>, server_id: &str) -> bool {
        !self.is_stop_ingress() && self.scoped_server_is_enabled(workspace, server_id)
    }

    pub fn scoped_server_fence_epoch(&self, workspace: Option<&Path>, server_id: &str) -> u64 {
        if self.global_has_server(server_id) || workspace.is_none() {
            return self.server_fence_epoch(server_id);
        }
        self.workspace_server_fence_epoch(workspace.expect("checked above"), server_id)
    }

    pub fn scoped_server_connection_epoch(&self, workspace: Option<&Path>, server_id: &str) -> u64 {
        if self.global_has_server(server_id) || workspace.is_none() {
            return self.server_connection_epoch(server_id);
        }
        self.workspace_connection_epoch(workspace.expect("checked above"), server_id)
    }

    pub fn scoped_server_operation_sequence(&self, workspace: Option<&Path>, server_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        if self.global_has_server(server_id) || workspace.is_none() {
            return self.server_operation_sequence(server_id);
        }
        self.workspace_server_operation_sequence(workspace.expect("checked above"), server_id)
    }

    pub fn scoped_live_connection(&self, workspace: Option<&Path>, server_id: &str, config_generation: u64, attempt_id: u64) -> Option<Arc<McpConnection>> {
        if self.global_has_server(server_id) || workspace.is_none() {
            return self.live_connection(server_id, config_generation, attempt_id);
        }
        let cwd = workspace.expect("checked above");
        if !self.is_workspace_server_enabled(cwd, server_id) {
            return None;
        }
        let current_gen = lock(&self.workspace_slots).get(cwd)?.servers.get(server_id)?.config_generation;
        if current_gen != config_generation {
            return None;
        }
        let conns = lock(&self.workspace_connections);
        let slot = conns.get(&(cwd.to_path_buf(), server_id.to_string()))?;
        (slot.config_generation == config_generation && slot.attempt_id == attempt_id)
            .then(|| Arc::clone(&slot.connection))
    }

    pub fn scoped_current_connection(&self, workspace: Option<&Path>, server_id: &str) -> Option<(u64, u64, Arc<McpConnection>)> {
        if self.global_has_server(server_id) || workspace.is_none() {
            return self.current_connection(server_id);
        }
        self.current_workspace_connection(workspace.expect("checked above"), server_id)
    }

    /// Resolves effective instructions bound to the exact already-verified `MapContext`
    /// owner kind (global vs workspace, never cross-falling back by ID), binding identity
    /// digest, config generation, workspace pin and connection `(generation, attempt_id)`.
    /// Closed or cancelled connections never supply handshake instructions; slot generation
    /// or attempt drift yields `Mismatch` so the VFS read is refused whole.
    pub(crate) fn bound_instructions_for_context(
        &self,
        context: &crate::discovery::MapContext,
    ) -> super::BoundInstructions {
        use crate::config::InstructionMode;
        use super::BoundInstructions::{Bound, Mismatch};

        if self.is_stop_ingress() {
            return Mismatch;
        }
        let _fence = self.mutation_fence();
        match &context.workspace {
            None => {
                let (mode, custom) = {
                    let live = read(&self.live);
                    if live.generation != context.config_generation
                        || live.digests.get(&context.server_id).map(String::as_str)
                            != Some(context.binding_identity_digest.as_str())
                    {
                        return Mismatch;
                    }
                    let Some((_, cfg)) = live
                        .config
                        .servers
                        .iter()
                        .find(|(id, _)| id.as_str() == context.server_id)
                    else {
                        return Mismatch;
                    };
                    (cfg.instructions, cfg.custom_instructions.clone())
                };
                if !self.is_server_enabled(&context.server_id) {
                    return Mismatch;
                }
                match mode {
                    InstructionMode::Disabled => Bound(None),
                    InstructionMode::Custom => {
                        Bound(custom.map(|text| ("custom", text)))
                    }
                    InstructionMode::Server => {
                        let slots = lock(&self.connections);
                        let Some(slot) = slots.get(&context.server_id) else {
                            return Bound(None);
                        };
                        if slot.config_generation != context.config_generation
                            || slot.attempt_id != context.attempt_id
                        {
                            return Mismatch;
                        }
                        if slot.cancel.is_cancelled() || slot.connection.is_closed() {
                            return Bound(None);
                        }
                        Bound(
                            slot.connection
                                .server_instructions()
                                .map(|text| ("server", text.to_owned())),
                        )
                    }
                }
            }
            Some(pin) => {
                let (mode, custom) = {
                    let slots = lock(&self.workspace_slots);
                    let Some(stored) = slots
                        .get(&pin.canonical_cwd)
                        .and_then(|slot| slot.servers.get(&context.server_id))
                    else {
                        return Mismatch;
                    };
                    if stored.identity_digest != context.binding_identity_digest
                        || stored.config_generation != context.config_generation
                        || !crate::discovery::pin_matches(Some(&stored.pin), pin)
                    {
                        return Mismatch;
                    }
                    (stored.config.instructions, stored.config.custom_instructions.clone())
                };
                if !self.is_workspace_server_enabled(&pin.canonical_cwd, &context.server_id) {
                    return Mismatch;
                }
                match mode {
                    InstructionMode::Disabled => Bound(None),
                    InstructionMode::Custom => {
                        Bound(custom.map(|text| ("custom", text)))
                    }
                    InstructionMode::Server => {
                        let conns = lock(&self.workspace_connections);
                        let Some(slot) =
                            conns.get(&(pin.canonical_cwd.clone(), context.server_id.clone()))
                        else {
                            return Bound(None);
                        };
                        if slot.config_generation != context.config_generation
                            || slot.attempt_id != context.attempt_id
                        {
                            return Mismatch;
                        }
                        if slot.cancel.is_cancelled() || slot.connection.is_closed() {
                            return Bound(None);
                        }
                        Bound(
                            slot.connection
                                .server_instructions()
                                .map(|text| ("server", text.to_owned())),
                        )
                    }
                }
            }
        }
    }

    /// Current workspace connection rebinding stamp for an unchanged live attempt across
    /// policy/mode/instructions-only generation restamps (`MCP-API-01`, `MCP-API-03`).
    pub fn workspace_connection_rebind(
        &self,
        cwd: &Path,
        server_id: &str,
        connection_epoch: u64,
        expected_digest: &str,
    ) -> Option<(u64, WorkspaceToolPin, Arc<McpConnection>)> {
        if !self.is_workspace_server_enabled(cwd, server_id) {
            return None;
        }
        let _fence = self.mutation_fence();
        let (generation, pin) = {
            let slots = lock(&self.workspace_slots);
            let stored = slots.get(cwd)?.servers.get(server_id)?;
            if stored.connection_epoch != connection_epoch
                || stored.identity_digest != expected_digest
            {
                return None;
            }
            (stored.config_generation, stored.pin.clone())
        };
        let conns = lock(&self.workspace_connections);
        let slot = conns.get(&(cwd.to_path_buf(), server_id.to_owned()))?;
        if slot.config_generation != generation
            || slot.cancel.is_cancelled()
            || slot.connection.is_closed()
        {
            return None;
        }
        Some((generation, pin, Arc::clone(&slot.connection)))
    }

    pub fn scoped_apply_verified_datastore_state(&self, workspace: Option<&Path>, server_id: &str, record_state: DataStoreRecordState<'_>, expected_epoch: u64) -> bool {
        if self.global_has_server(server_id) || workspace.is_none() {
            return self.apply_verified_datastore_state(server_id, record_state, expected_epoch);
        }
        self.apply_workspace_verified_datastore_state(workspace.expect("checked above"), server_id, record_state, expected_epoch)
    }

    pub fn scoped_confirm_local_enable_if_current(&self, workspace: Option<&Path>, server_id: &str, digest: &str, expected_epoch: u64) -> bool {
        if self.global_has_server(server_id) || workspace.is_none() {
            return self.confirm_local_enable_if_current(server_id, digest, expected_epoch);
        }
        self.confirm_workspace_local_enable_if_current(workspace.expect("checked above"), server_id, digest, expected_epoch)
    }

    pub fn scoped_local_disable_first(&self, workspace: Option<&Path>, server_id: &str) -> Option<Arc<McpConnection>> {
        if self.global_has_server(server_id) || workspace.is_none() {
            return self.local_disable_first(server_id);
        }
        self.local_disable_workspace_first(workspace.expect("checked above"), server_id)
    }

    pub fn command_global_target(&self, server_id: &str) -> Option<McpCommandTarget> {
        self.server_config(server_id)?;
        Some(McpCommandTarget { data_key: server_id.to_string(), server_id: server_id.to_string(), canonical_cwd: None })
    }

    pub fn command_workspace_target(&self, canonical_cwd: &Path, effective_server_id: &str) -> Option<McpCommandTarget> {
        let binding = self.project_server_binding(canonical_cwd, effective_server_id)?;
        if !self.is_workspace_admitted_live(canonical_cwd, effective_server_id) {
            return None;
        }
        Some(McpCommandTarget {
            data_key: binding.datastore_key(),
            server_id: binding.server_id,
            canonical_cwd: Some(canonical_cwd.to_path_buf()),
        })
    }

    pub fn command_workspace_disable_target(&self, canonical_cwd: &Path, effective_server_id: &str) -> Option<McpCommandTarget> {
        if self.global_has_server(effective_server_id) {
            return self.command_global_target(effective_server_id);
        }
        if let Some(binding) = self.project_server_binding(canonical_cwd, effective_server_id) {
            return Some(McpCommandTarget {
                data_key: binding.datastore_key(),
                server_id: binding.server_id,
                canonical_cwd: Some(canonical_cwd.to_path_buf()),
            });
        }
        let local_id = effective_server_id.strip_prefix("ws-")?;
        crate::config::McpServerId::parse(local_id).ok()?;
        Some(McpCommandTarget {
            data_key: local_id.to_string(),
            server_id: effective_server_id.to_string(),
            canonical_cwd: Some(canonical_cwd.to_path_buf()),
        })
    }

    pub fn resolve_command_target(&self, cwd: Option<&Path>, id: &str) -> Option<McpCommandTarget> {
        if let Some(global) = self.command_global_target(id) {
            return Some(global);
        }
        self.command_workspace_target(cwd?, id)
    }

    fn is_workspace_admitted_live(&self, cwd: &Path, server_id: &str) -> bool {
        if self.global_has_server(server_id) {
            return false;
        }
        let pin = {
            let slots = lock(&self.workspace_slots);
            let Some(stored) = slots.get(cwd).and_then(|slot| slot.servers.get(server_id)) else {
                return false;
            };
            stored.pin.clone()
        };
        !self.is_stop_ingress() && self.workspace_pin_live(cwd, pin.layer, &pin)
    }

    pub fn command_timeout_ms(&self, target: &McpCommandTarget) -> u64 {
        self.scoped_server_timeout_ms(target.canonical_cwd.as_deref(), &target.server_id).unwrap_or(120_000).max(50)
    }

    pub fn command_fence_epoch(&self, target: &McpCommandTarget) -> u64 {
        self.scoped_server_fence_epoch(target.canonical_cwd.as_deref(), &target.server_id)
    }

    pub fn command_operation_sequence(&self, target: &McpCommandTarget) -> Arc<tokio::sync::Mutex<()>> {
        self.scoped_server_operation_sequence(target.canonical_cwd.as_deref(), &target.server_id)
    }

    pub fn command_identity_digest(&self, target: &McpCommandTarget) -> Option<String> {
        self.scoped_server_identity_digest(target.canonical_cwd.as_deref(), &target.server_id)
    }

    pub fn command_server_exists(&self, target: &McpCommandTarget) -> bool {
        match &target.canonical_cwd {
            None => self.server_config(&target.server_id).is_some(),
            Some(cwd) => {
                if self.global_has_server(&target.server_id) {
                    return true;
                }
                self.is_workspace_admitted_live(cwd, &target.server_id)
                    && self.project_server_binding(cwd, &target.server_id)
                        .is_some_and(|binding| binding.datastore_key() == target.data_key)
            }
        }
    }

    pub fn command_enable_allowed(&self, target: &McpCommandTarget) -> bool {
        match &target.canonical_cwd {
            None => self.server_config(&target.server_id).is_some() && !self.is_stop_ingress(),
            Some(cwd) => self.command_workspace_target(cwd, &target.server_id).is_some(),
        }
    }

    pub fn confirm_command_enable_if_current(&self, target: &McpCommandTarget, expected_epoch: u64) -> bool {
        let Some(digest) = self.command_identity_digest(target) else {
            return false;
        };
        self.confirm_command_enable_digest_if_current(target, &digest, expected_epoch)
    }

    pub fn confirm_command_enable_digest_if_current(&self, target: &McpCommandTarget, digest: &str, expected_epoch: u64) -> bool {
        self.scoped_confirm_local_enable_if_current(target.canonical_cwd.as_deref(), &target.server_id, digest, expected_epoch)
    }

    pub fn local_disable_command_target(&self, target: &McpCommandTarget) -> Option<Arc<McpConnection>> {
        self.scoped_local_disable_first(target.canonical_cwd.as_deref(), &target.server_id)
    }
}

fn same_transport(left: &McpServerConfig, right: &McpServerConfig) -> bool {
    match (&left.transport, &right.transport) {
        (
            McpServerTransport::Stdio { command: lc, args: la, cwd: lw, env: le },
            McpServerTransport::Stdio { command: rc, args: ra, cwd: rw, env: re },
        ) => lc == rc && la == ra && lw == rw && le == re,
        (
            McpServerTransport::StreamableHttp { url: lu, headers: lh, auth: la },
            McpServerTransport::StreamableHttp { url: ru, headers: rh, auth: ra },
        ) => lu == ru && lh == rh && la == ra,
        _ => false,
    }
}
