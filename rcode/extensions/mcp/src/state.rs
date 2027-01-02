//! Live atomic settings snapshot, `Local` DataStore opt-in state, `identity_digest`, and
//! `DeferredToolPresentationPolicy` (`MCP-API-01`, `MCP-API-03`, `MCP-INV-01`, `MCP-INV-04`).

use crate::config::{
    McpAuthConfig, McpConfig, McpServerConfig, McpServerId, McpServerTransport, ToolPolicy,
};
use crate::discovery::Discovery;
use rcode_config_contract::WorkspaceProjectionSubscription;
use rcode_core::Scope;
use rcode_protocol::{
    DataNamespace, DeferredToolMode, DeferredToolPresentationPolicy, DataRoot,
};
use rcode_vault_contract::Vault;
use rcode_workspace_trust_contract::WorkspaceTrustGate;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};

use crate::transport::McpConnection;

mod workspace;
#[cfg(test)]
pub(crate) mod workspace_storage_fixture;
use workspace::WorkspaceSlot;
pub use workspace::{
    live_session_cwd, McpCommandTarget, ProjectServerBinding,
    WorkspaceProjectionPin, WorkspaceServerEntry,
};
pub use crate::discovery::WorkspaceToolPin;

struct LiveConfig {
    generation: u64,
    config: Arc<McpConfig>,
    digests: HashMap<String, String>,
    connection_epochs: HashMap<String, u64>,
    next_connection_epoch: u64,
}

/// Process-wide synchronous mutation fence shared by publication, revocation and authorization
/// commit (`MCP-API-03`, `MCP-API-05`, `MCP-INV-03`). Never held across `.await` or network I/O;
/// lock order is fence -> inner state/connections/discovery locks.
static MUTATION_FENCE: Mutex<()> = Mutex::new(());

/// Per-config-edit reconciliation classification used by publication state.
#[derive(Clone, Debug)]
pub(crate) struct ConfigApply {
    pub generation: u64,
    /// Servers removed or whose reset-relevant identity changed: fail closed (off, clear).
    pub reset_ids: Vec<String>,
    /// Servers whose identity is unchanged but connection settings changed: reconnect.
    pub reconnect_ids: Vec<String>,
    /// Servers whose live bindings keep the same connection: restamp call stamps only.
    pub restamp_ids: Vec<String>,
}

#[derive(Default)]
struct ServerEnableState {
    verified_digest: Option<String>,
    local_disabled: bool,
    fence_epoch: u64,
}

pub(crate) struct LiveConnectionSlot {
    pub config_generation: u64,
    pub attempt_id: u64,
    pub connection: Arc<McpConnection>,
    pub cancel: crate::transport::CancellationToken,
}

/// Context-bound instruction lookup outcome: `Mismatch` refuses a stale VFS read rather
/// than falling back to another owner, generation, workspace pin or connection attempt.
pub(crate) enum BoundInstructions {
    Bound(Option<(&'static str, String)>),
    Mismatch,
}

pub struct McpShared {
    live: RwLock<LiveConfig>,
    servers: Mutex<HashMap<String, ServerEnableState>>,
    operation_sequences: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    connections: Mutex<HashMap<String, LiveConnectionSlot>>,
    vault: RwLock<Option<Arc<dyn Vault>>>,
    data_root: RwLock<Option<Arc<DataRoot>>>,
    stop_ingress: AtomicBool,
    observers_sealed: AtomicBool,
    command_sealed: AtomicBool,
    next_attempt: AtomicU64,
    wake_tx: tokio::sync::watch::Sender<u64>,
    discovery: Mutex<Option<Weak<Discovery>>>,
    workspace_slots: Mutex<HashMap<PathBuf, WorkspaceSlot>>,
    workspace_connections: Mutex<HashMap<(PathBuf, String), LiveConnectionSlot>>,
    workspace_cursors: Mutex<HashMap<PathBuf, Arc<Mutex<WorkspaceProjectionSubscription>>>>,
    trust_gate: RwLock<Option<Arc<dyn WorkspaceTrustGate>>>,
    root_scope: RwLock<Option<Scope>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn read<T>(lock_ref: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock_ref.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn write<T>(lock_ref: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock_ref.write().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn feed(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn push_hex(hasher: Sha256) -> String {
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in digest {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

// Spec: MCP-API-01, MCP-INV-01
/// Domain-separated, length-prefixed SHA-256 over reset-relevant binding inputs only.
pub fn identity_digest(server_id: &McpServerId, config: &McpServerConfig) -> String {
    let mut hasher = Sha256::new();
    feed(&mut hasher, b"rcode.mcp.identity.v1");
    feed(&mut hasher, server_id.as_str().as_bytes());
    match &config.transport {
        McpServerTransport::Stdio { command, args, cwd, env } => {
            feed(&mut hasher, b"stdio");
            feed(&mut hasher, command.as_bytes());
            feed(&mut hasher, (args.len() as u64).to_be_bytes().as_slice());
            for arg in args {
                feed(&mut hasher, arg.as_bytes());
            }
            match cwd {
                Some(path) => {
                    feed(&mut hasher, b"cwd_set");
                    feed(&mut hasher, path.as_os_str().as_encoded_bytes());
                }
                None => feed(&mut hasher, b"cwd_unset"),
            }
            feed(&mut hasher, (env.len() as u64).to_be_bytes().as_slice());
            for (key, value) in env {
                feed(&mut hasher, key.as_bytes());
                feed(&mut hasher, value.as_bytes());
            }
        }
        McpServerTransport::StreamableHttp { url, headers, auth } => {
            feed(&mut hasher, b"streamable_http");
            feed(&mut hasher, url.as_bytes());
            let mut sorted: Vec<(String, &str)> = headers
                .iter()
                .map(|(key, value)| (key.to_ascii_lowercase(), value.as_str()))
                .collect();
            sorted.sort_by(|left, right| left.0.cmp(&right.0));
            feed(&mut hasher, (sorted.len() as u64).to_be_bytes().as_slice());
            for (key, value) in sorted {
                feed(&mut hasher, key.as_bytes());
                feed(&mut hasher, value.as_bytes());
            }
            match auth {
                None => {
                    feed(&mut hasher, b"none");
                    feed(&mut hasher, b"");
                    feed(&mut hasher, b"");
                    feed(&mut hasher, b"");
                }
                Some(McpAuthConfig::Bearer { vault_name }) => {
                    feed(&mut hasher, b"bearer");
                    feed(&mut hasher, vault_name.as_bytes());
                    feed(&mut hasher, b"");
                    feed(&mut hasher, b"");
                }
                Some(McpAuthConfig::Header { vault_name, header, prefix }) => {
                    feed(&mut hasher, b"header");
                    feed(&mut hasher, vault_name.as_bytes());
                    feed(&mut hasher, header.to_ascii_lowercase().as_bytes());
                    feed(&mut hasher, prefix.as_bytes());
                }
            }
        }
    }
    push_hex(hasher)
}

impl McpShared {
    pub fn new(initial: McpConfig, initial_generation: u64) -> Self {
        let (wake_tx, _) = tokio::sync::watch::channel(0u64);
        let digests = initial
            .servers
            .iter()
            .map(|(id, cfg)| (id.as_str().to_string(), identity_digest(id, cfg)))
            .collect();
        let mut connection_epochs = HashMap::new();
        let mut next_connection_epoch = 1u64;
        for id in initial.servers.keys() {
            connection_epochs.insert(id.as_str().to_string(), next_connection_epoch);
            next_connection_epoch = next_connection_epoch.wrapping_add(1);
        }
        Self {
            live: RwLock::new(LiveConfig {
                generation: initial_generation.max(1),
                config: Arc::new(initial),
                digests,
                connection_epochs,
                next_connection_epoch,
            }),
            servers: Mutex::new(HashMap::new()),
            operation_sequences: Mutex::new(HashMap::new()),
            connections: Mutex::new(HashMap::new()),
            vault: RwLock::new(None),
            data_root: RwLock::new(None),
            stop_ingress: AtomicBool::new(false),
            observers_sealed: AtomicBool::new(false),
            command_sealed: AtomicBool::new(false),
            next_attempt: AtomicU64::new(1),
            wake_tx,
            discovery: Mutex::new(None),
            workspace_slots: Mutex::new(HashMap::new()),
            workspace_connections: Mutex::new(HashMap::new()),
            workspace_cursors: Mutex::new(HashMap::new()),
            trust_gate: RwLock::new(None),
            root_scope: RwLock::new(None),
        }
    }

    /// Process-wide synchronous mutation fence (`MCP-API-03`, `MCP-API-05`, `MCP-INV-03`).
    /// Callers must hold no inner lock across acquisition and must not hold it across `.await`.
    pub(crate) fn mutation_fence(&self) -> MutexGuard<'static, ()> {
        MUTATION_FENCE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn attach_discovery(&self, discovery: Weak<Discovery>) {
        *lock(&self.discovery) = Some(discovery);
    }

    fn attached_discovery(&self) -> Option<Arc<Discovery>> {
        lock(&self.discovery).as_ref().and_then(|weak| weak.upgrade())
    }

    pub fn subscribe_wake(&self) -> tokio::sync::watch::Receiver<u64> {
        self.wake_tx.subscribe()
    }

    pub fn wake_reconcile(&self) {
        self.wake_tx.send_modify(|value| *value = value.wrapping_add(1));
    }

    pub fn set_vault(&self, vault: Option<Arc<dyn Vault>>) {
        let _fence = self.mutation_fence();
        *write(&self.vault) = vault;
    }

    pub fn vault(&self) -> Option<Arc<dyn Vault>> {
        read(&self.vault).clone()
    }

    pub fn set_data_root(&self, root: Option<Arc<DataRoot>>) {
        let _fence = self.mutation_fence();
        *write(&self.data_root) = root;
    }

    pub fn data_root(&self) -> Option<Arc<DataRoot>> {
        read(&self.data_root).clone()
    }

    pub fn config_snapshot(&self) -> (u64, Arc<McpConfig>) {
        let guard = read(&self.live);
        (guard.generation, Arc::clone(&guard.config))
    }

    pub fn config_generation(&self) -> u64 {
        read(&self.live).generation
    }

    pub fn tool_mode(&self) -> DeferredToolMode {
        read(&self.live).config.tool_mode
    }

    pub fn always_show_schema(&self) -> bool {
        read(&self.live).config.always_show_schema
    }

    pub fn index_max_chars(&self) -> usize {
        read(&self.live).config.index_max_chars
    }

    pub fn max_detail_chars(&self) -> usize {
        read(&self.live).config.max_detail_chars
    }

    pub fn index_page_size(&self) -> usize {
        read(&self.live).config.index_page_size
    }

    /// Atomic read of the connect-relevant config, generation, identity and connection epoch.
    pub(crate) fn server_connect_snapshot(
        &self,
        server_id: &str,
    ) -> Option<(u64, u64, String, McpServerConfig)> {
        let guard = read(&self.live);
        let (_, config) = guard
            .config
            .servers
            .iter()
            .find(|(id, _)| id.as_str() == server_id)?;
        let digest = guard.digests.get(server_id)?.clone();
        let epoch = guard.connection_epochs.get(server_id).copied().unwrap_or(0);
        Some((guard.generation, epoch, digest, config.clone()))
    }

    pub fn server_config(&self, server_id: &str) -> Option<McpServerConfig> {
        let guard = read(&self.live);
        guard
            .config
            .servers
            .iter()
            .find(|(id, _)| id.as_str() == server_id)
            .map(|(_, config)| config.clone())
    }

    pub fn server_tool_policy(&self, server_id: &str) -> Option<ToolPolicy> {
        let guard = read(&self.live);
        guard
            .config
            .servers
            .iter()
            .find(|(id, _)| id.as_str() == server_id)
            .map(|(_, config)| config.tool_policy)
    }

    pub fn server_effective_tool_mode(&self, server_id: &str) -> Option<DeferredToolMode> {
        let guard = read(&self.live);
        guard
            .config
            .servers
            .iter()
            .find(|(id, _)| id.as_str() == server_id)
            .map(|(_, config)| config.effective_tool_mode(guard.config.tool_mode))
    }

    pub fn server_identity_digest(&self, server_id: &str) -> Option<String> {
        read(&self.live).digests.get(server_id).cloned()
    }

    pub fn server_connection_epoch(&self, server_id: &str) -> u64 {
        read(&self.live).connection_epochs.get(server_id).copied().unwrap_or(0)
    }

    pub fn server_auth(&self, server_id: &str) -> Option<McpAuthConfig> {
        match self.server_config(server_id)?.transport {
            McpServerTransport::StreamableHttp { auth, .. } => auth,
            McpServerTransport::Stdio { .. } => None,
        }
    }

    pub fn server_timeout_ms(&self, server_id: &str) -> Option<u64> {
        self.server_config(server_id).map(|config| config.timeout_ms)
    }

    /// Pure atomic settings swap and memory fence. Returns `true` iff effective config changed.
    // Spec: MCP-API-01, MCP-API-02, MCP-API-03, DIR-INV-08
    pub fn apply_config(&self, next: McpConfig) -> bool {
        let changed = {
            let _fence = self.mutation_fence();
            let Some(change) = self.apply_config_locked(next) else {
                return false;
            };
            if let Some(discovery) = self.attached_discovery() {
                discovery.on_config_applied_locked(&change);
            }
            true
        };
        if changed {
            self.enforce_global_server_precedence();
            self.wake_reconcile();
        }
        changed
    }

    /// Applies config under the already-held mutation fence; call propagation happens afterwards.
    fn apply_config_locked(&self, next: McpConfig) -> Option<ConfigApply> {
        let next_arc = Arc::new(next);
        let change = {
            let mut guard = write(&self.live);
            if *guard.config == *next_arc {
                return None;
            }
            let old_config = Arc::clone(&guard.config);
            let old_digests = guard.digests.clone();
            let new_digests: HashMap<String, String> = next_arc
                .servers
                .iter()
                .map(|(id, cfg)| (id.as_str().to_string(), identity_digest(id, cfg)))
                .collect();
            let mut reset_ids = Vec::new();
            let mut reconnect_ids = Vec::new();
            let mut restamp_ids = Vec::new();
            let mut connection_epochs = guard.connection_epochs.clone();
            let mut next_epoch = guard.next_connection_epoch;
            let mut ids: BTreeSet<String> = old_digests.keys().cloned().collect();
            ids.extend(new_digests.keys().cloned());
            for id in ids {
                let old = old_config
                    .servers
                    .iter()
                    .find(|(sid, _)| sid.as_str() == id.as_str())
                    .map(|(_, config)| config);
                let new = next_arc
                    .servers
                    .iter()
                    .find(|(sid, _)| sid.as_str() == id.as_str())
                    .map(|(_, config)| config);
                match (old, new) {
                    (None, Some(_)) => {
                        connection_epochs.insert(id.clone(), next_epoch);
                        next_epoch = next_epoch.wrapping_add(1);
                        restamp_ids.push(id);
                    }
                    (Some(_), None) => {
                        reset_ids.push(id.clone());
                        connection_epochs.remove(&id);
                    }
                    (Some(old_entry), Some(new_entry)) => {
                        if old_digests.get(&id) != new_digests.get(&id) {
                            // Sensitive reset edit: off/clear, never reuse old binding.
                            reset_ids.push(id.clone());
                            connection_epochs.insert(id.clone(), next_epoch);
                            next_epoch = next_epoch.wrapping_add(1);
                        } else if old_entry.protocol_version != new_entry.protocol_version
                            || old_entry.timeout_ms != new_entry.timeout_ms
                        {
                            // Keeps enable; reconnects while retaining declaration identity.
                            reconnect_ids.push(id.clone());
                            connection_epochs.insert(id.clone(), next_epoch);
                            next_epoch = next_epoch.wrapping_add(1);
                        } else {
                            // Policy/mode/scalar-only edit: restamp call stamps only.
                            restamp_ids.push(id);
                        }
                    }
                    (None, None) => {}
                }
            }
            guard.generation = guard.generation.wrapping_add(1);
            guard.config = next_arc;
            guard.digests = new_digests;
            guard.connection_epochs = connection_epochs;
            guard.next_connection_epoch = next_epoch;
            ConfigApply {
                generation: guard.generation,
                reset_ids,
                reconnect_ids,
                restamp_ids,
            }
        };

        {
            let mut states = lock(&self.servers);
            for id in &change.reset_ids {
                let entry = states.entry(id.clone()).or_default();
                entry.verified_digest = None;
                entry.fence_epoch = entry.fence_epoch.wrapping_add(1);
            }
        }
        {
            let mut slots = lock(&self.connections);
            for id in change.reset_ids.iter().chain(change.reconnect_ids.iter()) {
                if let Some(slot) = slots.remove(id) {
                    slot.cancel.cancel();
                }
            }
            for id in &change.restamp_ids {
                if let Some(slot) = slots.get_mut(id) {
                    slot.config_generation = change.generation;
                }
            }
        }
        Some(change)
    }

    pub fn is_server_enabled(&self, server_id: &str) -> bool {
        let Some(digest) = self.server_identity_digest(server_id) else {
            return false;
        };
        let states = lock(&self.servers);
        let Some(state) = states.get(server_id) else {
            return false;
        };
        !state.local_disabled && state.verified_digest.as_deref() == Some(digest.as_str())
    }

    pub fn is_server_unfenced(&self, server_id: &str) -> bool {
        !self.stop_ingress.load(Ordering::Acquire) && self.is_server_enabled(server_id)
    }

    pub fn is_stop_ingress(&self) -> bool {
        self.stop_ingress.load(Ordering::Acquire)
    }

    pub fn set_stop_ingress(&self) {
        {
            let _fence = self.mutation_fence();
            self.stop_ingress.store(true, Ordering::Release);
        }
        self.wake_reconcile();
    }

    pub fn seal_observers(&self) {
        let _fence = self.mutation_fence();
        self.observers_sealed.store(true, Ordering::Release);
        self.command_sealed.store(true, Ordering::Release);
    }

    pub fn observers_sealed(&self) -> bool {
        self.observers_sealed.load(Ordering::Acquire)
    }

    pub fn command_sealed(&self) -> bool {
        self.command_sealed.load(Ordering::Acquire)
    }

    pub fn next_attempt_id(&self) -> u64 {
        self.next_attempt.fetch_add(1, Ordering::Relaxed)
    }

    pub fn server_fence_epoch(&self, server_id: &str) -> u64 {
        lock(&self.servers).get(server_id).map(|state| state.fence_epoch).unwrap_or(0)
    }

    /// Async per-server sequence for DataStore mutations/observations and their memory commits
    /// (`MCP-API-06`, `MCP-INV-01`). Never hold this across a synchronous fence inversion.
    pub(crate) fn server_operation_sequence(
        &self,
        server_id: &str,
    ) -> Arc<tokio::sync::Mutex<()>> {
        lock(&self.operation_sequences)
            .entry(server_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Applies a verified DataStore observation only when no local fence/config edit raced the read.
    /// Local-first `/mcp disable` stays off even if a failed remove left `enabled:true` persisted.
    // Spec: MCP-API-06, MCP-INV-01
    pub fn apply_verified_datastore_state(
        &self,
        server_id: &str,
        record_state: DataStoreRecordState<'_>,
        expected_epoch: u64,
    ) -> bool {
        let _fence = self.mutation_fence();
        let current_digest = match self.server_identity_digest(server_id) {
            Some(digest) => digest,
            None => return false,
        };
        let mut states = lock(&self.servers);
        let state = states.entry(server_id.to_string()).or_default();
        if state.fence_epoch != expected_epoch {
            return false;
        }
        let before = (state.verified_digest.clone(), state.local_disabled);
        match record_state {
            DataStoreRecordState::Enabled(digest) if digest == current_digest.as_str() => {
                state.verified_digest = Some(digest.to_string());
            }
            DataStoreRecordState::Absent => {
                state.verified_digest = None;
            }
            _ => {
                state.verified_digest = None;
            }
        }
        let changed = before != (state.verified_digest.clone(), state.local_disabled);
        drop(states);
        if changed {
            self.wake_reconcile();
        }
        true
    }

    /// Confirmed local enable (`Applied`/equal `Unchanged` or matching Conflict re-read) only.
    // Spec: MCP-API-06
    pub fn confirm_local_enable(&self, server_id: &str, digest: &str) {
        let epoch = self.server_fence_epoch(server_id);
        self.confirm_local_enable_if_current(server_id, digest, epoch);
    }

    /// Applies explicit enable memory confirmation only while its captured fence epoch and
    /// identity remain current (`MCP-API-06`, `MCP-ACC-10`).
    pub(crate) fn confirm_local_enable_if_current(
        &self,
        server_id: &str,
        digest: &str,
        expected_epoch: u64,
    ) -> bool {
        let applied = {
            let _fence = self.mutation_fence();
            if self.is_stop_ingress() || self.server_identity_digest(server_id).as_deref() != Some(digest) {
                false
            } else {
                let mut states = lock(&self.servers);
                let state = states.entry(server_id.to_string()).or_default();
                if state.fence_epoch != expected_epoch {
                    false
                } else {
                    state.local_disabled = false;
                    state.verified_digest = Some(digest.to_string());
                    true
                }
            }
        };
        if applied {
            self.wake_reconcile();
        }
        applied
    }

    /// Local-first disable fence (`/mcp disable`) executed synchronously before any DataStore `.await`.
    /// Returns the removed live connection (already cancelled); supervisor/worker join its close.
    // Spec: MCP-API-06, MCP-API-02
    pub fn local_disable_first(&self, server_id: &str) -> Option<Arc<McpConnection>> {
        let removed = {
            let _fence = self.mutation_fence();
            {
                let mut states = lock(&self.servers);
                let state = states.entry(server_id.to_string()).or_default();
                state.local_disabled = true;
                state.verified_digest = None;
                state.fence_epoch = state.fence_epoch.wrapping_add(1);
            }
            lock(&self.connections).remove(server_id)
        };
        removed.map(|slot| {
            slot.cancel.cancel();
            slot.connection
        })
    }

    pub fn install_live_connection(
        &self,
        server_id: &str,
        config_generation: u64,
        attempt_id: u64,
        connection: Arc<McpConnection>,
        cancel: crate::transport::CancellationToken,
    ) -> bool {
        let _fence = self.mutation_fence();
        if self.is_stop_ingress() || config_generation != self.config_generation() || !self.is_server_enabled(server_id) {
            return false;
        }
        let mut slots = lock(&self.connections);
        slots.insert(
            server_id.to_string(),
            LiveConnectionSlot { config_generation, attempt_id, connection, cancel },
        );
        true
    }

    /// Installs a connection attempt keyed by its connection epoch (restamp-safe across
    /// policy/mode-only reloads).
    pub(crate) fn install_live_connection_epoch(
        &self,
        server_id: &str,
        connection_epoch: u64,
        attempt_id: u64,
        connection: Arc<McpConnection>,
        cancel: crate::transport::CancellationToken,
    ) -> bool {
        let _fence = self.mutation_fence();
        if self.is_stop_ingress()
            || !self.is_server_enabled(server_id)
            || self.server_connection_epoch(server_id) != connection_epoch
        {
            return false;
        }
        let config_generation = self.config_generation();
        let mut slots = lock(&self.connections);
        slots.insert(
            server_id.to_string(),
            LiveConnectionSlot { config_generation, attempt_id, connection, cancel },
        );
        true
    }

    pub fn remove_live_connection(&self, server_id: &str, _config_generation: u64, attempt_id: u64) {
        let _fence = self.mutation_fence();
        let mut slots = lock(&self.connections);
        let matches = slots
            .get(server_id)
            .is_some_and(|slot| slot.attempt_id == attempt_id);
        if matches {
            slots.remove(server_id);
        }
    }

    pub fn take_live_connection(&self, server_id: &str) -> Option<Arc<McpConnection>> {
        let _fence = self.mutation_fence();
        lock(&self.connections).remove(server_id).map(|slot| {
            slot.cancel.cancel();
            slot.connection
        })
    }

    pub fn take_all_live_connections(&self) -> Vec<Arc<McpConnection>> {
        let _fence = self.mutation_fence();
        let mut drained: Vec<LiveConnectionSlot> = lock(&self.connections).drain().map(|(_, slot)| slot).collect();
        drained.extend(lock(&self.workspace_connections).drain().map(|(_, slot)| slot));
        drained
            .into_iter()
            .map(|slot| {
                slot.cancel.cancel();
                slot.connection
            })
            .collect()
    }

    pub fn live_connection(
        &self,
        server_id: &str,
        config_generation: u64,
        attempt_id: u64,
    ) -> Option<Arc<McpConnection>> {
        if self.is_stop_ingress() || !self.is_server_enabled(server_id) {
            return None;
        }
        let slots = lock(&self.connections);
        let slot = slots.get(server_id)?;
        if slot.config_generation == config_generation
            && slot.attempt_id == attempt_id
            && slot.config_generation == self.config_generation()
        {
            Some(Arc::clone(&slot.connection))
        } else {
            None
        }
    }

    pub fn current_connection(&self, server_id: &str) -> Option<(u64, u64, Arc<McpConnection>)> {
        if self.is_stop_ingress() || !self.is_server_enabled(server_id) {
            return None;
        }
        let slots = lock(&self.connections);
        let slot = slots.get(server_id)?;
        Some((slot.config_generation, slot.attempt_id, Arc::clone(&slot.connection)))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataStoreRecordState<'a> {
    Absent,
    Enabled(&'a str),
    Disabled,
    Mismatch,
    Malformed,
}

pub(crate) fn enable_namespace() -> DataNamespace {
    DataNamespace::new("mcp", "servers").expect("static mcp.servers namespace is valid")
}

pub(crate) fn enable_value(digest: &str) -> Value {
    json!({"v": 1, "enabled": true, "identity": digest})
}

/// Parses raw DataStore value into closed state (`MCP-API-01`, `MCP-ACC-03` corrupt fail-closed).
pub(crate) fn classify_record<'a>(value: &'a Value, current_digest: &str) -> DataStoreRecordState<'a> {
    let Some(object) = value.as_object() else {
        return DataStoreRecordState::Malformed;
    };
    let Some(identity) = object.get("identity").and_then(Value::as_str) else {
        return DataStoreRecordState::Malformed;
    };
    let enabled = object.get("enabled").and_then(Value::as_bool);
    let version = object.get("v").and_then(Value::as_u64);
    if version != Some(1) || enabled.is_none() {
        return DataStoreRecordState::Malformed;
    }
    if enabled == Some(true) && identity == current_digest {
        return DataStoreRecordState::Enabled(identity);
    }
    if identity != current_digest {
        return DataStoreRecordState::Mismatch;
    }
    DataStoreRecordState::Disabled
}

// Spec: MCP-API-01, MCP-API-03, MCP-INV-04 (DeferredToolPresentationPolicy lives in state.rs)
pub struct McpPresentationPolicy {
    shared: Arc<McpShared>,
    discovery: Arc<Discovery>,
}

impl McpPresentationPolicy {
    pub fn new(shared: Arc<McpShared>, discovery: Arc<Discovery>) -> Self {
        Self { shared, discovery }
    }
}

impl DeferredToolPresentationPolicy for McpPresentationPolicy {
    fn tool_mode(&self, deferred_name: &str) -> DeferredToolMode {
        self.discovery.tool_mode_for(deferred_name, self.shared.tool_mode())
    }

    fn tool_mode_for_scope(&self, scope: &Scope, deferred_name: &str) -> DeferredToolMode {
        self.discovery.tool_mode_for_scope(scope, deferred_name, self.shared.tool_mode())
    }

    fn always_show_schema(&self) -> bool {
        self.shared.always_show_schema()
    }
}

#[cfg(test)]
mod w08_tests;

#[cfg(test)]
mod w10_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::McpProtocolVersion;
    use std::collections::BTreeMap;

    fn stdio_cfg() -> McpServerConfig {
        McpServerConfig {
            transport: McpServerTransport::Stdio {
                command: "srv".into(),
                args: vec!["--mode".into()],
                cwd: None,
                env: BTreeMap::from([("B".into(), "2".into()), ("A".into(), "1".into())]),
            },
            tool_policy: ToolPolicy::Allow,
            tool_mode: None,
            timeout_ms: 120_000,
            protocol_version: McpProtocolVersion::default(),
            instructions: crate::config::InstructionMode::Disabled,
            custom_instructions: None,
        }
    }

    #[test]
    fn identity_digest_reset_and_non_reset_matrix() {
        let id = McpServerId::parse("srv1").unwrap();
        let base = stdio_cfg();
        let digest = identity_digest(&id, &base);

        // Non-reset edits keep digest.
        let mut non_reset = base.clone();
        non_reset.tool_policy = ToolPolicy::Deny;
        non_reset.tool_mode = Some(DeferredToolMode::Native);
        non_reset.timeout_ms = 500;
        non_reset.protocol_version = McpProtocolVersion::V2025_11_25;
        assert_eq!(identity_digest(&id, &non_reset), digest);

        // Reset edits change digest.
        let mut reset_env = base.clone();
        if let McpServerTransport::Stdio { env, .. } = &mut reset_env.transport {
            env.insert("A".into(), "changed".into());
        }
        assert_ne!(identity_digest(&id, &reset_env), digest);
        let mut reset_cmd = base.clone();
        if let McpServerTransport::Stdio { command, .. } = &mut reset_cmd.transport {
            *command = "other".into();
        }
        assert_ne!(identity_digest(&id, &reset_cmd), digest);
        assert_eq!(digest.len(), 64);
        assert!(digest.bytes().all(|b| b.is_ascii_hexdigit()));
    }

    #[test]
    fn http_auth_header_case_and_vault_bytes_not_in_digest() {
        let id = McpServerId::parse("h1").unwrap();
        let cfg = McpServerConfig {
            transport: McpServerTransport::StreamableHttp {
                url: "https://mcp.example.test/api".into(),
                headers: BTreeMap::from([("X-A".into(), "v".into())]),
                auth: Some(McpAuthConfig::Header { vault_name: "key1".into(), header: "X-Auth".into(), prefix: "P ".into() }),
            },
            tool_policy: ToolPolicy::Ask,
            tool_mode: None,
            timeout_ms: 120_000,
            protocol_version: McpProtocolVersion::default(),
            instructions: crate::config::InstructionMode::Disabled,
            custom_instructions: None,
        };
        let d1 = identity_digest(&id, &cfg);
        let mut changed_header_case = cfg.clone();
        if let McpServerTransport::StreamableHttp { headers, auth, .. } = &mut changed_header_case.transport {
            *headers = BTreeMap::from([("x-a".into(), "v".into())]);
            *auth = Some(McpAuthConfig::Header { vault_name: "key1".into(), header: "x-auth".into(), prefix: "P ".into() });
        }
        assert_eq!(identity_digest(&id, &changed_header_case), d1);
    }

    #[test]
    fn record_classification_and_local_disable_fence() {
        assert!(matches!(classify_record(&json!({"v":1,"enabled":true,"identity":"abc"}), "abc"), DataStoreRecordState::Enabled("abc")));
        assert!(matches!(classify_record(&json!({"v":1,"enabled":true,"identity":"def"}), "abc"), DataStoreRecordState::Mismatch));
        assert_eq!(classify_record(&json!({"v":2,"enabled":true,"identity":"abc"}), "abc"), DataStoreRecordState::Malformed);
        assert_eq!(classify_record(&json!("bad"), "abc"), DataStoreRecordState::Malformed);

        let mut cfg = McpConfig::default();
        cfg.servers.insert(McpServerId::parse("s").unwrap(), stdio_cfg());
        let shared = McpShared::new(cfg, 1);
        let digest = shared.server_identity_digest("s").unwrap();
        assert!(!shared.is_server_enabled("s"));
        let epoch = shared.server_fence_epoch("s");
        assert!(shared.apply_verified_datastore_state("s", DataStoreRecordState::Enabled(&digest), epoch));
        assert!(shared.is_server_enabled("s"));
        // Local-first disable blocks subsequent stale DataStore reads of enabled:true.
        let _ = shared.local_disable_first("s");
        assert!(!shared.is_server_enabled("s"));
        let stale_epoch = epoch;
        assert!(!shared.apply_verified_datastore_state("s", DataStoreRecordState::Enabled(&digest), stale_epoch));
        let current_epoch = shared.server_fence_epoch("s");
        assert!(shared.apply_verified_datastore_state("s", DataStoreRecordState::Enabled(&digest), current_epoch));
        assert!(!shared.is_server_enabled("s"), "local_disabled persists after failed remove");
        assert!(shared.apply_verified_datastore_state("s", DataStoreRecordState::Absent, current_epoch));
        assert!(shared.apply_verified_datastore_state("s", DataStoreRecordState::Enabled(&digest), current_epoch));
        assert!(!shared.is_server_enabled("s"), "passive Absent/Enabled reads never clear local disable");
        shared.confirm_local_enable("s", &digest);
        assert!(shared.is_server_enabled("s"));
    }
    fn http_cfg(port: u16) -> McpServerConfig {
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

    #[test]
    fn reload_classifies_mode_reconnect_and_reset_edits() {
        let s1 = McpServerId::parse("srv1").unwrap();
        let s2 = McpServerId::parse("srv2").unwrap();
        let mut config = McpConfig::default();
        config.servers.insert(s1.clone(), http_cfg(4001));
        config.servers.insert(s2.clone(), http_cfg(4002));
        let shared = McpShared::new(config.clone(), 1);
        let digest1 = shared.server_identity_digest("srv1").unwrap();
        let digest2 = shared.server_identity_digest("srv2").unwrap();
        let epoch1 = shared.server_connection_epoch("srv1");
        let epoch2 = shared.server_connection_epoch("srv2");
        assert!(shared.apply_verified_datastore_state(
            "srv1",
            DataStoreRecordState::Enabled(&digest1),
            shared.server_fence_epoch("srv1"),
        ));
        assert!(shared.apply_verified_datastore_state(
            "srv2",
            DataStoreRecordState::Enabled(&digest2),
            shared.server_fence_epoch("srv2"),
        ));
        assert!(shared.is_server_enabled("srv1"));
        assert!(shared.is_server_enabled("srv2"));

        // Mode-only edit: generation bumps (call-stamp invalidation), connection epochs stay,
        // both servers stay enabled (no churn / no reset).
        let generation = shared.config_generation();
        let mut mode = config.clone();
        mode.tool_mode = DeferredToolMode::Native;
        mode.always_show_schema = true;
        assert!(shared.apply_config(mode.clone()));
        assert_eq!(shared.config_generation(), generation.wrapping_add(1));
        assert_eq!(shared.server_connection_epoch("srv1"), epoch1);
        assert_eq!(shared.server_connection_epoch("srv2"), epoch2);
        assert!(shared.is_server_enabled("srv1"));
        assert!(shared.is_server_enabled("srv2"));

        // Connection-setting edit (timeout): only that server's epoch advances; enable kept.
        let mut timeout = mode.clone();
        timeout.servers.get_mut(&s1).unwrap().timeout_ms = 6_000;
        assert!(shared.apply_config(timeout.clone()));
        assert_ne!(shared.server_connection_epoch("srv1"), epoch1);
        assert_eq!(shared.server_connection_epoch("srv2"), epoch2);
        assert!(shared.is_server_enabled("srv1"));
        assert!(shared.is_server_enabled("srv2"));

        // Sensitive reset edit (URL): fail closed for that server only.
        let mut reset = timeout;
        if let McpServerTransport::StreamableHttp { url, .. } =
            &mut reset.servers.get_mut(&s1).unwrap().transport
        {
            *url = "http://127.0.0.1:4999/mcp".into();
        }
        assert!(shared.apply_config(reset));
        assert!(!shared.is_server_enabled("srv1"));
        assert!(shared.is_server_enabled("srv2"));
        assert_eq!(shared.server_connection_epoch("srv2"), epoch2);
    }

    #[test]
    fn mutation_fence_serializes_revocation() {
        let s1 = McpServerId::parse("srv").unwrap();
        let mut config = McpConfig::default();
        config.servers.insert(s1, http_cfg(4003));
        let shared = Arc::new(McpShared::new(config, 1));
        let digest = shared.server_identity_digest("srv").unwrap();
        assert!(shared.apply_verified_datastore_state(
            "srv",
            DataStoreRecordState::Enabled(&digest),
            shared.server_fence_epoch("srv"),
        ));
        let guard = shared.mutation_fence();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let worker = Arc::clone(&shared);
        let handle = std::thread::spawn(move || {
            let _ = started_tx.send(());
            let _ = worker.local_disable_first("srv");
        });
        started_rx.recv().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!shared.is_server_enabled("srv"), "revocation must wait for the fence");
        drop(guard);
        handle.join().unwrap();
        assert!(!shared.is_server_enabled("srv"));
    }

    #[test]
    fn mcp_instr_edits_preserve_enable_digest_and_connection_epoch() {
        use crate::config::InstructionMode;
        let id = McpServerId::parse("srv1").unwrap();
        let mut config = McpConfig::default();
        config.servers.insert(id.clone(), http_cfg(4004));
        let shared = McpShared::new(config, 1);
        let digest = shared.server_identity_digest("srv1").unwrap();
        let epoch = shared.server_connection_epoch("srv1");
        shared.confirm_local_enable("srv1", &digest);
        assert!(shared.is_server_enabled("srv1"));

        let mut next = shared.config_snapshot().1.as_ref().clone();
        {
            let entry = next.servers.get_mut(&id).unwrap();
            entry.instructions = InstructionMode::Custom;
            entry.custom_instructions = Some("live custom text".to_owned());
        }
        assert_eq!(identity_digest(&id, next.servers.get(&id).unwrap()), digest);
        assert!(shared.apply_config(next.clone()));
        assert!(shared.is_server_enabled("srv1"));
        assert_eq!(shared.server_identity_digest("srv1").as_deref(), Some(digest.as_str()));
        assert_eq!(shared.server_connection_epoch("srv1"), epoch);
        let applied = shared.server_config("srv1").unwrap();
        assert_eq!(applied.instructions, InstructionMode::Custom);
        assert_eq!(applied.custom_instructions.as_deref(), Some("live custom text"));

        {
            let entry = next.servers.get_mut(&id).unwrap();
            entry.instructions = InstructionMode::Server;
            entry.custom_instructions = None;
        }
        assert!(shared.apply_config(next));
        assert_eq!(shared.server_config("srv1").unwrap().instructions, InstructionMode::Server);
        assert_eq!(shared.server_identity_digest("srv1").as_deref(), Some(digest.as_str()));
        assert_eq!(shared.server_connection_epoch("srv1"), epoch);
    }

}
