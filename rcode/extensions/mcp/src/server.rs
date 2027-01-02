//! Per-server supervisor keyed by `(server_id, config_generation, attempt_id)`, DataStore enable
//! reconciliation, backoff 1s→30s, and lifecycle fences/cleanup (`MCP-API-02`, `MCP-INV-01`).

use crate::command::persistence::Persistence;
use crate::config::{McpAuthConfig, McpProtocolVersion, McpServerConfig, McpServerTransport};
use crate::discovery::Discovery;
use crate::state::{
    classify_record, enable_namespace, DataStoreRecordState, McpShared,
};
use crate::transport::{
    CancellationToken, HttpAuth, HttpConfig, McpConnection, Revision, StdioConfig, TransportConfig,
};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{DataExpectation, DataScope, DataStore};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const MAX_BACKOFF_SECS: u64 = 30;

pub struct McpSupervisor {
    shared: Arc<McpShared>,
    discovery: Arc<Discovery>,
    stop_tx: tokio::sync::watch::Sender<bool>,
    done_tx: tokio::sync::watch::Sender<bool>,
    coordinator: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    drain_lock: tokio::sync::Mutex<()>,
    cleanups: std::sync::Mutex<CleanupTasks>,
}

#[derive(Default)]
struct CleanupTasks {
    draining: bool,
    handles: Vec<tokio::task::JoinHandle<()>>,
}

struct DoneGuard(tokio::sync::watch::Sender<bool>);

impl Drop for DoneGuard {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

fn transport_config(config: &McpServerConfig) -> TransportConfig {
    match &config.transport {
        McpServerTransport::Stdio { command, args, cwd, env } => {
            TransportConfig::Stdio(StdioConfig {
                command: command.clone(),
                args: args.clone(),
                cwd: cwd.clone(),
                env: env.clone(),
                timeout_ms: config.timeout_ms,
            })
        }
        McpServerTransport::StreamableHttp { url, headers, auth } => {
            let http_auth = auth.as_ref().map(|auth| match auth {
                McpAuthConfig::Bearer { vault_name } => HttpAuth::Bearer { vault_name: vault_name.clone() },
                McpAuthConfig::Header { vault_name, header, prefix } => HttpAuth::Header {
                    vault_name: vault_name.clone(),
                    header: header.clone(),
                    prefix: prefix.clone(),
                },
            });
            TransportConfig::Http(HttpConfig {
                url: url.clone(),
                headers: headers.clone(),
                auth: http_auth,
                timeout_ms: config.timeout_ms,
            })
        }
    }
}

fn revision_for(config: &McpServerConfig) -> Revision {
    Revision::from_protocol_version(config.protocol_version.as_str()).unwrap_or(match config.protocol_version {
        McpProtocolVersion::V2025_11_25 => Revision::R2025,
        McpProtocolVersion::V2026_07_28 => Revision::R2026,
    })
}

impl McpSupervisor {
    pub fn new(shared: Arc<McpShared>, discovery: Arc<Discovery>) -> Arc<Self> {
        let (stop_tx, _) = tokio::sync::watch::channel(false);
        let (done_tx, _) = tokio::sync::watch::channel(false);
        Arc::new(Self {
            shared,
            discovery,
            stop_tx,
            done_tx,
            coordinator: tokio::sync::Mutex::new(None),
            drain_lock: tokio::sync::Mutex::new(()),
            cleanups: std::sync::Mutex::new(CleanupTasks::default()),
        })
    }

    pub fn wake_reconcile(&self) {
        self.shared.wake_reconcile();
    }

    /// Local-first `/mcp disable`: memory off + fence + unpublish + cancel before any `.await` remove.
    // Spec: MCP-API-06
    pub fn local_disable_first(&self, server_id: &str) {
        if let Some(conn) = self.shared.local_disable_first(server_id) {
            self.discovery.clear_server(server_id);
            let mut cleanups = self.cleanups.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if !cleanups.draining {
                if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                    cleanups.handles.push(runtime.spawn(async move {
                        conn.close().await;
                    }));
                }
            }
        } else {
            self.discovery.clear_server(server_id);
        }
    }

    /// Workspace-scoped local-first disable: fences/cancels and unpublishes ONLY
    /// `(canonical_cwd, server_id)` before any DataStore I/O; never touches global or other cwd.
    // Spec: MCP-API-06, MCP-ACC-12
    pub fn local_disable_workspace_first(&self, canonical_cwd: &Path, server_id: &str) {
        self.discovery.clear_workspace_server(canonical_cwd, server_id);
        if let Some(conn) = self.shared.local_disable_workspace_first(canonical_cwd, server_id) {
            self.discovery.clear_workspace_server(canonical_cwd, server_id);
            let mut cleanups = self.cleanups.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if !cleanups.draining {
                if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                    cleanups.handles.push(runtime.spawn(async move {
                        conn.close().await;
                    }));
                }
            }
        }
    }

    pub async fn run(&self, scope: Scope) -> CoreResult<()> {
        self.ensure_started(&scope).await;
        let mut done_rx = self.done_tx.subscribe();
        let mut root_cancelled = false;
        loop {
            if *done_rx.borrow_and_update() {
                return Ok(());
            }
            tokio::select! {
                changed = done_rx.changed() => {
                    if changed.is_err() || *done_rx.borrow_and_update() {
                        return Ok(());
                    }
                }
                _ = scope.cancellation().cancelled(), if !root_cancelled => {
                    root_cancelled = true;
                    self.shared.set_stop_ingress();
                    let _ = self.stop_tx.send(true);
                }
            }
        }
    }

    async fn ensure_started(&self, scope: &Scope) {
        let mut guard = self.coordinator.lock().await;
        if guard.is_some() {
            return;
        }
        let shared = Arc::clone(&self.shared);
        let discovery = Arc::clone(&self.discovery);
        let mut stop_rx = self.stop_tx.subscribe();
        let done_tx = self.done_tx.clone();
        let task_scope = scope.clone();
        let handle = tokio::spawn(async move {
            let _done = DoneGuard(done_tx);
            run_coordinator(shared, discovery, task_scope, &mut stop_rx).await;
        });
        *guard = Some(handle);
    }

    pub async fn quiesce_stop_ingress(&self) {
        self.shared.set_stop_ingress();
        let _ = self.stop_tx.send(true);
        let (_, config) = self.shared.config_snapshot();
        for id in config.servers.keys() {
            self.discovery.clear_server(id.as_str());
        }
        self.shared.release_all_workspace_servers();
        // Wake workers without doing any new external work; cleanup runs in workers.
        self.wake_reconcile();
    }

    pub async fn drain_producers(&self) {
        let _drain = self.drain_lock.lock().await;
        self.shared.set_stop_ingress();
        let _ = self.stop_tx.send(true);
        self.wake_reconcile();
        let handle = self.coordinator.lock().await.take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
        {
            let mut cleanups = self.cleanups.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            cleanups.draining = true;
        }
        loop {
            let handles = {
                let mut cleanups = self.cleanups.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                std::mem::take(&mut cleanups.handles)
            };
            if handles.is_empty() {
                break;
            }
            for handle in handles {
                let _ = handle.await;
            }
        }
        for conn in self.shared.take_all_live_connections() {
            conn.close().await;
        }
        let (_, config) = self.shared.config_snapshot();
        for id in config.servers.keys() {
            self.discovery.clear_server(id.as_str());
        }
    }

    pub fn seal_observers(&self) {
        self.shared.seal_observers();
    }

    pub async fn shutdown(&self) {
        self.drain_producers().await;
        for conn in self.shared.take_all_live_connections() {
            conn.close().await;
        }
    }
}

type WorkerEntry = (CancellationToken, tokio::task::JoinHandle<()>);

async fn reconcile_coordinator_workers(
    shared: &Arc<McpShared>,
    discovery: &Arc<Discovery>,
    scope: &Scope,
    stop_rx: &tokio::sync::watch::Receiver<bool>,
    workers: &mut BTreeMap<String, WorkerEntry>,
    desired_ids: &std::collections::BTreeSet<String>,
) {
    let stale: Vec<String> = workers
        .iter()
        .filter(|(id, (_, handle))| !desired_ids.contains(*id) || handle.is_finished())
        .map(|(id, _)| id.clone())
        .collect();
    for id in stale {
        if let Some((token, handle)) = workers.remove(&id) {
            token.cancel();
            let _ = handle.await;
        }
        discovery.clear_server(&id);
    }
    for id in desired_ids {
        if workers.contains_key(id) {
            continue;
        }
        let worker_token = CancellationToken::new();
        let handle = tokio::spawn(run_server_worker(
            Arc::clone(shared),
            Arc::clone(discovery),
            id.clone(),
            scope.clone(),
            worker_token.clone(),
            stop_rx.clone(),
        ));
        workers.insert(id.clone(), (worker_token, handle));
    }
}

async fn run_coordinator(
    shared: Arc<McpShared>,
    discovery: Arc<Discovery>,
    scope: Scope,
    stop_rx: &mut tokio::sync::watch::Receiver<bool>,
) {
    let mut workers: BTreeMap<String, WorkerEntry> = BTreeMap::new();
    let mut project_workers: BTreeMap<(PathBuf, String), WorkerEntry> = BTreeMap::new();
    let mut wake_rx = shared.subscribe_wake();
    loop {
        if *stop_rx.borrow() || shared.is_stop_ingress() || scope.cancellation().is_cancelled() {
            break;
        }
        let (_, config) = shared.config_snapshot();
        let desired_ids: std::collections::BTreeSet<String> =
            config.servers.keys().map(|id| id.as_str().to_string()).collect();
        reconcile_coordinator_workers(
            &shared,
            &discovery,
            &scope,
            stop_rx,
            &mut workers,
            &desired_ids,
        )
        .await;
        let desired_project: std::collections::BTreeSet<(PathBuf, String)> =
            shared.workspace_worker_ids().into_iter().collect();
        reconcile_project_workers(
            &shared,
            &discovery,
            &scope,
            stop_rx,
            &mut project_workers,
            &desired_project,
        )
        .await;

        tokio::select! {
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow_and_update() {
                    break;
                }
            }
            changed = wake_rx.changed() => {
                if changed.is_err() {
                    break;
                }
            }
            _ = scope.cancellation().cancelled() => break,
        }
    }

    // Cancel and join all per-server workers so their unpublish/close cleanup completes.
    for (_, (token, _)) in &workers {
        token.cancel();
    }
    for (_, (_, handle)) in workers {
        let _ = handle.await;
    }
    let mut project_cwds = std::collections::BTreeSet::new();
    for ((cwd, _), (token, _)) in &project_workers {
        token.cancel();
        project_cwds.insert(cwd.clone());
    }
    for (_, (_, handle)) in project_workers {
        let _ = handle.await;
    }
    for cwd in project_cwds {
        discovery.clear_workspace(&cwd);
    }
    for conn in shared.take_all_live_connections() {
        conn.close().await;
    }
    let (_, config) = shared.config_snapshot();
    for id in config.servers.keys() {
        discovery.clear_server(id.as_str());
    }
}

async fn reconcile_project_workers(
    shared: &Arc<McpShared>,
    discovery: &Arc<Discovery>,
    scope: &Scope,
    stop_rx: &tokio::sync::watch::Receiver<bool>,
    workers: &mut BTreeMap<(PathBuf, String), WorkerEntry>,
    desired: &std::collections::BTreeSet<(PathBuf, String)>,
) {
    let stale: Vec<(PathBuf, String)> = workers
        .iter()
        .filter(|(key, (_, handle))| !desired.contains(*key) || handle.is_finished())
        .map(|(key, _)| key.clone())
        .collect();
    for key in stale {
        if let Some((token, handle)) = workers.remove(&key) {
            token.cancel();
            let _ = handle.await;
        }
        discovery.clear_workspace_server(&key.0, &key.1);
    }
    for key in desired {
        if workers.contains_key(key) {
            continue;
        }
        let worker_token = CancellationToken::new();
        let handle = tokio::spawn(run_project_server_worker(
            Arc::clone(shared),
            Arc::clone(discovery),
            key.0.clone(),
            key.1.clone(),
            scope.clone(),
            worker_token.clone(),
            stop_rx.clone(),
        ));
        workers.insert(key.clone(), (worker_token, handle));
    }
}

async fn reconcile_datastore_entry(
    shared: &Arc<McpShared>,
    scope: &Scope,
    server_id: &str,
) {
    if shared.is_stop_ingress() {
        return;
    }
    let sequence = shared.server_operation_sequence(server_id);
    let _operation = sequence.lock().await;
    if shared.is_stop_ingress() {
        return;
    }
    // Capture epoch and identity after acquiring the sequence, immediately before the read.
    let Some(digest) = shared.server_identity_digest(server_id) else {
        return;
    };
    let epoch = shared.server_fence_epoch(server_id);
    let Some(store) = scope.service::<dyn DataStore>() else {
        return;
    };
    if store.data_root().is_err() {
        return;
    }
    let ns = enable_namespace();
    match store.get(DataScope::Local, &ns, server_id).await {
        Ok(Some(entry)) => match classify_record(&entry.value, &digest) {
            DataStoreRecordState::Enabled(record_digest) => {
                shared.apply_verified_datastore_state(
                    server_id,
                    DataStoreRecordState::Enabled(record_digest),
                    epoch,
                );
            }
            DataStoreRecordState::Mismatch => {
                // Opt-in identity reset mismatch: CAS-remove stale enable record and stay off.
                let _ = store
                    .remove(DataScope::Local, &ns, server_id, DataExpectation::Revision(entry.revision))
                    .await;
                shared.apply_verified_datastore_state(server_id, DataStoreRecordState::Disabled, epoch);
            }
            _ => {
                shared.apply_verified_datastore_state(server_id, DataStoreRecordState::Disabled, epoch);
            }
        },
        Ok(None) => {
            shared.apply_verified_datastore_state(server_id, DataStoreRecordState::Absent, epoch);
        }
        Err(_) => {
            // Corrupt DataStore or failed read fails closed (no enable from unverified state).
            shared.apply_verified_datastore_state(server_id, DataStoreRecordState::Disabled, epoch);
        }
    }
}

fn session_stale(
    shared: &McpShared,
    server_id: &str,
    connection_epoch: u64,
    digest: &str,
) -> bool {
    // Mode-only reloads restamp live stamps without forcing unrelated connections to reconnect;
    // only identity/connection-epoch changes or local disable/ingress stop stale a session.
    shared.is_stop_ingress()
        || !shared.is_server_enabled(server_id)
        || shared.server_connection_epoch(server_id) != connection_epoch
        || shared.server_identity_digest(server_id).as_deref() != Some(digest)
}

async fn backoff_sleep(
    secs: u64,
    scope: &Scope,
    worker_cancel: &CancellationToken,
    stop_rx: &mut tokio::sync::watch::Receiver<bool>,
    wake_rx: &mut tokio::sync::watch::Receiver<u64>,
) {
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs(secs)) => {}
        _ = worker_cancel.cancelled() => {}
        _ = scope.cancellation().cancelled() => {}
        _ = wake_rx.changed() => {}
        changed = stop_rx.changed() => {
            if changed.is_ok() {
                let _ = stop_rx.borrow_and_update();
            }
        }
    }
}

// Spec: MCP-API-02, MCP-API-03
async fn run_server_worker(
    shared: Arc<McpShared>,
    discovery: Arc<Discovery>,
    server_id: String,
    scope: Scope,
    worker_cancel: CancellationToken,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) {
    let mut wake_rx = shared.subscribe_wake();
    let mut backoff_secs = 1u64;
    let mut unpublished_once = false;

    'worker: loop {
        if worker_cancel.is_cancelled() || *stop_rx.borrow() || shared.is_stop_ingress() || scope.cancellation().is_cancelled() {
            break;
        }

        // 1. Reconcile verified DataStore opt-in record for current config identity.
        // The coordinator alone removes/replaces workers; a transient remove+readd that
        // coalesces before coordinator observation must not strand a finished worker handle.
        let configured_digest = shared.server_identity_digest(&server_id);
        if configured_digest.is_some() && !shared.is_stop_ingress() {
            reconcile_datastore_entry(&shared, &scope, &server_id).await;
        }

        // 2. Unconfigured/disabled/fenced servers clear published state and wait for wake.
        if configured_digest.is_none()
            || !shared.is_server_enabled(&server_id)
            || shared.is_stop_ingress()
        {
            if !unpublished_once || shared.current_connection(&server_id).is_some() {
                discovery.clear_server(&server_id);
                unpublished_once = true;
            }
            tokio::select! {
                _ = worker_cancel.cancelled() => break 'worker,
                _ = scope.cancellation().cancelled() => break 'worker,
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow_and_update() { break 'worker; }
                }
                changed = wake_rx.changed() => {
                    if changed.is_err() { break 'worker; }
                }
            }
            continue 'worker;
        }
        unpublished_once = false;

        // 3. Enabled and unfenced: one connect attempt keyed by connection epoch + attempt id.
        let Some((generation, connection_epoch, digest, entry_cfg)) =
            shared.server_connect_snapshot(&server_id)
        else {
            discovery.clear_server(&server_id);
            continue 'worker;
        };
        let attempt_id = shared.next_attempt_id();
        let attempt_cancel = CancellationToken::new();
        let vault = shared.vault();

        let connect_future = McpConnection::connect(
            transport_config(&entry_cfg),
            revision_for(&entry_cfg),
            generation,
            attempt_id,
            vault,
            attempt_cancel.clone(),
        );
        tokio::pin!(connect_future);
        let connected = loop {
            tokio::select! {
                result = &mut connect_future => break result,
                _ = attempt_cancel.cancelled() => {
                    attempt_cancel.cancel();
                    continue 'worker;
                }
                _ = worker_cancel.cancelled() => {
                    attempt_cancel.cancel();
                    break 'worker;
                }
                _ = scope.cancellation().cancelled() => {
                    attempt_cancel.cancel();
                    break 'worker;
                }
                changed = stop_rx.changed() => {
                    let stop = changed.is_err() || *stop_rx.borrow_and_update();
                    if stop {
                        attempt_cancel.cancel();
                        break 'worker;
                    }
                }
                changed = wake_rx.changed() => {
                    if changed.is_err() {
                        attempt_cancel.cancel();
                        break 'worker;
                    }
                    reconcile_datastore_entry(&shared, &scope, &server_id).await;
                    if session_stale(&shared, &server_id, connection_epoch, &digest) {
                        attempt_cancel.cancel();
                        continue 'worker;
                    }
                }
            }
        };

        let Ok(conn) = connected else {
            attempt_cancel.cancel();
            backoff_sleep(backoff_secs, &scope, &worker_cancel, &mut stop_rx, &mut wake_rx).await;
            backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
            continue 'worker;
        };

        if !shared.install_live_connection_epoch(
            &server_id,
            connection_epoch,
            attempt_id,
            conn.clone(),
            attempt_cancel.clone(),
        ) {
            attempt_cancel.cancel();
            shared.remove_live_connection(&server_id, generation, attempt_id);
            conn.close().await;
            continue 'worker;
        }

        // Subscribe and mark the pre-discovery baseline BEFORE the first tools/list so a
        // list_changed emitted before/during that list remains pending for the session loop.
        let mut list_rx = conn.subscribe_list_changed();
        let _ = list_rx.borrow_and_update();

        let published = tokio::select! {
            result = discovery.discover_and_publish(&server_id, &digest, generation, attempt_id, conn.as_ref(), attempt_cancel.clone()) => result.ok().unwrap_or(false),
            _ = worker_cancel.cancelled() => false,
            _ = attempt_cancel.cancelled() => false,
            _ = scope.cancellation().cancelled() => false,
        };

        if !published {
            attempt_cancel.cancel();
            shared.remove_live_connection(&server_id, generation, attempt_id);
            discovery.clear_server(&server_id);
            conn.close().await;
            if worker_cancel.is_cancelled() || *stop_rx.borrow() || shared.is_stop_ingress() {
                break 'worker;
            }
            if session_stale(&shared, &server_id, connection_epoch, &digest) {
                continue 'worker;
            }
            backoff_sleep(backoff_secs, &scope, &worker_cancel, &mut stop_rx, &mut wake_rx).await;
            backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
            continue 'worker;
        }

        backoff_secs = 1;
        let mut closed_rx = conn.subscribe_closed();
        let mut clean_restart = false;

        'session: loop {
            if conn.is_closed() || *closed_rx.borrow_and_update() {
                break 'session;
            }
            tokio::select! {
                _ = attempt_cancel.cancelled() => {
                    clean_restart = true;
                    break 'session;
                }
                _ = worker_cancel.cancelled() => {
                    clean_restart = true;
                    break 'session;
                }
                _ = scope.cancellation().cancelled() => {
                    clean_restart = true;
                    break 'session;
                }
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow_and_update() {
                        clean_restart = true;
                        break 'session;
                    }
                    if session_stale(&shared, &server_id, connection_epoch, &digest) {
                        clean_restart = true;
                        break 'session;
                    }
                }
                changed = closed_rx.changed() => {
                    if changed.is_err() || *closed_rx.borrow_and_update() || conn.is_closed() {
                        break 'session;
                    }
                }
                changed = wake_rx.changed() => {
                    if changed.is_err() {
                        break 'session;
                    }
                    if session_stale(&shared, &server_id, connection_epoch, &digest) {
                        clean_restart = true;
                        break 'session;
                    }
                    reconcile_datastore_entry(&shared, &scope, &server_id).await;
                    if session_stale(&shared, &server_id, connection_epoch, &digest) {
                        clean_restart = true;
                        break 'session;
                    }
                }
                changed = list_rx.changed() => {
                    if changed.is_err() {
                        break 'session;
                    }
                    // Coalesced one tools/list refresh per list_changed signal; stays
                    // cancellation-responsive while pagination is in flight.
                    let refresh = discovery.discover_and_publish(
                        &server_id,
                        &digest,
                        generation,
                        attempt_id,
                        conn.as_ref(),
                        attempt_cancel.clone(),
                    );
                    tokio::pin!(refresh);
                    let refreshed = loop {
                        tokio::select! {
                            result = &mut refresh => break result.unwrap_or(false),
                            _ = worker_cancel.cancelled() => {
                                attempt_cancel.cancel();
                                break false;
                            }
                            _ = attempt_cancel.cancelled() => break false,
                            _ = scope.cancellation().cancelled() => {
                                attempt_cancel.cancel();
                                break false;
                            }
                            changed = stop_rx.changed() => {
                                if changed.is_err() || *stop_rx.borrow_and_update() {
                                    attempt_cancel.cancel();
                                    break false;
                                }
                            }
                        }
                    };
                    if !refreshed {
                        if session_stale(&shared, &server_id, connection_epoch, &digest)
                            || attempt_cancel.is_cancelled()
                            || worker_cancel.is_cancelled()
                            || *stop_rx.borrow()
                            || scope.cancellation().is_cancelled()
                        {
                            clean_restart = true;
                        }
                        break 'session;
                    }
                }
            }
        }

        // Teardown: cancel in-flight RPCs/streams, unpublish, close (2025 DELETE / stdio reap).
        attempt_cancel.cancel();
        shared.remove_live_connection(&server_id, generation, attempt_id);
        discovery.clear_server(&server_id);
        conn.close().await;

        if worker_cancel.is_cancelled() || *stop_rx.borrow() || shared.is_stop_ingress() || scope.cancellation().is_cancelled() {
            break 'worker;
        }
        if clean_restart || session_stale(&shared, &server_id, connection_epoch, &digest) {
            continue 'worker;
        }
        // EOF / failure unpublishes and reconnects with capped 1s→30s backoff.
        backoff_sleep(backoff_secs, &scope, &worker_cancel, &mut stop_rx, &mut wake_rx).await;
        backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
    }

    // Worker exit cleanup (disable/removal/quiesce): clear published map and close any held slot.
    if let Some(conn) = shared.take_live_connection(&server_id) {
        discovery.clear_server(&server_id);
        conn.close().await;
    } else {
        discovery.clear_server(&server_id);
    }
}


pub(crate) async fn reconcile_workspace_datastore_entry(
    shared: &Arc<McpShared>,
    scope: &Scope,
    cwd: &Path,
    server_id: &str,
) {
    if shared.is_stop_ingress() {
        return;
    }
    let sequence = shared.workspace_server_operation_sequence(cwd, server_id);
    let _operation = sequence.lock().await;
    if shared.is_stop_ingress() {
        return;
    }
    let Some(digest) = shared.workspace_server_identity_digest(cwd, server_id) else {
        return;
    };
    let epoch = shared.workspace_server_fence_epoch(cwd, server_id);
    let key = shared.workspace_enable_key(cwd, server_id);
    let store = Persistence::resolve(scope, Some(cwd), false).await;
    let entry = match store {
        Ok(Some(store)) => match store.get(&key).await {
            Ok(Some(entry)) => Some(entry),
            Ok(None) => None,
            Err(_) => {
                shared.apply_workspace_verified_datastore_state(cwd, server_id, DataStoreRecordState::Disabled, epoch);
                return;
            }
        },
        Ok(None) => None,
        Err(_) => {
            shared.apply_workspace_verified_datastore_state(cwd, server_id, DataStoreRecordState::Disabled, epoch);
            return;
        }
    };
    match entry {
        Some(entry) => match classify_record(&entry.value, &digest) {
            DataStoreRecordState::Enabled(record_digest) => {
                shared.apply_workspace_verified_datastore_state(
                    cwd,
                    server_id,
                    DataStoreRecordState::Enabled(record_digest),
                    epoch,
                );
            }
            DataStoreRecordState::Mismatch => {
                shared.apply_workspace_verified_datastore_state(
                    cwd,
                    server_id,
                    DataStoreRecordState::Disabled,
                    epoch,
                );
            }
            _ => {
                shared.apply_workspace_verified_datastore_state(
                    cwd,
                    server_id,
                    DataStoreRecordState::Disabled,
                    epoch,
                );
            }
        },
        None => {
            shared.apply_workspace_verified_datastore_state(
                cwd,
                server_id,
                DataStoreRecordState::Absent,
                epoch,
            );
        }
    }
}

fn workspace_attempt_stale(
    shared: &McpShared,
    cwd: &Path,
    server_id: &str,
    connection_epoch: u64,
    digest: &str,
) -> bool {
    // Config-only reloads (such as instructions edits) restamp config_generation and the
    // projection pin without changing the connection epoch; the live session rebinds in place.
    // Only trust/enablement loss, connection-epoch changes or identity changes stale the session.
    shared.is_stop_ingress()
        || !shared.is_workspace_server_enabled(cwd, server_id)
        || shared.workspace_connection_epoch(cwd, server_id) != connection_epoch
        || shared.workspace_server_identity_digest(cwd, server_id).as_deref() != Some(digest)
}

// Spec: MCP-API-02, MCP-API-03 — supervised per-(workspace, server_id) worker.
async fn run_project_server_worker(
    shared: Arc<McpShared>,
    discovery: Arc<Discovery>,
    canonical_cwd: PathBuf,
    server_id: String,
    scope: Scope,
    worker_cancel: CancellationToken,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) {
    let cwd = canonical_cwd.as_path();
    let mut wake_rx = shared.subscribe_wake();
    let mut backoff_secs = 1u64;
    let mut unpublished_once = false;

    'worker: loop {
        if worker_cancel.is_cancelled()
            || *stop_rx.borrow()
            || shared.is_stop_ingress()
            || scope.cancellation().is_cancelled()
        {
            break;
        }

        let configured_digest = shared.workspace_server_identity_digest(cwd, &server_id);
        if configured_digest.is_some() && !shared.is_stop_ingress() {
            reconcile_workspace_datastore_entry(&shared, &scope, cwd, &server_id).await;
        }

        if configured_digest.is_none()
            || !shared.is_workspace_server_enabled(cwd, &server_id)
            || shared.is_stop_ingress()
        {
            if !unpublished_once || shared.current_workspace_connection(cwd, &server_id).is_some() {
                discovery.clear_workspace_server(cwd, &server_id);
                unpublished_once = true;
            }
            tokio::select! {
                _ = worker_cancel.cancelled() => break 'worker,
                _ = scope.cancellation().cancelled() => break 'worker,
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow_and_update() { break 'worker; }
                }
                changed = wake_rx.changed() => {
                    if changed.is_err() { break 'worker; }
                }
            }
            continue 'worker;
        }
        unpublished_once = false;

        let Some((generation, connection_epoch, digest, entry_cfg)) =
            shared.workspace_server_connect_snapshot(cwd, &server_id)
        else {
            discovery.clear_workspace_server(cwd, &server_id);
            continue 'worker;
        };
        let Some(pin) = shared.workspace_server_pin(cwd, &server_id) else {
            discovery.clear_workspace_server(cwd, &server_id);
            continue 'worker;
        };
        let attempt_id = shared.next_attempt_id();
        let attempt_cancel = CancellationToken::new();
        let vault = shared.vault();

        let connect_future = McpConnection::connect(
            transport_config(&entry_cfg),
            revision_for(&entry_cfg),
            generation,
            attempt_id,
            vault,
            attempt_cancel.clone(),
        );
        tokio::pin!(connect_future);
        let connected = loop {
            tokio::select! {
                result = &mut connect_future => break result,
                _ = attempt_cancel.cancelled() => {
                    attempt_cancel.cancel();
                    continue 'worker;
                }
                _ = worker_cancel.cancelled() => {
                    attempt_cancel.cancel();
                    break 'worker;
                }
                _ = scope.cancellation().cancelled() => {
                    attempt_cancel.cancel();
                    break 'worker;
                }
                changed = stop_rx.changed() => {
                    let stop = changed.is_err() || *stop_rx.borrow_and_update();
                    if stop {
                        attempt_cancel.cancel();
                        break 'worker;
                    }
                }
                changed = wake_rx.changed() => {
                    if changed.is_err() {
                        attempt_cancel.cancel();
                        break 'worker;
                    }
                    reconcile_workspace_datastore_entry(&shared, &scope, cwd, &server_id).await;
                    if workspace_attempt_stale(&shared, cwd, &server_id, connection_epoch, &digest) {
                        attempt_cancel.cancel();
                        continue 'worker;
                    }
                }
            }
        };

        let Ok(conn) = connected else {
            attempt_cancel.cancel();
            backoff_sleep(backoff_secs, &scope, &worker_cancel, &mut stop_rx, &mut wake_rx).await;
            backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
            continue 'worker;
        };

        if !shared.install_workspace_live_connection(
            cwd,
            &server_id,
            generation,
            connection_epoch,
            attempt_id,
            conn.clone(),
            attempt_cancel.clone(),
        ) {
            attempt_cancel.cancel();
            shared.remove_workspace_live_connection(cwd, &server_id, attempt_id);
            conn.close().await;
            continue 'worker;
        }

        let mut list_rx = conn.subscribe_list_changed();
        let _ = list_rx.borrow_and_update();

        let published = tokio::select! {
            result = discovery.discover_workspace_and_publish(
                cwd,
                &server_id,
                &digest,
                generation,
                attempt_id,
                pin.clone(),
                conn.as_ref(),
                attempt_cancel.clone(),
            ) => result.ok().unwrap_or(false),
            _ = worker_cancel.cancelled() => false,
            _ = attempt_cancel.cancelled() => false,
            _ = scope.cancellation().cancelled() => false,
        };

        if !published {
            attempt_cancel.cancel();
            shared.remove_workspace_live_connection(cwd, &server_id, attempt_id);
            discovery.clear_workspace_server(cwd, &server_id);
            conn.close().await;
            if worker_cancel.is_cancelled() || *stop_rx.borrow() || shared.is_stop_ingress() {
                break 'worker;
            }
            if workspace_attempt_stale(&shared, cwd, &server_id, connection_epoch, &digest) {
                continue 'worker;
            }
            backoff_sleep(backoff_secs, &scope, &worker_cancel, &mut stop_rx, &mut wake_rx).await;
            backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
            continue 'worker;
        }

        backoff_secs = 1;
        let mut closed_rx = conn.subscribe_closed();
        let mut clean_restart = false;
        let mut session_generation = generation;
        let mut session_pin = pin;

        'session: loop {
            if conn.is_closed() || *closed_rx.borrow_and_update() {
                break 'session;
            }
            if workspace_attempt_stale(&shared, cwd, &server_id, connection_epoch, &digest) {
                clean_restart = true;
                break 'session;
            }
            tokio::select! {
                _ = attempt_cancel.cancelled() => {
                    clean_restart = true;
                    break 'session;
                }
                _ = worker_cancel.cancelled() => {
                    clean_restart = true;
                    break 'session;
                }
                _ = scope.cancellation().cancelled() => {
                    clean_restart = true;
                    break 'session;
                }
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow_and_update() {
                        clean_restart = true;
                        break 'session;
                    }
                    if workspace_attempt_stale(&shared, cwd, &server_id, connection_epoch, &digest) {
                        clean_restart = true;
                        break 'session;
                    }
                }
                changed = closed_rx.changed() => {
                    if changed.is_err() || *closed_rx.borrow_and_update() || conn.is_closed() {
                        break 'session;
                    }
                }
                changed = wake_rx.changed() => {
                    if changed.is_err() {
                        break 'session;
                    }
                    if workspace_attempt_stale(&shared, cwd, &server_id, connection_epoch, &digest) {
                        clean_restart = true;
                        break 'session;
                    }
                    reconcile_workspace_datastore_entry(&shared, &scope, cwd, &server_id).await;
                    if workspace_attempt_stale(&shared, cwd, &server_id, connection_epoch, &digest) {
                        clean_restart = true;
                        break 'session;
                    }
                    let rebound = shared.workspace_connection_rebind(
                        cwd,
                        &server_id,
                        connection_epoch,
                        &digest,
                    );
                    let Some((latest_generation, latest_pin, live_conn)) = rebound else {
                        clean_restart = true;
                        break 'session;
                    };
                    if !Arc::ptr_eq(&live_conn, &conn) {
                        clean_restart = true;
                        break 'session;
                    }
                    if latest_generation != session_generation {
                        session_generation = latest_generation;
                        session_pin = latest_pin;
                        // Re-validate the current workspace projection and rebind the published
                        // map to the restamped generation on the existing live connection.
                        let refresh = discovery.discover_workspace_and_publish(
                            cwd,
                            &server_id,
                            &digest,
                            session_generation,
                            attempt_id,
                            session_pin.clone(),
                            conn.as_ref(),
                            attempt_cancel.clone(),
                        );
                        tokio::pin!(refresh);
                        let refreshed = loop {
                            tokio::select! {
                                result = &mut refresh => break result.unwrap_or(false),
                                _ = worker_cancel.cancelled() => {
                                    attempt_cancel.cancel();
                                    break false;
                                }
                                _ = attempt_cancel.cancelled() => break false,
                                _ = scope.cancellation().cancelled() => {
                                    attempt_cancel.cancel();
                                    break false;
                                }
                                changed = stop_rx.changed() => {
                                    if changed.is_err() || *stop_rx.borrow_and_update() {
                                        attempt_cancel.cancel();
                                        break false;
                                    }
                                }
                            }
                        };
                        if !refreshed
                            && (workspace_attempt_stale(&shared, cwd, &server_id, connection_epoch, &digest)
                                || attempt_cancel.is_cancelled()
                                || worker_cancel.is_cancelled()
                                || *stop_rx.borrow()
                                || scope.cancellation().is_cancelled())
                        {
                            clean_restart = true;
                            break 'session;
                        }
                    }
                }
                changed = list_rx.changed() => {
                    if changed.is_err() {
                        break 'session;
                    }
                    let refresh = discovery.discover_workspace_and_publish(
                        cwd,
                        &server_id,
                        &digest,
                        session_generation,
                        attempt_id,
                        session_pin.clone(),
                        conn.as_ref(),
                        attempt_cancel.clone(),
                    );
                    tokio::pin!(refresh);
                    let refreshed = loop {
                        tokio::select! {
                            result = &mut refresh => break result.unwrap_or(false),
                            _ = worker_cancel.cancelled() => {
                                attempt_cancel.cancel();
                                break false;
                            }
                            _ = attempt_cancel.cancelled() => break false,
                            _ = scope.cancellation().cancelled() => {
                                attempt_cancel.cancel();
                                break false;
                            }
                            changed = stop_rx.changed() => {
                                if changed.is_err() || *stop_rx.borrow_and_update() {
                                    attempt_cancel.cancel();
                                    break false;
                                }
                            }
                        }
                    };
                    if !refreshed {
                        if workspace_attempt_stale(&shared, cwd, &server_id, connection_epoch, &digest)
                            || attempt_cancel.is_cancelled()
                            || worker_cancel.is_cancelled()
                            || *stop_rx.borrow()
                            || scope.cancellation().is_cancelled()
                        {
                            clean_restart = true;
                        }
                        break 'session;
                    }
                }
            }
        }

        attempt_cancel.cancel();
        shared.remove_workspace_live_connection(cwd, &server_id, attempt_id);
        discovery.clear_workspace_server(cwd, &server_id);
        conn.close().await;

        if worker_cancel.is_cancelled()
            || *stop_rx.borrow()
            || shared.is_stop_ingress()
            || scope.cancellation().is_cancelled()
        {
            break 'worker;
        }
        if clean_restart
            || workspace_attempt_stale(&shared, cwd, &server_id, connection_epoch, &digest)
        {
            continue 'worker;
        }
        backoff_sleep(backoff_secs, &scope, &worker_cancel, &mut stop_rx, &mut wake_rx).await;
        backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
    }

    let held = shared.take_workspace_live_connection(cwd, &server_id);
    discovery.clear_workspace_server(cwd, &server_id);
    if let Some(conn) = held {
        conn.close().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::McpCommand;
    use crate::config::{parse_mcp_config, McpConfig};
    use crate::state::enable_value;
    use rcode_core::{ConfigDocument, ConfigResolutionContext, CoreError};
    use rcode_protocol::{
        CommandContext, CommandInvocation, DataApplied, DataCommit, DataEntry, DataNamespace,
        DataMutationOutcome, DeferredToolSet, SessionDataAccess, SessionDataCapability, SessionId,
        SharedCommand, ToolRegistry,
    };
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct SnapshotStore {
        entries: Mutex<HashMap<String, (serde_json::Value, u64)>>,
        block_next_get: AtomicBool,
        get_count: std::sync::atomic::AtomicUsize,
        get_started: tokio::sync::Notify,
        release_get: tokio::sync::Notify,
    }

    fn out_err() -> CoreError {
        CoreError::External { extension: "mock".to_string(), message: "unused".to_string() }
    }

    #[async_trait::async_trait]
    impl DataStore for SnapshotStore {
        fn data_root(&self) -> CoreResult<rcode_protocol::DataRoot> {
            rcode_protocol::DataRoot::new(PathBuf::from("/tmp/rcode-mcp-worker-test"))
        }

        async fn extension_dir(&self, _scope: DataScope, _extension: &str) -> CoreResult<PathBuf> {
            Err(out_err())
        }

        async fn get(&self, _scope: DataScope, _namespace: &DataNamespace, key: &str) -> CoreResult<Option<DataEntry>> {
            self.get_count.fetch_add(1, Ordering::SeqCst);
            let snapshot = self.entries.lock().unwrap().get(key).map(|(value, revision)| DataEntry {
                value: value.clone(),
                revision: *revision,
            });
            if self.block_next_get.swap(false, Ordering::SeqCst) {
                self.get_started.notify_one();
                self.release_get.notified().await;
            }
            Ok(snapshot)
        }

        async fn contains(&self, _scope: DataScope, _namespace: &DataNamespace, key: &str) -> CoreResult<bool> {
            Ok(self.entries.lock().unwrap().contains_key(key))
        }

        async fn keys(&self, _scope: DataScope, _namespace: &DataNamespace) -> CoreResult<Vec<String>> {
            Ok(self.entries.lock().unwrap().keys().cloned().collect())
        }

        async fn set(&self, _scope: DataScope, _namespace: &DataNamespace, key: &str, expectation: DataExpectation, value: serde_json::Value) -> CoreResult<DataMutationOutcome> {
            let mut entries = self.entries.lock().unwrap();
            let prior = entries.get(key).cloned();
            let conflict = match expectation {
                DataExpectation::Absent => prior.is_some(),
                DataExpectation::Revision(expected) => prior.as_ref().map(|(_, rev)| *rev) != Some(expected),
                DataExpectation::Any => false,
            };
            if conflict {
                return Ok(DataMutationOutcome::Conflict {
                    current: prior.map(|(value, revision)| DataEntry { value, revision }),
                });
            }
            let revision = prior.as_ref().map(|(_, rev)| rev + 1).unwrap_or(1);
            entries.insert(key.to_string(), (value.clone(), revision));
            Ok(DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(DataEntry { value, revision }),
            }))
        }

        async fn remove(&self, _scope: DataScope, _namespace: &DataNamespace, key: &str, _expectation: DataExpectation) -> CoreResult<DataMutationOutcome> {
            if self.entries.lock().unwrap().remove(key).is_some() {
                Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Removed }))
            } else {
                Ok(DataMutationOutcome::Unchanged)
            }
        }

        async fn clear(&self, _scope: DataScope, _namespace: &DataNamespace) -> CoreResult<DataMutationOutcome> {
            self.entries.lock().unwrap().clear();
            Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Cleared { removed: 0 } }))
        }

        fn current_session_data(&self, _scope: &Scope) -> CoreResult<Arc<dyn SessionDataCapability>> {
            Err(out_err())
        }

        async fn open_session_data(&self, _scope: &Scope, _session_id: &SessionId) -> CoreResult<Box<dyn SessionDataAccess>> {
            Err(out_err())
        }
    }

    fn harness(store: Arc<SnapshotStore>) -> (Scope, Arc<McpShared>, Arc<McpSupervisor>) {
        let document: ConfigDocument = serde_json::json!({
            "mcp": {"servers": {"srv": {"transport": "stdio", "command": "srv-bin"}}}
        })
        .as_object()
        .unwrap()
        .clone();
        let config: McpConfig = parse_mcp_config(&document, &ConfigResolutionContext::new(None), None).unwrap();
        let scope = Scope::new_root(document);
        scope.register_service::<dyn DataStore>(store).unwrap();
        let shared = Arc::new(McpShared::new(config, 1));
        let discovery = Discovery::new(
            Arc::clone(&shared),
            DeferredToolSet::new(),
            Arc::new(ToolRegistry::new()),
            scope.clone(),
        );
        let supervisor = McpSupervisor::new(Arc::clone(&shared), discovery);
        (scope, shared, supervisor)
    }

    #[tokio::test]
    async fn pre_enable_absent_observation_cannot_overwrite_newer_enable() {
        let store = Arc::new(SnapshotStore::default());
        store.block_next_get.store(true, Ordering::SeqCst);
        let (scope, shared, supervisor) = harness(Arc::clone(&store));
        let reconcile = tokio::spawn({
            let scope = scope.clone();
            let shared = Arc::clone(&shared);
            async move { reconcile_datastore_entry(&shared, &scope, "srv").await }
        });
        store.get_started.notified().await;

        let command = Arc::new(McpCommand::new(Arc::clone(&shared), Arc::clone(&supervisor)));
        let enable = tokio::spawn({
            let scope = scope.clone();
            async move {
                let invocation = CommandInvocation {
                    command_name: "/mcp".to_string(),
                    arguments: vec![
                        rcode_protocol::CommandArgument { name: "action".into(), value: "enable".into(), raw_span: rcode_protocol::CommandByteSpan { start: 0, end: 0 } },
                        rcode_protocol::CommandArgument { name: "id".into(), value: "srv".into(), raw_span: rcode_protocol::CommandByteSpan { start: 0, end: 0 } },
                    ],
                    options: Vec::new(),
                };
                command.execute(&scope, None, &CommandContext::default(), &invocation).await.unwrap()
            }
        });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(!enable.is_finished(), "enable CAS waits for in-flight worker observation sequence");
        store.release_get.notify_one();
        reconcile.await.unwrap();
        let enabled = enable.await.unwrap();
        assert!(!enabled.is_error, "{}", enabled.content);
        assert!(shared.is_server_enabled("srv"));
        let entry = store.entries.lock().unwrap().get("srv").cloned().unwrap();
        assert_eq!(entry.0, enable_value(&shared.server_identity_digest("srv").unwrap()));
    }

    #[tokio::test]
    async fn drain_producers_joins_tracked_cleanup_futures() {
        let (_scope, _shared, supervisor) = harness(Arc::new(SnapshotStore::default()));
        let release = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn({
            let release = Arc::clone(&release);
            let finished = Arc::clone(&finished);
            async move {
                release.notified().await;
                finished.store(true, Ordering::SeqCst);
            }
        });
        supervisor.cleanups.lock().unwrap().handles.push(task);

        let drain = tokio::spawn({
            let supervisor = Arc::clone(&supervisor);
            async move { supervisor.drain_producers().await }
        });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(!drain.is_finished(), "DrainProducers must wait for tracked cleanup");
        assert!(!finished.load(Ordering::SeqCst));
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(1), drain).await.expect("drain completed").unwrap();
        assert!(finished.load(Ordering::SeqCst));
        assert!(supervisor.cleanups.lock().unwrap().handles.is_empty());
    }

    #[tokio::test]
    #[ignore]
    async fn worker_list_changed_helper_process_entry() {
        use std::io::{BufRead, Write};
        if std::env::var_os("RCODE_MCP_WORKER_LIST_HELPER").is_none() {
            return;
        }
        let stdin = std::io::stdin();
        let mut stdout = std::io::stdout();
        let mut list_calls = 0usize;
        for line in stdin.lock().lines() {
            let Ok(line) = line else { break };
            if line.trim().is_empty() {
                continue;
            }
            let msg: serde_json::Value = serde_json::from_str(&line).unwrap();
            match msg.get("method").and_then(serde_json::Value::as_str).unwrap_or("") {
                "initialize" => {
                    let response = serde_json::json!({
                        "jsonrpc":"2.0", "id":msg["id"],
                        "result":{"protocolVersion":"2025-11-25","capabilities":{}}
                    });
                    writeln!(stdout, "{response}").unwrap();
                    stdout.flush().unwrap();
                }
                "tools/list" => {
                    list_calls += 1;
                    let tool_name = if list_calls == 1 { "initial_tool" } else { "refreshed_tool" };
                    if list_calls == 1 {
                        // Delivered before the first list response on the same stdio stream.
                        let notification = serde_json::json!({
                            "jsonrpc":"2.0", "method":"notifications/tools/list_changed"
                        });
                        writeln!(stdout, "{notification}").unwrap();
                        stdout.flush().unwrap();
                    }
                    let response = serde_json::json!({
                        "jsonrpc":"2.0", "id":msg["id"],
                        "result":{"tools":[{"name":tool_name,"inputSchema":{"type":"object","properties":{}}}]}
                    });
                    writeln!(stdout, "{response}").unwrap();
                    stdout.flush().unwrap();
                }
                _ => {}
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn list_changed_during_initial_discovery_triggers_refresh() {
        let exe = std::env::current_exe().unwrap();
        let document: ConfigDocument = serde_json::json!({
            "mcp": {"servers": {"srv": {
                "transport": "stdio",
                "command": exe.to_string_lossy(),
                "args": ["--exact", "server::tests::worker_list_changed_helper_process_entry", "--nocapture", "--ignored"],
                "env": {"RCODE_MCP_WORKER_LIST_HELPER": "1"},
                "protocol_version": "2025-11-25",
                "timeout_ms": 5000
            }}}
        })
        .as_object()
        .unwrap()
        .clone();
        let config = parse_mcp_config(&document, &ConfigResolutionContext::new(None), None).unwrap();
        let scope = Scope::new_root(document);
        let store = Arc::new(SnapshotStore::default());
        scope.register_service::<dyn DataStore>(store.clone()).unwrap();
        let shared = Arc::new(McpShared::new(config, 1));
        let digest = shared.server_identity_digest("srv").unwrap();
        store.entries.lock().unwrap().insert("srv".to_string(), (enable_value(&digest), 1));
        let discovery = Arc::new(Discovery::new(
            Arc::clone(&shared),
            DeferredToolSet::new(),
            Arc::new(ToolRegistry::new()),
            scope.clone(),
        ));
        let worker_cancel = CancellationToken::new();
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(run_server_worker(
            Arc::clone(&shared),
            Arc::clone(&discovery),
            "srv".to_string(),
            scope,
            worker_cancel.clone(),
            stop_rx,
        ));

        let saw_refresh = tokio::time::timeout(Duration::from_secs(5), async {
            while discovery.find_server_tool("srv", "refreshed_tool").is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok();

        worker_cancel.cancel();
        let _ = stop_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(5), worker).await;
        assert!(saw_refresh, "list_changed delivered before initial tools/list response must not be swallowed");
    }

    #[tokio::test]
    async fn transient_remove_readd_does_not_strand_worker_or_coordinator_handle() {
        let store = Arc::new(SnapshotStore::default());
        let (scope, shared, supervisor) = harness(Arc::clone(&store));
        let original_config = shared.config_snapshot().1.as_ref().clone();
        let worker_cancel = CancellationToken::new();
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(run_server_worker(
            Arc::clone(&shared),
            Arc::clone(&supervisor.discovery),
            "srv".to_string(),
            scope.clone(),
            worker_cancel.clone(),
            stop_rx.clone(),
        ));
        while store.get_count.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }

        assert!(shared.apply_config(McpConfig::default()));
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(!worker.is_finished(), "worker must leave config removal to coordinator");
        assert!(shared.apply_config(original_config));
        tokio::task::yield_now().await;
        assert!(!worker.is_finished());
        worker_cancel.cancel();
        let _ = stop_tx.send(true);
        let _ = worker.await;

        let dead_handle = tokio::spawn(async {});
        while !dead_handle.is_finished() {
            tokio::task::yield_now().await;
        }
        let mut workers = BTreeMap::from([(
            "srv".to_string(),
            (CancellationToken::new(), dead_handle),
        )]);
        let mut desired: std::collections::BTreeSet<String> =
            ["srv".to_string()].into_iter().collect();
        let (coord_stop_tx, coord_stop_rx) = tokio::sync::watch::channel(false);
        reconcile_coordinator_workers(
            &shared,
            &supervisor.discovery,
            &scope,
            &coord_stop_rx,
            &mut workers,
            &desired,
        )
        .await;
        tokio::task::yield_now().await;
        assert!(!workers.get("srv").unwrap().1.is_finished(), "coordinator replaces a finished worker for a still-desired id");
        desired.clear();
        reconcile_coordinator_workers(
            &shared,
            &supervisor.discovery,
            &scope,
            &coord_stop_rx,
            &mut workers,
            &desired,
        )
        .await;
        assert!(workers.is_empty());
        let _ = coord_stop_tx.send(true);
    }

    fn w08_ws_entries(
        cwd: &Path,
        layer: &Arc<rcode_core::ConfigSnapshot>,
        global: &crate::config::McpConfig,
    ) -> BTreeMap<String, crate::state::WorkspaceServerEntry> {
        let mut out = BTreeMap::new();
        for (id, cfg) in crate::config::parse_project_servers(
            layer.document(),
            &ConfigResolutionContext::new(None),
            global,
            cwd,
        ) {
            let local_id = id.as_str().strip_prefix("ws-").unwrap().to_string();
            let raw_cwd = crate::config::project_server_raw_cwd(layer.document(), &local_id);
            let identity_digest = crate::bindings::project_identity_digest(&crate::config::McpServerId::parse(&local_id).unwrap(), &cfg, raw_cwd);
            out.insert(
                id.as_str().to_string(),
                crate::state::WorkspaceServerEntry {
                    local_id,
                    config: cfg,
                    identity_digest,
                    pin: crate::discovery::WorkspaceToolPin {
                        canonical_cwd: cwd.to_path_buf(),
                        layer: rcode_config_contract::ConfigSourceLayer::ProjectShared,
                        pinned_revision: 1,
                        pinned_layer: Arc::clone(layer),
                        pinned_trust_generation: 1,
                    },
                },
            );
        }
        out
    }

    fn w08_layer(servers: serde_json::Value) -> Arc<rcode_core::ConfigSnapshot> {
        rcode_core::ConfigSnapshot::detached(
            serde_json::json!({ "mcp": { "servers": servers } }).as_object().unwrap().clone(),
            1,
            0,
        )
    }

    #[tokio::test]
    async fn w08_workspace_local_disable_first_isolates_workspaces_and_global() {
        let (_scope, shared, supervisor) = harness(Arc::new(SnapshotStore::default()));
        let cwd_a = PathBuf::from("/tmp/w08-dis-a");
        let cwd_b = PathBuf::from("/tmp/w08-dis-b");
        let layer = w08_layer(serde_json::json!({
            "srv": { "transport": "stdio", "command": "ws-bin" }
        }));
        let global_cfg = shared.config_snapshot().1;
        shared.apply_workspace_servers(&cwd_a, w08_ws_entries(&cwd_a, &layer, &global_cfg));
        shared.apply_workspace_servers(&cwd_b, w08_ws_entries(&cwd_b, &layer, &global_cfg));

        let epoch_a = shared.workspace_server_fence_epoch(&cwd_a, "ws-srv");
        let epoch_b = shared.workspace_server_fence_epoch(&cwd_b, "ws-srv");
        let global_epoch = shared.server_fence_epoch("srv");
        assert_eq!(shared.workspace_enable_key(&cwd_a, "ws-srv"), "srv");
        assert_eq!(shared.workspace_enable_key(&cwd_b, "ws-srv"), "srv");

        supervisor.local_disable_workspace_first(&cwd_a, "ws-srv");

        assert!(shared.workspace_server_fence_epoch(&cwd_a, "ws-srv") > epoch_a);
        assert!(!shared.is_workspace_server_enabled(&cwd_a, "ws-srv"));
        assert_eq!(shared.workspace_server_fence_epoch(&cwd_b, "ws-srv"), epoch_b);
        assert_eq!(shared.server_fence_epoch("srv"), global_epoch);
        // Disabling fences the instance without deleting its admitted registry config or global.
        assert!(shared.workspace_server_connect_snapshot(&cwd_a, "ws-srv").is_some());
        assert!(shared.server_identity_digest("srv").is_some());
    }

    #[tokio::test]
    async fn w08_late_global_literal_cutover_removes_only_colliding_project_id() {
        let (_scope, shared, _supervisor) = harness(Arc::new(SnapshotStore::default()));
        let cwd = PathBuf::from("/tmp/w08-cut-a");
        let layer = w08_layer(serde_json::json!({
            "g": { "transport": "stdio", "command": "proj-g" },
            "keep": { "transport": "stdio", "command": "proj-keep" }
        }));
        let before = shared.config_snapshot().1;
        shared.apply_workspace_servers(&cwd, w08_ws_entries(&cwd, &layer, &before));
        assert!(shared.workspace_server_connect_snapshot(&cwd, "ws-g").is_some());
        assert!(shared.workspace_server_connect_snapshot(&cwd, "ws-keep").is_some());

        let next = parse_mcp_config(
            &serde_json::json!({
                "mcp": { "servers": {
                    "srv": { "transport": "stdio", "command": "srv-bin" },
                    "ws-g": { "transport": "stdio", "command": "global-ws-g" }
                } }
            })
            .as_object()
            .unwrap()
            .clone(),
            &ConfigResolutionContext::new(None),
            None,
        )
        .unwrap();
        assert!(shared.apply_config(next));

        assert!(shared.workspace_server_connect_snapshot(&cwd, "ws-g").is_none());
        assert!(!shared.workspace_worker_ids().contains(&(cwd.clone(), "ws-g".to_string())));
        assert!(shared.workspace_server_connect_snapshot(&cwd, "ws-keep").is_some());
        assert!(shared.server_identity_digest("ws-g").is_some());
        assert!(shared.server_identity_digest("srv").is_some());
    }
}
