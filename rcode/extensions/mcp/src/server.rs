//! Per-server supervisor keyed by `(server_id, config_generation, attempt_id)`, DataStore enable
//! reconciliation, backoff 1s→30s, and lifecycle fences/cleanup (`MCP-API-02`, `MCP-INV-01`).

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
use std::sync::Arc;
use std::time::Duration;

const MAX_BACKOFF_SECS: u64 = 30;
const DATASTORE_POLL_SECS: u64 = 5;

pub struct McpSupervisor {
    shared: Arc<McpShared>,
    discovery: Arc<Discovery>,
    stop_tx: tokio::sync::watch::Sender<bool>,
    done_tx: tokio::sync::watch::Sender<bool>,
    coordinator: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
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
            if tokio::runtime::Handle::try_current().is_ok() {
                tokio::spawn(async move {
                    conn.close().await;
                });
            }
        } else {
            self.discovery.clear_server(server_id);
        }
        self.wake_reconcile();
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
        // Wake workers without doing any new external work; cleanup runs in workers.
        self.wake_reconcile();
    }

    pub async fn drain_producers(&self) {
        self.shared.set_stop_ingress();
        let _ = self.stop_tx.send(true);
        let handle = self.coordinator.lock().await.take();
        if let Some(handle) = handle {
            let _ = handle.await;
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

async fn run_coordinator(
    shared: Arc<McpShared>,
    discovery: Arc<Discovery>,
    scope: Scope,
    stop_rx: &mut tokio::sync::watch::Receiver<bool>,
) {
    let mut workers: BTreeMap<String, (CancellationToken, tokio::task::JoinHandle<()>)> = BTreeMap::new();
    let mut wake_rx = shared.subscribe_wake();
    loop {
        if *stop_rx.borrow() || shared.is_stop_ingress() || scope.cancellation().is_cancelled() {
            break;
        }
        let (_, config) = shared.config_snapshot();
        let desired_ids: std::collections::BTreeSet<String> =
            config.servers.keys().map(|id| id.as_str().to_string()).collect();
        let removed: Vec<String> = workers
            .keys()
            .filter(|id| !desired_ids.contains(*id))
            .cloned()
            .collect();
        for id in removed {
            if let Some((token, handle)) = workers.remove(&id) {
                token.cancel();
                let _ = handle.await;
            }
            discovery.clear_server(&id);
        }
        for id in desired_ids {
            if workers.contains_key(&id) {
                continue;
            }
            let worker_token = CancellationToken::new();
            let worker_scope = scope.clone();
            let worker_shared = Arc::clone(&shared);
            let worker_discovery = Arc::clone(&discovery);
            let worker_stop_rx = stop_rx.clone();
            let handle = tokio::spawn(run_server_worker(
                worker_shared,
                worker_discovery,
                id.clone(),
                worker_scope,
                worker_token.clone(),
                worker_stop_rx,
            ));
            workers.insert(id, (worker_token, handle));
        }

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
            _ = tokio::time::sleep(Duration::from_secs(DATASTORE_POLL_SECS)) => {}
        }
    }

    // Cancel and join all per-server workers so their unpublish/close cleanup completes.
    for (_, (token, _)) in &workers {
        token.cancel();
    }
    for (_, (_, handle)) in workers {
        let _ = handle.await;
    }
    for conn in shared.take_all_live_connections() {
        conn.close().await;
    }
    let (_, config) = shared.config_snapshot();
    for id in config.servers.keys() {
        discovery.clear_server(id.as_str());
    }
}

async fn reconcile_datastore_entry(
    shared: &Arc<McpShared>,
    scope: &Scope,
    server_id: &str,
    digest: &str,
) {
    let epoch = shared.server_fence_epoch(server_id);
    let Some(store) = scope.service::<dyn DataStore>() else {
        return;
    };
    if store.data_root().is_err() {
        return;
    }
    let ns = enable_namespace();
    match store.get(DataScope::Local, &ns, server_id).await {
        Ok(Some(entry)) => match classify_record(&entry.value, digest) {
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
        let Some(current_digest) = shared.server_identity_digest(&server_id) else {
            discovery.clear_server(&server_id);
            break;
        };
        if !shared.is_stop_ingress() {
            reconcile_datastore_entry(&shared, &scope, &server_id, &current_digest).await;
        }

        // 2. Disabled/fenced servers clear any published map and wait for verified wake.
        if !shared.is_server_enabled(&server_id) || shared.is_stop_ingress() {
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
                _ = tokio::time::sleep(Duration::from_secs(DATASTORE_POLL_SECS)) => {}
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
            let _ = tokio::time::timeout(Duration::from_secs(5), conn.close()).await;
            continue 'worker;
        }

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
            let _ = tokio::time::timeout(Duration::from_secs(10), conn.close()).await;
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
        let mut list_rx = conn.subscribe_list_changed();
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
        let _ = tokio::time::timeout(Duration::from_secs(15), conn.close()).await;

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
        let _ = tokio::time::timeout(Duration::from_secs(10), conn.close()).await;
    } else {
        discovery.clear_server(&server_id);
    }
}
