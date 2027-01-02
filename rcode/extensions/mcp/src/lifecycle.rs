//! Supervised live-session workspace projection leases, level-triggered subscriptions, and
//! per-workspace MCP admission inside the extension `run` loop (`MCP-API-01/02`, `CQC-API-05`,
//! `WTC-API-01`, `MCP-ACC-12`, `MCP-ACC-13`).

use crate::bindings::project_identity_digest;
use crate::config::{parse_project_servers, McpConfig};
use crate::discovery::WorkspaceToolPin;
use crate::state::{McpShared, WorkspaceServerEntry};
use rcode_config_contract::{
    ConfigSourceLayer, SourcedConfigRead, SourcedConfigReader, WorkspaceProjectionLease,
    WorkspaceProjectionSubscription,
};
use rcode_core::{
    ConfigResolutionContext, CoreResult, Scope, ScopeFilter, TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::{topics as protocol_topics, SessionController, SessionId};
use rcode_workspace_trust_contract::{
    topics as trust_topics, WorkspaceTrustGate, PERMISSION_CONFIG_LOCAL_MCP,
    PERMISSION_CONFIG_SHARED_MCP,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinSet};

struct TrackedCwd {
    lease: WorkspaceProjectionLease,
    abort: AbortHandle,
    cursor: Arc<Mutex<WorkspaceProjectionSubscription>>,
}

#[derive(Default)]
struct RuntimeInner {
    leases: HashMap<PathBuf, TrackedCwd>,
    sessions: HashMap<SessionId, Option<PathBuf>>,
    dormant: HashSet<PathBuf>,
    join_set: JoinSet<()>,
}

/// Shared between `run` and synchronous quiesce hooks so consumer leases/cursors release once.
pub(crate) struct WorkspaceRuntime {
    inner: Mutex<RuntimeInner>,
    stop_tx: tokio::sync::watch::Sender<bool>,
}

impl WorkspaceRuntime {
    pub(crate) fn new() -> Self {
        let (stop_tx, _) = tokio::sync::watch::channel(false);
        Self {
            inner: Mutex::new(RuntimeInner::default()),
            stop_tx,
        }
    }

    pub(crate) fn release_all(&self, shared: &McpShared) {
        let removed: Vec<TrackedCwd> = {
            let mut inner = lock(&self.inner);
            inner.join_set.abort_all();
            inner.dormant.clear();
            self.stop_tx.send_replace(true);
            std::mem::take(&mut inner.leases).into_values().collect()
        };
        for tracked in removed {
            let cwd = tracked.lease.canonical_cwd().to_path_buf();
            tracked.abort.abort();
            shared.remove_workspace_cursor(&cwd);
            shared.release_workspace_servers(&cwd);
            drop(tracked.lease);
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn desired_cwds(sessions: &HashMap<SessionId, Option<PathBuf>>) -> BTreeSet<PathBuf> {
    sessions
        .values()
        .filter_map(Clone::clone)
        .filter(|cwd| !cwd.as_os_str().is_empty())
        .collect()
}

fn record_session(runtime: &WorkspaceRuntime, session_id: SessionId, directory: Option<PathBuf>) {
    let mut inner = lock(&runtime.inner);
    inner.sessions.insert(session_id, directory);
}

fn remove_session(runtime: &WorkspaceRuntime, session_id: &SessionId) {
    let mut inner = lock(&runtime.inner);
    inner.sessions.remove(session_id);
}

async fn wait_cursor(
    cwd: PathBuf,
    mut subscription: WorkspaceProjectionSubscription,
    wake_tx: mpsc::UnboundedSender<PathBuf>,
) {
    loop {
        let _ = subscription.changed().await;
        // Terminal `(rev, None)` stays immediately ready on `changed()`; emit one wake and exit.
        let released = subscription.snapshot_read().1.is_none();
        if wake_tx.send(cwd.clone()).is_err() || released {
            break;
        }
    }
}

/// Pure per-workspace project `mcp.servers` admission from one sampled `SourcedConfigRead`.
/// Reads ONLY `layer_snapshot(ProjectShared/ProjectLocal)`, checks standalone `.mcp` grants
/// and trust generation, omits global literal `ws-` IDs, and lets `ProjectLocal` override
/// `ProjectShared` on non-global-colliding effective `ws-` keys.
fn build_workspace_entries(
    canonical_cwd: &Path,
    revision: u64,
    read: &SourcedConfigRead,
    gate: Option<&dyn WorkspaceTrustGate>,
    global_config: &McpConfig,
    context: &ConfigResolutionContext,
) -> BTreeMap<String, WorkspaceServerEntry> {
    let mut out = BTreeMap::new();
    if read.is_global_fallback() {
        return out;
    }
    let Some(gate) = gate else {
        return out;
    };
    let trust = gate.snapshot(canonical_cwd);
    if read.trust_generation() != Some(trust.generation) {
        return out;
    }

    for layer in [ConfigSourceLayer::ProjectShared, ConfigSourceLayer::ProjectLocal] {
        let permission = match layer {
            ConfigSourceLayer::ProjectShared => PERMISSION_CONFIG_SHARED_MCP,
            ConfigSourceLayer::ProjectLocal => PERMISSION_CONFIG_LOCAL_MCP,
            ConfigSourceLayer::Global => continue,
        };
        if !trust.is_granted(permission) {
            continue;
        }
        let Some(layer_snapshot) = read.layer_snapshot(layer) else {
            continue;
        };
        let pin = WorkspaceToolPin {
            canonical_cwd: canonical_cwd.to_path_buf(),
            layer,
            pinned_revision: revision,
            pinned_layer: Arc::clone(&layer_snapshot),
            pinned_trust_generation: trust.generation,
        };
        for (server_id, config) in
            parse_project_servers(layer_snapshot.document(), context, global_config, canonical_cwd)
        {
            if global_config.servers.contains_key(&server_id) {
                continue;
            }
            let Some(local_id) = server_id.as_str().strip_prefix("ws-") else {
                continue;
            };
            let local_server_id = crate::config::McpServerId::parse(local_id).expect("parsed project server ID");
            let raw_cwd = crate::config::project_server_raw_cwd(layer_snapshot.document(), local_id);
            let identity_digest = project_identity_digest(&local_server_id, &config, raw_cwd);
            out.insert(
                server_id.as_str().to_string(),
                WorkspaceServerEntry {
                    local_id: local_id.to_string(),
                    config,
                    identity_digest,
                    pin: pin.clone(),
                },
            );
        }
    }
    out
}

fn apply_cursor_snapshot(
    shared: &McpShared,
    scope: &Scope,
    cwd: &Path,
    cursor: &Arc<Mutex<WorkspaceProjectionSubscription>>,
    context: &ConfigResolutionContext,
) {
    let (revision, read_opt) = {
        let subscription = lock(cursor);
        subscription.snapshot_read()
    };
    let gate = scope.service::<dyn WorkspaceTrustGate>();
    let (_, global_config) = shared.config_snapshot();
    let entries = match read_opt {
        Some(read) => build_workspace_entries(
            cwd,
            revision,
            &read,
            gate.as_deref(),
            &global_config,
            context,
        ),
        None => BTreeMap::new(),
    };
    shared.apply_workspace_servers(cwd, entries);
}

async fn sync_membership(
    shared: &Arc<McpShared>,
    scope: &Scope,
    runtime: &WorkspaceRuntime,
    context: &ConfigResolutionContext,
    wake_tx: &mpsc::UnboundedSender<PathBuf>,
    retry_dormant: bool,
) {
    if let Some(controller) = scope.service::<dyn SessionController>() {
        if let Ok(metas) = controller.list_active_sessions().await {
            let mut inner = lock(&runtime.inner);
            inner.sessions = metas
                .into_iter()
                .map(|meta| (meta.session_id, meta.directory))
                .collect();
        }
    }

    let (removed, additions): (Vec<(PathBuf, TrackedCwd)>, Vec<PathBuf>) = {
        let mut inner = lock(&runtime.inner);
        while inner.join_set.try_join_next().is_some() {}
        let desired = desired_cwds(&inner.sessions);
        if retry_dormant {
            inner.dormant.retain(|cwd| !desired.contains(cwd));
        }
        let removed_cwds: Vec<PathBuf> = inner
            .leases
            .keys()
            .filter(|cwd| !desired.contains(*cwd))
            .cloned()
            .collect();
        let mut removed = Vec::with_capacity(removed_cwds.len());
        for cwd in removed_cwds {
            if let Some(tracked) = inner.leases.remove(&cwd) {
                removed.push((cwd, tracked));
            }
        }
        let additions: Vec<PathBuf> = desired
            .into_iter()
            .filter(|cwd| !inner.leases.contains_key(cwd) && !inner.dormant.contains(cwd))
            .collect();
        (removed, additions)
    };

    for (cwd, tracked) in removed {
        tracked.abort.abort();
        shared.remove_workspace_cursor(&cwd);
        shared.release_workspace_servers(&cwd);
        drop(tracked.lease);
    }

    let reader = scope.service::<dyn SourcedConfigReader>();
    for cwd in additions {
        if shared.is_stop_ingress()
            || shared.observers_sealed()
            || scope.cancellation().is_cancelled()
        {
            return;
        }
        let Some(reader) = reader.as_ref() else {
            break;
        };
        let Some(lease) = reader.acquire_workspace(&cwd).await else {
            continue;
        };
        // Separate wait cursor vs shared snapshot cursor: admission `snapshot_read()` calls
        // must never advance the wait cursor's `last_observed` and swallow a level-triggered
        // `changed()` wake. Fallback `lease.subscribe()` covers `subscribe_workspace == None`.
        let wait_sub = lease.subscribe();
        let state_sub = Arc::new(Mutex::new(
            reader
                .subscribe_workspace(&cwd)
                .unwrap_or_else(|| lease.subscribe()),
        ));

        let keep = {
            let mut inner = lock(&runtime.inner);
            let still_wanted = !shared.is_stop_ingress()
                && !shared.observers_sealed()
                && !scope.cancellation().is_cancelled()
                && desired_cwds(&inner.sessions).contains(&cwd)
                && !inner.leases.contains_key(&cwd);
            if still_wanted {
                let abort = inner.join_set.spawn(wait_cursor(
                    cwd.clone(),
                    wait_sub,
                    wake_tx.clone(),
                ));
                inner.leases.insert(
                    cwd.clone(),
                    TrackedCwd {
                        lease,
                        abort,
                        cursor: Arc::clone(&state_sub),
                    },
                );
            }
            still_wanted
        };
        if keep {
            shared.register_workspace_cursor(&cwd, Arc::clone(&state_sub));
            // Immediate catch-up from atomic snapshot_read() — never relies on an edge hint.
            apply_cursor_snapshot(shared, scope, &cwd, &state_sub, context);
        }
    }
}

fn handle_cursor_wake(
    shared: &Arc<McpShared>,
    scope: &Scope,
    runtime: &WorkspaceRuntime,
    cwd: &Path,
    context: &ConfigResolutionContext,
) {
    let cursor = {
        let inner = lock(&runtime.inner);
        inner.leases.get(cwd).map(|tracked| Arc::clone(&tracked.cursor))
    };
    let Some(cursor) = cursor else {
        return;
    };
    let has_read = { lock(&cursor).snapshot_read().1.is_some() };
    if !has_read {
        // Released/removed projection (`(rev, None)`): fence/unpublish ONLY this workspace's
        // project instances, drop our lease, and stay dormant until an external hint so the
        // terminal immediately-ready `changed()` never spins us.
        let removed = {
            let mut inner = lock(&runtime.inner);
            if desired_cwds(&inner.sessions).contains(cwd) {
                inner.dormant.insert(cwd.to_path_buf());
            }
            inner.leases.remove(cwd)
        };
        if let Some(tracked) = removed {
            tracked.abort.abort();
        }
        shared.remove_workspace_cursor(cwd);
        shared.release_workspace_servers(cwd);
        return;
    }
    apply_cursor_snapshot(shared, scope, cwd, &cursor, context);
}

fn reconcile_all_cursors(
    shared: &Arc<McpShared>,
    scope: &Scope,
    runtime: &WorkspaceRuntime,
    context: &ConfigResolutionContext,
) {
    let cursors: Vec<(PathBuf, Arc<Mutex<WorkspaceProjectionSubscription>>)> = {
        let inner = lock(&runtime.inner);
        inner
            .leases
            .iter()
            .map(|(cwd, tracked)| (cwd.clone(), Arc::clone(&tracked.cursor)))
            .collect()
    };
    for (cwd, cursor) in cursors {
        apply_cursor_snapshot(shared, scope, &cwd, &cursor, context);
    }
}

pub(crate) async fn run_supervised(
    shared: Arc<McpShared>,
    context: ConfigResolutionContext,
    scope: Scope,
    runtime: Arc<WorkspaceRuntime>,
) -> CoreResult<()> {
    let bus = scope.event_bus();
    let mut reload_rx = bus.subscribe(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?;
    let mut trust_rx = bus.subscribe(&trust_topics::WORKSPACE_TRUST_CHANGED, ScopeFilter::All)?;
    let mut created_rx = bus.subscribe(&protocol_topics::SESSION_CREATED, ScopeFilter::All)?;
    let mut closed_rx = bus.subscribe(&protocol_topics::SESSION_CLOSED, ScopeFilter::All)?;
    let mut meta_rx = bus.subscribe(&protocol_topics::SESSION_METADATA_UPDATED, ScopeFilter::All)?;
    let mut status_rx = bus.subscribe(&protocol_topics::STATUS_BAR_UPDATED, ScopeFilter::All)?;
    let mut stop_rx = runtime.stop_tx.subscribe();
    let (wake_tx, mut wake_rx) = mpsc::unbounded_channel::<PathBuf>();

    let outcome: CoreResult<()> = async {
        sync_membership(&shared, &scope, &runtime, &context, &wake_tx, true).await;

        loop {
            if *stop_rx.borrow_and_update()
                || shared.is_stop_ingress()
                || shared.observers_sealed()
            {
                return Ok(());
            }
            tokio::select! {
                biased;
                _ = scope.cancellation().cancelled() => return Ok(()),
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow_and_update() {
                        return Ok(());
                    }
                }
                event = reload_rx.recv() => {
                    if event.is_none() {
                        return Ok(());
                    }
                    // Reload hints also retry `subscribe_workspace`/acquire and re-admit global
                    // literal `ws-` additions; subscription `changed()` remains authoritative.
                    sync_membership(&shared, &scope, &runtime, &context, &wake_tx, true).await;
                    reconcile_all_cursors(&shared, &scope, &runtime, &context);
                    shared.wake_reconcile();
                }
                event = trust_rx.recv() => {
                    if event.is_none() {
                        return Ok(());
                    }
                    // Trust hint is non-authoritative: handling it before Loader publishes
                    // fails closed on grant/generation checks; post-publication `changed()`
                    // or next hint catches up to the rebuilt revision.
                    sync_membership(&shared, &scope, &runtime, &context, &wake_tx, true).await;
                    reconcile_all_cursors(&shared, &scope, &runtime, &context);
                    shared.wake_reconcile();
                }
                event = created_rx.recv() => {
                    let Some(event) = event else { return Ok(()); };
                    record_session(
                        &runtime,
                        event.payload.meta.session_id.clone(),
                        event.payload.meta.directory.clone(),
                    );
                    sync_membership(&shared, &scope, &runtime, &context, &wake_tx, false).await;
                }
                event = closed_rx.recv() => {
                    let Some(event) = event else { return Ok(()); };
                    remove_session(&runtime, &event.payload.session_id);
                    sync_membership(&shared, &scope, &runtime, &context, &wake_tx, false).await;
                }
                event = meta_rx.recv() => {
                    let Some(event) = event else { return Ok(()); };
                    record_session(
                        &runtime,
                        event.payload.meta.session_id.clone(),
                        event.payload.meta.directory.clone(),
                    );
                    sync_membership(&shared, &scope, &runtime, &context, &wake_tx, false).await;
                }
                event = status_rx.recv() => {
                    let Some(event) = event else { return Ok(()); };
                    // Cold attach emits no `session.created`; the root live-count
                    // invalidation prompts re-reading `list_active_sessions`.
                    if event.payload.session_id.is_none()
                        && event.payload.key.as_deref() == Some("live_session_count")
                    {
                        sync_membership(&shared, &scope, &runtime, &context, &wake_tx, false).await;
                    }
                }
                cwd = wake_rx.recv() => {
                    let Some(cwd) = cwd else { return Ok(()); };
                    handle_cursor_wake(&shared, &scope, &runtime, &cwd, &context);
                    // Wake workers to re-check enable/pin on every projection publication even
                    // when the effective admitted server map itself is unchanged.
                    shared.wake_reconcile();
                }
            }
        }
    }
    .await;

    runtime.release_all(&shared);
    shared.release_all_workspace_servers();
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_config_contract::{
        ConfigScope, Disclosure, SourceFlags, SourcedConfigReadInput,
    };
    use rcode_core::{ConfigDocument, ConfigSnapshot};
    use serde_json::{json, Value};
    use std::collections::BTreeMap;

    fn doc(value: Value) -> ConfigDocument {
        value.as_object().unwrap().clone()
    }

    fn layer(entries: Value) -> Arc<ConfigSnapshot> {
        ConfigSnapshot::detached(doc(json!({ "mcp": { "servers": entries } })), 1, 0)
    }

    struct StubGate {
        generation: u64,
        shared_mcp: bool,
        local_mcp: bool,
    }

    impl WorkspaceTrustGate for StubGate {
        fn snapshot(&self, _w: &Path) -> rcode_workspace_trust_contract::WorkspaceTrustSnapshot {
            let mut permissions = BTreeSet::new();
            if self.shared_mcp {
                permissions.insert(PERMISSION_CONFIG_SHARED_MCP.to_string());
            }
            if self.local_mcp {
                permissions.insert(PERMISSION_CONFIG_LOCAL_MCP.to_string());
            }
            rcode_workspace_trust_contract::WorkspaceTrustSnapshot {
                generation: self.generation,
                permission_version: 1,
                permissions,
                revocation_generations: BTreeMap::new(),
                revocations_known: true,
            }
        }

        fn load<'a>(
            &'a self,
            w: &'a Path,
        ) -> rcode_workspace_trust_contract::WorkspaceTrustFuture<'a, rcode_workspace_trust_contract::WorkspaceTrustSnapshot>
        {
            Box::pin(async move { Ok(self.snapshot(w)) })
        }
    }

    fn sourced_read(
        cwd: &Path,
        shared_layer: Option<Arc<ConfigSnapshot>>,
        local_layer: Option<Arc<ConfigSnapshot>>,
        trust_gen: u64,
        fallback: bool,
    ) -> Arc<SourcedConfigRead> {
        let base = shared_layer.clone().or_else(|| local_layer.clone()).unwrap();
        Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
            scope: ConfigScope::Workspace { canonical_cwd: cwd.to_path_buf() },
            snapshot: base,
            global_layer: None,
            project_shared: shared_layer,
            project_local: local_layer,
            aggregate_source: Disclosure::Known(SourceFlags::default()),
            field_sources: Vec::new(),
            trust_generation: Some(trust_gen),
            global_fallback: fallback,
        }))
    }

    fn entries_map(
        cwd: &Path,
        rev: u64,
        read: &SourcedConfigRead,
        gate: &dyn WorkspaceTrustGate,
        global: &McpConfig,
    ) -> BTreeMap<String, WorkspaceServerEntry> {
        build_workspace_entries(cwd, rev, read, Some(gate), global, &ConfigResolutionContext::new(None))
    }

    #[test]
    fn w08_project_layers_standalone_grants_local_precedence_and_global_priority() {
        let cwd = PathBuf::from("/tmp/w08-ws-a");
        let shared = layer(json!({
            "foo": {"transport": "stdio", "command": "shared-bin"},
            "only_shared": {"transport": "stdio", "command": "os-bin"},
            "g": {"transport": "stdio", "command": "proj-g"}
        }));
        let local = layer(json!({
            "foo": {"transport": "stdio", "command": "local-bin", "cwd": "sub/dir"},
            "g": {"transport": "stdio", "command": "proj-local-g"}
        }));
        let global = crate::config::parse_mcp_config(
            &doc(json!({"mcp": {"servers": {"ws-g": {"transport": "stdio", "command": "global-ws-g"}}}})),
            &ConfigResolutionContext::new(None),
            None,
        )
        .unwrap();
        let read = sourced_read(&cwd, Some(shared), Some(local), 7, false);

        // Both grants: Local overrides Shared for ws-foo; global literal ws-g wins; cwd bound.
        let both = StubGate { generation: 7, shared_mcp: true, local_mcp: true };
        let entries = entries_map(&cwd, 3, &read, &both, &global);
        assert!(entries.contains_key("ws-foo"));
        assert!(entries.contains_key("ws-only_shared"));
        assert!(!entries.contains_key("ws-g"), "global literal ws-g must shadow project ws-g");
        match &entries["ws-foo"].config.transport {
            crate::config::McpServerTransport::Stdio { command, cwd: entry_cwd, .. } => {
                assert_eq!(command, "local-bin");
                assert_eq!(entry_cwd.as_deref(), Some(Path::new("/tmp/w08-ws-a/sub/dir")));
            }
            other => panic!("unexpected transport {other:?}"),
        }
        match &entries["ws-only_shared"].config.transport {
            crate::config::McpServerTransport::Stdio { cwd: entry_cwd, .. } => {
                assert_eq!(entry_cwd.as_deref(), Some(Path::new("/tmp/w08-ws-a")));
            }
            other => panic!("unexpected transport {other:?}"),
        }

        // Only local .mcp grant: shared-only server contributes zero even though layer_snapshot has it.
        let local_only = StubGate { generation: 7, shared_mcp: false, local_mcp: true };
        let entries_local = entries_map(&cwd, 3, &read, &local_only, &global);
        assert!(entries_local.contains_key("ws-foo"));
        assert!(!entries_local.contains_key("ws-only_shared"));
    }

    #[test]
    fn w08_lost_hint_fallback_and_revocation_fail_closed() {
        let cwd = PathBuf::from("/tmp/w08-ws-b");
        let shared = layer(json!({"srv": {"transport": "stdio", "command": "srv"}}));
        let global = McpConfig::default();
        let gate = StubGate { generation: 11, shared_mcp: true, local_mcp: false };

        let fallback = sourced_read(&cwd, Some(shared.clone()), None, 11, true);
        assert!(
            entries_map(&cwd, 5, &fallback, &gate, &global).is_empty(),
            "global fallback read must contribute zero even with layer snapshot and grant"
        );

        // Trust generation bumped in gate (or read) with all hints dropped -> empty map.
        let stale_read = sourced_read(&cwd, Some(shared.clone()), None, 11, false);
        let bumped_gate = StubGate { generation: 12, shared_mcp: true, local_mcp: false };
        assert!(entries_map(&cwd, 5, &stale_read, &bumped_gate, &global).is_empty());
        let wrong_trust_read = sourced_read(&cwd, Some(shared), None, 10, false);
        assert!(entries_map(&cwd, 5, &wrong_trust_read, &gate, &global).is_empty());
    }

    #[test]
    fn w08_desired_cwds_refcounts_live_session_directories() {
        let cwd_a = PathBuf::from("/tmp/a");
        let s1 = SessionId::new("s1");
        let s2 = SessionId::new("s2");
        let s3 = SessionId::new("s3");
        let mut sessions = HashMap::new();
        sessions.insert(s1.clone(), Some(cwd_a.clone()));
        sessions.insert(s2.clone(), Some(cwd_a.clone()));
        sessions.insert(s3, None);
        assert_eq!(desired_cwds(&sessions).len(), 1);
        sessions.remove(&s1);
        assert_eq!(desired_cwds(&sessions).into_iter().next(), Some(cwd_a));
        sessions.remove(&s2);
        assert!(desired_cwds(&sessions).is_empty());
    }

    use rcode_config_contract::{
        WorkspaceLeaseFuture, WorkspaceProjectionSource, WorkspaceProjectionSubscription,
        WorkspaceRevisionFuture,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::watch;

    struct StubProjection {
        pair: Arc<Mutex<(u64, Option<Arc<SourcedConfigRead>>)>>,
        wakes: watch::Sender<u64>,
        releases: AtomicUsize,
    }

    impl StubProjection {
        fn new(rev: u64, read: Option<Arc<SourcedConfigRead>>) -> Self {
            let (wakes, _) = watch::channel(rev);
            Self {
                pair: Arc::new(Mutex::new((rev, read))),
                wakes,
                releases: AtomicUsize::new(0),
            }
        }

        fn releases(&self) -> usize {
            self.releases.load(Ordering::SeqCst)
        }
    }

    impl WorkspaceProjectionSource for StubProjection {
        fn read(&self) -> Option<Arc<SourcedConfigRead>> {
            lock(&self.pair).1.clone()
        }

        fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
            lock(&self.pair).clone()
        }

        fn current_revision(&self) -> u64 {
            lock(&self.pair).0
        }

        fn changed(&self) -> WorkspaceRevisionFuture<'_> {
            let mut rx = self.wakes.subscribe();
            let pair = Arc::clone(&self.pair);
            Box::pin(async move {
                let _ = rx.changed().await;
                lock(&pair).0
            })
        }

        fn release_lease(&self) {
            self.releases.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[derive(Default)]
    struct StubReader {
        projection: Mutex<Option<Arc<StubProjection>>>,
        acquires: Mutex<Vec<PathBuf>>,
    }

    impl SourcedConfigReader for StubReader {
        fn read(&self, _scope: &rcode_config_contract::ConfigScope) -> Option<Arc<SourcedConfigRead>> {
            lock(&self.projection).as_ref().and_then(|p| p.read())
        }

        fn acquire_workspace<'a>(&'a self, canonical_cwd: &'a Path) -> WorkspaceLeaseFuture<'a> {
            lock(&self.acquires).push(canonical_cwd.to_path_buf());
            let projection = lock(&self.projection).clone();
            Box::pin(async move {
                projection.map(|source| {
                    WorkspaceProjectionLease::from_source(canonical_cwd.to_path_buf(), source)
                })
            })
        }

        fn subscribe_workspace(
            &self,
            _canonical_cwd: &Path,
        ) -> Option<WorkspaceProjectionSubscription> {
            lock(&self.projection)
                .clone()
                .map(|source| WorkspaceProjectionSubscription::from_source(source))
        }
    }

    struct LiveSessions {
        live: Mutex<Vec<rcode_protocol::SessionMeta>>,
    }

    fn unsupported() -> rcode_core::CoreError {
        rcode_core::CoreError::External {
            extension: "test".to_string(),
            message: "unsupported".to_string(),
        }
    }

    #[async_trait::async_trait]
    impl SessionController for LiveSessions {
        async fn create_session(
            &self,
            _operation: rcode_protocol::OperationContext,
            _title: Option<String>,
            _tags: Vec<String>,
            _metadata: BTreeMap<String, String>,
            _directory: Option<PathBuf>,
            _role: Option<String>,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::SessionCreateResult>> {
            Err(unsupported())
        }

        async fn list_active_sessions(&self) -> CoreResult<Vec<rcode_protocol::SessionMeta>> {
            Ok(lock(&self.live).clone())
        }

        async fn attach_session(
            &self,
            _operation: rcode_protocol::OperationContext,
            _session_id: &SessionId,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::SessionMeta>> {
            Err(unsupported())
        }

        async fn close_session(
            &self,
            _operation: rcode_protocol::OperationContext,
            _session_id: &SessionId,
            _reason: String,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::SessionCloseOutcome>>
        {
            Err(unsupported())
        }

        async fn delete_session_confirmed(
            &self,
            _operation: rcode_protocol::OperationContext,
            _session_id: &SessionId,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::SessionDeleteOutcome>>
        {
            Err(unsupported())
        }

        async fn update_session_metadata(
            &self,
            _operation: rcode_protocol::OperationContext,
            _session_id: &SessionId,
            _metadata: BTreeMap<String, Option<String>>,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::SessionMeta>> {
            Err(unsupported())
        }

        async fn patch_session_model(
            &self,
            _operation: rcode_protocol::OperationContext,
            _session_id: &SessionId,
            _patch: rcode_protocol::SessionModelPatch,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::StoreModelPatchOutcome>>
        {
            Err(unsupported())
        }

        async fn cancel_turn(
            &self,
            _operation: rcode_protocol::OperationContext,
            _session_id: &SessionId,
            _turn_id: Option<&rcode_protocol::TurnId>,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::TurnCancelOutcome>> {
            Err(unsupported())
        }

        async fn submit_turn_and_wait(
            &self,
            _operation: rcode_protocol::OperationContext,
            _session_id: &SessionId,
            _turn_id: rcode_protocol::TurnId,
            _input: String,
            _images: Vec<rcode_protocol::ImageInput>,
            _source_frontend: String,
            _admission: Option<Arc<dyn rcode_protocol::TurnAdmissionObserver>>,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::TurnSubmitResult>> {
            Err(unsupported())
        }
    }

    async fn publish_live_count_invalidated(root: &Scope) {
        root.event_bus()
            .publish(
                &protocol_topics::STATUS_BAR_UPDATED,
                root,
                "test",
                None,
                rcode_protocol::StatusBarUpdatedEvent {
                    session_id: None,
                    key: Some("live_session_count".to_string()),
                },
            )
            .await
            .expect("publish live_session_count invalidation");
    }

    async fn eventually<F: Fn() -> bool>(condition: F) {
        for _ in 0..500 {
            if condition() {
                return;
            }
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
        }
        panic!("condition did not hold within bounded yields");
    }

    #[tokio::test]
    async fn w10_gate_cold_attach_and_membership_invalidation() {
        let cwd = PathBuf::from("/tmp/w10-mcp-cold-attach");
        let shared_layer = layer(json!({
            "srv": {"transport": "stdio", "command": "srv-bin"}
        }));
        let proj = Arc::new(StubProjection::new(
            1,
            Some(sourced_read(&cwd, Some(shared_layer), None, 7, false)),
        ));
        let reader = Arc::new(StubReader {
            projection: Mutex::new(Some(proj.clone())),
            acquires: Mutex::new(Vec::new()),
        });

        let root = Scope::new_root(doc(json!({"mcp": {"servers": {}}})));
        root.register_service::<dyn SourcedConfigReader>(reader.clone())
            .expect("register reader");
        root.register_service::<dyn WorkspaceTrustGate>(Arc::new(StubGate {
            generation: 7,
            shared_mcp: true,
            local_mcp: false,
        }))
        .expect("register trust gate");
        let sessions = Arc::new(LiveSessions { live: Mutex::new(Vec::new()) });
        root.register_service::<dyn SessionController>(sessions.clone())
            .expect("register session controller");

        let shared = Arc::new(McpShared::new(McpConfig::default(), 1));
        let runtime = Arc::new(WorkspaceRuntime::new());
        let run_handle = tokio::spawn({
            let shared = Arc::clone(&shared);
            let scope = root.clone();
            let runtime = Arc::clone(&runtime);
            async move {
                run_supervised(
                    shared,
                    ConfigResolutionContext::new(None),
                    scope,
                    runtime,
                )
                .await
            }
        });
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }

        assert!(shared.workspace_server_ids(&cwd).is_empty());
        assert!(lock(&reader.acquires).is_empty());

        // Cold attach: live set gains session with no `session.created`, only root live-count hint.
        lock(&sessions.live).push(rcode_protocol::SessionMeta {
            session_id: SessionId::new("s1"),
            title: None,
            directory: Some(cwd.clone()),
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        });
        publish_live_count_invalidated(&root).await;

        eventually(|| shared.workspace_server_ids(&cwd) == vec!["ws-srv".to_string()]).await;

        // Membership removal: no `session.closed`; invalidation drops admission and lease.
        lock(&sessions.live).clear();
        publish_live_count_invalidated(&root).await;
        eventually(|| shared.workspace_server_ids(&cwd).is_empty() && proj.releases() == 1).await;

        root.cancel();
        assert!(run_handle.await.expect("run task joined").is_ok());
    }

    #[test]
    fn mcp_instr_workspace_projection_live_reload_and_validation() {
        use crate::config::InstructionMode;

        let cwd = PathBuf::from("/tmp/mcp-instr-ws-live");
        let gate = Arc::new(StubGate { generation: 7, shared_mcp: true, local_mcp: false });
        let root = Scope::new_root(doc(json!({})));
        root.register_service::<dyn WorkspaceTrustGate>(gate.clone())
            .expect("register trust gate");
        let shared = Arc::new(McpShared::new(McpConfig::default(), 1));
        shared.set_trust_gate(Some(gate.clone()));

        let shared_layer1 = layer(json!({
            "srv": {"transport":"stdio","command":"srv-bin","instructions":"custom","custom_instructions":"ws v1"}
        }));
        let read1 = sourced_read(&cwd, Some(shared_layer1), None, 7, false);
        let proj = Arc::new(StubProjection::new(1, Some(read1)));
        let cursor = Arc::new(Mutex::new(WorkspaceProjectionSubscription::from_source(proj.clone())));
        shared.register_workspace_cursor(&cwd, cursor.clone());
        apply_cursor_snapshot(&shared, &root, &cwd, &cursor, &ConfigResolutionContext::new(None));

        assert_eq!(shared.workspace_server_ids(&cwd), vec!["ws-srv".to_owned()]);
        let cfg1 = shared.scoped_server_config(Some(&cwd), "ws-srv").unwrap();
        assert_eq!(cfg1.instructions, InstructionMode::Custom);
        assert_eq!(cfg1.custom_instructions.as_deref(), Some("ws v1"));
        let digest = shared.workspace_server_identity_digest(&cwd, "ws-srv").unwrap();
        let conn_epoch = shared.workspace_connection_epoch(&cwd, "ws-srv");
        let fence_epoch = shared.workspace_server_fence_epoch(&cwd, "ws-srv");
        assert!(shared.confirm_workspace_local_enable_if_current(&cwd, "ws-srv", &digest, fence_epoch));
        assert!(shared.is_workspace_server_enabled(&cwd, "ws-srv"));

        // Live mode/text reload through the projection cursor: no reconnect, digest or enable reset.
        let shared_layer2 = layer(json!({
            "srv": {"transport":"stdio","command":"srv-bin","instructions":"server"}
        }));
        let read2 = sourced_read(&cwd, Some(shared_layer2), None, 7, false);
        *lock(&proj.pair) = (2, Some(read2));
        apply_cursor_snapshot(&shared, &root, &cwd, &cursor, &ConfigResolutionContext::new(None));
        let cfg2 = shared.scoped_server_config(Some(&cwd), "ws-srv").unwrap();
        assert_eq!(cfg2.instructions, InstructionMode::Server);
        assert_eq!(cfg2.custom_instructions, None);
        assert_eq!(shared.workspace_connection_epoch(&cwd, "ws-srv"), conn_epoch);
        assert_eq!(shared.workspace_server_identity_digest(&cwd, "ws-srv").as_deref(), Some(digest.as_str()));
        assert!(shared.is_workspace_server_enabled(&cwd, "ws-srv"));

        let ctx = ConfigResolutionContext::new(None);
        let global = shared.config_snapshot().1;
        for bad in [
            json!({"transport":"stdio","command":"srv-bin","instructions":true}),
            json!({"transport":"stdio","command":"srv-bin","instructions":"custom"}),
            json!({"transport":"stdio","command":"srv-bin","instructions":"disabled","custom_instructions":"x"}),
        ] {
            let snap = layer(json!({"srv": bad}));
            let read = sourced_read(&cwd, Some(snap), None, 7, false);
            let gate_dyn: &dyn WorkspaceTrustGate = gate.as_ref();
            let entries = build_workspace_entries(&cwd, 3, &read, Some(gate_dyn), global.as_ref(), &ctx);
            assert!(entries.is_empty(), "invalid instructions entry must be rejected: {bad}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mcp_instr_running_workspace_worker_reloads_vfs_without_second_handshake() {
        use crate::discovery::Discovery;
        use crate::server::McpSupervisor;
        use crate::state::{
            enable_namespace, enable_value, workspace_storage_fixture::TestWorkspaceStorage,
        };
        use crate::vfs::McpVirtualFiles;
        use rcode_protocol::{
            keys, AgentContextState, AgentId, ContextMode, DataExpectation, DeferredToolSet,
            FileOperation, NativeToolSelections, ToolRegistry, TurnId, TurnState,
            VirtualFileProvider, VirtualFileRequest, WorkspaceStorage,
        };
        use std::time::Duration;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};

        async fn read_http_body(stream: &mut TcpStream) -> Option<(String, Vec<u8>)> {
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
                    let first = head.lines().next().unwrap_or("").to_owned();
                    let mut len = 0usize;
                    for line in head.lines().skip(1) {
                        if let Some((key, value)) = line.split_once(':') {
                            if key.trim().eq_ignore_ascii_case("content-length") {
                                len = value.trim().parse::<usize>().ok()?;
                            }
                        }
                    }
                    let mut body = buf[pos + 4..].to_vec();
                    while body.len() < len {
                        let n = stream.read(&mut tmp).await.ok()?;
                        if n == 0 {
                            break;
                        }
                        body.extend_from_slice(&tmp[..n]);
                    }
                    body.truncate(len);
                    return Some((first, body));
                }
                let n = stream.read(&mut tmp).await.ok()?;
                if n == 0 {
                    return None;
                }
                buf.extend_from_slice(&tmp[..n]);
            }
        }

        async fn write_http(stream: &mut TcpStream, status: &str, extra: &str, body: &str) {
            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(head.as_bytes()).await;
            if !body.is_empty() {
                let _ = stream.write_all(body.as_bytes()).await;
            }
            let _ = stream.shutdown().await;
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
        let port = listener.local_addr().unwrap().port();
        let handshakes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let server_task = tokio::spawn({
            let handshakes = Arc::clone(&handshakes);
            async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    let handshakes = Arc::clone(&handshakes);
                    tokio::spawn(async move {
                        let Some((first, raw)) = read_http_body(&mut stream).await else {
                            return;
                        };
                        if !first.starts_with("POST ") {
                            write_http(&mut stream, "405 Method Not Allowed", "", "").await;
                            return;
                        }
                        let body: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);
                        match body.get("method").and_then(Value::as_str).unwrap_or("") {
                            "initialize" => {
                                handshakes.fetch_add(1, Ordering::SeqCst);
                                let res = json!({
                                    "jsonrpc":"2.0",
                                    "id":body["id"],
                                    "result":{"protocolVersion":"2025-11-25","capabilities":{},"instructions":"HANDSHAKE_SERVER_TEXT"}
                                });
                                write_http(&mut stream, "200 OK", "Mcp-Session-Id: sess-instr-ws\r\n", &res.to_string()).await;
                            }
                            m if m.starts_with("notifications/") => {
                                write_http(&mut stream, "202 Accepted", "", "").await;
                            }
                            "tools/list" => {
                                let res = json!({
                                    "jsonrpc":"2.0",
                                    "id":body["id"],
                                    "result":{"tools":[{
                                        "name":"alpha",
                                        "description":"instr tool",
                                        "inputSchema":{"type":"object","properties":{"q":{"type":"string"}}}
                                    }]}
                                });
                                write_http(&mut stream, "200 OK", "", &res.to_string()).await;
                            }
                            _ => {
                                let res = json!({"jsonrpc":"2.0","id":body["id"],"result":{}});
                                write_http(&mut stream, "200 OK", "", &res.to_string()).await;
                            }
                        }
                    });
                }
            }
        });

        let cwd = PathBuf::from("/tmp/mcp-instr-running-ws-worker");
        let project_servers = |custom: &str| {
            json!({
                "srv": {
                    "transport": "streamable_http",
                    "url": format!("http://127.0.0.1:{port}/mcp"),
                    "protocol_version": "2025-11-25",
                    "timeout_ms": 5000,
                    "instructions": "custom",
                    "custom_instructions": custom
                }
            })
        };
        let read1 = sourced_read(&cwd, Some(layer(project_servers("ws v1"))), None, 7, false);
        let proj = Arc::new(StubProjection::new(1, Some(read1)));
        let reader = Arc::new(StubReader {
            projection: Mutex::new(Some(proj.clone())),
            acquires: Mutex::new(Vec::new()),
        });
        let gate = Arc::new(StubGate { generation: 7, shared_mcp: true, local_mcp: false });
        let store = Arc::new(TestWorkspaceStorage::default());
        let session_id = SessionId::new("s-instr-ws");
        let meta = rcode_protocol::SessionMeta {
            session_id: session_id.clone(),
            title: None,
            directory: Some(cwd.clone()),
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };

        let root = Scope::new_root(doc(json!({"mcp": {"servers": {}}})));
        root.register_service::<dyn WorkspaceTrustGate>(gate.clone()).expect("register gate");
        root.register_service::<dyn rcode_config_contract::SourcedConfigReader>(reader)
            .expect("register reader");
        root.register_service::<dyn WorkspaceStorage>(store.clone()).expect("register storage");
        root.register_service::<dyn SessionController>(Arc::new(LiveSessions {
            live: Mutex::new(vec![meta.clone()]),
        }))
        .expect("register sessions");

        let shared = Arc::new(McpShared::new(McpConfig::default(), 1));
        shared.set_trust_gate(Some(gate.clone()));
        let runtime = Arc::new(WorkspaceRuntime::new());
        let run_handle = tokio::spawn({
            let shared = Arc::clone(&shared);
            let scope = root.clone();
            async move {
                run_supervised(shared, ConfigResolutionContext::new(None), scope, runtime).await
            }
        });

        tokio::time::timeout(Duration::from_secs(5), async {
            while shared.workspace_server_ids(&cwd) != vec!["ws-srv".to_string()] {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("workspace server admitted by run_supervised");

        let digest = shared.workspace_server_identity_digest(&cwd, "ws-srv").expect("digest");
        let ws_entry = WorkspaceStorage::ensure(store.as_ref(), &cwd).await.expect("ensure ws store");
        let ns = store.workspace_namespaces(&ws_entry).expect("namespaces");
        ns.set(
            &enable_namespace(),
            "srv",
            DataExpectation::Any,
            enable_value(&digest),
        )
        .await
        .expect("seed datastore enable record");
        assert!(shared.confirm_workspace_local_enable_if_current(
            &cwd,
            "ws-srv",
            &digest,
            shared.workspace_server_fence_epoch(&cwd, "ws-srv"),
        ));

        let discovery = Arc::new(Discovery::new(
            Arc::clone(&shared),
            DeferredToolSet::new(),
            Arc::new(ToolRegistry::new()),
            root.clone(),
        ));
        let provider = McpVirtualFiles::new(Arc::downgrade(&discovery), Arc::clone(&shared));
        let supervisor = McpSupervisor::new(Arc::clone(&shared), Arc::clone(&discovery));
        let sup_handle = tokio::spawn({
            let supervisor = Arc::clone(&supervisor);
            let scope = root.clone();
            async move { supervisor.run(scope).await }
        });

        let vfs_scope = Scope::new_root(serde_json::Map::new());
        let agent = AgentContextState {
            session_id: session_id.clone(),
            agent_id: AgentId("agent-instr-ws".into()),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        };
        let turn = TurnState {
            session_id: session_id.clone(),
            agent_id: agent.agent_id.clone(),
            turn_id: TurnId("turn-instr-ws".into()),
            iteration: 0,
            provider: String::new(),
            model: String::new(),
            started_at_ms: 0,
        };
        vfs_scope.set_local(&keys::SESSION_META, meta);
        vfs_scope.set_local(&keys::AGENT_CONTEXT, agent.clone());
        vfs_scope.set_local(&keys::TURN_STATE, turn.clone());
        vfs_scope.set_local(
            &keys::NATIVE_TOOL_SELECTIONS,
            NativeToolSelections::new(session_id.clone()),
        );

        let read_both = |expected_text: &'static str| {
            let provider = &provider;
            let discovery = &discovery;
            let scope = &vfs_scope;
            let agent = &agent;
            let turn = &turn;
            async move {
                let Some((_, entry)) =
                    discovery.find_server_tool_for_scope(scope, "ws-srv", "ws-alpha")
                else {
                    return false;
                };
                let req = |path: String| VirtualFileRequest {
                    agent: agent.clone(),
                    turn: turn.clone(),
                    intent: FileOperation::Read,
                    path,
                    detail_max_chars: None,
                };
                let detail = VirtualFileProvider::read(
                    provider,
                    scope,
                    &req(format!("tools/{}", entry.ref_id)),
                )
                .await
                .ok()
                .flatten();
                let schema = VirtualFileProvider::read(
                    provider,
                    scope,
                    &req(format!("schemas/{}", entry.ref_id)),
                )
                .await
                .ok()
                .flatten();
                let (Some(detail), Some(schema)) = (detail, schema) else {
                    return false;
                };
                let detail_json: Value = serde_json::from_str(&detail.text).unwrap();
                let schema_json: Value = serde_json::from_str(&schema.text).unwrap();
                let expected = json!({"source":"custom","text":expected_text});
                detail_json["instructions"] == expected && schema_json["instructions"] == expected
            }
        };

        tokio::time::timeout(Duration::from_secs(5), async {
            while !read_both("ws v1").await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both VFS modes expose initial custom instructions");
        assert_eq!(handshakes.load(Ordering::SeqCst), 1, "exactly one initial handshake");

        let (gen_before, attempt_before, conn_before) = shared
            .current_workspace_connection(&cwd, "ws-srv")
            .expect("live workspace connection before edit");
        let epoch_before = shared.workspace_connection_epoch(&cwd, "ws-srv");

        // Publish instruction-only projection edit through the real cursor source and wake path.
        let read2 = sourced_read(&cwd, Some(layer(project_servers("ws v2"))), None, 7, false);
        *lock(&proj.pair) = (2, Some(read2));
        proj.wakes.send_replace(2);

        tokio::time::timeout(Duration::from_secs(5), async {
            while !read_both("ws v2").await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both VFS modes observe new custom instructions without reconnect");

        // Give any erroneous reconnect a chance to run its handshake before counting.
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(handshakes.load(Ordering::SeqCst), 1, "instruction-only edit must not re-handshake");
        assert_eq!(shared.workspace_connection_epoch(&cwd, "ws-srv"), epoch_before);
        let (gen_after, attempt_after, conn_after) = shared
            .current_workspace_connection(&cwd, "ws-srv")
            .expect("live connection remains installed and generation-rebound");
        assert!(gen_after != gen_before, "config generation advances for the instruction edit");
        assert_eq!(attempt_after, attempt_before, "same live attempt stays bound");
        assert!(Arc::ptr_eq(&conn_before, &conn_after), "worker kept the same MCP connection");

        root.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), supervisor.drain_producers()).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), sup_handle).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), run_handle).await;
        server_task.abort();
    }
}
