//! Supervised per-session workspace acquisition, level-triggered projection subscriptions,
//! and lease release inside the `skills` extension `run` loop (`SKL-API-03`, `SKL-API-06`, `CQC-API-05`).

use crate::state::SkillsShared;
use rcode_config_contract::{
    SourcedConfigReader, WorkspaceProjectionLease, WorkspaceProjectionSubscription,
};
use rcode_core::{CoreError, CoreResult, Scope, ScopeFilter, TOPIC_CONFIG_RELOADED};
use rcode_protocol::{topics as protocol_topics, SessionController, SessionId};
use rcode_workspace_trust_contract::topics as trust_topics;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinSet};

struct TrackedCwd {
    lease: WorkspaceProjectionLease,
    abort: AbortHandle,
}

#[derive(Default)]
struct RuntimeInner {
    leases: HashMap<PathBuf, TrackedCwd>,
    sessions: HashMap<SessionId, Option<PathBuf>>,
    dormant: HashSet<PathBuf>,
    join_set: JoinSet<()>,
}

/// Shared between `run` (which drives reconciliation) and synchronous lifecycle hooks
/// (`DrainObservers` / `shutdown`) so consumer leases are released exactly once on seal.
pub(crate) struct WorkspaceRuntime {
    inner: Mutex<RuntimeInner>,
}

impl WorkspaceRuntime {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(RuntimeInner::default()),
        }
    }

    pub(crate) fn release_all(&self) {
        let removed: Vec<TrackedCwd> = {
            let mut inner = lock_recover(&self.inner);
            inner.join_set.abort_all();
            inner.dormant.clear();
            std::mem::take(&mut inner.leases).into_values().collect()
        };
        drop_tracked(removed);
    }
}

fn lock_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn drop_tracked(removed: Vec<TrackedCwd>) {
    for tracked in removed {
        tracked.abort.abort();
        drop(tracked.lease);
    }
}

fn desired_cwds(sessions: &HashMap<SessionId, Option<PathBuf>>) -> BTreeSet<PathBuf> {
    sessions.values().filter_map(Clone::clone).collect()
}

fn record_session(runtime: &WorkspaceRuntime, session_id: SessionId, directory: Option<PathBuf>) {
    let mut inner = lock_recover(&runtime.inner);
    inner.sessions.insert(session_id, directory);
}

fn remove_session(runtime: &WorkspaceRuntime, session_id: &SessionId) {
    let mut inner = lock_recover(&runtime.inner);
    inner.sessions.remove(session_id);
}

async fn wait_cursor(
    cwd: PathBuf,
    mut subscription: WorkspaceProjectionSubscription,
    wake_tx: mpsc::UnboundedSender<PathBuf>,
) {
    loop {
        let _ = subscription.changed().await;
        // Terminal/unpublished `(rev, None)` is immediately observable on every subsequent
        // `changed()` call; exit after one wake so a released projection never busy-spins.
        let released = subscription.snapshot_read().1.is_none();
        if wake_tx.send(cwd.clone()).is_err() || released {
            break;
        }
    }
}

async fn sync_membership(
    shared: &Arc<SkillsShared>,
    scope: &Scope,
    runtime: &WorkspaceRuntime,
    reader: Option<&Arc<dyn SourcedConfigReader>>,
    wake_tx: &mpsc::UnboundedSender<PathBuf>,
    retry_dormant: bool,
) -> CoreResult<()> {
    if let Some(controller) = scope.service::<dyn SessionController>() {
        if let Ok(metas) = controller.list_active_sessions().await {
            let mut inner = lock_recover(&runtime.inner);
            inner.sessions = metas
                .into_iter()
                .map(|meta| (meta.session_id, meta.directory))
                .collect();
        }
    }

    let (removed, additions): (Vec<(PathBuf, TrackedCwd)>, Vec<PathBuf>) = {
        let mut inner = lock_recover(&runtime.inner);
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
        drop_tracked(vec![tracked]);
        shared.release_workspace(&cwd);
    }

    for cwd in additions {
        if *shared.sealed.borrow() || scope.cancellation().is_cancelled() {
            return Ok(());
        }
        let Some(reader) = reader else { break };
        let Some(lease) = reader.acquire_workspace(&cwd).await else {
            continue;
        };
        // `subscribe_workspace` is preferred and retried on hints when `None`; a cursor
        // obtained from the acquired lease is an equivalent fallback over the same source.
        let state_sub = reader
            .subscribe_workspace(&cwd)
            .unwrap_or_else(|| lease.subscribe());
        let wait_sub = lease.subscribe();

        let keep = {
            let mut inner = lock_recover(&runtime.inner);
            let still_wanted = !*shared.sealed.borrow()
                && !scope.cancellation().is_cancelled()
                && desired_cwds(&inner.sessions).contains(&cwd)
                && !inner.leases.contains_key(&cwd);
            if still_wanted {
                let abort =
                    inner
                        .join_set
                        .spawn(wait_cursor(cwd.clone(), wait_sub, wake_tx.clone()));
                inner.leases.insert(
                    cwd.clone(),
                    TrackedCwd {
                        lease,
                        abort,
                    },
                );
            }
            still_wanted
        };
        if keep {
            reconcile_one(shared, scope, &cwd, &state_sub);
        }
    }
    Ok(())
}

fn reconcile_one(
    shared: &Arc<SkillsShared>,
    scope: &Scope,
    cwd: &Path,
    cursor: &WorkspaceProjectionSubscription,
) {
    if let Err(error) = shared.reconcile_workspace(scope, cwd, cursor) {
        tracing::warn!(
            error = %error.diagnostic(),
            "skills workspace source reconciliation failed"
        );
    }
}

fn reconcile_all(shared: &Arc<SkillsShared>, scope: &Scope, runtime: &WorkspaceRuntime) {
    let cursors: Vec<(PathBuf, WorkspaceProjectionSubscription)> = {
        let inner = lock_recover(&runtime.inner);
        inner
            .leases
            .iter()
            .map(|(cwd, tracked)| (cwd.clone(), tracked.lease.subscribe()))
            .collect()
    };
    for (cwd, cursor) in cursors {
        reconcile_one(shared, scope, &cwd, &cursor);
    }
}

fn handle_wake(shared: &Arc<SkillsShared>, scope: &Scope, runtime: &WorkspaceRuntime, cwd: &Path) {
    let cursor = {
        let inner = lock_recover(&runtime.inner);
        inner
            .leases
            .get(cwd)
            .map(|tracked| tracked.lease.subscribe())
    };
    let Some(cursor) = cursor else {
        return;
    };
    let (_rev, read) = cursor.snapshot_read();
    if read.is_none() {
        // Projection released while a session may still exist: unpublish and release our lease.
        // Remain dormant for this cwd until a fresh external hint so re-acquisition never spins.
        let removed = {
            let mut inner = lock_recover(&runtime.inner);
            if desired_cwds(&inner.sessions).contains(cwd) {
                inner.dormant.insert(cwd.to_path_buf());
            }
            inner.leases.remove(cwd)
        };
        if let Some(tracked) = removed {
            drop_tracked(vec![tracked]);
        }
        shared.release_workspace(cwd);
        return;
    }
    reconcile_one(shared, scope, cwd, &cursor);
}

async fn reconcile_root(shared: &Arc<SkillsShared>, scope: &Scope) -> CoreResult<()> {
    match crate::reconcile_hint(shared, scope).await {
        Ok(()) => Ok(()),
        Err(CoreError::Cancelled) => Err(CoreError::Cancelled),
        Err(error) => {
            tracing::warn!(
                error = %error.diagnostic(),
                "skills catalog reload hint failed"
            );
            Ok(())
        }
    }
}

pub(crate) async fn run_supervised(
    shared: Arc<SkillsShared>,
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
    let mut config_watch = scope.config_store().subscribe();
    let _ = config_watch.borrow_and_update();
    let mut sealed = shared.sealed.subscribe();
    let reader = scope.service::<dyn SourcedConfigReader>();
    let (wake_tx, mut wake_rx) = mpsc::unbounded_channel::<PathBuf>();

    let outcome: CoreResult<()> = async {
        sync_membership(
            &shared,
            &scope,
            &runtime,
            reader.as_ref(),
            &wake_tx,
            true,
        )
        .await?;

        loop {
            if *sealed.borrow_and_update() {
                return Ok(());
            }
            tokio::select! {
                biased;
                _ = scope.cancellation().cancelled() => return Ok(()),
                changed = sealed.changed() => {
                    if changed.is_err() || *sealed.borrow_and_update() {
                        return Ok(());
                    }
                }
                changed = config_watch.changed() => {
                    if changed.is_err() {
                        return Ok(());
                    }
                    if let Err(CoreError::Cancelled) = reconcile_root(&shared, &scope).await {
                        return Ok(());
                    }
                    reconcile_all(&shared, &scope, &runtime);
                }
                event = reload_rx.recv() => {
                    if event.is_none() {
                        return Ok(());
                    }
                    if let Err(CoreError::Cancelled) = reconcile_root(&shared, &scope).await {
                        return Ok(());
                    }
                    sync_membership(
                        &shared,
                        &scope,
                        &runtime,
                        reader.as_ref(),
                        &wake_tx,
                        true,
                    )
                    .await?;
                    reconcile_all(&shared, &scope, &runtime);
                }
                event = trust_rx.recv() => {
                    if event.is_none() {
                        return Ok(());
                    }
                    sync_membership(
                        &shared,
                        &scope,
                        &runtime,
                        reader.as_ref(),
                        &wake_tx,
                        true,
                    )
                    .await?;
                    reconcile_all(&shared, &scope, &runtime);
                }
                event = created_rx.recv() => {
                    let Some(event) = event else { return Ok(()); };
                    record_session(
                        &runtime,
                        event.payload.meta.session_id.clone(),
                        event.payload.meta.directory.clone(),
                    );
                    sync_membership(
                        &shared,
                        &scope,
                        &runtime,
                        reader.as_ref(),
                        &wake_tx,
                        true,
                    )
                    .await?;
                }
                event = closed_rx.recv() => {
                    let Some(event) = event else { return Ok(()); };
                    remove_session(&runtime, &event.payload.session_id);
                    sync_membership(
                        &shared,
                        &scope,
                        &runtime,
                        reader.as_ref(),
                        &wake_tx,
                        true,
                    )
                    .await?;
                }
                event = meta_rx.recv() => {
                    let Some(event) = event else { return Ok(()); };
                    record_session(
                        &runtime,
                        event.payload.meta.session_id.clone(),
                        event.payload.meta.directory.clone(),
                    );
                    sync_membership(
                        &shared,
                        &scope,
                        &runtime,
                        reader.as_ref(),
                        &wake_tx,
                        true,
                    )
                    .await?;
                }
                event = status_rx.recv() => {
                    let Some(event) = event else { return Ok(()); };
                    // Cold attach emits no `session.created`; the root live-count
                    // invalidation prompts re-reading `list_active_sessions`.
                    if event.payload.session_id.is_none()
                        && event.payload.key.as_deref() == Some("live_session_count")
                    {
                        sync_membership(
                            &shared,
                            &scope,
                            &runtime,
                            reader.as_ref(),
                            &wake_tx,
                            true,
                        )
                        .await?;
                    }
                }
                cwd = wake_rx.recv() => {
                    let Some(cwd) = cwd else { return Ok(()); };
                    handle_wake(&shared, &scope, &runtime, &cwd);
                }
            }
        }
    }
    .await;

    // Drop consumer leases and unpublish project sources on every `run` exit path.
    shared.release_all_workspaces();
    runtime.release_all();
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SkillsExtension;
    use rcode_config_contract::{
        ConfigScope, Disclosure, SourceFlags, SourcedConfigRead, SourcedConfigReadInput,
        WorkspaceLeaseFuture, WorkspaceProjectionSource, WorkspaceRevisionFuture,
    };
    use rcode_core::{ConfigDocument, ConfigSnapshot, Extension, QuiescePhase};
    use rcode_protocol::{
        keys as protocol_keys, SessionClosedEvent, SessionCreatedEvent, SessionMeta,
    };
    use rcode_skills_contract::{
        SkillId, SkillRegistry, SkillResourceKind, SkillSourceRef, SkillTrustGate, SkillTrustState,
    };
    use rcode_workspace_trust_contract::{
        WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustSnapshot,
        PERMISSION_CONFIG_SHARED_SKILLS,
    };
    use serde_json::{json, Value};
    use std::collections::BTreeMap;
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

        fn publish(&self, rev: u64, read: Option<Arc<SourcedConfigRead>>) {
            *lock_recover(&self.pair) = (rev, read);
            self.wakes.send_replace(rev);
        }

        fn releases(&self) -> usize {
            self.releases.load(Ordering::SeqCst)
        }
    }

    impl WorkspaceProjectionSource for StubProjection {
        fn read(&self) -> Option<Arc<SourcedConfigRead>> {
            lock_recover(&self.pair).1.clone()
        }

        fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
            lock_recover(&self.pair).clone()
        }

        fn current_revision(&self) -> u64 {
            lock_recover(&self.pair).0
        }

        fn changed(&self) -> WorkspaceRevisionFuture<'_> {
            let mut rx = self.wakes.subscribe();
            let pair = Arc::clone(&self.pair);
            Box::pin(async move {
                let _ = rx.changed().await;
                lock_recover(&pair).0
            })
        }

        fn release_lease(&self) {
            self.releases.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[derive(Default)]
    struct StubReader {
        projections: Mutex<HashMap<PathBuf, Arc<StubProjection>>>,
        acquires: Mutex<Vec<PathBuf>>,
        subscribes: Mutex<Vec<PathBuf>>,
    }

    impl StubReader {
        fn insert(&self, cwd: &Path, projection: Arc<StubProjection>) {
            lock_recover(&self.projections).insert(cwd.to_path_buf(), projection);
        }

        fn acquire_count(&self, cwd: &Path) -> usize {
            lock_recover(&self.acquires)
                .iter()
                .filter(|seen| seen.as_path() == cwd)
                .count()
        }

        fn subscribe_count(&self, cwd: &Path) -> usize {
            lock_recover(&self.subscribes)
                .iter()
                .filter(|seen| seen.as_path() == cwd)
                .count()
        }
    }

    impl SourcedConfigReader for StubReader {
        fn read(&self, scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
            match scope {
                ConfigScope::Workspace { canonical_cwd } => lock_recover(&self.projections)
                    .get(canonical_cwd)
                    .and_then(|projection| projection.read()),
                ConfigScope::Global => None,
            }
        }

        fn acquire_workspace<'a>(&'a self, canonical_cwd: &'a Path) -> WorkspaceLeaseFuture<'a> {
            lock_recover(&self.acquires).push(canonical_cwd.to_path_buf());
            let projection = lock_recover(&self.projections)
                .get(canonical_cwd)
                .cloned();
            Box::pin(async move {
                projection.map(|source| {
                    WorkspaceProjectionLease::from_source(canonical_cwd.to_path_buf(), source)
                })
            })
        }

        fn subscribe_workspace(
            &self,
            canonical_cwd: &Path,
        ) -> Option<WorkspaceProjectionSubscription> {
            lock_recover(&self.subscribes).push(canonical_cwd.to_path_buf());
            lock_recover(&self.projections)
                .get(canonical_cwd)
                .map(|source| WorkspaceProjectionSubscription::from_source(source.clone()))
        }
    }

    struct TestTrustGate {
        generation: u64,
    }

    impl WorkspaceTrustGate for TestTrustGate {
        fn snapshot(&self, _w: &Path) -> WorkspaceTrustSnapshot {
            WorkspaceTrustSnapshot {
                generation: self.generation,
                permission_version: 1,
                permissions: BTreeSet::from([
                    PERMISSION_CONFIG_SHARED_SKILLS.to_string(),
                ]),
                revocation_generations: BTreeMap::new(),
                revocations_known: true,
            }
        }

        fn load<'a>(
            &'a self,
            w: &'a Path,
        ) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
            Box::pin(async move { Ok(self.snapshot(w)) })
        }
    }

    struct AlwaysTrusted;

    impl SkillTrustGate for AlwaysTrusted {
        fn check(
            &self,
            _scope: &Scope,
            _source: &SkillSourceRef,
        ) -> CoreResult<SkillTrustState> {
            Ok(SkillTrustState::Trusted)
        }
    }

    fn document(value: Value) -> ConfigDocument {
        value.as_object().expect("config object").clone()
    }

    fn layer_snapshot(body: &str) -> Arc<ConfigSnapshot> {
        ConfigSnapshot::detached(
            document(json!({
                "skills": {
                    "items": {
                        "alpha": { "body": body, "name": "Alpha", "description": "Alpha" }
                    }
                }
            })),
            1,
            0,
        )
    }

    fn sourced_read(
        cwd: &Path,
        shared_layer: Arc<ConfigSnapshot>,
        trust_gen: u64,
        fallback: bool,
    ) -> Arc<SourcedConfigRead> {
        Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
            scope: ConfigScope::Workspace {
                canonical_cwd: cwd.to_path_buf(),
            },
            snapshot: shared_layer.clone(),
            global_layer: None,
            project_shared: Some(shared_layer),
            project_local: None,
            aggregate_source: Disclosure::Known(SourceFlags {
                project_shared_file: true,
                ..SourceFlags::default()
            }),
            field_sources: Vec::new(),
            trust_generation: Some(trust_gen),
            global_fallback: fallback,
        }))
    }

    fn session_meta(id: &str, cwd: &Path) -> SessionMeta {
        SessionMeta {
            session_id: SessionId::new(id),
            title: None,
            directory: Some(cwd.to_path_buf()),
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }

    fn caller_scope(root: &Scope, id: &str, cwd: &Path) -> Scope {
        let scope = root.fork();
        scope.set_local(&protocol_keys::SESSION_META, session_meta(id, cwd));
        scope
    }

    fn registry(root: &Scope) -> Arc<SkillRegistry> {
        root.service::<SkillRegistry>().expect("skill registry")
    }

    fn catalog_ids(registry: &SkillRegistry, scope: &Scope) -> Vec<String> {
        registry
            .catalog(scope, None)
            .expect("catalog")
            .entries
            .into_iter()
            .map(|entry| entry.id.as_str().to_string())
            .collect()
    }

    async fn body_text(registry: &SkillRegistry, scope: &Scope) -> Option<String> {
        let id = SkillId::new("ws-alpha").expect("valid ws-alpha id");
        match registry
            .load_resource(scope, &id, &SkillResourceKind::Body)
            .await
        {
            Ok(Some(content)) => Some(content.text),
            _ => None,
        }
    }

    async fn yield_ticks(count: usize) {
        for _ in 0..count {
            tokio::task::yield_now().await;
        }
    }

    async fn eventually<F>(condition: F)
    where
        F: Fn() -> bool,
    {
        for _ in 0..500 {
            if condition() {
                return;
            }
            yield_ticks(4).await;
        }
        panic!("condition did not hold within bounded yields");
    }

    async fn setup(reader: Arc<StubReader>) -> (Scope, Arc<SkillsExtension>) {
        let initial = document(json!({
            "skills": {
                "items": {
                    "g": { "body": "global body", "name": "Global", "description": "Global" }
                }
            }
        }));
        let (root, _authority) = Scope::new_root_with_config_source(initial);
        root.register_service::<dyn SourcedConfigReader>(reader)
            .expect("register reader");
        root.register_service::<dyn WorkspaceTrustGate>(Arc::new(TestTrustGate {
            generation: 1,
        }))
        .expect("register trust gate");
        root.register_service::<dyn SkillTrustGate>(Arc::new(AlwaysTrusted))
            .expect("register always-trusted gate");
        let extension = Arc::new(SkillsExtension::with_home(None));
        extension.init(&root).await.expect("init skills");
        extension.post_init(&root).await.expect("post_init skills");
        root.config_store().freeze_startup().expect("freeze startup");
        (root, extension)
    }

    async fn publish_created(root: &Scope, meta: SessionMeta) {
        root.event_bus()
            .publish(
                &protocol_topics::SESSION_CREATED,
                root,
                "test",
                None,
                SessionCreatedEvent {
                    scope_id: root.id(),
                    meta,
                    operation_id: None,
                },
            )
            .await
            .expect("publish session.created");
    }

    async fn publish_closed(root: &Scope, id: &str) {
        root.event_bus()
            .publish(
                &protocol_topics::SESSION_CLOSED,
                root,
                "test",
                None,
                SessionClosedEvent {
                    session_id: SessionId::new(id),
                    reason: "closed".to_string(),
                    operation_id: None,
                },
            )
            .await
            .expect("publish session.closed");
    }

    #[tokio::test]
    async fn w07_lifecycle_refcounted_leases_release_and_drain() {
        let cwd_a = PathBuf::from("/w07-lifecycle-ws-a");
        let cwd_b = PathBuf::from("/w07-lifecycle-ws-b");
        let reader = Arc::new(StubReader::default());
        let proj_a = Arc::new(StubProjection::new(
            1,
            Some(sourced_read(&cwd_a, layer_snapshot("a v1"), 1, false)),
        ));
        let proj_b = Arc::new(StubProjection::new(
            1,
            Some(sourced_read(&cwd_b, layer_snapshot("b v1"), 1, false)),
        ));
        reader.insert(&cwd_a, proj_a.clone());
        reader.insert(&cwd_b, proj_b.clone());

        let (root, extension) = setup(reader.clone()).await;
        let run_handle = {
            let extension = Arc::clone(&extension);
            let run_scope = root.clone();
            tokio::spawn(async move { extension.run(run_scope).await })
        };
        yield_ticks(4).await;

        publish_created(&root, session_meta("s1", &cwd_a)).await;
        publish_created(&root, session_meta("s2", &cwd_a)).await;
        publish_created(&root, session_meta("s3", &cwd_b)).await;

        eventually(|| {
            reader.acquire_count(&cwd_a) == 1 && reader.acquire_count(&cwd_b) == 1
        })
        .await;
        assert!(reader.subscribe_count(&cwd_a) >= 1);

        let reg = registry(&root);
        let scope_a = caller_scope(&root, "s1", &cwd_a);
        let scope_b = caller_scope(&root, "s3", &cwd_b);
        let ids_a = catalog_ids(&reg, &scope_a);
        assert_eq!(
            ids_a.iter().filter(|id| *id == "ws-alpha").count(),
            1,
            "same-cwd cross-session aliases never collide: {ids_a:?}"
        );
        assert!(ids_a.contains(&"g".to_string()));
        assert!(catalog_ids(&reg, &scope_b).contains(&"ws-alpha".to_string()));

        // Closing one of two sessions in cwd A keeps A's lease and entries alive.
        publish_closed(&root, "s1").await;
        yield_ticks(60).await;
        assert_eq!(proj_a.releases(), 0);
        assert!(catalog_ids(&reg, &scope_a).contains(&"ws-alpha".to_string()));

        // Closing the last session in cwd A releases only A's lease and sources.
        publish_closed(&root, "s2").await;
        eventually(|| {
            proj_a.releases() == 1
                && !catalog_ids(&reg, &scope_a).contains(&"ws-alpha".to_string())
        })
        .await;
        assert!(catalog_ids(&reg, &scope_b).contains(&"ws-alpha".to_string()));
        assert!(catalog_ids(&reg, &scope_b).contains(&"g".to_string()));

        // DrainObservers drops remaining leases, unpublishes projects, and stops `run`.
        extension
            .quiesce(&root, QuiescePhase::DrainObservers)
            .await
            .expect("drain observers");
        assert_eq!(proj_b.releases(), 1);
        assert!(!catalog_ids(&reg, &scope_b).contains(&"ws-alpha".to_string()));
        assert!(catalog_ids(&reg, &scope_b).contains(&"g".to_string()));
        assert!(run_handle.await.expect("run task joined").is_ok());
        assert_eq!(proj_a.releases(), 1, "A lease released exactly once");
    }

    #[tokio::test]
    async fn w07_lifecycle_catchup_fallback_and_release_without_hints() {
        let cwd_a = PathBuf::from("/w07-lifecycle-ws-catchup");
        let reader = Arc::new(StubReader::default());
        let proj_a = Arc::new(StubProjection::new(
            1,
            Some(sourced_read(&cwd_a, layer_snapshot("v1 body"), 1, false)),
        ));
        reader.insert(&cwd_a, proj_a.clone());

        let (root, extension) = setup(reader).await;
        let run_handle = {
            let extension = Arc::clone(&extension);
            let run_scope = root.clone();
            tokio::spawn(async move { extension.run(run_scope).await })
        };
        yield_ticks(4).await;
        publish_created(&root, session_meta("s1", &cwd_a)).await;

        let reg = registry(&root);
        let scope_a = caller_scope(&root, "s1", &cwd_a);
        eventually(|| catalog_ids(&reg, &scope_a).contains(&"ws-alpha".to_string())).await;
        assert_eq!(
            body_text(&reg, &scope_a).await.as_deref(),
            Some("v1 body")
        );

        // File-only layer edit wakes level-triggered `changed()` with NO config/trust hints.
        proj_a.publish(
            2,
            Some(sourced_read(&cwd_a, layer_snapshot("v2 body"), 1, false)),
        );
        let mut updated = false;
        for _ in 0..500 {
            if body_text(&reg, &scope_a).await.as_deref() == Some("v2 body") {
                updated = true;
                break;
            }
            yield_ticks(4).await;
        }
        assert!(updated, "subscription catch-up reached v2 without hints");

        // Unsignaled fallback + trust-generation drift: live gate hides metadata and load fails
        // closed immediately before any reconciliation hint or pass.
        proj_a.publish(
            3,
            Some(sourced_read(&cwd_a, layer_snapshot("v3 stale"), 2, true)),
        );
        assert!(!catalog_ids(&reg, &scope_a).contains(&"ws-alpha".to_string()));
        assert_eq!(body_text(&reg, &scope_a).await, None);
        assert!(catalog_ids(&reg, &scope_a).contains(&"g".to_string()));

        // Post-publication rebuild at the current trust generation converges via `changed()`.
        proj_a.publish(
            4,
            Some(sourced_read(&cwd_a, layer_snapshot("v4 body"), 1, false)),
        );
        let mut restored = false;
        for _ in 0..500 {
            if body_text(&reg, &scope_a).await.as_deref() == Some("v4 body") {
                restored = true;
                break;
            }
            yield_ticks(4).await;
        }
        assert!(restored, "rebuilt projection restored project entry");

        // Terminal `(rev, None)` without hints unpublishes and releases the lease while global
        // `"config"` skills remain available.
        proj_a.publish(5, None);
        eventually(|| {
            proj_a.releases() == 1
                && !catalog_ids(&reg, &scope_a).contains(&"ws-alpha".to_string())
        })
        .await;
        assert!(catalog_ids(&reg, &scope_a).contains(&"g".to_string()));
        assert_eq!(body_text(&reg, &scope_a).await, None);

        root.cancel();
        assert!(run_handle.await.expect("run task joined").is_ok());
    }

    struct LiveSessions {
        live: Mutex<Vec<SessionMeta>>,
    }

    fn unsupported() -> CoreError {
        CoreError::External {
            extension: "test".to_string(),
            message: "unsupported".to_string(),
        }
    }

    #[async_trait::async_trait]
    impl rcode_protocol::SessionController for LiveSessions {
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

        async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
            Ok(lock_recover(&self.live).clone())
        }

        async fn attach_session(
            &self,
            _operation: rcode_protocol::OperationContext,
            _session_id: &SessionId,
        ) -> CoreResult<rcode_protocol::OperationResult<SessionMeta>> {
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
        ) -> CoreResult<rcode_protocol::OperationResult<SessionMeta>> {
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

    #[tokio::test]
    async fn w10_gate_cold_attach_and_membership_invalidation() {
        let cwd = PathBuf::from("/w10-skills-cold-attach");
        let reader = Arc::new(StubReader::default());
        let proj = Arc::new(StubProjection::new(
            1,
            Some(sourced_read(&cwd, layer_snapshot("cold body"), 1, false)),
        ));
        reader.insert(&cwd, proj.clone());

        let (root, extension) = setup(reader.clone()).await;
        let sessions = Arc::new(LiveSessions { live: Mutex::new(Vec::new()) });
        root.register_service::<dyn rcode_protocol::SessionController>(sessions.clone())
            .expect("register session controller");
        let run_handle = {
            let extension = Arc::clone(&extension);
            let run_scope = root.clone();
            tokio::spawn(async move { extension.run(run_scope).await })
        };
        yield_ticks(4).await;

        let reg = registry(&root);
        let scope_a = caller_scope(&root, "s1", &cwd);
        assert!(!catalog_ids(&reg, &scope_a).contains(&"ws-alpha".to_string()));
        assert_eq!(reader.acquire_count(&cwd), 0);

        // Cold attach: session joins live set without `session.created`; only the
        // root live-count invalidation is published after Loader has its projection.
        lock_recover(&sessions.live).push(session_meta("s1", &cwd));
        publish_live_count_invalidated(&root).await;

        eventually(|| {
            reader.acquire_count(&cwd) == 1
                && catalog_ids(&reg, &scope_a).contains(&"ws-alpha".to_string())
        })
        .await;
        assert_eq!(body_text(&reg, &scope_a).await.as_deref(), Some("cold body"));

        // Last live membership leaves without `session.closed`: invalidation releases lease.
        lock_recover(&sessions.live).clear();
        publish_live_count_invalidated(&root).await;
        eventually(|| {
            proj.releases() == 1
                && !catalog_ids(&reg, &scope_a).contains(&"ws-alpha".to_string())
        })
        .await;
        assert!(catalog_ids(&reg, &scope_a).contains(&"g".to_string()));

        root.cancel();
        assert!(run_handle.await.expect("run task joined").is_ok());
    }
}
