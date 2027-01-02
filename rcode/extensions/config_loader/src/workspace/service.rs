//! Workspace projection lifecycle, subscriptions, trust hints, root refresh, and rebuild
//! orchestration (`CQC-API-05`, `CFG-API-13`, `CFG-ACC-44..49`).

use super::{
    build, files, project_index, trust_gate, verified_binding_graph, WorkspaceEntry,
    WorkspaceManager,
};
use crate::{lock, LoaderCore};
use rcode_config_contract::{
    ConfigScope, Disclosure, ProjectFile, SourcedConfigRead, SourcedConfigReadInput,
    SourcedConfigReader, WorkspaceLeaseFuture, WorkspaceProjectionLease,
    WorkspaceProjectionSource, WorkspaceProjectionSubscription,
};
use rcode_core::{
    ConfigDocument, ConfigSnapshot, CoreError, CoreResult, EventEnvelope,
    EventReceiver, Scope, ScopeFilter,
};
use rcode_workspace_trust_contract::{
    topics as trust_topics, WorkspaceTrustChangedEvent, WorkspaceTrustSnapshot,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant};

const WORKSPACE_BUILD_ATTEMPTS: usize = 3;

/// `SourcedConfigReader` root service registered by Loader during `init` (`CQC-API-05`).
pub(crate) struct WorkspaceReaderService {
    manager: WorkspaceManager,
    core: Weak<LoaderCore>,
    root_cache: Mutex<Option<(Arc<ConfigSnapshot>, Arc<SourcedConfigRead>)>>,
}

impl WorkspaceReaderService {
    pub(crate) fn new(core: &Arc<LoaderCore>) -> Self {
        let manager = lock(&core.state).workspace.clone();
        Self {
            manager,
            core: Arc::downgrade(core),
            root_cache: Mutex::new(None),
        }
    }

    fn read_global(&self) -> Option<Arc<SourcedConfigRead>> {
        let core = self.core.upgrade()?;
        let scope = lock(&core.state).scope.clone()?;
        let snapshot = scope.config_store().current();
        {
            let cache = lock(&self.root_cache);
            if let Some((cached, read)) = cache.as_ref() {
                if Arc::ptr_eq(cached, &snapshot) {
                    return Some(Arc::clone(read));
                }
            }
        }
        let graph = verified_binding_graph(&scope)?;
        let read = match core.build_root_sourced_read(&scope, &graph) {
            Some(read) => read,
            None => Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
                scope: ConfigScope::Global,
                snapshot: Arc::clone(&snapshot),
                global_layer: Some(Arc::clone(&snapshot)),
                project_shared: None,
                project_local: None,
                aggregate_source: Disclosure::Withheld,
                field_sources: Vec::new(),
                trust_generation: None,
                global_fallback: false,
            })),
        };
        *lock(&self.root_cache) = Some((snapshot, Arc::clone(&read)));
        Some(read)
    }
}

impl SourcedConfigReader for WorkspaceReaderService {
    fn read(&self, scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
        match scope {
            ConfigScope::Global => self.read_global(),
            ConfigScope::Workspace { canonical_cwd } => {
                self.manager.read_active(canonical_cwd)
            }
        }
    }

    fn acquire_workspace<'a>(&'a self, canonical_cwd: &'a Path) -> WorkspaceLeaseFuture<'a> {
        Box::pin(async move {
            let core = self.core.upgrade()?;
            self.manager.acquire(&core, canonical_cwd).await
        })
    }

    fn subscribe_workspace(
        &self,
        canonical_cwd: &Path,
    ) -> Option<WorkspaceProjectionSubscription> {
        let entry = self.manager.lookup(canonical_cwd)?;
        let source: Arc<dyn WorkspaceProjectionSource> = entry;
        Some(WorkspaceProjectionSubscription::from_source(source))
    }
}

/// Starts the manager background task once during loader `init` (`CFG-API-13`).
pub(crate) fn start_workspace_runtime(core: &Arc<LoaderCore>, scope: &Scope) {
    let manager = lock(&core.state).workspace.clone();
    manager.set_core(core);
    start_background(&manager, core, scope);
}

fn start_background(manager: &WorkspaceManager, core: &Arc<LoaderCore>, scope: &Scope) {
    let mut slot = lock(&manager.inner.background);
    if slot.is_some() {
        return;
    }
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let weak_core = Arc::downgrade(core);
    let task_manager = manager.clone();
    let task_scope = scope.clone();
    let mut config_changes = scope.config_store().subscribe();
    let mut trust_events = scope
        .event_bus()
        .subscribe(&trust_topics::WORKSPACE_TRUST_CHANGED, ScopeFilter::All)
        .ok();
    let mut trust_closed = trust_events.is_none();
    let handle = runtime.spawn(async move {
        loop {
            tokio::select! {
                _ = task_scope.cancellation().cancelled() => break,
                _ = task_manager.inner.root_dirty.notified() => {
                    if task_manager.is_sealed() {
                        break;
                    }
                    if let Some(core) = weak_core.upgrade() {
                        refresh_all(&task_manager, &core).await;
                    }
                }
                changed = config_changes.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    if task_manager.is_sealed() {
                        break;
                    }
                    if let Some(core) = weak_core.upgrade() {
                        refresh_all(&task_manager, &core).await;
                    }
                }
                hint = next_trust_event(&mut trust_events, trust_closed) => {
                    match hint {
                        Some(envelope) => {
                            let workspace = envelope.payload.workspace.clone();
                            if let Some(core) = weak_core.upgrade() {
                                handle_trust_hint(&task_manager, &core, &task_scope, &workspace).await;
                            }
                        }
                        None => {
                            trust_closed = true;
                        }
                    }
                }
            }
        }
    });
    *slot = Some(handle);
}

async fn next_trust_event(
    receiver: &mut Option<EventReceiver<WorkspaceTrustChangedEvent>>,
    closed: bool,
) -> Option<EventEnvelope<WorkspaceTrustChangedEvent>> {
    if closed {
        return std::future::pending().await;
    }
    match receiver {
        Some(receiver) => receiver.recv().await,
        None => std::future::pending().await,
    }
}

fn desired_watch_enabled(core: &LoaderCore) -> bool {
    let state = lock(&core.state);
    state.settings.watch_enabled && !state.external_ingress_closed
}

fn sync_entry_watch(entry: &WorkspaceEntry, desired: bool) {
    if *entry.watch_enabled_tx.borrow() != desired {
        let _ = entry.watch_enabled_tx.send_replace(desired);
    }
}

async fn refresh_all(manager: &WorkspaceManager, core: &LoaderCore) {
    let desired = desired_watch_enabled(core);
    let entries = manager.inner.active_entries();
    for entry in &entries {
        sync_entry_watch(entry, desired);
    }
    for entry in entries {
        if manager.is_sealed() {
            break;
        }
        let _ = core.rebuild_workspace_projection(&entry.canonical_cwd).await;
    }
}

async fn handle_trust_hint(
    manager: &WorkspaceManager,
    core: &LoaderCore,
    scope: &Scope,
    workspace: &str,
) {
    let candidate = PathBuf::from(workspace);
    let entry = match manager.active_entry(&candidate) {
        Some(entry) => entry,
        None => return,
    };
    let Some(gate) = trust_gate(scope) else {
        return;
    };
    let observed_gen = gate.snapshot(&entry.canonical_cwd).generation;
    let current_gen = lock(&entry.data)
        .read
        .as_ref()
        .and_then(|read| read.trust_generation());
    if current_gen != Some(observed_gen) {
        publish_fallback_for_entry(entry.as_ref(), observed_gen);
    } else if !lock(&entry.data).rebuild_pending {
        return;
    }
    let _ = core.rebuild_workspace_projection(&entry.canonical_cwd).await;
}

fn publish_fallback_for_entry(entry: &WorkspaceEntry, generation: u64) -> Option<u64> {
    let graph = verified_binding_graph(&entry.scope);
    let trust = trust_gate_for_entry_snapshot(entry);
    let dropped = entry.prune_temp_for_trust(trust.as_ref(), graph.as_ref());
    if dropped {
        if let Some(core) = entry.core() {
            lock(&core.state).virtual_files.advance_epoch();
        }
    }
    let build = lock(&entry.data).last_build.clone()?;
    let fallback = build.fallback_sourced_read(generation);
    entry.publish_pair(fallback, None, true)
}

fn trust_gate_for_entry_snapshot(
    entry: &WorkspaceEntry,
) -> Option<WorkspaceTrustSnapshot> {
    trust_gate(&entry.scope).map(|gate| gate.snapshot(&entry.canonical_cwd))
}

/// RAII reference taken during `acquire_workspace` BEFORE any `.await` so cancellation
/// can never leak a reference or leave an uninitialized entry stuck without a lease.
struct AcquireRefGuard {
    manager_inner: Arc<super::WorkspaceManagerInner>,
    entry: Arc<WorkspaceEntry>,
    active: bool,
    retire_on_drop: bool,
}

impl Drop for AcquireRefGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if self.retire_on_drop {
            self.manager_inner
                .retire_one(&self.entry.canonical_cwd, &self.entry);
        } else {
            self.manager_inner
                .release_ref(&self.entry.canonical_cwd, Some(&self.entry));
        }
    }
}

/// Acquires (or deduplicates) one workspace projection and its initial publication.
pub(super) async fn acquire_workspace(
    manager: &WorkspaceManager,
    core: &Arc<LoaderCore>,
    canonical_cwd: &Path,
) -> Option<WorkspaceProjectionLease> {
    if manager.is_sealed() {
        return None;
    }
    let scope = {
        let state = lock(&core.state);
        if state.external_ingress_closed || state.reload_gate_closed {
            return None;
        }
        state.scope.clone()?
    };
    if scope.cancellation().is_cancelled() {
        return None;
    }
    let input = canonical_cwd.to_path_buf();
    let canonical = tokio::task::spawn_blocking(move || {
        files::validate_canonical_workspace(&input)
    })
    .await
    .ok()?
    .ok()?;

    let candidate_entry = Arc::new(WorkspaceEntry::new(
        canonical.clone(),
        scope.clone(),
        Arc::downgrade(&manager.inner),
        Arc::downgrade(core),
        1,
    ));
    let (entry, fresh, mut ref_guard) = {
        let mut entries = lock(&manager.inner.entries);
        // Checked under the `entries` lock: `retire_all_and_seal` publishes `sealed`
        // while holding this exact lock, closing the insert-after-seal race.
        if manager.is_sealed() {
            return None;
        }
        let existing = entries.get(&canonical).cloned();
        match existing {
            Some(existing) => {
                let retired = {
                    let mut data = lock(&existing.data);
                    if data.retired {
                        true
                    } else {
                        data.refs += 1;
                        false
                    }
                };
                if retired {
                    entries.insert(canonical.clone(), Arc::clone(&candidate_entry));
                    let guard = AcquireRefGuard {
                        manager_inner: Arc::clone(&manager.inner),
                        entry: Arc::clone(&candidate_entry),
                        active: true,
                        retire_on_drop: true,
                    };
                    (candidate_entry, true, guard)
                } else {
                    let guard = AcquireRefGuard {
                        manager_inner: Arc::clone(&manager.inner),
                        entry: Arc::clone(&existing),
                        active: true,
                        retire_on_drop: false,
                    };
                    (existing, false, guard)
                }
            }
            None => {
                entries.insert(canonical.clone(), Arc::clone(&candidate_entry));
                let guard = AcquireRefGuard {
                    manager_inner: Arc::clone(&manager.inner),
                    entry: Arc::clone(&candidate_entry),
                    active: true,
                    retire_on_drop: true,
                };
                (candidate_entry, true, guard)
            }
        }
    };

    start_background(manager, core, &scope);
    if fresh {
        if entry.is_retired() || manager.is_sealed() {
            return None;
        }
        let enabled = desired_watch_enabled(core);
        let (tx, rx) = mpsc::unbounded_channel();
        let guard = files::watch_project_files(&entry.canonical_cwd, enabled, tx);
        let _ = entry.watch_enabled_tx.send_replace(enabled);
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let task_entry = Arc::clone(&entry);
            let task_core = Arc::downgrade(core);
            let task_manager = manager.clone();
            let task_scope = scope.clone();
            let handle = runtime.spawn(async move {
                run_entry_supervisor(
                    task_entry,
                    task_core,
                    task_manager,
                    task_scope,
                    guard,
                    rx,
                    enabled,
                )
                .await;
            });
            *lock(&entry.watch_task) = Some(handle);
            if entry.is_retired() {
                if let Some(task) = lock(&entry.watch_task).take() {
                    task.abort();
                }
                return None;
            }
        } else {
            drop(guard);
        }
        let outcome = {
            let transaction = Arc::clone(&core.transaction).lock_owned().await;
            let result = rebuild_locked_by_arc(
                manager,
                core,
                &scope,
                &entry,
                RebuildRequest::initial_load(),
            )
            .await;
            drop(transaction);
            result
        };
        if outcome.is_err() {
            ref_guard
                .manager_inner
                .retire_one(&entry.canonical_cwd, &entry);
            ref_guard.active = false;
            return None;
        }
    }
    if !entry.wait_ready().await {
        return None;
    }
    if ref_guard.retire_on_drop && (manager.is_sealed() || entry.is_retired()) {
        return None;
    }
    ref_guard.active = false;
    let source: Arc<dyn WorkspaceProjectionSource> = entry;
    Some(WorkspaceProjectionLease::from_source(canonical, source))
}

async fn run_entry_supervisor(
    entry: Arc<WorkspaceEntry>,
    weak_core: Weak<LoaderCore>,
    manager: WorkspaceManager,
    scope: Scope,
    initial_guard: files::ProjectFileWatches,
    initial_rx: mpsc::UnboundedReceiver<files::ProjectWatchEvent>,
    initial_enabled: bool,
) {
    let mut guard = initial_guard;
    let mut event_rx = initial_rx;
    let mut enabled = initial_enabled;
    let mut watch_enabled_rx = entry.watch_enabled_tx.subscribe();
    let mut pending = [false; 2];
    let mut deadline: Option<Instant> = None;
    let mut channel_closed = false;
    let cwd = entry.canonical_cwd.clone();
    // Close the race where a settings toggle lands between guard creation and this task's
    // subscription to the hot-toggle watch channel.
    let current_enabled = *watch_enabled_rx.borrow_and_update();
    if current_enabled != enabled {
        enabled = current_enabled;
        let (tx, rx) = mpsc::unbounded_channel();
        let new_guard = files::watch_project_files(&cwd, enabled, tx);
        drop(guard);
        guard = new_guard;
        event_rx = rx;
    }

    loop {
        tokio::select! {
            _ = scope.cancellation().cancelled() => break,
            changed = watch_enabled_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let next = *watch_enabled_rx.borrow_and_update();
                if next != enabled {
                    enabled = next;
                    let (tx, rx) = mpsc::unbounded_channel();
                    let new_guard = files::watch_project_files(&cwd, enabled, tx);
                    drop(guard);
                    guard = new_guard;
                    event_rx = rx;
                    channel_closed = false;
                    pending = [false; 2];
                    deadline = None;
                    if enabled {
                        // Permitted watcher-observation rescan on re-enable only.
                        if let Some(core) = weak_core.upgrade() {
                            if !manager.is_sealed()
                                && lock(&core.state).settings.watch_enabled
                            {
                                let _ = core
                                    .rebuild_workspace_from_watch(&cwd, [true, true])
                                    .await;
                            }
                        }
                    }
                }
            }
            event = next_project_event(&mut event_rx, channel_closed) => {
                match event {
                    Some(event) => {
                        if entry.is_retired() {
                            break;
                        }
                        pending[project_index(event.file)] = true;
                        let ms = {
                            let Some(core) = weak_core.upgrade() else {
                                break;
                            };
                            let configured = lock(&core.state).settings.debounce_ms;
                            configured.max(crate::MIN_DEBOUNCE_MS)
                        };
                        deadline = Instant::now().checked_add(Duration::from_millis(ms));
                    }
                    None => {
                        channel_closed = true;
                    }
                }
            }
            _ = crate::watch::wait_deadline(deadline) => {
                if deadline.take().is_some() {
                    let watched = std::mem::take(&mut pending);
                    let Some(core) = weak_core.upgrade() else {
                        break;
                    };
                    if manager.is_sealed() || lock(&core.state).external_ingress_closed {
                        break;
                    }
                    if !lock(&core.state).settings.watch_enabled {
                        continue;
                    }
                    let _ = core.rebuild_workspace_from_watch(&cwd, watched).await;
                }
            }
        }
    }
    drop(guard);
}

async fn next_project_event(
    receiver: &mut mpsc::UnboundedReceiver<files::ProjectWatchEvent>,
    closed: bool,
) -> Option<files::ProjectWatchEvent> {
    if closed {
        std::future::pending().await
    } else {
        receiver.recv().await
    }
}

struct DiskFileReads {
    documents: [Option<ConfigDocument>; 2],
    bytes: [Option<Vec<u8>>; 2],
    accepted: [bool; 2],
}

async fn read_project_files(
    canonical_cwd: &Path,
    cached_documents: [Option<ConfigDocument>; 2],
    cached_bytes: [Option<Vec<u8>>; 2],
) -> DiskFileReads {
    let cwd = canonical_cwd.to_path_buf();
    let joined = tokio::task::spawn_blocking(move || {
        let shared_path = files::project_file_path(&cwd, ProjectFile::Shared);
        let local_path = files::project_file_path(&cwd, ProjectFile::Local);
        [
            files::read_project_source(&shared_path, ProjectFile::Shared),
            files::read_project_source(&local_path, ProjectFile::Local),
        ]
    })
    .await;
    let mut documents = cached_documents;
    let mut bytes = cached_bytes;
    let mut accepted = [false; 2];
    if let Ok(results) = joined {
        for (index, result) in results.into_iter().enumerate() {
            match result {
                Ok(source) => {
                    accepted[index] = true;
                    if source.present {
                        documents[index] = Some(source.document);
                        bytes[index] = Some(source.bytes);
                    } else {
                        documents[index] = None;
                        bytes[index] = None;
                    }
                }
                Err(_) => {
                    // Keep cached last-good raw candidate and baseline for this slot.
                }
            }
        }
    }
    DiskFileReads {
        documents,
        bytes,
        accepted,
    }
}

struct RebuildRequest {
    read_disk: bool,
    watched: Option<[bool; 2]>,
    strict: bool,
    extension_override: Option<(ProjectFile, crate::overrides::Overrides)>,
}

impl RebuildRequest {
    fn initial_load() -> Self {
        Self {
            read_disk: true,
            watched: None,
            strict: false,
            extension_override: None,
        }
    }

    fn watch(watched: [bool; 2]) -> Self {
        Self {
            read_disk: true,
            watched: Some(watched),
            strict: false,
            extension_override: None,
        }
    }

    fn accepted_refresh(strict: bool) -> Self {
        Self {
            read_disk: false,
            watched: None,
            strict,
            extension_override: None,
        }
    }
}

impl LoaderCore {
    pub(crate) async fn rebuild_workspace_projection(
        &self,
        canonical_cwd: &Path,
    ) -> CoreResult<u64> {
        let manager = lock(&self.state).workspace.clone();
        let entry = manager
            .entry_for_rebuild(canonical_cwd)
            .ok_or(CoreError::Cancelled)?;
        let scope = lock(&self.state)
            .scope
            .clone()
            .ok_or_else(|| {
                CoreError::Config(
                    "'config_loader' has not been initialized; initialize rcode before rebuilding a workspace"
                        .to_owned(),
                )
            })?;
        let transaction = Arc::clone(&self.transaction).lock_owned().await;
        let result = rebuild_locked_by_arc(
            &manager,
            self,
            &scope,
            &entry,
            RebuildRequest::accepted_refresh(false),
        )
        .await;
        drop(transaction);
        result
    }

    /// Caller already holds `core.transaction`; this never re-locks it. Rebuilds from
    /// accepted in-memory raw sources without reading external project files from disk.
    #[cfg(test)]
    pub(crate) async fn rebuild_workspace_locked(
        &self,
        canonical_cwd: &Path,
    ) -> CoreResult<u64> {
        let manager = lock(&self.state).workspace.clone();
        let entry = manager
            .entry_for_rebuild(canonical_cwd)
            .ok_or(CoreError::Cancelled)?;
        let scope = lock(&self.state)
            .scope
            .clone()
            .ok_or_else(|| {
                CoreError::Config(
                    "'config_loader' has not been initialized; initialize rcode before rebuilding a workspace"
                        .to_owned(),
                )
            })?;
        rebuild_locked_by_arc(
            &manager,
            self,
            &scope,
            &entry,
            RebuildRequest::accepted_refresh(false),
        )
        .await
    }

    /// Strict post-save or explicit-accepted rebuild (`CFG-API-09`): no disk reread, no
    /// last-good substitution, no provisional fallback on failure. Caller holds transaction.
    pub(crate) async fn rebuild_workspace_strict_locked(
        &self,
        canonical_cwd: &Path,
    ) -> CoreResult<u64> {
        let manager = lock(&self.state).workspace.clone();
        let entry = manager
            .entry_for_rebuild(canonical_cwd)
            .ok_or(CoreError::Cancelled)?;
        let scope = lock(&self.state)
            .scope
            .clone()
            .ok_or_else(|| {
                CoreError::Config(
                    "'config_loader' has not been initialized; initialize rcode before rebuilding a workspace"
                        .to_owned(),
                )
            })?;
        rebuild_locked_by_arc(
            &manager,
            self,
            &scope,
            &entry,
            RebuildRequest::accepted_refresh(true),
        )
        .await
    }

    /// Private extension candidate commit (`CFG-API-10`, finding 2): builds and strictly
    /// validates with `candidate` without touching accepted slots, then commits the
    /// extension slot and publication together under one `data` lock. Caller holds transaction.
    pub(crate) async fn commit_workspace_extension_candidate_locked(
        &self,
        canonical_cwd: &Path,
        file: ProjectFile,
        candidate: crate::overrides::Overrides,
    ) -> CoreResult<u64> {
        let manager = lock(&self.state).workspace.clone();
        let entry = manager
            .entry_for_rebuild(canonical_cwd)
            .ok_or(CoreError::Cancelled)?;
        let scope = lock(&self.state)
            .scope
            .clone()
            .ok_or_else(|| {
                CoreError::Config(
                    "'config_loader' has not been initialized; initialize rcode before rebuilding a workspace"
                        .to_owned(),
                )
            })?;
        let mut request = RebuildRequest::accepted_refresh(true);
        request.extension_override = Some((file, candidate));
        rebuild_locked_by_arc(&manager, self, &scope, &entry, request).await
    }

    pub(crate) async fn rebuild_workspace_from_watch(
        &self,
        canonical_cwd: &Path,
        watched: [bool; 2],
    ) -> CoreResult<u64> {
        let (manager, scope, watch_enabled) = {
            let state = lock(&self.state);
            (
                state.workspace.clone(),
                state.scope.clone(),
                state.settings.watch_enabled,
            )
        };
        let scope = scope.ok_or_else(|| {
            CoreError::Config(
                "'config_loader' has not been initialized; initialize rcode before rebuilding a workspace"
                    .to_owned(),
            )
        })?;
        // Double-check under the lock right before observing disk: watch_enabled=false
        // forbids automatic observation of external project edits.
        if !watch_enabled || lock(&self.state).external_ingress_closed {
            let current = self
                .read_current_workspace_revision(canonical_cwd)
                .unwrap_or(0);
            return Ok(current);
        }
        let entry = manager
            .entry_for_rebuild(canonical_cwd)
            .ok_or(CoreError::Cancelled)?;
        let transaction = Arc::clone(&self.transaction).lock_owned().await;
        let result =
            rebuild_locked_by_arc(&manager, self, &scope, &entry, RebuildRequest::watch(watched)).await;
        drop(transaction);
        result
    }

    fn read_current_workspace_revision(&self, canonical_cwd: &Path) -> Option<u64> {
        let manager = lock(&self.state).workspace.clone();
        manager.entry_for_rebuild(canonical_cwd).map(|entry| entry.publication_pair().0)
    }
}

async fn rebuild_locked_by_arc(
    manager: &WorkspaceManager,
    core: &LoaderCore,
    scope: &Scope,
    entry: &Arc<WorkspaceEntry>,
    request: RebuildRequest,
) -> CoreResult<u64> {
    let cwd = entry.canonical_cwd.clone();
    let graph = verified_binding_graph(scope)
        .ok_or_else(|| CoreError::Config("verified binding graph unavailable".to_owned()))?;
    let gate = trust_gate(scope);
    let mut last_error = CoreError::Cancelled;
    for _attempt in 0..WORKSPACE_BUILD_ATTEMPTS {
        // 1. Snapshot cached state without holding locks across awaits.
        let snapshot = {
            let data = lock(&entry.data);
            if data.retired {
                return Err(CoreError::Cancelled);
            }
            let published_gen = data.read.as_ref().and_then(|r| r.trust_generation());
            let published_present = data.read.is_some();
            let published_fallback = data.read.as_ref().is_some_and(|r| r.is_global_fallback());
            (
                data.revision,
                published_gen,
                published_present,
                published_fallback,
                [
                    data.files[0].document.clone(),
                    data.files[1].document.clone(),
                ],
                [data.files[0].bytes.clone(), data.files[1].bytes.clone()],
                [
                    data.files[0].own_saved_bytes.clone(),
                    data.files[1].own_saved_bytes.clone(),
                ],
                data.last_build.clone(),
            )
        };
        let (
            current_revision,
            published_gen,
            published_present,
            published_fallback,
            cached_docs,
            cached_bytes,
            own_saved,
            prior_build,
        ) = snapshot;

        // 2. Disk observation ONLY on initial load or permitted watcher rebuild. Root refresh,
        //    trust hints, Temp/extension changes and post-save rebuilds use accepted raw sources.
        let disk = if request.read_disk {
            read_project_files(&cwd, cached_docs.clone(), cached_bytes.clone()).await
        } else {
            DiskFileReads {
                documents: cached_docs.clone(),
                bytes: cached_bytes.clone(),
                accepted: [false; 2],
            }
        };

        // 3. Suppress a watcher-triggered rebuild only after confirming exact own-save bytes.
        if let Some(mask) = request.watched {
            if published_present && !published_fallback {
                let mut matched_mask = false;
                let mut suppressed = true;
                for index in 0..2 {
                    if mask[index] {
                        matched_mask = true;
                        match (&own_saved[index], disk.accepted[index], &disk.bytes[index]) {
                            (Some(saved), true, Some(bytes)) if bytes == saved => {}
                            _ => suppressed = false,
                        }
                    }
                    if disk.accepted[index] && disk.bytes[index] != cached_bytes[index] {
                        suppressed = false;
                    }
                    if !disk.accepted[index] && mask[index] {
                        suppressed = false;
                    }
                }
                if matched_mask && suppressed {
                    return Ok(current_revision);
                }
            }
        }

        // 4. Observe trust generation (zero I/O). On non-strict rebuild publish provisional
        //    fallback AFTER dropping revoked/unproven Temp under the lock. Strict explicit
        //    candidate mutations never publish fallback or touch the live read on failure.
        let observed_gen = gate.as_ref().map(|gate| gate.snapshot(&cwd).generation);
        let trust_changed = match (observed_gen, published_gen) {
            (Some(observed), Some(bound)) => observed != bound,
            (Some(_), None) => published_present,
            _ => false,
        };
        if trust_changed && published_present && !request.strict {
            publish_fallback_for_entry(entry.as_ref(), observed_gen.unwrap_or(0));
        }

        // 5. Load current trust grants and prune Temp by authoritative WTC revocation stamps
        //    (plus flat grants and FieldScope). Unproven continuity drops all project Temp.
        let trust = match gate.as_ref() {
            Some(gate) => gate.load(&cwd).await.ok(),
            None => None,
        };
        let dropped_temp = entry.prune_temp_for_trust(trust.as_ref(), Some(&graph));
        if dropped_temp {
            lock(&core.state).virtual_files.advance_epoch();
        }

        // 6. Assemble raw layers from post-prune accepted sources + candidate extension
        //    override, capturing exact Temp generations for the commit fence.
        let (mut raw, fenced_temp_generations) = entry.raw_layers_with_temp_generations()?;
        if request.read_disk {
            raw.shared_file = disk.documents[0].clone();
            raw.local_file = disk.documents[1].clone();
        }
        if let Some((file, extension)) = request.extension_override.as_ref() {
            let document = extension.merge()?.0;
            match file {
                ProjectFile::Shared => raw.shared_extension = document,
                ProjectFile::Local => raw.local_extension = document,
            }
        }

        // 7. Snapshot root global sources for this build.
        let root_inputs = {
            let state = lock(&core.state);
            let lower_sources = state.accepted_lower_sources.clone();
            (
                lower_sources,
                state.accepted_desired_path.clone(),
                state.accepted_path_source,
                state.extension_overrides.clone(),
                state.overlay.clone(),
            )
        };
        let (Some(lower_sources), selected_path, selected_path_source, global_overrides, global_overlay) =
            root_inputs
        else {
            last_error = CoreError::Config(
                "workspace rebuild requires initialized accepted root sources".to_owned(),
            );
            break;
        };

        let inputs = build::WorkspaceBuildInputs {
            lower_sources: &lower_sources,
            selected_path: selected_path.as_ref(),
            selected_path_source,
            extension_overrides: &global_overrides,
            global_overlay: &global_overlay,
            raw: &raw,
            graph: &graph,
            trust: trust.as_ref(),
            gate: gate.as_deref(),
            canonical_cwd: &cwd,
        };
        let version = manager.next_version();
        let trust_for_validate = match &trust {
            Some(snapshot) => snapshot.clone(),
            None => WorkspaceTrustSnapshot {
                generation: observed_gen.unwrap_or(0),
                permission_version: 0,
                permissions: BTreeSet::new(),
                revocation_generations: BTreeMap::new(),
                revocations_known: false,
            },
        };
        let prior_provenance = prior_build.as_ref().map(|build| build.provenance());

        // 8. Build and validate desired candidate. Explicit/strict candidates NEVER use
        //    last-good or untrusted substitution (`prior: None` also disables build-internal
        //    last-good). Non-strict rebuilds fall back to last-good per source/region and
        //    never advance the disk baseline on a substituted candidate.
        let attempt: CoreResult<(build::WorkspaceCandidateBuild, bool, bool)> = async {
            let built = core
                .build_workspace_candidate(&inputs, version, None)
                .await;
            let mut candidate = match built {
                Ok(candidate) => candidate,
                Err(error) => {
                    if !request.strict {
                        if let Some(prior) = prior_build.as_deref() {
                            if let Ok(mut last_good) = core
                                .build_last_good_workspace_candidate(&inputs, version, prior)
                                .await
                            {
                                if build::validate_workspace_candidate(
                                    scope,
                                    &graph,
                                    &mut last_good.merged_document,
                                    Some(prior.provenance()),
                                    &trust_for_validate,
                                )
                                .await
                                .is_ok()
                                {
                                    return Ok((last_good, true, false));
                                }
                            }
                        }
                    }
                    if !published_present && !request.strict {
                        let untrusted_inputs = build::WorkspaceBuildInputs {
                            lower_sources: inputs.lower_sources,
                            selected_path: inputs.selected_path,
                            selected_path_source: inputs.selected_path_source,
                            extension_overrides: inputs.extension_overrides,
                            global_overlay: inputs.global_overlay,
                            raw: inputs.raw,
                            graph: inputs.graph,
                            trust: None,
                            gate: None,
                            canonical_cwd: inputs.canonical_cwd,
                        };
                        let mut candidate = core
                            .build_workspace_candidate(&untrusted_inputs, version, None)
                            .await
                            .map_err(|_| error)?;
                        let _ = build::validate_workspace_candidate(
                            scope,
                            &graph,
                            &mut candidate.merged_document,
                            None,
                            &trust_for_validate,
                        )
                        .await;
                        return Ok((candidate, false, true));
                    }
                    return Err(error);
                }
            };
            if let Err(error) = build::validate_workspace_candidate(
                scope,
                &graph,
                &mut candidate.merged_document,
                prior_provenance,
                &trust_for_validate,
            )
            .await
            {
                if !request.strict {
                    if let Some(prior) = prior_build.as_deref() {
                        let mut last_good = core
                            .build_last_good_workspace_candidate(&inputs, version, prior)
                            .await?;
                        build::validate_workspace_candidate(
                            scope,
                            &graph,
                            &mut last_good.merged_document,
                            Some(prior.provenance()),
                            &trust_for_validate,
                        )
                        .await?;
                        return Ok((last_good, true, false));
                    }
                }
                return Err(error);
            }
            Ok((candidate, false, false))
        }
        .await;

        let (candidate, used_last_good, untrusted_initial) = match attempt {
            Ok(built) => built,
            Err(error) => {
                last_error = error;
                // Strict candidate failures NEVER publish fallback or mutate live state.
                if request.strict {
                    return Err(last_error);
                }
                // Re-check whether a trust change raced the failure; retry under new generation.
                let now_gen = gate.as_ref().map(|gate| gate.snapshot(&cwd).generation);
                if now_gen != observed_gen && now_gen.is_some() {
                    continue;
                }
                let mut data = lock(&entry.data);
                if !data.retired {
                    data.rebuild_pending = false;
                }
                return Err(last_error);
            }
        };

        // 9. Atomic fence + commit under ONE `data` lock: gate generation/revocations_known,
        //    Temp generations and admission stamps must all still match; no fallback or
        //    last-good read can overwrite a newer publication, and Temp drops invalidate
        //    pre-drop candidates (`accepted_temp_generation` / temp_generation fence).
        let now_trust = gate.as_ref().map(|gate| gate.snapshot(&cwd));
        let full_read = candidate.full_sourced_read();
        let candidate_trust_generation = candidate.trust_generation;
        let full_build = Arc::new(candidate);
        let revision = {
            let mut data = lock(&entry.data);
            if data.retired {
                return Err(CoreError::Cancelled);
            }
            let generation_ok = untrusted_initial
                || gate.is_none()
                || now_trust
                    .as_ref()
                    .is_some_and(|now| now.generation == candidate_trust_generation);
            let known_continuity = gate.is_none()
                || untrusted_initial
                || now_trust
                    .as_ref()
                    .is_some_and(|now| now.revocations_known && now.generation != 0);
            let stamps_current = now_trust.as_ref().map_or(true, |now| {
                data.temp_stamps.iter().all(|bucket| {
                    bucket.values().all(|entry_stamps| {
                        entry_stamps.iter().all(|(permission, admitted)| {
                            now.revocation_generations
                                .get(permission)
                                .copied()
                                .unwrap_or(0)
                                <= *admitted
                                && now.is_granted(permission)
                        })
                    })
                })
            });
            let fence_ok = generation_ok
                && known_continuity
                && data.temp_generation == fenced_temp_generations
                && stamps_current;
            if !fence_ok {
                drop(data);
                if request.strict {
                    return Err(CoreError::ConfigReloadRejected {
                        reason: crate::loader_diagnostic(
                            "workspace",
                            "candidate_fence_changed",
                            "reload the configuration value and retry",
                        ),
                    });
                }
                if let Some(now) = now_trust.as_ref() {
                    publish_fallback_for_entry(entry.as_ref(), now.generation);
                }
                last_error = CoreError::Config(
                    "workspace trust generation or Temp changed before publication".to_owned(),
                );
                continue;
            }
            for index in 0..2 {
                if request
                    .extension_override
                    .as_ref()
                    .is_some_and(|(target, _)| project_index(*target) == index)
                {
                    if let Some((_, extension)) = request.extension_override.as_ref() {
                        data.extensions[index] = extension.clone();
                        data.source_generation = data.source_generation.wrapping_add(1);
                    }
                }
            }
            if !used_last_good {
                for index in 0..2 {
                    if disk.accepted[index] {
                        data.files[index].document = disk.documents[index].clone();
                        data.files[index].bytes = disk.bytes[index].clone();
                        data.source_generation = data.source_generation.wrapping_add(1);
                    }
                }
            }
            // Any accepted publication can change higher-layer masking/provenance inputs.
            data.source_generation = data.source_generation.wrapping_add(1);
            data.revision = if data.published_once {
                data.revision.wrapping_add(1)
            } else {
                1
            };
            data.published_once = true;
            data.initialized = true;
            data.rebuild_pending = false;
            data.read = Some(full_read);
            data.published_build = Some(Arc::clone(&full_build));
            data.last_build = Some(full_build);
            let revision = data.revision;
            let _ = entry.revision_tx.send_replace(revision);
            revision
        };
        entry.ready_notify.notify_waiters();
        if request.watched.is_some() || request.extension_override.is_some() {
            lock(&core.state).virtual_files.advance_epoch();
        }
        return Ok(revision);
    }
    if !request.strict {
        if let Some(observed) = trust_gate(scope).map(|gate| gate.snapshot(&cwd).generation) {
            publish_fallback_for_entry(entry.as_ref(), observed);
        }
    }
    Err(last_error)
}

// ---------------------------------------------------------------------------
// Deterministic targeted project tests (`project_` prefix, CFG-ACC-44..49).
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ConfigLoaderExtension, Environment};
    use async_trait::async_trait;
    use rcode_config_contract::{
        ApplyTiming, BindingRegistry, Candidate, ConfigSourceLayer, DeclaredInputs,
        DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey,
        FieldNull, FieldPath, FieldScope, OwnerDeclaration, PartialSection, PersistenceSensitivity,
        SectionAbsent, SectionNull, SourceFlags, UnknownFields, WorkspaceProjectionSubscription,
    };
    use rcode_core::{
        ConfigResolutionContext, Engine, EngineBuilder, Extension, QuiescePhase,
    };
    use rcode_workspace_trust_contract::WorkspaceTrustGate;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use tokio::sync::Semaphore;

    fn theme_of(read: &SourcedConfigRead) -> Option<String> {
        read.snapshot()
            .document()
            .get("ui")
            .and_then(|value| value.get("theme"))
            .and_then(|value| value.as_str())
            .map(str::to_owned)
    }

    fn test_read(
        cwd: &Path,
        theme: Option<&str>,
        generation: u64,
        fallback: bool,
    ) -> Arc<SourcedConfigRead> {
        let mut document = ConfigDocument::new();
        if let Some(theme) = theme {
            document.insert(
                "ui".to_string(),
                serde_json::json!({ "theme": theme }),
            );
        }
        let snapshot = ConfigSnapshot::detached(document, 1, 0);
        Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
            scope: ConfigScope::Workspace {
                canonical_cwd: cwd.to_path_buf(),
            },
            snapshot: snapshot.clone(),
            global_layer: Some(snapshot),
            project_shared: None,
            project_local: None,
            aggregate_source: Disclosure::Known(SourceFlags::default()),
            field_sources: Vec::new(),
            trust_generation: Some(generation),
            global_fallback: fallback,
        }))
    }

    struct TestGate {
        snapshot: Mutex<WorkspaceTrustSnapshot>,
        block_next_load: AtomicBool,
        entered: Semaphore,
        release: Semaphore,
    }

    impl TestGate {
        fn new(permissions: &[&str]) -> Arc<Self> {
            Arc::new(Self {
                snapshot: Mutex::new(WorkspaceTrustSnapshot {
                    generation: 1,
                    permission_version: 1,
                    permissions: permissions.iter().map(|p| (*p).to_string()).collect(),
                    revocation_generations: BTreeMap::new(),
                    revocations_known: true,
                }),
                block_next_load: AtomicBool::new(false),
                entered: Semaphore::new(0),
                release: Semaphore::new(0),
            })
        }

        fn set(&self, snapshot: WorkspaceTrustSnapshot) {
            *lock(&self.snapshot) = snapshot;
        }

        fn block_next_load(&self) {
            self.block_next_load.store(true, AtomicOrdering::SeqCst);
        }

        async fn wait_entered(&self) {
            let permit = self.entered.acquire().await.expect("entered permit");
            permit.forget();
        }

        fn release_load(&self) {
            self.release.add_permits(1);
        }
    }

    impl WorkspaceTrustGate for TestGate {
        fn snapshot(&self, _w: &Path) -> WorkspaceTrustSnapshot {
            lock(&self.snapshot).clone()
        }

        fn load<'a>(
            &'a self,
            _w: &'a Path,
        ) -> rcode_workspace_trust_contract::WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot>
        {
            if self.block_next_load.swap(false, AtomicOrdering::SeqCst) {
                self.entered.add_permits(1);
                Box::pin(async move {
                    self.release.acquire().await.ok();
                    Ok(lock(&self.snapshot).clone())
                })
            } else {
                let snapshot = lock(&self.snapshot).clone();
                Box::pin(async move { Ok(snapshot) })
            }
        }
    }

    fn no_fact(
        _candidate: &Candidate<'_>,
        _inputs: &DeclaredInputs<'_>,
    ) -> CoreResult<Option<String>> {
        Ok(None)
    }

    fn register_test_owner(
        registry: &BindingRegistry,
        owner_name: &'static str,
        validate_id: &'static str,
        namespace: &'static str,
        fields: &[(&'static str, &'static str, &'static [&'static str], FieldScope)],
    ) -> CoreResult<()> {
        let mut declarations = Vec::new();
        let mut facts = Vec::new();
        for (field_name, fact_name, segments, scope_kind) in fields {
            let field_key = FieldKey::new(*field_name);
            let fact_key: FactKey<Option<String>> = FactKey::new(*fact_name);
            declarations.push(
                FieldDeclaration::new(
                    field_key,
                    FieldPath::new(*segments),
                    fact_key.id(),
                    None,
                    FieldAbsent::Optional,
                    FieldNull::TreatAsAbsent,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                )
                .with_scope(*scope_kind),
            );
            facts.push((field_key, fact_key));
        }
        let owner = registry.register_owner(OwnerDeclaration::new(
            owner_name,
            namespace,
            validate_id,
            SectionAbsent::Defaults,
            SectionNull::TreatAsAbsent,
            PartialSection::FillFieldDefaults,
            UnknownFields::Ignore,
            declarations,
        ));
        for (field_key, fact_key) in facts {
            owner.register_fact(FactDeclaration::new(
                fact_key,
                ConfigResolutionContext::new(None),
                [field_key],
                [],
                no_fact,
            ))?;
        }
        Ok(())
    }

    struct WorkspaceOwner {
        gate: Arc<TestGate>,
    }

    #[async_trait]
    impl Extension for WorkspaceOwner {
        fn name(&self) -> &str {
            "workspace_service_test_owner"
        }

        fn after(&self) -> &[&str] {
            &["config_loader"]
        }

        async fn init(&self, scope: &Scope) -> CoreResult<()> {
            let dyn_gate: Arc<dyn WorkspaceTrustGate> = self.gate.clone();
            scope.register_service::<dyn WorkspaceTrustGate>(dyn_gate)?;
            let registry = scope.require_service::<BindingRegistry>()?;
            register_test_owner(
                &registry,
                "workspace_service_test_ui",
                "workspace_service_test_ui.validate",
                "ui",
                &[
                    (
                        "ui_theme",
                        "ui_theme",
                        &["ui", "theme"],
                        FieldScope::Workspace,
                    ),
                    (
                        "ui_locked",
                        "ui_locked",
                        &["ui", "locked"],
                        FieldScope::Global,
                    ),
                ],
            )?;
            register_test_owner(
                &registry,
                "workspace_service_test_skills",
                "workspace_service_test_skills.validate",
                "skills",
                &[(
                    "skills_items",
                    "skills_items",
                    &["skills", "items"],
                    FieldScope::Workspace,
                )],
            )?;
            Ok(())
        }
    }

    struct MapEnv(BTreeMap<String, String>);

    impl Environment for MapEnv {
        fn get(&self, key: &str) -> Option<String> {
            self.0.get(key).cloned()
        }

        fn prefixed(&self, _prefix: &str) -> Vec<(String, String)> {
            Vec::new()
        }
    }

    struct TestHarness {
        _engine: Engine,
        scope: Scope,
        extension: Arc<ConfigLoaderExtension>,
        core: Arc<LoaderCore>,
        gate: Arc<TestGate>,
        workspace_a: PathBuf,
        root_dir: tempfile::TempDir,
    }

    impl TestHarness {
        fn reader(&self) -> Arc<dyn SourcedConfigReader> {
            self.scope
                .service::<dyn SourcedConfigReader>()
                .expect("registered sourced reader")
        }

        fn manager(&self) -> WorkspaceManager {
            lock(&self.core.state).workspace.clone()
        }
    }

    async fn workspace_harness(
        permissions: &[&str],
        project_shared_toml: Option<&str>,
    ) -> TestHarness {
        let root_dir = tempfile::tempdir().expect("tempdir");
        let config_path = root_dir.path().join("global.toml");
        std::fs::write(&config_path, "").expect("write global config");
        let workspace_a = root_dir.path().join("workspace_a");
        std::fs::create_dir_all(&workspace_a).expect("workspace dir");
        if let Some(toml) = project_shared_toml {
            let rcode_dir = workspace_a.join(".rcode");
            std::fs::create_dir_all(&rcode_dir).expect("project dir");
            std::fs::write(rcode_dir.join("config.toml"), toml).expect("project file");
        }
        let workspace_a = std::fs::canonicalize(&workspace_a).expect("canonical workspace");
        let mut env = BTreeMap::new();
        env.insert(
            "RCODE_CONFIG".to_string(),
            config_path.to_string_lossy().into_owned(),
        );
        let gate = TestGate::new(permissions);
        let core = Arc::new(LoaderCore::for_test(Arc::new(MapEnv(env)), None));
        let extension = Arc::new(ConfigLoaderExtension {
            core: Arc::clone(&core),
        });
        let loader_concrete = Arc::clone(&extension);
        let loader: Arc<dyn Extension> = loader_concrete;
        let owner: Arc<dyn Extension> = Arc::new(WorkspaceOwner {
            gate: Arc::clone(&gate),
        });
        let engine = EngineBuilder::new()
            .with_config_source_coordinator("config_loader")
            .with_initial_config(ConfigDocument::new())
            .register_arc(loader)
            .expect("register config loader")
            .register_arc(owner)
            .expect("register owner")
            .build()
            .expect("build engine");
        engine.init().await.expect("initialize test engine");
        let scope = engine.root_scope();
        TestHarness {
            _engine: engine,
            scope,
            extension,
            core,
            gate,
            workspace_a,
            root_dir,
        }
    }

    async fn wait_for_read(
        reader: &Arc<dyn SourcedConfigReader>,
        cwd: &Path,
        subscription: &mut WorkspaceProjectionSubscription,
        predicate: impl Fn(&SourcedConfigRead) -> bool,
    ) -> Arc<SourcedConfigRead> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(read) = reader.read(&ConfigScope::Workspace {
                canonical_cwd: cwd.to_path_buf(),
            }) {
                if predicate(&read) {
                    return read;
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "timed out waiting for workspace read");
            let _ = tokio::time::timeout(remaining, subscription.changed()).await;
        }
    }

    #[tokio::test]
    async fn project_workspace_manager_publication_subscription_and_retirement() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cwd = std::fs::canonicalize(dir.path()).expect("canonical tempdir");
        let scope = Scope::new_root(ConfigDocument::new());
        let gate = TestGate::new(&[]);
        scope
            .register_service::<dyn WorkspaceTrustGate>(gate.clone())
            .expect("register gate");
        let manager = WorkspaceManager::default();
        let entry = Arc::new(WorkspaceEntry::new(
            cwd.clone(),
            scope.clone(),
            Arc::downgrade(&manager.inner),
            Weak::new(),
            1,
        ));
        lock(&manager.inner.entries).insert(cwd.clone(), Arc::clone(&entry));

        let first = test_read(&cwd, Some("one"), 1, false);
        assert_eq!(
            entry.publish_pair(Arc::clone(&first), None, false),
            Some(1)
        );
        let entry_source = Arc::clone(&entry);
        let source: Arc<dyn WorkspaceProjectionSource> = entry_source;
        let mut subscription = WorkspaceProjectionSubscription::from_source(source);
        assert_eq!(subscription.current_revision(), 1);
        assert_eq!(subscription.changed().await, 1);
        let (revision, read) = subscription.snapshot_read();
        assert_eq!(revision, 1);
        assert!(Arc::ptr_eq(&read.expect("published read"), &first));

        let second = test_read(&cwd, Some("two"), 1, false);
        assert_eq!(
            entry.publish_pair(Arc::clone(&second), None, false),
            Some(2)
        );
        assert_eq!(subscription.changed().await, 2);
        let (revision, read) = subscription.snapshot_read();
        assert_eq!(revision, 2);
        assert!(Arc::ptr_eq(&read.expect("second read"), &second));

        // Trust generation mismatch without a cached global-only build never serves stale
        // project evidence.
        gate.set(WorkspaceTrustSnapshot {
            generation: 2,
            permission_version: 2,
            permissions: BTreeSet::new(),
            revocation_generations: BTreeMap::new(),
            revocations_known: true,
        });
        let (fenced_revision, fenced_read) = subscription.snapshot_read();
        assert_eq!(fenced_revision, 3);
        assert!(fenced_read.is_none());

        gate.set(WorkspaceTrustSnapshot {
            generation: 1,
            permission_version: 1,
            permissions: BTreeSet::new(),
            revocation_generations: BTreeMap::new(),
            revocations_known: true,
        });
        let third = test_read(&cwd, Some("three"), 1, false);
        assert_eq!(
            entry.publish_pair(Arc::clone(&third), None, false),
            Some(4)
        );
        assert_eq!(subscription.changed().await, 4);

        // Last-reference release publishes the terminal `(final_rev, None)` pair.
        entry.release_lease();
        let (terminal_revision, terminal_read) = subscription.snapshot_read();
        assert_eq!(terminal_revision, 5);
        assert!(terminal_read.is_none());
        assert_eq!(subscription.changed().await, 5);
        assert_eq!(subscription.changed().await, 5);
        assert!(manager.lookup(&cwd).is_none());
        assert!(manager.workspace_read(&cwd).is_none());
        assert!(lock(&manager.inner.entries).is_empty());

        // Re-acquiring after retirement creates a fresh projection identity starting at 1.
        let fresh_entry = Arc::new(WorkspaceEntry::new(
            cwd.clone(),
            scope.clone(),
            Arc::downgrade(&manager.inner),
            Weak::new(),
            1,
        ));
        lock(&manager.inner.entries).insert(cwd.clone(), Arc::clone(&fresh_entry));
        let fresh = test_read(&cwd, Some("fresh"), 1, false);
        assert_eq!(
            fresh_entry.publish_pair(Arc::clone(&fresh), None, false),
            Some(1)
        );
        assert!(!Arc::ptr_eq(&first, &fresh));
        assert!(manager.lookup(&cwd).is_some());
        fresh_entry.release_lease();
        assert!(manager.lookup(&cwd).is_none());
    }

    #[tokio::test]
    async fn project_workspace_lease_lifecycle_and_exact_isolation() {
        let h = workspace_harness(&["config.shared"], Some("[ui]\ntheme = \"shared\"\n")).await;
        lock(&h.core.state).settings.watch_enabled = false;
        let reader = h.reader();

        let lease_a1 = reader
            .acquire_workspace(&h.workspace_a)
            .await
            .expect("first lease");
        let read_a1 = lease_a1.read().expect("initial workspace read");
        assert!(!read_a1.is_global_fallback());
        assert_eq!(read_a1.trust_generation(), Some(1));
        assert_eq!(theme_of(&read_a1).as_deref(), Some("shared"));
        let shared_layer = read_a1
            .layer_snapshot(ConfigSourceLayer::ProjectShared)
            .expect("project shared layer snapshot");
        assert_eq!(
            shared_layer
                .document()
                .get("ui")
                .and_then(|value| value.get("theme"))
                .and_then(|value| value.as_str()),
            Some("shared")
        );

        let lease_a2 = reader
            .acquire_workspace(&h.workspace_a)
            .await
            .expect("second lease shares projection");
        assert!(Arc::ptr_eq(
            &lease_a1.read().expect("lease a1 read"),
            &lease_a2.read().expect("lease a2 read")
        ));
        assert_eq!(lease_a1.canonical_cwd(), h.workspace_a.as_path());

        let workspace_b = h.root_dir.path().join("workspace_b");
        std::fs::create_dir_all(&workspace_b).expect("workspace b");
        let workspace_b = std::fs::canonicalize(&workspace_b).expect("canonical b");
        let lease_b = reader
            .acquire_workspace(&workspace_b)
            .await
            .expect("independent workspace b");
        assert_eq!(theme_of(&lease_b.read().expect("read b")), None);
        assert!(!Arc::ptr_eq(
            &lease_a1.read().expect("a read"),
            &lease_b.read().expect("b read")
        ));

        let nested = h.workspace_a.join("nested");
        std::fs::create_dir_all(&nested).expect("nested dir");
        let nested = std::fs::canonicalize(&nested).expect("canonical nested");
        let lease_child = reader
            .acquire_workspace(&nested)
            .await
            .expect("child workspace lease");
        assert_eq!(
            theme_of(&lease_child.read().expect("child read")),
            None,
            "child directory never inherits parent projection"
        );

        let mut subscription = reader
            .subscribe_workspace(&h.workspace_a)
            .expect("active subscription");
        let initial = wait_for_read(&reader, &h.workspace_a, &mut subscription, |read| {
            theme_of(read).as_deref() == Some("shared")
        })
        .await;
        assert!(!initial.is_global_fallback());

        let root_version = h.scope.config_store().current().version();
        let root_snapshot = h.scope.config_store().current();
        let entry = h.manager().lookup(&h.workspace_a).expect("active entry");
        entry.update_temp(
            ProjectFile::Shared,
            &["ui".to_string(), "theme".to_string()],
            Some(toml::Value::String("temp".to_string())),
        );
        let before_temp = entry.publication_pair().0;
        let transaction = Arc::clone(&h.core.transaction).lock_owned().await;
        let revision = h
            .core
            .rebuild_workspace_locked(&h.workspace_a)
            .await
            .expect("gated rebuild");
        drop(transaction);
        assert!(revision > before_temp);
        assert_eq!(
            theme_of(&entry.published_read().expect("published read")).as_deref(),
            Some("temp")
        );
        wait_for_read(&reader, &h.workspace_a, &mut subscription, |read| {
            theme_of(read).as_deref() == Some("temp")
        })
        .await;
        assert_eq!(h.scope.config_store().current().version(), root_version);
        assert!(Arc::ptr_eq(&h.scope.config_store().current(), &root_snapshot));

        drop(lease_a1);
        assert!(reader
            .read(&ConfigScope::Workspace {
                canonical_cwd: h.workspace_a.clone(),
            })
            .is_some());
        drop(lease_a2);
        assert!(reader
            .read(&ConfigScope::Workspace {
                canonical_cwd: h.workspace_a.clone(),
            })
            .is_none());
        assert!(reader.subscribe_workspace(&h.workspace_a).is_none());
        let (terminal_revision, terminal_read) = subscription.snapshot_read();
        assert!(terminal_read.is_none());
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), subscription.changed())
                .await
                .expect("terminal release notification"),
            terminal_revision
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), subscription.changed())
                .await
                .expect("terminal catch-up"),
            terminal_revision
        );

        let reacquired = reader
            .acquire_workspace(&h.workspace_a)
            .await
            .expect("re-acquired lease");
        let reacquired_read = reacquired.read().expect("reacquired read");
        assert_eq!(
            theme_of(&reacquired_read).as_deref(),
            Some("shared"),
            "unsaved project Temp is discarded on teardown and not restored"
        );
        assert!(!reacquired_read.is_global_fallback());
        let fresh_subscription = reader
            .subscribe_workspace(&h.workspace_a)
            .expect("fresh subscription");
        assert!(fresh_subscription.current_revision() >= 1);
        drop(reacquired);
        drop(lease_b);
        drop(lease_child);
    }

    #[tokio::test]
    async fn project_workspace_revocation_fallback_and_regrant() {
        let h = workspace_harness(&["config.shared"], Some("[ui]\ntheme = \"shared\"\n")).await;
        let reader = h.reader();
        let lease = reader
            .acquire_workspace(&h.workspace_a)
            .await
            .expect("lease");
        let entry = h.manager().lookup(&h.workspace_a).expect("active entry");
        entry.update_temp(
            ProjectFile::Shared,
            &["ui".to_string(), "theme".to_string()],
            Some(toml::Value::String("temp".to_string())),
        );
        let transaction = Arc::clone(&h.core.transaction).lock_owned().await;
        let temp_revision = h
            .core
            .rebuild_workspace_locked(&h.workspace_a)
            .await
            .expect("temp publish");
        drop(transaction);
        assert!(temp_revision > 1);
        assert_eq!(
            theme_of(&entry.published_read().expect("temp read")).as_deref(),
            Some("temp")
        );
        let mut subscription = reader
            .subscribe_workspace(&h.workspace_a)
            .expect("subscription");
        wait_for_read(&reader, &h.workspace_a, &mut subscription, |read| {
            theme_of(read).as_deref() == Some("temp")
        })
        .await;

        // Revocation with a blocked rebuild: read fences to provisional fallback immediately.
        h.gate.set(WorkspaceTrustSnapshot {
            generation: 2,
            permission_version: 2,
            permissions: BTreeSet::new(),
            revocation_generations: BTreeMap::from([("config.shared".to_string(), 2)]),
            revocations_known: true,
        });
        h.gate.block_next_load();
        let fallback = reader
            .read(&ConfigScope::Workspace {
                canonical_cwd: h.workspace_a.clone(),
            })
            .expect("provisional fallback read");
        assert!(fallback.is_global_fallback());
        assert_eq!(fallback.trust_generation(), Some(2));
        assert!(fallback
            .layer_snapshot(ConfigSourceLayer::ProjectShared)
            .is_none());
        assert_eq!(theme_of(&fallback), None);
        let (pending_revision, pending_read) =
            h.manager().workspace_read(&h.workspace_a).expect("pending pair");
        assert!(pending_read.is_global_fallback());

        tokio::time::timeout(Duration::from_secs(2), h.gate.wait_entered())
            .await
            .expect("scheduled rebuild reached gate.load");
        let (still_revision, still_read) =
            h.manager().workspace_read(&h.workspace_a).expect("still pending");
        assert_eq!(still_revision, pending_revision);
        assert!(still_read.is_global_fallback());

        h.gate.release_load();
        let committed = wait_for_read(&reader, &h.workspace_a, &mut subscription, |read| {
            !read.is_global_fallback()
        })
        .await;
        assert_eq!(committed.trust_generation(), Some(2));
        assert!(committed
            .layer_snapshot(ConfigSourceLayer::ProjectShared)
            .is_none());
        assert_eq!(theme_of(&committed), None);
        assert!(
            entry.temp_snapshot(ProjectFile::Shared).0.is_empty(),
            "revoked-gated project Temp entries are dropped"
        );

        // Re-grant via trust hint: file layer returns, revoked Temp entries never revive.
        h.gate.set(WorkspaceTrustSnapshot {
            generation: 3,
            permission_version: 3,
            permissions: BTreeSet::from(["config.shared".to_string()]),
            revocation_generations: BTreeMap::from([("config.shared".to_string(), 2)]),
            revocations_known: true,
        });
        h.scope
            .event_bus()
            .publish(
                &trust_topics::WORKSPACE_TRUST_CHANGED,
                &h.scope,
                "test",
                None,
                WorkspaceTrustChangedEvent {
                    workspace: h.workspace_a.to_string_lossy().into_owned(),
                    generation: 3,
                    permission_version: 3,
                },
            )
            .await
            .expect("publish trust hint");
        let regranted = wait_for_read(&reader, &h.workspace_a, &mut subscription, |read| {
            !read.is_global_fallback() && read.trust_generation() == Some(3)
        })
        .await;
        assert_eq!(theme_of(&regranted).as_deref(), Some("shared"));
        assert!(entry.temp_snapshot(ProjectFile::Shared).0.is_empty());

        // File-only watcher edit publishes a new revision without any trust hint.
        let project_path = files::project_file_path(&h.workspace_a, ProjectFile::Shared);
        std::fs::write(&project_path, "[ui]\ntheme = \"watched\"\n").expect("write watched file");
        let watched = wait_for_read(&reader, &h.workspace_a, &mut subscription, |read| {
            theme_of(read).as_deref() == Some("watched")
        })
        .await;
        assert_eq!(watched.trust_generation(), Some(3));

        // StopIngress quiescence retires the projection via terminal release and blocks acquire.
        h.extension
            .quiesce(&h.scope, QuiescePhase::StopIngress)
            .await
            .expect("stop ingress");
        let (final_revision, final_read) = subscription.snapshot_read();
        assert!(final_read.is_none());
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), subscription.changed())
                .await
                .expect("terminal wake"),
            final_revision
        );
        assert!(reader
            .read(&ConfigScope::Workspace {
                canonical_cwd: h.workspace_a.clone(),
            })
            .is_none());
        assert!(reader.acquire_workspace(&h.workspace_a).await.is_none());
        tokio::time::timeout(
            Duration::from_secs(2),
            h.extension.quiesce(&h.scope, QuiescePhase::DrainObservers),
        )
        .await
        .expect("drain observers completes")
        .expect("drain observers ok");
        drop(lease);
    }

    fn test_stamp_graph() -> rcode_config_contract::BindingGraph {
        let registry = BindingRegistry::new();
        register_test_owner(
            &registry,
            "gate3_stamp_ui",
            "gate3_stamp_ui.validate",
            "ui",
            &[("ui_theme", "ui_theme", &["ui", "theme"], FieldScope::Workspace)],
        )
        .expect("register ui owner");
        register_test_owner(
            &registry,
            "gate3_stamp_skills",
            "gate3_stamp_skills.validate",
            "skills",
            &[(
                "skills_items",
                "skills_items",
                &["skills", "items"],
                FieldScope::Workspace,
            )],
        )
        .expect("register skills owner");
        registry.verify().ok().expect("verified binding graph")
    }

    #[tokio::test]
    async fn gate3_temp_stamp_revocation_preserves_unrelated_and_drops_unknown_continuity() {
        use super::super::{temp_admission_stamps_for_map, TempAdmissionStamps};

        let dir = tempfile::tempdir().expect("tempdir");
        let cwd = std::fs::canonicalize(dir.path()).expect("canonical cwd");
        let scope = Scope::new_root(ConfigDocument::new());
        let baseline = WorkspaceTrustSnapshot {
            generation: 1,
            permission_version: 1,
            permissions: BTreeSet::from([
                "config.shared".to_string(),
                "config.shared.skills".to_string(),
            ]),
            revocation_generations: BTreeMap::new(),
            revocations_known: true,
        };
        let gate = TestGate::new(&[]);
        gate.set(baseline.clone());
        scope
            .register_service::<dyn WorkspaceTrustGate>(gate.clone())
            .expect("register gate");
        let manager = WorkspaceManager::default();
        let entry = WorkspaceEntry::new(
            cwd,
            scope,
            Arc::downgrade(&manager.inner),
            Weak::new(),
            1,
        );
        let ordinary = vec!["ui".to_string(), "theme".to_string()];
        let skills = vec![
            "skills".to_string(),
            "items".to_string(),
            "demo".to_string(),
        ];
        let map = BTreeMap::from([
            (ordinary.clone(), toml::Value::String("draft".to_string())),
            (skills.clone(), toml::Value::Integer(7)),
        ]);
        entry.replace_temp(ProjectFile::Shared, map.clone());
        let expected_stamps: TempAdmissionStamps =
            temp_admission_stamps_for_map(&map, ProjectFile::Shared, &baseline);
        assert_eq!(entry.temp_stamps(ProjectFile::Shared), expected_stamps);

        // Lost-hint revoke -> re-grant BEFORE load: permissions are both granted again, but
        // only `config.shared` advanced its revocation stamp, so ONLY its draft is dropped.
        let regranted = WorkspaceTrustSnapshot {
            generation: 3,
            permission_version: 3,
            permissions: BTreeSet::from([
                "config.shared".to_string(),
                "config.shared.skills".to_string(),
            ]),
            revocation_generations: BTreeMap::from([("config.shared".to_string(), 2)]),
            revocations_known: true,
        };
        let graph = test_stamp_graph();
        assert!(entry.prune_temp_for_trust(Some(&regranted), Some(&graph)));
        let (remaining, generation) = entry.temp_snapshot(ProjectFile::Shared);
        assert!(!remaining.contains_key(&ordinary));
        assert_eq!(remaining.get(&skills), Some(&toml::Value::Integer(7)));
        assert_eq!(generation, 2);

        // Unproven continuity (`revocations_known = false`) fails closed for ALL Temp even
        // when current permission membership is still granted.
        let unknown = WorkspaceTrustSnapshot {
            generation: 4,
            permission_version: 4,
            permissions: regranted.permissions.clone(),
            revocation_generations: regranted.revocation_generations.clone(),
            revocations_known: false,
        };
        assert!(entry.prune_temp_for_trust(Some(&unknown), Some(&graph)));
        assert!(entry.temp_snapshot(ProjectFile::Shared).0.is_empty());
    }

    #[tokio::test]
    async fn gate3_private_candidate_rejection_keeps_prior_read_temp_and_source_generation() {
        let h = workspace_harness(&["config.shared"], Some("[ui]\ntheme = \"shared\"\n")).await;
        lock(&h.core.state).settings.watch_enabled = false;
        let lease = h
            .reader()
            .acquire_workspace(&h.workspace_a)
            .await
            .expect("lease");
        let entry = h.manager().lookup(&h.workspace_a).expect("active entry");
        let published = entry.vfs_publication(ProjectFile::Shared).expect("publication");

        let mut next_map = BTreeMap::new();
        next_map.insert(
            vec!["ui".to_string(), "theme".to_string()],
            toml::Value::String("candidate".to_string()),
        );
        let trust = h.gate.snapshot(&h.workspace_a);
        let stamps = super::super::temp_admission_stamps_for_map(
            &next_map,
            ProjectFile::Shared,
            &trust,
        );
        let updates = vec![(ProjectFile::Shared, next_map.clone(), stamps)];
        let source_before = entry.masking_source_generation();

        // Stale Temp generation and stale revision both reject with ZERO mutation.
        assert!(entry
            .commit_private_candidate(
                published.read.clone(),
                published.build.clone(),
                &updates,
                &[(ProjectFile::Shared, published.temp_generation + 1)],
                published.revision,
                1,
            )
            .is_none());
        assert!(entry
            .commit_private_candidate(
                published.read.clone(),
                published.build.clone(),
                &updates,
                &[(ProjectFile::Shared, published.temp_generation)],
                published.revision + 1,
                1,
            )
            .is_none());
        assert_eq!(entry.publication_pair().0, published.revision);
        assert!(entry.temp_snapshot(ProjectFile::Shared).0.is_empty());
        assert_eq!(entry.masking_source_generation(), source_before);

        // Matching fence commits Temp, read, revision and publication build together.
        let candidate_read = test_read(&h.workspace_a, Some("candidate"), 1, false);
        let committed_rev = entry
            .commit_private_candidate(
                candidate_read.clone(),
                published.build.clone(),
                &updates,
                &[(ProjectFile::Shared, published.temp_generation)],
                published.revision,
                1,
            )
            .expect("accepted candidate commit");
        assert!(committed_rev > published.revision);
        assert!(Arc::ptr_eq(
            &entry.published_read().expect("published read"),
            &candidate_read
        ));
        assert_eq!(
            entry.temp_snapshot(ProjectFile::Shared).0.get(&vec!["ui".to_string(), "theme".to_string()]),
            Some(&toml::Value::String("candidate".to_string()))
        );
        let after = entry.vfs_publication(ProjectFile::Shared).expect("new vfs publication");
        assert_eq!(after.revision, committed_rev);
        assert_eq!(after.temp_generation, published.temp_generation + 1);
        drop(lease);
    }

    #[tokio::test]
    async fn gate3_non_watcher_rebuild_never_rereads_disk_and_last_good_keeps_baseline() {
        let h = workspace_harness(&["config.shared"], Some("[ui]\ntheme = \"shared\"\n")).await;
        lock(&h.core.state).settings.watch_enabled = false;
        let lease = h
            .reader()
            .acquire_workspace(&h.workspace_a)
            .await
            .expect("lease");
        let entry = h.manager().lookup(&h.workspace_a).expect("active entry");
        let initial_bytes = entry.project_file_accepted_bytes(ProjectFile::Shared);
        let project_path = files::project_file_path(&h.workspace_a, ProjectFile::Shared);

        // External edit while watch_enabled=false is invisible to non-watcher rebuilds.
        std::fs::write(&project_path, "[ui]\ntheme = \"external\"\n").expect("write external");
        h.core
            .rebuild_workspace_projection(&h.workspace_a)
            .await
            .expect("root refresh rebuild");
        assert_eq!(
            theme_of(&entry.published_read().expect("read after refresh")).as_deref(),
            Some("shared")
        );
        {
            let _transaction = Arc::clone(&h.core.transaction).lock_owned().await;
            h.core
                .rebuild_workspace_locked(&h.workspace_a)
                .await
                .expect("locked rebuild");
        }
        assert_eq!(
            theme_of(&entry.published_read().expect("read after locked")).as_deref(),
            Some("shared")
        );
        assert_eq!(
            entry.project_file_accepted_bytes(ProjectFile::Shared),
            initial_bytes
        );

        // Explicit watch entrypoint still refuses disk observation while watch is disabled.
        h.core
            .rebuild_workspace_from_watch(&h.workspace_a, [true, false])
            .await
            .expect("disabled watch rebuild");
        assert_eq!(
            theme_of(&entry.published_read().expect("read after disabled watch")).as_deref(),
            Some("shared")
        );

        // Permitted watcher observation ingests external bytes and advances the baseline;
        // a subsequent malformed-TOML observation retains last-good raw source AND baseline.
        lock(&h.core.state).settings.watch_enabled = true;
        h.core
            .rebuild_workspace_from_watch(&h.workspace_a, [true, false])
            .await
            .expect("enabled watch rebuild");
        assert_eq!(
            theme_of(&entry.published_read().expect("watched external")).as_deref(),
            Some("external")
        );
        let external_bytes = entry.project_file_accepted_bytes(ProjectFile::Shared);
        assert_ne!(external_bytes, initial_bytes);

        std::fs::write(&project_path, "[ui\ntheme = \"broken\"\n").expect("write malformed");
        h.core
            .rebuild_workspace_from_watch(&h.workspace_a, [true, false])
            .await
            .expect("malformed watch rebuild keeps last-good");
        assert_eq!(
            theme_of(&entry.published_read().expect("last-good read")).as_deref(),
            Some("external")
        );
        assert_eq!(
            entry.project_file_accepted_bytes(ProjectFile::Shared),
            external_bytes,
            "rejected file observation never advances the accepted byte baseline"
        );
        drop(lease);
    }

    #[tokio::test]
    async fn gate3_vfs_publication_cutoff_and_instance_identity_follow_accepted_cell() {
        let h = workspace_harness(&["config.shared"], Some("[ui]\ntheme = \"shared\"\n")).await;
        lock(&h.core.state).settings.watch_enabled = false;
        let reader = h.reader();
        let lease = reader
            .acquire_workspace(&h.workspace_a)
            .await
            .expect("lease");
        let entry = h.manager().lookup(&h.workspace_a).expect("active entry");
        let publication = entry
            .vfs_publication(ProjectFile::Shared)
            .expect("non-fallback publication");
        assert_eq!(publication.trust_generation, Some(1));
        assert_eq!(publication.revision, entry.publication_pair().0);
        let cutoff_snapshot = publication
            .build
            .project_cutoff(ProjectFile::Shared)
            .cutoff_snapshot(publication.revision);
        assert_eq!(cutoff_snapshot.version(), publication.revision);
        assert_eq!(
            cutoff_snapshot
                .document()
                .get("ui")
                .and_then(|value| value.get("theme"))
                .and_then(|value| value.as_str()),
            Some("shared")
        );

        // Trust change fences to fallback on read; cutoff publication is never served from
        // a fallback cell.
        h.gate.set(WorkspaceTrustSnapshot {
            generation: 2,
            permission_version: 2,
            permissions: BTreeSet::new(),
            revocation_generations: BTreeMap::from([("config.shared".to_string(), 2)]),
            revocations_known: true,
        });
        let fenced = reader
            .read(&ConfigScope::Workspace {
                canonical_cwd: h.workspace_a.clone(),
            })
            .expect("fallback read");
        assert!(fenced.is_global_fallback());
        assert!(entry.vfs_publication(ProjectFile::Shared).is_none());

        let old_instance = entry.instance_id;
        drop(lease);
        assert!(entry.is_retired());
        assert!(entry.vfs_publication(ProjectFile::Shared).is_none());
        let fresh = WorkspaceEntry::new(
            h.workspace_a.clone(),
            h.scope.clone(),
            Arc::downgrade(&h.manager().inner),
            Arc::downgrade(&h.core),
            1,
        );
        assert_ne!(fresh.instance_id, old_instance);
    }
}
