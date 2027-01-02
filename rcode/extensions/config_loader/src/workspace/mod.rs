//! Per-workspace isolated configuration projections (`CFG-API-13`, `CQC-API-05`).

pub(crate) mod build;
pub(crate) mod editor;
pub(crate) mod files;
pub(crate) mod overlay;
mod service;

use crate::{lock, LoaderCore};
use rcode_config_contract::{
    FieldScope, ProjectFile, SourcedConfigRead, WorkspaceProjectionLease,
    WorkspaceProjectionSource,
};
use rcode_core::{ConfigDocument, ConfigPath, CoreResult};
use rcode_workspace_trust_contract::{WorkspaceTrustGate, WorkspaceTrustSnapshot};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;

pub(crate) use service::WorkspaceReaderService;
pub(crate) use service::start_workspace_runtime;

/// Raw per-leaf project `Temp` overlay map, matching root `LoaderState.overlay` (`CFG-API-09`).
pub(crate) type ProjectTempMap = BTreeMap<Vec<String>, toml::Value>;

/// Per-path governing-permission admission stamps (`CFG-API-13`, `WTC-API-01`).
pub(crate) type TempAdmissionStamps = BTreeMap<Vec<String>, BTreeMap<String, u64>>;

pub(crate) fn temp_admission_stamps_for_map(
    map: &ProjectTempMap,
    file: ProjectFile,
    trust: &WorkspaceTrustSnapshot,
) -> TempAdmissionStamps {
    let mut out = TempAdmissionStamps::new();
    for path in map.keys() {
        if let Some(region) = build::region_for_path(path) {
            let permission = build::region_permission(file, region);
            let stamp = trust.revocation_generations.get(permission).copied().unwrap_or(0);
            out.insert(path.clone(), BTreeMap::from([(permission.to_string(), stamp)]));
        }
    }
    out
}

pub(crate) fn project_index(file: ProjectFile) -> usize {
    match file {
        ProjectFile::Shared => 0,
        ProjectFile::Local => 1,
    }
}

pub(crate) fn temp_document(map: &ProjectTempMap) -> CoreResult<ConfigDocument> {
    crate::transaction::overlay_document(map)
}

pub(crate) fn trust_gate(scope: &rcode_core::Scope) -> Option<Arc<dyn WorkspaceTrustGate>> {
    scope.service::<dyn WorkspaceTrustGate>()
}

pub(crate) fn verified_binding_graph(
    scope: &rcode_core::Scope,
) -> Option<rcode_config_contract::BindingGraph> {
    match scope.service::<rcode_config_contract::BindingRegistry>() {
        Some(registry) => registry.verify().ok(),
        None => rcode_config_contract::BindingRegistry::new().verify().ok(),
    }
}

/// Per-source accepted project file raw candidate and baseline bookkeeping.
#[derive(Default)]
pub(crate) struct AcceptedProjectFile {
    pub(crate) document: Option<ConfigDocument>,
    pub(crate) bytes: Option<Vec<u8>>,
    pub(crate) own_saved_bytes: Option<Vec<u8>>,
}



struct WorkspaceData {
    refs: usize,
    retired: bool,
    initialized: bool,
    published_once: bool,
    revision: u64,
    read: Option<Arc<SourcedConfigRead>>,
    rebuild_pending: bool,
    rebuild_scheduled: bool,
    temp: [ProjectTempMap; 2],
    temp_stamps: [TempAdmissionStamps; 2],
    temp_generation: [u64; 2],
    source_generation: u64,
    extensions: [crate::overrides::Overrides; 2],
    files: [AcceptedProjectFile; 2],
    last_build: Option<Arc<build::WorkspaceCandidateBuild>>,
    published_build: Option<Arc<build::WorkspaceCandidateBuild>>,
}

/// Atomic accepted-publication snapshot consumed by project VFS cutoff/CAS (`CFG-API-11`).
#[derive(Clone)]
pub(crate) struct WorkspaceVfsPublication {
    pub(crate) instance: usize,
    pub(crate) revision: u64,
    pub(crate) temp_generation: u64,
    pub(crate) trust_generation: Option<u64>,
    pub(crate) read: Arc<SourcedConfigRead>,
    pub(crate) build: Arc<build::WorkspaceCandidateBuild>,
}

static NEXT_WORKSPACE_INSTANCE: AtomicUsize = AtomicUsize::new(1);

/// One active per-workspace projection and its publication cell (`CQC-API-05`).
pub(crate) struct WorkspaceEntry {
    pub(crate) canonical_cwd: PathBuf,
    instance_id: usize,
    pub(crate) save_bookkeeping: editor::ProjectSaveBookkeeping,
    data: Mutex<WorkspaceData>,
    revision_tx: watch::Sender<u64>,
    ready_notify: Notify,
    registry: Weak<WorkspaceManagerInner>,
    scope: rcode_core::Scope,
    core: Mutex<Option<Weak<LoaderCore>>>,
    watch_enabled_tx: watch::Sender<bool>,
    watch_task: Mutex<Option<JoinHandle<()>>>,
}

impl WorkspaceEntry {
    fn new(
        canonical_cwd: PathBuf,
        scope: rcode_core::Scope,
        registry: Weak<WorkspaceManagerInner>,
        core: Weak<LoaderCore>,
        refs: usize,
    ) -> Self {
        let (revision_tx, _) = watch::channel(1u64);
        let (watch_enabled_tx, _) = watch::channel(true);
        Self {
            canonical_cwd,
            instance_id: NEXT_WORKSPACE_INSTANCE.fetch_add(1, Ordering::Relaxed),
            save_bookkeeping: Default::default(),
            data: Mutex::new(WorkspaceData {
                refs,
                retired: false,
                initialized: false,
                published_once: false,
                revision: 1,
                read: None,
                rebuild_pending: false,
                rebuild_scheduled: false,
                temp: [BTreeMap::new(), BTreeMap::new()],
                temp_stamps: [TempAdmissionStamps::new(), TempAdmissionStamps::new()],
                temp_generation: [0, 0],
                source_generation: 0,
                extensions: [Default::default(), Default::default()],
                files: [AcceptedProjectFile::default(), AcceptedProjectFile::default()],
                last_build: None,
                published_build: None,
            }),
            revision_tx,
            ready_notify: Notify::new(),
            registry,
            scope,
            core: Mutex::new(Some(core)),
            watch_enabled_tx,
            watch_task: Mutex::new(None),
        }
    }

    pub(crate) fn publication_pair(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
        let data = lock(&self.data);
        (data.revision, data.read.clone())
    }

    #[cfg(test)]
    pub(crate) fn published_read(&self) -> Option<Arc<SourcedConfigRead>> {
        lock(&self.data).read.clone()
    }

    pub(crate) fn temp_snapshot(&self, file: ProjectFile) -> (ProjectTempMap, u64) {
        let data = lock(&self.data);
        let index = project_index(file);
        (data.temp[index].clone(), data.temp_generation[index])
    }

    pub(crate) fn temp_stamps(&self, file: ProjectFile) -> TempAdmissionStamps {
        lock(&self.data).temp_stamps[project_index(file)].clone()
    }

    pub(crate) fn masking_source_generation(&self) -> u64 {
        lock(&self.data).source_generation
    }

    pub(crate) fn vfs_publication(&self, file: ProjectFile) -> Option<WorkspaceVfsPublication> {
        let data = lock(&self.data);
        if data.retired || !data.initialized {
            return None;
        }
        let read = data.read.clone()?;
        if read.is_global_fallback() {
            return None;
        }
        let build = data.published_build.clone()?;
        Some(WorkspaceVfsPublication {
            instance: self.instance_id,
            revision: data.revision,
            temp_generation: data.temp_generation[project_index(file)],
            trust_generation: read.trust_generation(),
            read,
            build,
        })
    }

    pub(crate) fn replace_temp(&self, file: ProjectFile, map: ProjectTempMap) -> u64 {
        let current_trust = trust_gate_for_entry(self)
            .map(|gate| gate.snapshot(&self.canonical_cwd));
        let stamps = current_trust
            .as_ref()
            .map(|trust| temp_admission_stamps_for_map(&map, file, trust))
            .unwrap_or_default();
        let mut data = lock(&self.data);
        let index = project_index(file);
        data.temp[index] = map;
        data.temp_stamps[index] = stamps;
        data.temp_generation[index] = data.temp_generation[index].wrapping_add(1);
        data.source_generation = data.source_generation.wrapping_add(1);
        data.temp_generation[index]
    }

    #[cfg(test)]
    pub(crate) fn update_temp(
        &self,
        file: ProjectFile,
        path: &[String],
        value: Option<toml::Value>,
    ) -> u64 {
        let current_trust = trust_gate_for_entry(self)
            .map(|gate| gate.snapshot(&self.canonical_cwd));
        let mut data = lock(&self.data);
        let index = project_index(file);
        match value {
            Some(value) => {
                data.temp[index].insert(path.to_vec(), value);
            }
            None => {
                data.temp[index].remove(path);
            }
        }
        data.temp_stamps[index] = current_trust
            .as_ref()
            .map(|trust| temp_admission_stamps_for_map(&data.temp[index], file, trust))
            .unwrap_or_default();
        data.temp_generation[index] = data.temp_generation[index].wrapping_add(1);
        data.source_generation = data.source_generation.wrapping_add(1);
        data.temp_generation[index]
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn commit_private_candidate(
        &self,
        read: Arc<SourcedConfigRead>,
        build: Arc<build::WorkspaceCandidateBuild>,
        updates: &[(ProjectFile, ProjectTempMap, TempAdmissionStamps)],
        expected_temp_generations: &[(ProjectFile, u64)],
        expected_revision: u64,
        expected_trust_generation: u64,
    ) -> Option<u64> {
        let mut data = lock(&self.data);
        if data.retired || data.revision != expected_revision {
            return None;
        }
        if let Some(gate) = trust_gate_for_entry(self) {
            let now = gate.snapshot(&self.canonical_cwd);
            if now.generation != expected_trust_generation
                || !now.revocations_known
                || now.generation == 0
            {
                return None;
            }
        }
        for (file, expected_generation) in expected_temp_generations {
            if data.temp_generation[project_index(*file)] != *expected_generation {
                return None;
            }
        }
        if read.trust_generation() != Some(expected_trust_generation) {
            return None;
        }
        for (file, map, stamps) in updates {
            let index = project_index(*file);
            data.temp[index] = map.clone();
            data.temp_stamps[index] = stamps.clone();
            data.temp_generation[index] = data.temp_generation[index].wrapping_add(1);
        }
        data.source_generation = data.source_generation.wrapping_add(1);
        data.revision = if data.published_once {
            data.revision.wrapping_add(1)
        } else {
            1
        };
        data.published_once = true;
        data.initialized = true;
        data.rebuild_pending = false;
        data.read = Some(read);
        data.published_build = Some(Arc::clone(&build));
        data.last_build = Some(build);
        let revision = data.revision;
        let _ = self.revision_tx.send_replace(revision);
        self.ready_notify.notify_waiters();
        Some(revision)
    }

    pub(crate) fn commit_saved_baseline(
        &self,
        file: ProjectFile,
        document: ConfigDocument,
        bytes: Vec<u8>,
        remaining_temp: ProjectTempMap,
        remaining_stamps: TempAdmissionStamps,
    ) {
        let mut data = lock(&self.data);
        let index = project_index(file);
        let slot = &mut data.files[index];
        slot.document = Some(document);
        slot.bytes = Some(bytes.clone());
        slot.own_saved_bytes = Some(bytes);
        if remaining_temp != data.temp[index] {
            let mut merged_stamps = remaining_stamps;
            for (path, value) in &remaining_temp {
                if data.temp[index].get(path) == Some(value) {
                    if let Some(old) = data.temp_stamps[index].get(path) {
                        merged_stamps.insert(path.clone(), old.clone());
                    }
                }
            }
            data.temp[index] = remaining_temp;
            data.temp_stamps[index] = merged_stamps;
            data.temp_generation[index] = data.temp_generation[index].wrapping_add(1);
        }
        data.source_generation = data.source_generation.wrapping_add(1);
    }

    pub(crate) fn prune_temp_for_trust(
        &self,
        trust: Option<&WorkspaceTrustSnapshot>,
        graph: Option<&rcode_config_contract::BindingGraph>,
    ) -> bool {
        prune_temp_locked(&mut lock(&self.data), trust, graph)
    }

    pub(crate) fn retain_continuation(self: &Arc<Self>) -> WorkspaceContinuation {
        lock(&self.data).refs += 1;
        WorkspaceContinuation {
            entry: Arc::downgrade(self),
        }
    }

    pub(crate) fn extension_overrides(
        &self,
        file: ProjectFile,
    ) -> crate::overrides::Overrides {
        lock(&self.data).extensions[project_index(file)].clone()
    }

    pub(crate) fn raw_layers_snapshot(
        &self,
    ) -> CoreResult<build::WorkspaceRawLayers> {
        self.raw_layers_with_temp_generations().map(|(raw, _)| raw)
    }

    /// Raw layers plus Temp generations read from one consistent `data` snapshot.
    pub(crate) fn raw_layers_with_temp_generations(
        &self,
    ) -> CoreResult<(build::WorkspaceRawLayers, [u64; 2])> {
        let data = lock(&self.data);
        let shared_extension = data.extensions[0].merge()?.0;
        let local_extension = data.extensions[1].merge()?.0;
        Ok((
            build::WorkspaceRawLayers {
                shared_file: data.files[0].document.clone(),
                shared_extension,
                local_file: data.files[1].document.clone(),
                local_extension,
                shared_temp: temp_document(&data.temp[0])?,
                local_temp: temp_document(&data.temp[1])?,
            },
            data.temp_generation,
        ))
    }

    pub(crate) fn project_file_accepted_bytes(&self, file: ProjectFile) -> Option<Vec<u8>> {
        lock(&self.data).files[project_index(file)].bytes.clone()
    }

    fn core(&self) -> Option<Arc<LoaderCore>> {
        lock(&self.core).as_ref().and_then(Weak::upgrade)
    }

    fn is_retired(&self) -> bool {
        lock(&self.data).retired
    }

    fn publish_pair(
        &self,
        read: Arc<SourcedConfigRead>,
        fallback_build: Option<Arc<build::WorkspaceCandidateBuild>>,
        rebuild_pending: bool,
    ) -> Option<u64> {
        let revision = {
            let mut data = lock(&self.data);
            if data.retired {
                return None;
            }
            data.revision = if data.published_once {
                data.revision.wrapping_add(1)
            } else {
                1
            };
            data.published_once = true;
            data.initialized = true;
            data.rebuild_pending = rebuild_pending;
            data.read = Some(read);
            data.published_build = None;
            if fallback_build.is_some() {
                data.last_build = fallback_build;
            }
            let revision = data.revision;
            // Linearized under the same lock as the cell swap: an older revision can
            // never overwrite a newer value in the level-triggered watch channel.
            let _ = self.revision_tx.send_replace(revision);
            revision
        };
        self.ready_notify.notify_waiters();
        Some(revision)
    }

    /// Zero-I/O fenced read: stale project generations are never returned (`CQC-API-05`).
    fn read_fenced(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
        let graph = verified_binding_graph(&self.scope);
        let mut spawn_rebuild = false;
        let result = {
            let mut data = lock(&self.data);
            if data.retired {
                return (data.revision, None);
            }
            // Sample the gate inside the publication lock so a stale sample never
            // overwrites a newer concurrent full publication.
            let current_trust = trust_gate_for_entry(self)
                .map(|gate| gate.snapshot(&self.canonical_cwd));
            let observed_gen = current_trust.as_ref().map(|trust| trust.generation);
            let mismatch = match (observed_gen, data.read.as_ref().and_then(|r| r.trust_generation())) {
                (Some(observed), Some(bound)) => observed != bound,
                _ => false,
            };
            let mut changed = false;
            if mismatch {
                // Drop revoked/unproven Temp before publishing or serving any fallback.
                prune_temp_locked(&mut data, current_trust.as_ref(), graph.as_ref());
                if let Some(last_build) = data.last_build.clone() {
                    let fallback = last_build.fallback_sourced_read(observed_gen.unwrap_or(0));
                    data.revision = data.revision.wrapping_add(1);
                    data.published_once = true;
                    data.initialized = true;
                    data.rebuild_pending = true;
                    data.read = Some(fallback);
                    data.published_build = None;
                    changed = true;
                } else if !data.read.as_ref().is_some_and(|r| r.is_global_fallback()) {
                    // Without a cached global-only build, never serve stale project evidence.
                    data.read = None;
                    data.published_build = None;
                    data.revision = data.revision.wrapping_add(1);
                    data.rebuild_pending = true;
                    changed = true;
                }
                if changed && !data.rebuild_scheduled {
                    data.rebuild_scheduled = true;
                    spawn_rebuild = true;
                }
            }
            if changed {
                let _ = self.revision_tx.send_replace(data.revision);
                self.ready_notify.notify_waiters();
            }
            (data.revision, data.read.clone())
        };
        if spawn_rebuild {
            self.spawn_scheduled_rebuild();
        }
        result
    }

    fn spawn_scheduled_rebuild(&self) {
        let (Some(core), Some(registry)) = (self.core(), self.registry.upgrade()) else {
            self.finish_scheduled_rebuild();
            return;
        };
        let entry = {
            let entries = lock(&registry.entries);
            entries
                .get(&self.canonical_cwd)
                .filter(|candidate| std::ptr::eq(candidate.as_ref(), self))
                .cloned()
        };
        let Some(entry) = entry else {
            self.finish_scheduled_rebuild();
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            self.finish_scheduled_rebuild();
            return;
        };
        runtime.spawn(async move {
            let _ = core.rebuild_workspace_projection(&entry.canonical_cwd).await;
            entry.finish_scheduled_rebuild();
        });
    }

    fn finish_scheduled_rebuild(&self) {
        lock(&self.data).rebuild_scheduled = false;
    }

    pub(crate) async fn wait_ready(&self) -> bool {
        loop {
            let notified = self.ready_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let data = lock(&self.data);
                if data.retired {
                    return false;
                }
                if data.initialized && data.read.is_some() {
                    return true;
                }
            }
            notified.await;
        }
    }
}

fn trust_gate_for_entry(entry: &WorkspaceEntry) -> Option<Arc<dyn WorkspaceTrustGate>> {
    trust_gate(&entry.scope)
}

impl WorkspaceProjectionSource for WorkspaceEntry {
    fn read(&self) -> Option<Arc<SourcedConfigRead>> {
        self.read_fenced().1
    }

    fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
        self.read_fenced()
    }

    fn current_revision(&self) -> u64 {
        lock(&self.data).revision
    }

    fn changed(&self) -> rcode_config_contract::WorkspaceRevisionFuture<'_> {
        let mut receiver = self.revision_tx.subscribe();
        Box::pin(async move {
            if receiver.changed().await.is_err() {
                return *receiver.borrow();
            }
            *receiver.borrow()
        })
    }

    fn release_lease(&self) {
        if let Some(registry) = self.registry.upgrade() {
            registry.release_ref(&self.canonical_cwd, Some(self));
        }
    }
}

/// RAII reference for an in-flight project draft/save continuation (`CFG-API-13`).
#[must_use]
pub(crate) struct WorkspaceContinuation {
    entry: Weak<WorkspaceEntry>,
}

impl Drop for WorkspaceContinuation {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.upgrade() {
            if let Some(registry) = entry.registry.upgrade() {
                registry.release_ref(&entry.canonical_cwd, Some(&entry));
            }
        }
    }
}

struct WorkspaceManagerInner {
    entries: Mutex<BTreeMap<PathBuf, Arc<WorkspaceEntry>>>,
    sealed: AtomicBool,
    next_version: AtomicU64,
    core: Mutex<Option<Weak<LoaderCore>>>,
    background: Mutex<Option<JoinHandle<()>>>,
    root_dirty: Notify,
    retired_tasks: Mutex<Vec<JoinHandle<()>>>,
}

/// Cheap cloneable manager stored at `LoaderState.workspace` (`CFG-API-13`).
pub(crate) struct WorkspaceManager {
    inner: Arc<WorkspaceManagerInner>,
}

impl Default for WorkspaceManager {
    fn default() -> Self {
        Self {
            inner: Arc::new(WorkspaceManagerInner {
                entries: Mutex::new(BTreeMap::new()),
                sealed: AtomicBool::new(false),
                next_version: AtomicU64::new(1),
                core: Mutex::new(None),
                background: Mutex::new(None),
                root_dirty: Notify::new(),
                retired_tasks: Mutex::new(Vec::new()),
            }),
        }
    }
}

impl Clone for WorkspaceManager {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl WorkspaceManagerInner {
    /// Caller holds `entries` lock and `entry.data` lock on entry. Linearizes terminal state.
    fn mark_retired_data(entry: &WorkspaceEntry, data: &mut WorkspaceData) -> u64 {
        data.retired = true;
        data.refs = 0;
        data.revision = if data.published_once {
            data.revision.wrapping_add(1)
        } else {
            1
        };
        data.published_once = true;
        data.initialized = false;
        data.rebuild_pending = false;
        data.read = None;
        data.temp = [BTreeMap::new(), BTreeMap::new()];
        data.temp_stamps = [TempAdmissionStamps::new(), TempAdmissionStamps::new()];
        data.temp_generation[0] = data.temp_generation[0].wrapping_add(1);
        data.temp_generation[1] = data.temp_generation[1].wrapping_add(1);
        data.source_generation = data.source_generation.wrapping_add(1);
        data.extensions = [Default::default(), Default::default()];
        data.files = [AcceptedProjectFile::default(), AcceptedProjectFile::default()];
        data.last_build = None;
        data.published_build = None;
        let revision = data.revision;
        let _ = entry.revision_tx.send_replace(revision);
        revision
    }

    /// Caller holds the `entries` lock (`entries` -> `entry.data` lock order).
    fn finish_retire_locked(
        &self,
        entries: &mut BTreeMap<PathBuf, Arc<WorkspaceEntry>>,
        canonical_cwd: &Path,
        entry: &Arc<WorkspaceEntry>,
        data: std::sync::MutexGuard<'_, WorkspaceData>,
    ) -> Vec<JoinHandle<()>> {
        drop(data);
        if entries
            .get(canonical_cwd)
            .is_some_and(|current| std::ptr::eq(current.as_ref(), entry.as_ref()))
        {
            entries.remove(canonical_cwd);
        }
        entry.ready_notify.notify_waiters();
        let mut handles = Vec::new();
        if let Some(task) = lock(&entry.watch_task).take() {
            task.abort();
            handles.push(task);
        }
        handles
    }

    fn release_ref(&self, canonical_cwd: &Path, target: Option<&WorkspaceEntry>) {
        // Lock order is always `entries` -> `entry.data`, and decrement-to-zero plus
        // `retired = true` plus map removal commit inside ONE critical section so a
        // concurrent acquire can never join a zero-ref entry before retirement.
        let mut entries = lock(&self.entries);
        let Some(entry) = entries.get(canonical_cwd).cloned() else {
            return;
        };
        if let Some(target) = target {
            if !std::ptr::eq(entry.as_ref(), target) {
                return;
            }
        }
        let mut data = lock(&entry.data);
        if data.retired {
            return;
        }
        data.refs = data.refs.saturating_sub(1);
        if data.refs != 0 {
            return;
        }
        Self::mark_retired_data(&entry, &mut data);
        let mut handles = self.finish_retire_locked(&mut entries, canonical_cwd, &entry, data);
        drop(entries);
        if !handles.is_empty() {
            lock(&self.retired_tasks).append(&mut handles);
        }
    }

    fn retire_one(&self, canonical_cwd: &Path, entry: &Arc<WorkspaceEntry>) {
        let mut entries = lock(&self.entries);
        let mut data = lock(&entry.data);
        if data.retired {
            return;
        }
        Self::mark_retired_data(entry, &mut data);
        let mut handles = self.finish_retire_locked(&mut entries, canonical_cwd, entry, data);
        drop(entries);
        if !handles.is_empty() {
            lock(&self.retired_tasks).append(&mut handles);
        }
    }

    fn active_entries(&self) -> Vec<Arc<WorkspaceEntry>> {
        let entries = lock(&self.entries);
        entries
            .values()
            .filter(|entry| {
                let data = lock(&entry.data);
                !data.retired && data.initialized
            })
            .cloned()
            .collect()
    }
}

impl WorkspaceManager {
    pub(crate) fn lookup(&self, canonical_cwd: &Path) -> Option<Arc<WorkspaceEntry>> {
        let entry = lock(&self.inner.entries).get(canonical_cwd).cloned()?;
        let usable = {
            let data = lock(&entry.data);
            !data.retired && data.initialized
        };
        if usable {
            Some(entry)
        } else {
            None
        }
    }

    fn active_entry(&self, canonical_cwd: &Path) -> Option<Arc<WorkspaceEntry>> {
        let entry = lock(&self.inner.entries).get(canonical_cwd).cloned()?;
        if lock(&entry.data).retired {
            None
        } else {
            Some(entry)
        }
    }

    pub(crate) fn read_active(&self, canonical_cwd: &Path) -> Option<Arc<SourcedConfigRead>> {
        let entry = self.lookup(canonical_cwd)?;
        entry.read_fenced().1
    }

    pub(crate) fn workspace_read(
        &self,
        canonical_cwd: &Path,
    ) -> Option<(u64, Arc<SourcedConfigRead>)> {
        let entry = self.lookup(canonical_cwd)?;
        let (revision, read) = entry.read_fenced();
        read.map(|read| (revision, read))
    }

    pub(crate) fn mark_root_dirty(&self) {
        self.inner.root_dirty.notify_one();
    }

    pub(crate) fn set_core(&self, core: &Arc<LoaderCore>) {
        *lock(&self.inner.core) = Some(Arc::downgrade(core));
    }

    pub(crate) fn is_sealed(&self) -> bool {
        self.inner.sealed.load(Ordering::SeqCst)
    }

    pub(crate) fn retire_all_and_seal(&self) -> Vec<JoinHandle<()>> {
        // Hold `entries` across the sealed flag publication and every retirement so
        // `acquire` (which checks `sealed` under the same lock) cannot insert after seal.
        let mut entries = lock(&self.inner.entries);
        self.inner.sealed.store(true, Ordering::SeqCst);
        let active: Vec<(PathBuf, Arc<WorkspaceEntry>)> = entries
            .iter()
            .map(|(key, entry)| (key.clone(), Arc::clone(entry)))
            .collect();
        let mut handles = Vec::new();
        for (key, entry) in active {
            let mut data = lock(&entry.data);
            if data.retired {
                continue;
            }
            WorkspaceManagerInner::mark_retired_data(&entry, &mut data);
            handles.extend(self.inner.finish_retire_locked(
                &mut entries,
                &key,
                &entry,
                data,
            ));
        }
        drop(entries);
        if let Some(background) = lock(&self.inner.background).take() {
            background.abort();
            handles.push(background);
        }
        handles
    }

    pub(crate) fn push_retired_handles(&self, mut handles: Vec<JoinHandle<()>>) {
        lock(&self.inner.retired_tasks).append(&mut handles);
    }

    pub(crate) async fn drain_retired_tasks(&self) {
        loop {
            let batch: Vec<JoinHandle<()>> = {
                let mut tasks = lock(&self.inner.retired_tasks);
                if tasks.is_empty() {
                    return;
                }
                std::mem::take(&mut *tasks)
            };
            for task in batch {
                let _ = task.await;
            }
        }
    }

    pub(crate) async fn acquire(
        &self,
        core: &Arc<LoaderCore>,
        canonical_cwd: &Path,
    ) -> Option<WorkspaceProjectionLease> {
        service::acquire_workspace(self, core, canonical_cwd).await
    }

    pub(crate) fn entry_for_rebuild(&self, canonical_cwd: &Path) -> Option<Arc<WorkspaceEntry>> {
        self.active_entry(canonical_cwd)
    }

    pub(crate) fn next_version(&self) -> u64 {
        self.inner.next_version.fetch_add(1, Ordering::Relaxed)
    }
}

fn prune_temp_locked(
    data: &mut crate::workspace::WorkspaceData,
    trust: Option<&WorkspaceTrustSnapshot>,
    graph: Option<&rcode_config_contract::BindingGraph>,
) -> bool {
    // Continuity is provable ONLY with an authoritative gate snapshot whose revocation
    // stamps are known (`WTC-API-01`). Otherwise ALL project Temp has unproven continuity.
    let proven = trust.is_some_and(|snapshot| snapshot.revocations_known && snapshot.generation != 0);
    let mut changed = false;
    for (index, file) in [(0, ProjectFile::Shared), (1, ProjectFile::Local)] {
        let before = data.temp[index].len();
        {
            let temp = &mut data.temp[index];
            let stamps = &mut data.temp_stamps[index];
            temp.retain(|path, _| {
                let (Some(trust), true, Some(graph)) = (trust, proven, graph) else {
                    return false;
                };
                if !temp_entry_authorized(path, file, trust, graph) {
                    return false;
                }
                let Some(region) = build::region_for_path(path) else {
                    return false;
                };
                let permission = build::region_permission(file, region);
                let admitted = stamps
                    .get(path)
                    .and_then(|entry_stamps| entry_stamps.get(permission))
                    .copied()
                    .unwrap_or(0);
                let now_stamp = trust
                    .revocation_generations
                    .get(permission)
                    .copied()
                    .unwrap_or(0);
                now_stamp <= admitted
            });
            stamps.retain(|path, _| temp.contains_key(path));
        }
        if data.temp[index].len() != before {
            data.temp_generation[index] = data.temp_generation[index].wrapping_add(1);
            data.source_generation = data.source_generation.wrapping_add(1);
            changed = true;
        }
    }
    changed
}

fn temp_entry_authorized(
    path: &[String],
    file: ProjectFile,
    trust: &WorkspaceTrustSnapshot,
    graph: &rcode_config_contract::BindingGraph,
) -> bool {
    let Some(region) = build::region_for_path(path) else {
        return false;
    };
    if !trust.is_granted(build::region_permission(file, region)) {
        return false;
    }
    match ConfigPath::new(path.iter().cloned()) {
        Ok(core_path) => {
            graph.enclosing_field_scope(&core_path) == Some(FieldScope::Workspace)
        }
        Err(_) => false,
    }
}
