//! DataStore `Local` grant persistence, per-workspace CAS/latch ordering, and the
//! read-only `WorkspaceTrustGate` implementation (`WTR-API-01`, `WTR-INV-02/03`).

use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    DataApplied, DataCommit, DataExpectation, DataMutationOutcome, DataNamespace, DataScope,
    DataStore,
};
use rcode_workspace_trust_contract::{
    builtin_permission_catalog, migrate_permissions, topics, PermissionCatalog,
    WorkspaceTrustChangedEvent, WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustRecord,
    WorkspaceTrustSnapshot, CURRENT_PERMISSIONS,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

pub(crate) const NAMESPACE: &str = "workspace_trust.permissions";
const DATA_KEY_PREFIX: &str = "ws-";
const MAX_CAS_ATTEMPTS: usize = 8;
const EVENT_SOURCE: &str = "workspace_trust";
const NONDURABLE_WARNING: &str =
    "workspace trust change durability is unconfirmed; revocation latches kept where unproven";

pub(crate) struct ListRow {
    pub path: String,
    pub permission_version: u64,
    pub status: &'static str,
    pub summary: String,
    pub permissions: BTreeSet<String>,
}

pub(crate) struct MutationOutcome {
    pub snapshot: WorkspaceTrustSnapshot,
    pub changed: bool,
    pub is_error: bool,
    pub durability_failed: bool,
    pub warning: Option<String>,
}

struct WsState {
    seq: u64,
    generation: u64,
    latches: BTreeSet<String>,
    cache: WorkspaceTrustSnapshot,
    master_off: bool,
    op_lock: Arc<tokio::sync::Mutex<()>>,
}

impl WsState {
    fn new(cur: u64) -> Self {
        Self {
            seq: 0,
            generation: 0,
            latches: BTreeSet::new(),
            cache: WorkspaceTrustSnapshot {
                generation: 0,
                permission_version: cur,
                permissions: BTreeSet::new(),
                revocation_generations: BTreeMap::new(),
                revocations_known: false,
            },
            master_off: false,
            op_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }
}

#[derive(Default)]
struct StoreMemory {
    states: HashMap<PathBuf, WsState>,
    observed_master: Option<bool>,
}

struct Publish {
    snapshot: WorkspaceTrustSnapshot,
    changed: bool,
    generation_bumped: bool,
}

fn publish_locked(
    st: &mut WsState,
    mut committed: BTreeSet<String>,
    cur: u64,
    force_bump: bool,
    stamp_lost: bool,
) -> Publish {
    for latched in &st.latches {
        committed.remove(latched);
    }
    if st.master_off {
        committed.clear();
    }
    let changed = st.cache.permissions != committed;
    let bump = st.cache.generation == 0 || changed || force_bump;
    if bump {
        st.generation = st.generation.saturating_add(1).max(1);
    }
    let lost: Vec<String> = if stamp_lost {
        st.cache
            .permissions
            .difference(&committed)
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    st.cache.generation = st.generation;
    st.cache.permission_version = cur;
    st.cache.permissions = committed;
    let generation = st.generation;
    for id in lost {
        st.cache
            .revocation_generations
            .entry(id)
            .and_modify(|stamp| *stamp = (*stamp).max(generation))
            .or_insert(generation);
    }
    Publish {
        snapshot: st.cache.clone(),
        changed,
        generation_bumped: bump,
    }
}

/// Records the master-off denial epoch once per disabled period on `st`.
fn apply_master_off_locked(st: &mut WsState, cur: u64) -> bool {
    if st.master_off {
        st.cache.permissions.clear();
        return false;
    }
    st.master_off = true;
    st.generation = st.generation.saturating_add(1).max(1);
    let generation = st.generation;
    st.cache.generation = generation;
    st.cache.permission_version = cur;
    st.cache.permissions.clear();
    for id in CURRENT_PERMISSIONS {
        st.cache.revocation_generations.insert(id.to_string(), generation);
    }
    st.cache.revocations_known = true;
    true
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredRaw {
    path: String,
    permission_version: u64,
    permissions: Vec<String>,
}

#[derive(Serialize)]
struct StoredWrite<'a> {
    path: &'a str,
    permission_version: u64,
    permissions: Vec<&'a str>,
}

enum StoredClass {
    New,
    Current { revision: u64, perms: BTreeSet<String> },
    Historical { revision: u64, record: WorkspaceTrustRecord },
    Future,
    Corrupt,
}

fn store_err(message: &str) -> CoreError {
    CoreError::External {
        extension: "workspace_trust".to_string(),
        message: message.to_string(),
    }
}

fn lock_memory(m: &Mutex<StoreMemory>) -> MutexGuard<'_, StoreMemory> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn utf8_path(path: &Path) -> CoreResult<&str> {
    path.to_str()
        .ok_or_else(|| store_err("workspace canonical path is not valid UTF-8"))
}

fn summary_of(perms: &BTreeSet<String>, pv: u64) -> String {
    WorkspaceTrustSnapshot {
        generation: 0,
        permission_version: pv,
        permissions: perms.clone(),
        revocation_generations: BTreeMap::new(),
        revocations_known: false,
    }
    .summary()
}

pub(crate) struct TrustStore {
    store: RwLock<Option<Arc<dyn DataStore>>>,
    namespace: DataNamespace,
    root: Scope,
    master_enabled: Arc<dyn Fn() -> bool + Send + Sync>,
    catalog: PermissionCatalog,
    storage_enabled: AtomicBool,
    sealed: AtomicBool,
    memory: Mutex<StoreMemory>,
}

impl TrustStore {
    pub(crate) fn new(
        store: Option<Arc<dyn DataStore>>,
        root: Scope,
        master_enabled: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Arc<Self> {
        Self::with_catalog(store, root, master_enabled, builtin_permission_catalog())
    }

    pub(crate) fn with_catalog(
        store: Option<Arc<dyn DataStore>>,
        root: Scope,
        master_enabled: Arc<dyn Fn() -> bool + Send + Sync>,
        catalog: PermissionCatalog,
    ) -> Arc<Self> {
        let namespace = DataNamespace::parse(NAMESPACE).expect("static namespace is valid");
        Arc::new(Self {
            store: RwLock::new(store),
            namespace,
            root,
            master_enabled,
            catalog,
            storage_enabled: AtomicBool::new(false),
            sealed: AtomicBool::new(false),
            memory: Mutex::new(StoreMemory::default()),
        })
    }

    pub(crate) fn gate(self: &Arc<Self>) -> Arc<dyn WorkspaceTrustGate> {
        self.clone()
    }

    pub(crate) fn set_store(&self, store: Arc<dyn DataStore>) {
        *self.store.write().unwrap_or_else(|p| p.into_inner()) = Some(store);
    }

    #[cfg(test)]
    pub(crate) fn set_storage_enabled(&self, enabled: bool) {
        self.storage_enabled.store(enabled, Ordering::Release);
    }

    pub(crate) fn refresh_storage_availability(&self) -> bool {
        let ok = self
            .store_slot()
            .is_some_and(|store| store.data_root().is_ok());
        self.storage_enabled.store(ok, Ordering::Release);
        ok
    }

    pub(crate) fn seal(&self) {
        self.sealed.store(true, Ordering::Release);
    }

    pub(crate) fn clear_memory(&self) {
        lock_memory(&self.memory).states.clear();
    }

    pub(crate) fn canonical_key(canonical: &Path) -> CoreResult<String> {
        let text = utf8_path(canonical)?;
        let digest = Sha256::digest(text.as_bytes());
        let mut hex = String::with_capacity(DATA_KEY_PREFIX.len() + digest.len() * 2);
        hex.push_str(DATA_KEY_PREFIX);
        for byte in digest {
            use std::fmt::Write as _;
            let _ = write!(hex, "{byte:02x}");
        }
        Ok(hex)
    }

    pub(crate) fn canonicalize_dir(path: &Path) -> CoreResult<PathBuf> {
        let canonical = std::fs::canonicalize(path)
            .map_err(|_| store_err("workspace directory cannot be canonicalized"))?;
        utf8_path(&canonical)?;
        Ok(canonical)
    }

    fn store_slot(&self) -> Option<Arc<dyn DataStore>> {
        self.store.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    fn active_store(&self) -> CoreResult<Arc<dyn DataStore>> {
        if !self.storage_enabled.load(Ordering::Acquire) {
            return Err(store_err("workspace trust storage is unavailable"));
        }
        self.store_slot()
            .ok_or_else(|| store_err("workspace trust storage is unavailable"))
    }

    fn master_on(&self) -> bool {
        (self.master_enabled)()
    }

    fn live_config_version(&self) -> u64 {
        self.root.config_store().current().version()
    }

    fn cur(&self) -> u64 {
        self.catalog.current_version()
    }

    fn check_mutation_admission(&self) -> CoreResult<Arc<dyn DataStore>> {
        if self.sealed.load(Ordering::Acquire) {
            return Err(CoreError::Cancelled);
        }
        self.active_store()
    }

    fn validate_ids(&self, ids: &BTreeSet<String>) -> CoreResult<()> {
        let active = self.catalog.active_ids(self.cur());
        if ids.iter().any(|id| id.contains('*') || !active.contains(id)) {
            return Err(CoreError::Config(
                "invalid workspace trust permission id".to_string(),
            ));
        }
        Ok(())
    }

    /// Advances cached generations and stamps master-off denials when the live switch flips.
    fn sync_master_locked(&self, mem: &mut StoreMemory) {
        let m = self.master_on();
        self.sync_master_value_locked(mem, m);
    }

    fn sync_master_value_locked(&self, mem: &mut StoreMemory, m: bool) {
        if mem.observed_master != Some(m) {
            let had_observation = mem.observed_master.is_some();
            mem.observed_master = Some(m);
            let cur = self.cur();
            for st in mem.states.values_mut() {
                if !m {
                    apply_master_off_locked(st, cur);
                } else if st.master_off {
                    st.master_off = false;
                    st.generation = st.generation.saturating_add(1).max(1);
                    st.cache.generation = st.generation;
                } else if had_observation {
                    st.generation = st.generation.saturating_add(1).max(1);
                    st.cache.generation = st.generation;
                }
            }
        } else if !m {
            let cur = self.cur();
            for st in mem.states.values_mut() {
                apply_master_off_locked(st, cur);
            }
        }
    }

    /// Synchronous post-commit config observer entry point: stamps master off before reload hints.
    pub(crate) fn observe_master_snapshot(&self, effective: &rcode_core::ConfigSnapshot) {
        let m = crate::config::enabled_from_document(effective.document());
        let mut mem = lock_memory(&self.memory);
        self.sync_master_value_locked(&mut mem, m);
    }

    fn op_lock_for(&self, canonical: &Path) -> (Arc<tokio::sync::Mutex<()>>, u64) {
        let mut mem = lock_memory(&self.memory);
        self.sync_master_locked(&mut mem);
        let st = mem
            .states
            .entry(canonical.to_path_buf())
            .or_insert_with(|| WsState::new(self.cur()));
        (st.op_lock.clone(), st.seq)
    }

    fn current_seq(&self, canonical: &Path) -> u64 {
        lock_memory(&self.memory)
            .states
            .get(canonical)
            .map(|st| st.seq)
            .unwrap_or(0)
    }

    pub(crate) fn snapshot_cached(&self, w: &Path) -> WorkspaceTrustSnapshot {
        let cur = self.cur();
        if !self.storage_enabled.load(Ordering::Acquire) {
            return WorkspaceTrustSnapshot {
                generation: 0,
                permission_version: cur,
                permissions: BTreeSet::new(),
                revocation_generations: BTreeMap::new(),
                revocations_known: false,
            };
        }
        let m = self.master_on();
        let mut mem = lock_memory(&self.memory);
        self.sync_master_value_locked(&mut mem, m);
        if !m {
            let st = mem
                .states
                .entry(w.to_path_buf())
                .or_insert_with(|| WsState::new(cur));
            apply_master_off_locked(st, cur);
            return st.cache.clone();
        }
        match mem.states.get(w) {
            Some(st) => st.cache.clone(),
            None => WorkspaceTrustSnapshot {
                generation: 0,
                permission_version: cur,
                permissions: BTreeSet::new(),
                revocation_generations: BTreeMap::new(),
                revocations_known: false,
            },
        }
    }

    async fn master_off_snapshot(
        &self,
        canonical: &Path,
        canonical_str: &str,
    ) -> WorkspaceTrustSnapshot {
        let cur = self.cur();
        let p = {
            let mut mem = lock_memory(&self.memory);
            self.sync_master_value_locked(&mut mem, false);
            let st = mem
                .states
                .entry(canonical.to_path_buf())
                .or_insert_with(|| WsState::new(cur));
            let bumped = apply_master_off_locked(st, cur);
            Publish {
                snapshot: st.cache.clone(),
                changed: false,
                generation_bumped: bumped,
            }
        };
        self.emit_if_bumped(canonical_str, &p).await;
        p.snapshot
    }

    async fn emit_hint(&self, canonical_str: &str, snap: &WorkspaceTrustSnapshot) {
        let _ = self
            .root
            .event_bus()
            .publish(
                &topics::WORKSPACE_TRUST_CHANGED,
                &self.root,
                EVENT_SOURCE,
                None,
                WorkspaceTrustChangedEvent {
                    workspace: canonical_str.to_string(),
                    generation: snap.generation,
                    permission_version: snap.permission_version,
                },
            )
            .await;
    }

    fn classify_value(
        &self,
        value: &Value,
        expected_key: &str,
        expected_path: Option<&str>,
        revision: u64,
    ) -> StoredClass {
        let Ok(raw) = serde_json::from_value::<StoredRaw>(value.clone()) else {
            return StoredClass::Corrupt;
        };
        if raw.path.is_empty() {
            return StoredClass::Corrupt;
        }
        if let Some(expected) = expected_path {
            if raw.path != expected {
                return StoredClass::Corrupt;
            }
        }
        match Self::canonical_key(Path::new(&raw.path)) {
            Ok(computed) if computed == expected_key => {}
            _ => return StoredClass::Corrupt,
        }
        let pv = raw.permission_version;
        if pv == 0 {
            return StoredClass::Corrupt;
        }
        if pv > self.cur() {
            return StoredClass::Future;
        }
        let active = self.catalog.active_ids(pv);
        let mut set = BTreeSet::new();
        for id in &raw.permissions {
            if id.contains('*') || !active.contains(id) || !set.insert(id.clone()) {
                return StoredClass::Corrupt;
            }
        }
        if pv == self.cur() {
            StoredClass::Current { revision, perms: set }
        } else {
            StoredClass::Historical {
                revision,
                record: WorkspaceTrustRecord {
                    permission_version: pv,
                    permissions: set,
                },
            }
        }
    }

    async fn read_class(&self, key: &str, canonical_str: &str) -> CoreResult<StoredClass> {
        let store = self.active_store()?;
        let entry = store
            .get(DataScope::Local, &self.namespace, key)
            .await
            .map_err(|_| store_err("workspace trust storage read failed"))?;
        Ok(match entry {
            None => StoredClass::New,
            Some(entry) => self.classify_value(&entry.value, key, Some(canonical_str), entry.revision),
        })
    }

    fn record_value(&self, canonical_str: &str, perms: &BTreeSet<String>) -> CoreResult<Value> {
        serde_json::to_value(StoredWrite {
            path: canonical_str,
            permission_version: self.cur(),
            permissions: perms.iter().map(String::as_str).collect(),
        })
        .map_err(|_| store_err("workspace trust record encoding failed"))
    }

    fn committed_from_commit(
        &self,
        commit: &DataCommit,
        key: &str,
        canonical_str: &str,
        fallback: &BTreeSet<String>,
    ) -> BTreeSet<String> {
        if let DataApplied::Set(entry) = &commit.applied {
            if let StoredClass::Current { perms, .. } =
                self.classify_value(&entry.value, key, Some(canonical_str), entry.revision)
            {
                return perms;
            }
        }
        fallback.clone()
    }

    fn apply_committed(
        &self,
        canonical: &Path,
        stamp: u64,
        committed: &BTreeSet<String>,
        clear_granted: &BTreeSet<String>,
        force_bump: bool,
    ) -> Publish {
        let mut mem = lock_memory(&self.memory);
        self.sync_master_locked(&mut mem);
        let st = mem
            .states
            .entry(canonical.to_path_buf())
            .or_insert_with(|| WsState::new(self.cur()));
        if st.seq != stamp {
            return Publish {
                snapshot: st.cache.clone(),
                changed: false,
                generation_bumped: false,
            };
        }
        st.latches
            .retain(|id| committed.contains(id) && !clear_granted.contains(id));
        st.cache.revocations_known = true;
        publish_locked(st, committed.clone(), self.cur(), force_bump, true)
    }

    fn apply_fail_closed(&self, canonical: &Path, stamp: u64) -> Publish {
        let mut mem = lock_memory(&self.memory);
        self.sync_master_locked(&mut mem);
        let st = mem
            .states
            .entry(canonical.to_path_buf())
            .or_insert_with(|| WsState::new(self.cur()));
        if st.seq != stamp {
            return Publish {
                snapshot: st.cache.clone(),
                changed: false,
                generation_bumped: false,
            };
        }
        st.cache.revocations_known = false;
        publish_locked(st, BTreeSet::new(), self.cur(), false, false)
    }

    fn apply_loaded_set(
        &self,
        canonical: &Path,
        stamp: u64,
        set: &BTreeSet<String>,
        force_bump: bool,
    ) -> Publish {
        let mut mem = lock_memory(&self.memory);
        self.sync_master_locked(&mut mem);
        let st = mem
            .states
            .entry(canonical.to_path_buf())
            .or_insert_with(|| WsState::new(self.cur()));
        if st.seq != stamp {
            return Publish {
                snapshot: st.cache.clone(),
                changed: false,
                generation_bumped: false,
            };
        }
        st.cache.revocations_known = true;
        publish_locked(st, set.clone(), self.cur(), force_bump, true)
    }

    async fn emit_if_bumped(&self, canonical_str: &str, p: &Publish) {
        if p.generation_bumped {
            self.emit_hint(canonical_str, &p.snapshot).await;
        }
    }

    async fn finish_load(
        &self,
        canonical: &Path,
        canonical_str: &str,
        stamp: u64,
        set: &BTreeSet<String>,
        start_cfg_version: u64,
    ) -> WorkspaceTrustSnapshot {
        // Re-check the live switch and trusted config version at publication/return.
        if !self.master_on() {
            return self.master_off_snapshot(canonical, canonical_str).await;
        }
        let force_bump = self.live_config_version() != start_cfg_version;
        let p = self.apply_loaded_set(canonical, stamp, set, force_bump);
        self.emit_if_bumped(canonical_str, &p).await;
        p.snapshot
    }

    /// Verified committed state for mutation reconciliation: only Current or Absent prove
    /// current-version committed sets. Historical (unpersisted migration) never clears latches.
    async fn read_verified_committed(&self, key: &str, canonical_str: &str) -> Option<BTreeSet<String>> {
        let store = self.active_store().ok()?;
        match store.get(DataScope::Local, &self.namespace, key).await {
            Ok(None) => Some(BTreeSet::new()),
            Ok(Some(entry)) => match self.classify_value(&entry.value, key, Some(canonical_str), entry.revision) {
                StoredClass::Current { perms, .. } => Some(perms),
                StoredClass::New => Some(BTreeSet::new()),
                StoredClass::Historical { .. } | StoredClass::Future | StoredClass::Corrupt => None,
            },
            Err(_) => None,
        }
    }

    fn failure_outcome(snap: WorkspaceTrustSnapshot, changed: bool) -> MutationOutcome {
        MutationOutcome {
            snapshot: snap,
            changed,
            is_error: true,
            durability_failed: true,
            warning: Some(NONDURABLE_WARNING.to_string()),
        }
    }

    fn ok_outcome(p: Publish) -> MutationOutcome {
        MutationOutcome {
            snapshot: p.snapshot,
            changed: p.changed,
            is_error: false,
            durability_failed: false,
            warning: None,
        }
    }

    async fn reconcile_failed_mutation(
        &self,
        canonical: &Path,
        canonical_str: &str,
        key: &str,
        stamp: u64,
        base_changed: bool,
    ) -> MutationOutcome {
        match self.read_verified_committed(key, canonical_str).await {
            Some(committed) => {
                let p = self.apply_committed(canonical, stamp, &committed, &BTreeSet::new(), false);
                self.emit_if_bumped(canonical_str, &p).await;
                Self::failure_outcome(p.snapshot, base_changed || p.changed)
            }
            None => {
                let p = self.apply_fail_closed(canonical, stamp);
                self.emit_if_bumped(canonical_str, &p).await;
                Self::failure_outcome(p.snapshot, base_changed || p.changed)
            }
        }
    }

    pub(crate) async fn load(&self, w: &Path) -> CoreResult<WorkspaceTrustSnapshot> {
        let canonical = Self::canonicalize_dir(w)?;
        let canonical_str = utf8_path(&canonical)?.to_string();
        if !self.master_on() {
            return Ok(self.master_off_snapshot(&canonical, &canonical_str).await);
        }
        if self.sealed.load(Ordering::Acquire) {
            return Err(CoreError::Cancelled);
        }
        self.active_store()?;
        let key = Self::canonical_key(&canonical)?;

        // Serialize per-workspace reads/CAS/publication across real DataStore handoffs.
        let (op_lock, _) = self.op_lock_for(&canonical);
        let _op_guard = op_lock.lock().await;
        if !self.master_on() {
            return Ok(self.master_off_snapshot(&canonical, &canonical_str).await);
        }
        let stamp = self.current_seq(&canonical);
        let start_cfg_version = self.live_config_version();

        let class = match self.read_class(&key, &canonical_str).await {
            Ok(class) => class,
            Err(err) => {
                let p = self.apply_fail_closed(&canonical, stamp);
                self.emit_if_bumped(&canonical_str, &p).await;
                return Err(err);
            }
        };

        match class {
            StoredClass::New => {
                Ok(self
                    .finish_load(&canonical, &canonical_str, stamp, &BTreeSet::new(), start_cfg_version)
                    .await)
            }
            StoredClass::Current { perms, .. } => {
                Ok(self
                    .finish_load(&canonical, &canonical_str, stamp, &perms, start_cfg_version)
                    .await)
            }
            StoredClass::Future | StoredClass::Corrupt => {
                let p = self.apply_fail_closed(&canonical, stamp);
                self.emit_if_bumped(&canonical_str, &p).await;
                Err(store_err("workspace trust record is unavailable"))
            }
            StoredClass::Historical { revision, record } => {
                let mut migrated = match migrate_permissions(&record, &self.catalog) {
                    Ok(m) => m.permissions,
                    Err(_) => {
                        let p = self.apply_fail_closed(&canonical, stamp);
                        self.emit_if_bumped(&canonical_str, &p).await;
                        return Err(store_err("workspace trust migration failed"));
                    }
                };
                let mut expectation = DataExpectation::Revision(revision);
                for attempt in 0..MAX_CAS_ATTEMPTS {
                    let value = self.record_value(&canonical_str, &migrated)?;
                    let store = self.active_store()?;
                    match store
                        .set(DataScope::Local, &self.namespace, &key, expectation, value)
                        .await
                    {
                        Ok(DataMutationOutcome::Applied(commit))
                        | Ok(DataMutationOutcome::CommittedDurabilityFailure { commit, .. }) => {
                            let committed = self.committed_from_commit(
                                &commit,
                                &key,
                                &canonical_str,
                                &migrated,
                            );
                            let snap = self
                                .finish_load(
                                    &canonical,
                                    &canonical_str,
                                    stamp,
                                    &committed,
                                    start_cfg_version,
                                )
                                .await;
                            return Ok(snap);
                        }
                        Ok(DataMutationOutcome::Unchanged) => {
                            let snap = self
                                .finish_load(
                                    &canonical,
                                    &canonical_str,
                                    stamp,
                                    &migrated,
                                    start_cfg_version,
                                )
                                .await;
                            return Ok(snap);
                        }
                        Ok(DataMutationOutcome::Conflict { .. }) => {
                            if attempt + 1 >= MAX_CAS_ATTEMPTS {
                                break;
                            }
                            match self.read_class(&key, &canonical_str).await {
                                Ok(StoredClass::Current { perms, .. }) => {
                                    let snap = self
                                        .finish_load(
                                            &canonical,
                                            &canonical_str,
                                            stamp,
                                            &perms,
                                            start_cfg_version,
                                        )
                                        .await;
                                    return Ok(snap);
                                }
                                Ok(StoredClass::Historical { revision: rev, record }) => {
                                    migrated = match migrate_permissions(&record, &self.catalog) {
                                        Ok(m) => m.permissions,
                                        Err(_) => {
                                            let p = self.apply_fail_closed(&canonical, stamp);
                                            self.emit_if_bumped(&canonical_str, &p).await;
                                            return Err(store_err("workspace trust migration failed"));
                                        }
                                    };
                                    expectation = DataExpectation::Revision(rev);
                                }
                                Ok(StoredClass::New) => {
                                    let p = self.apply_fail_closed(&canonical, stamp);
                                    self.emit_if_bumped(&canonical_str, &p).await;
                                    return Err(store_err("workspace trust migration record vanished"));
                                }
                                Ok(StoredClass::Future | StoredClass::Corrupt) | Err(_) => {
                                    let p = self.apply_fail_closed(&canonical, stamp);
                                    self.emit_if_bumped(&canonical_str, &p).await;
                                    return Err(store_err("workspace trust record is unavailable"));
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
                // Only a verified Current (persisted current-version) read-back proves migration.
                let verified_current = match self.read_class(&key, &canonical_str).await {
                    Ok(StoredClass::Current { perms, .. }) => Some(perms),
                    _ => None,
                };
                match verified_current {
                    Some(committed) => {
                        let snap = self
                            .finish_load(
                                &canonical,
                                &canonical_str,
                                stamp,
                                &committed,
                                start_cfg_version,
                            )
                            .await;
                        Ok(snap)
                    }
                    None => {
                        // Migration not verified: keep denying, never publish Historical IDs as current.
                        let p = {
                            let mut mem = lock_memory(&self.memory);
                            let st = mem
                                .states
                                .entry(canonical.clone())
                                .or_insert_with(|| WsState::new(self.cur()));
                            if st.seq == stamp {
                                st.cache.revocations_known = false;
                                publish_locked(st, BTreeSet::new(), self.cur(), true, false)
                            } else {
                                Publish {
                                    snapshot: st.cache.clone(),
                                    changed: false,
                                    generation_bumped: false,
                                }
                            }
                        };
                        self.emit_if_bumped(&canonical_str, &p).await;
                        Err(store_err("workspace trust migration could not be verified"))
                    }
                }
            }
        }
    }

    pub(crate) async fn grant(
        &self,
        canonical: &Path,
        ids: &BTreeSet<String>,
    ) -> CoreResult<MutationOutcome> {
        self.check_mutation_admission()?;
        if !self.master_on() {
            return Err(CoreError::Config(
                "workspace trust is disabled".to_string(),
            ));
        }
        self.validate_ids(ids)?;
        let canonical_str = utf8_path(canonical)?.to_string();
        let key = Self::canonical_key(canonical)?;

        // Capture intent stamp before waiting on per-workspace op lock: a revoke latch installed
        // while this grant waits must neither be cleared nor overwritten by this older grant.
        let (op_lock, stamp) = self.op_lock_for(canonical);
        let _op_guard = op_lock.lock().await;
        if !self.master_on() {
            return Err(CoreError::Config(
                "workspace trust is disabled".to_string(),
            ));
        }

        for attempt in 0..MAX_CAS_ATTEMPTS {
            let class = match self.read_class(&key, &canonical_str).await {
                Ok(c) => c,
                Err(err) => {
                    let p = self.apply_fail_closed(canonical, stamp);
                    self.emit_if_bumped(&canonical_str, &p).await;
                    return Err(err);
                }
            };
            let (base, expectation, historical) = match class {
                StoredClass::New => (BTreeSet::new(), DataExpectation::Absent, false),
                StoredClass::Current { revision, perms } => {
                    (perms, DataExpectation::Revision(revision), false)
                }
                StoredClass::Historical { revision, record } => {
                    let migrated = migrate_permissions(&record, &self.catalog)
                        .map_err(|_| store_err("workspace trust migration failed"))?;
                    (migrated.permissions, DataExpectation::Revision(revision), true)
                }
                StoredClass::Future | StoredClass::Corrupt => {
                    return Err(store_err("workspace trust record cannot be overwritten"));
                }
            };
            let mut target = base.clone();
            target.extend(ids.iter().cloned());
            if !historical && target == base {
                let p = self.apply_committed(canonical, stamp, &base, ids, false);
                self.emit_if_bumped(&canonical_str, &p).await;
                return Ok(Self::ok_outcome(p));
            }
            let value = self.record_value(&canonical_str, &target)?;
            let store = self.active_store()?;
            match store
                .set(DataScope::Local, &self.namespace, &key, expectation, value)
                .await
            {
                Ok(DataMutationOutcome::Applied(commit)) => {
                    let committed =
                        self.committed_from_commit(&commit, &key, &canonical_str, &target);
                    let p = self.apply_committed(canonical, stamp, &committed, ids, false);
                    self.emit_if_bumped(&canonical_str, &p).await;
                    return Ok(Self::ok_outcome(p));
                }
                Ok(DataMutationOutcome::Unchanged) => {
                    let p = self.apply_committed(canonical, stamp, &target, ids, false);
                    self.emit_if_bumped(&canonical_str, &p).await;
                    return Ok(Self::ok_outcome(p));
                }
                Ok(DataMutationOutcome::CommittedDurabilityFailure { commit, .. }) => {
                    let committed =
                        self.committed_from_commit(&commit, &key, &canonical_str, &target);
                    let p = self.apply_committed(canonical, stamp, &committed, &BTreeSet::new(), false);
                    self.emit_if_bumped(&canonical_str, &p).await;
                    return Ok(Self::failure_outcome(p.snapshot, p.changed));
                }
                Ok(DataMutationOutcome::Conflict { .. })
                    if !historical && attempt + 1 < MAX_CAS_ATTEMPTS =>
                {
                    continue;
                }
                Ok(DataMutationOutcome::Conflict { .. }) | Err(_) => {
                    return Ok(self
                        .reconcile_failed_mutation(
                            canonical,
                            &canonical_str,
                            &key,
                            stamp,
                            false,
                        )
                        .await);
                }
            }
        }
        Ok(self
            .reconcile_failed_mutation(canonical, &canonical_str, &key, stamp, false)
            .await)
    }

    pub(crate) async fn revoke(
        &self,
        canonical: &Path,
        ids: &BTreeSet<String>,
    ) -> CoreResult<MutationOutcome> {
        self.check_mutation_admission()?;
        self.validate_ids(ids)?;
        let canonical_str = utf8_path(canonical)?.to_string();
        let key = Self::canonical_key(canonical)?;

        // Synchronous pre-I/O latch installation and publication (before any `.await` or lock wait).
        let (stamp, op_lock, latch_changed, latched_pub) = {
            let mut mem = lock_memory(&self.memory);
            self.sync_master_locked(&mut mem);
            let st = mem
                .states
                .entry(canonical.to_path_buf())
                .or_insert_with(|| WsState::new(self.cur()));
            st.latches.extend(ids.iter().cloned());
            st.seq = st.seq.saturating_add(1);
            let base = st.cache.permissions.clone();
            let mut p = publish_locked(st, base, self.cur(), true, true);
            let generation = st.cache.generation;
            for id in ids {
                st.cache
                    .revocation_generations
                    .entry(id.clone())
                    .and_modify(|stamp| *stamp = (*stamp).max(generation))
                    .or_insert(generation);
            }
            p.snapshot = st.cache.clone();
            (st.seq, st.op_lock.clone(), p.changed, p)
        };
        self.emit_hint(&canonical_str, &latched_pub.snapshot).await;

        // Serialize read/CAS/publication per workspace behind the already-visible revoke latch.
        let _op_guard = op_lock.lock().await;

        for attempt in 0..MAX_CAS_ATTEMPTS {
            let class = match self.read_class(&key, &canonical_str).await {
                Ok(c) => c,
                Err(_) => {
                    let p = self.apply_fail_closed(canonical, stamp);
                    self.emit_if_bumped(&canonical_str, &p).await;
                    return Ok(Self::failure_outcome(
                        p.snapshot,
                        latch_changed || p.changed,
                    ));
                }
            };
            let (base, expectation, historical) = match class {
                StoredClass::New => {
                    let p = self.apply_committed(canonical, stamp, &BTreeSet::new(), &BTreeSet::new(), false);
                    self.emit_if_bumped(&canonical_str, &p).await;
                    return Ok(MutationOutcome {
                        snapshot: p.snapshot,
                        changed: latch_changed || p.changed,
                        is_error: false,
                        durability_failed: false,
                        warning: None,
                    });
                }
                StoredClass::Current { revision, perms } => {
                    (perms, DataExpectation::Revision(revision), false)
                }
                StoredClass::Historical { revision, record } => {
                    let migrated = migrate_permissions(&record, &self.catalog)
                        .map_err(|_| store_err("workspace trust migration failed"))?;
                    (migrated.permissions, DataExpectation::Revision(revision), true)
                }
                StoredClass::Future | StoredClass::Corrupt => {
                    return Err(store_err("workspace trust record cannot be overwritten"));
                }
            };
            let target: BTreeSet<String> = base.difference(ids).cloned().collect();
            if !historical && target == base {
                let p = self.apply_committed(canonical, stamp, &base, &BTreeSet::new(), false);
                self.emit_if_bumped(&canonical_str, &p).await;
                return Ok(MutationOutcome {
                    snapshot: p.snapshot,
                    changed: latch_changed || p.changed,
                    is_error: false,
                    durability_failed: false,
                    warning: None,
                });
            }
            let value = self.record_value(&canonical_str, &target)?;
            let store = self.active_store()?;
            match store
                .set(DataScope::Local, &self.namespace, &key, expectation, value)
                .await
            {
                Ok(DataMutationOutcome::Applied(commit)) => {
                    let committed =
                        self.committed_from_commit(&commit, &key, &canonical_str, &target);
                    let p = self.apply_committed(canonical, stamp, &committed, &BTreeSet::new(), false);
                    self.emit_if_bumped(&canonical_str, &p).await;
                    return Ok(MutationOutcome {
                        snapshot: p.snapshot,
                        changed: latch_changed || p.changed,
                        is_error: false,
                        durability_failed: false,
                        warning: None,
                    });
                }
                Ok(DataMutationOutcome::Unchanged) => {
                    let p = self.apply_committed(canonical, stamp, &target, &BTreeSet::new(), false);
                    self.emit_if_bumped(&canonical_str, &p).await;
                    return Ok(MutationOutcome {
                        snapshot: p.snapshot,
                        changed: latch_changed || p.changed,
                        is_error: false,
                        durability_failed: false,
                        warning: None,
                    });
                }
                Ok(DataMutationOutcome::CommittedDurabilityFailure { commit, .. }) => {
                    let committed =
                        self.committed_from_commit(&commit, &key, &canonical_str, &target);
                    let p = self.apply_committed(canonical, stamp, &committed, &BTreeSet::new(), false);
                    self.emit_if_bumped(&canonical_str, &p).await;
                    return Ok(Self::failure_outcome(
                        p.snapshot,
                        latch_changed || p.changed,
                    ));
                }
                Ok(DataMutationOutcome::Conflict { .. })
                    if !historical && attempt + 1 < MAX_CAS_ATTEMPTS =>
                {
                    continue;
                }
                Ok(DataMutationOutcome::Conflict { .. }) | Err(_) => {
                    return Ok(self
                        .reconcile_failed_mutation(
                            canonical,
                            &canonical_str,
                            &key,
                            stamp,
                            latch_changed,
                        )
                        .await);
                }
            }
        }
        Ok(self
            .reconcile_failed_mutation(
                canonical,
                &canonical_str,
                &key,
                stamp,
                latch_changed,
            )
            .await)
    }

    pub(crate) async fn list_records(&self) -> CoreResult<Vec<ListRow>> {
        let store = self.active_store()?;
        let keys = store
            .keys(DataScope::Local, &self.namespace)
            .await
            .map_err(|_| store_err("workspace trust storage keys failed"))?;
        let mut rows = Vec::new();
        for key in keys {
            let entry = store
                .get(DataScope::Local, &self.namespace, &key)
                .await
                .map_err(|_| store_err("workspace trust storage read failed"))?;
            let Some(entry) = entry else {
                continue;
            };
            if let Some(row) = self.row_from_value(&key, &entry.value, entry.revision, false) {
                rows.push(row);
            }
        }
        rows.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(rows)
    }

    pub(crate) async fn describe(&self, canonical: &Path) -> CoreResult<ListRow> {
        let store = self.active_store()?;
        let canonical_str = utf8_path(canonical)?.to_string();
        let key = Self::canonical_key(canonical)?;
        let entry = store
            .get(DataScope::Local, &self.namespace, &key)
            .await
            .map_err(|_| store_err("workspace trust storage read failed"))?;
        Ok(match entry {
            None => ListRow {
                path: canonical_str,
                permission_version: self.cur(),
                status: "current",
                summary: "none".to_string(),
                permissions: BTreeSet::new(),
            },
            Some(entry) => self
                .row_from_value(&key, &entry.value, entry.revision, true)
                .unwrap_or(ListRow {
                    path: canonical_str,
                    permission_version: 0,
                    status: "invalid record",
                    summary: "none".to_string(),
                    permissions: BTreeSet::new(),
                }),
        })
    }

    fn row_from_value(
        &self,
        key: &str,
        value: &Value,
        revision: u64,
        is_describe: bool,
    ) -> Option<ListRow> {
        let raw_obj = value.as_object();
        let display_path = raw_obj
            .and_then(|m| m.get("path"))
            .and_then(Value::as_str)
            .unwrap_or(key)
            .to_string();
        let raw_pv = raw_obj
            .and_then(|m| m.get("permission_version"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let (status, pv, perms): (&'static str, u64, BTreeSet<String>) =
            match self.classify_value(value, key, None, revision) {
                StoredClass::Current { perms, .. } => ("current", self.cur(), perms),
                StoredClass::Historical { record, .. } => {
                    let stored_pv = record.permission_version;
                    match migrate_permissions(&record, &self.catalog) {
                        Ok(m) => ("historical (migration pending)", stored_pv, m.permissions),
                        Err(_) => ("invalid record", raw_pv, BTreeSet::new()),
                    }
                }
                StoredClass::Future => ("unsupported version", raw_pv, BTreeSet::new()),
                StoredClass::Corrupt => ("invalid record", raw_pv, BTreeSet::new()),
                StoredClass::New => {
                    if is_describe {
                        ("current", self.cur(), BTreeSet::new())
                    } else {
                        return None;
                    }
                }
            };
        Some(ListRow {
            summary: summary_of(&perms, pv),
            path: display_path,
            permission_version: pv,
            status,
            permissions: perms,
        })
    }
}

impl WorkspaceTrustGate for TrustStore {
    fn snapshot(&self, w: &Path) -> WorkspaceTrustSnapshot {
        self.snapshot_cached(w)
    }

    fn load<'a>(&'a self, w: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
        Box::pin(async move { TrustStore::load(self, w).await })
    }
}

#[cfg(test)]
mod tests;
