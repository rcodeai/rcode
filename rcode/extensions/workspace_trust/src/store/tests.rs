use super::*;
use rcode_core::{ConfigDocument, ScopeFilter};
use rcode_protocol::{
    DataRoot, SessionDataAccess, SessionDataCapability, SessionId,
};
use serde_json::{json, Value};
use std::sync::atomic::AtomicBool;
use tokio::sync::Notify;

struct Gate {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

enum SetPlan {
    Normal,
    Fail,
    FailAndGetFail,
    Cdf,
    Conflict,
}

struct MockInner {
    entries: HashMap<String, (Value, u64)>,
    rev_counter: u64,
    set_plans: VecDeque<SetPlan>,
    set_gates: VecDeque<Gate>,
    pre_apply_gates: VecDeque<Gate>,
    get_gates: VecDeque<Gate>,
    fail_next_get: usize,
    set_expectations: Vec<DataExpectation>,
    set_values: Vec<Value>,
    set_calls: usize,
    get_calls: usize,
    remove_calls: usize,
    clear_calls: usize,
    any_calls: usize,
}

impl Default for MockInner {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            rev_counter: 0,
            set_plans: VecDeque::new(),
            set_gates: VecDeque::new(),
            pre_apply_gates: VecDeque::new(),
            get_gates: VecDeque::new(),
            fail_next_get: 0,
            set_expectations: Vec::new(),
            set_values: Vec::new(),
            set_calls: 0,
            get_calls: 0,
            remove_calls: 0,
            clear_calls: 0,
            any_calls: 0,
        }
    }
}

struct MockDataStore {
    root: DataRoot,
    inner: Mutex<MockInner>,
}

impl MockDataStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            root: DataRoot::new(PathBuf::from("/tmp/wtr-mock-data-root")).unwrap(),
            inner: Mutex::new(MockInner::default()),
        })
    }

    fn lock(&self) -> MutexGuard<'_, MockInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn seed(&self, key: &str, value: Value) {
        let mut m = self.lock();
        m.rev_counter += 1;
        let rev = m.rev_counter;
        m.entries.insert(key.to_string(), (value, rev));
    }

    fn read_stored(&self, key: &str) -> Option<Value> {
        self.lock().entries.get(key).map(|(v, _)| v.clone())
    }

    fn apply_set(
        m: &mut MockInner,
        key: &str,
        expectation: DataExpectation,
        value: Value,
        plan: SetPlan,
    ) -> CoreResult<DataMutationOutcome> {
        m.set_calls += 1;
        m.set_expectations.push(expectation);
        m.set_values.push(value.clone());
        if matches!(expectation, DataExpectation::Any) {
            m.any_calls += 1;
        }
        let current = m.entries.get(key).cloned().map(|(value, rev)| rcode_protocol::DataEntry { value, revision: rev });
        if matches!(plan, SetPlan::Conflict) {
            return Ok(DataMutationOutcome::Conflict { current });
        }
        let satisfied = match expectation {
            DataExpectation::Absent => current.is_none(),
            DataExpectation::Revision(r) => current.as_ref().is_some_and(|e| e.revision == r),
            DataExpectation::Any => true,
        };
        if !satisfied {
            return Ok(DataMutationOutcome::Conflict { current });
        }
        if matches!(plan, SetPlan::Fail | SetPlan::FailAndGetFail) {
            if matches!(plan, SetPlan::FailAndGetFail) {
                m.fail_next_get += 1;
            }
            return Err(CoreError::Io(std::io::Error::other("injected pre/post commit fault")));
        }
        if current.as_ref().is_some_and(|e| e.value == value) {
            return Ok(DataMutationOutcome::Unchanged);
        }
        m.rev_counter += 1;
        let revision = m.rev_counter;
        m.entries.insert(key.to_string(), (value.clone(), revision));
        let commit = DataCommit {
            applied: DataApplied::Set(rcode_protocol::DataEntry { value, revision }),
        };
        if matches!(plan, SetPlan::Cdf) {
            Ok(DataMutationOutcome::CommittedDurabilityFailure {
                commit,
                source: CoreError::Io(std::io::Error::other("injected sync failure")),
            })
        } else {
            Ok(DataMutationOutcome::Applied(commit))
        }
    }
}

#[async_trait::async_trait]
impl DataStore for MockDataStore {
    fn data_root(&self) -> CoreResult<DataRoot> {
        Ok(self.root.clone())
    }

    async fn extension_dir(&self, _scope: DataScope, _extension: &str) -> CoreResult<PathBuf> {
        Err(CoreError::Config("unsupported".into()))
    }

    async fn get(
        &self,
        _scope: DataScope,
        _namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<Option<rcode_protocol::DataEntry>> {
        let (snapshot, gate, fail) = {
            let mut m = self.lock();
            m.get_calls += 1;
            let snap = m.entries.get(key).cloned().map(|(value, rev)| rcode_protocol::DataEntry { value, revision: rev });
            let gate = m.get_gates.pop_front();
            let fail = m.fail_next_get > 0;
            if fail {
                m.fail_next_get -= 1;
            }
            (snap, gate, fail)
        };
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        if fail {
            return Err(CoreError::Io(std::io::Error::other("injected get failure")));
        }
        Ok(snapshot)
    }

    async fn contains(&self, scope: DataScope, ns: &DataNamespace, key: &str) -> CoreResult<bool> {
        Ok(self.get(scope, ns, key).await?.is_some())
    }

    async fn keys(&self, _scope: DataScope, _namespace: &DataNamespace) -> CoreResult<Vec<String>> {
        let mut keys: Vec<String> = self.lock().entries.keys().cloned().collect();
        keys.sort_by(|a, b| b.cmp(a)); // reverse order to exercise sorting
        Ok(keys)
    }

    async fn set(
        &self,
        _scope: DataScope,
        _namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome> {
        let pre_gate = { self.lock().pre_apply_gates.pop_front() };
        if let Some(gate) = pre_gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let (outcome, gate) = {
            let mut m = self.lock();
            let plan = m.set_plans.pop_front().unwrap_or(SetPlan::Normal);
            let gate = m.set_gates.pop_front();
            let outcome = Self::apply_set(&mut m, key, expectation, value, plan);
            (outcome, gate)
        };
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        outcome
    }

    async fn remove(&self, _s: DataScope, _n: &DataNamespace, _k: &str, _e: DataExpectation) -> CoreResult<DataMutationOutcome> {
        self.lock().remove_calls += 1;
        Ok(DataMutationOutcome::Unchanged)
    }

    async fn clear(&self, _s: DataScope, _n: &DataNamespace) -> CoreResult<DataMutationOutcome> {
        self.lock().clear_calls += 1;
        Ok(DataMutationOutcome::Unchanged)
    }

    fn current_session_data(&self, _scope: &Scope) -> CoreResult<Arc<dyn SessionDataCapability>> {
        Err(CoreError::Config("unsupported".into()))
    }

    async fn open_session_data(&self, _scope: &Scope, _id: &SessionId) -> CoreResult<Box<dyn SessionDataAccess>> {
        Err(CoreError::Config("unsupported".into()))
    }
}

use std::collections::VecDeque;

fn root_scope() -> Scope {
    Scope::new_root(ConfigDocument::new())
}

fn ws_dir() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("workspace");
    std::fs::create_dir(&path).expect("create workspace");
    let canonical = TrustStore::canonicalize_dir(&path).expect("canonicalize");
    (dir, canonical)
}

fn make_store(mock: Arc<MockDataStore>, master: Arc<AtomicBool>) -> Arc<TrustStore> {
    let flag = master.clone();
    let store = TrustStore::new(Some(mock), root_scope(), Arc::new(move || flag.load(Ordering::Relaxed)));
    assert!(store.refresh_storage_availability());
    store
}

fn ids(list: &[&str]) -> BTreeSet<String> {
    list.iter().map(|s| s.to_string()).collect()
}

fn rec(path: &Path, pv: u64, perms: &[&str]) -> Value {
    json!({
        "path": path.to_str().unwrap(),
        "permission_version": pv,
        "permissions": perms,
    })
}

fn perm_a() -> &'static str {
    rcode_workspace_trust_contract::PERMISSION_INSTRUCTIONS
}

fn perm_b() -> &'static str {
    rcode_workspace_trust_contract::PERMISSION_CONFIG_SHARED
}

fn perm_c() -> &'static str {
    rcode_workspace_trust_contract::PERMISSION_CONFIG_LOCAL
}

#[test]
fn canonical_keys_are_sha256_hex_and_non_utf8_rejected() {
    let (_dir, canonical) = ws_dir();
    let key = TrustStore::canonical_key(&canonical).unwrap();
    assert!(key.starts_with("ws-"));
    assert_eq!(key.len(), 67);
    assert!(key[3..].chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
    assert_eq!(key, TrustStore::canonical_key(&canonical).unwrap());

    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let bad = PathBuf::from(std::ffi::OsStr::from_bytes(b"/tmp/ws-\xff"));
        assert!(TrustStore::canonical_key(&bad).is_err());
    }
}

#[tokio::test]
async fn absent_new_is_write_free_and_last_revoke_writes_empty_array() {
    let (_dir, canonical) = ws_dir();
    let mock = MockDataStore::new();
    let store = make_store(mock.clone(), Arc::new(AtomicBool::new(true)));

    let uncached = store.snapshot(&canonical);
    assert_eq!(uncached.generation, 0);
    assert!(!uncached.is_granted(perm_a()));

    let loaded = store.load(&canonical).await.unwrap();
    assert!(loaded.generation > 0);
    assert!(loaded.permissions.is_empty());
    assert_eq!(mock.lock().set_calls, 0);
    assert!(mock.lock().get_calls > 0);

    let rev_noop = store.revoke(&canonical, &ids(&[perm_a()])).await.unwrap();
    assert!(!rev_noop.is_error);
    assert!(!rev_noop.changed);
    assert_eq!(mock.lock().set_calls, 0);

    let g = store.grant(&canonical, &ids(&[perm_b(), perm_a()])).await.unwrap();
    assert!(!g.is_error && !g.durability_failed);
    assert!(g.changed);
    assert!(g.snapshot.is_granted(perm_a()) && g.snapshot.is_granted(perm_b()));
    assert!(g.snapshot.generation > loaded.generation);
    assert_eq!(mock.lock().set_expectations, vec![DataExpectation::Absent]);
    let key = TrustStore::canonical_key(&canonical).unwrap();
    let stored = mock.read_stored(&key).unwrap();
    assert_eq!(stored["permission_version"], json!(1));
    assert_eq!(stored["path"], json!(canonical.to_str().unwrap()));
    assert_eq!(stored["permissions"], json!([perm_b(), perm_a()]));

    // Membership no-op grant skips writes.
    store.grant(&canonical, &ids(&[perm_a()])).await.unwrap();
    assert_eq!(mock.lock().set_calls, 1);

    let r = store.revoke(&canonical, &ids(&[perm_a(), perm_b()])).await.unwrap();
    assert!(!r.is_error && !r.durability_failed);
    assert!(r.snapshot.permissions.is_empty());
    let after = mock.read_stored(&key).unwrap();
    assert_eq!(after["permissions"], json!([]));
    {
        let m = mock.lock();
        assert!(m.remove_calls == 0 && m.clear_calls == 0);
    }
    assert_eq!(mock.lock().any_calls, 0);
}

#[tokio::test]
async fn future_and_corrupt_records_fail_closed_and_never_overwritten() {
    let (_dir, canonical) = ws_dir();
    let key = TrustStore::canonical_key(&canonical).unwrap();

    let mut corrupt_values = vec![
        rec(&canonical, 0, &[perm_a()]),
        rec(&canonical, 1, &["unknown.permission"]),
        rec(&canonical, 1, &["*"]),
        rec(&canonical, 1, &[perm_a(), perm_a()]),
        json!({"path": canonical.to_str().unwrap(), "permission_version": 1, "permissions": [], "extra": true}),
        rec(&canonical.join("other"), 1, &[perm_a()]),
    ];
    // Hash mismatch for list validation: key belongs to another path.
    let other_key = "ws-deadbeef".to_string();

    let future = rec(&canonical, 2, &[perm_a()]);
    let mock = MockDataStore::new();
    mock.seed(&key, future.clone());
    let store = make_store(mock.clone(), Arc::new(AtomicBool::new(true)));
    assert!(store.load(&canonical).await.is_err());
    assert!(store.snapshot(&canonical).permissions.is_empty());
    assert!(store.grant(&canonical, &ids(&[perm_a()])).await.is_err());
    assert!(store.revoke(&canonical, &ids(&[perm_a()])).await.is_err());
    // Revoke latches on Future stay installed even though Err is returned.
    assert!(!store.snapshot(&canonical).is_granted(perm_a()));
    assert_eq!(mock.lock().set_calls, 0);
    assert_eq!(mock.read_stored(&key), Some(future));
    let rows = store.list_records().await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, "unsupported version");
    assert_eq!(rows[0].permission_version, 2);
    assert_eq!(rows[0].summary, "none");
    assert_eq!(store.describe(&canonical).await.unwrap().status, "unsupported version");

    for value in corrupt_values.drain(..) {
        mock.seed(&key, value.clone());
        assert!(store.load(&canonical).await.is_err(), "corrupt {value}");
        assert!(store.grant(&canonical, &ids(&[perm_a()])).await.is_err());
        assert!(store.revoke(&canonical, &ids(&[perm_a()])).await.is_err());
        assert!(store.snapshot(&canonical).permissions.is_empty());
        assert_eq!(mock.read_stored(&key), Some(value));
        assert_eq!(store.describe(&canonical).await.unwrap().status, "invalid record");
    }
    assert_eq!(mock.lock().set_calls, 0);

    mock.seed(&other_key, rec(&canonical, 1, &[]));
    let rows = store.list_records().await.unwrap();
    assert!(rows.iter().all(|r| r.status == "invalid record"));
}

#[tokio::test]
async fn historical_migration_cas_and_non_replay_with_write_free_views() {
    let (_dir, canonical) = ws_dir();
    let catalog = PermissionCatalog::new(
        2,
        vec![
            rcode_workspace_trust_contract::PermissionDefinition {
                id: "alpha".into(),
                introduced_in: 1,
                retired_in: None,
                grant_if: None,
            },
            rcode_workspace_trust_contract::PermissionDefinition {
                id: "beta".into(),
                introduced_in: 2,
                retired_in: None,
                grant_if: Some("alpha".into()),
            },
        ],
    )
    .unwrap();

    let mock = MockDataStore::new();
    let key = TrustStore::canonical_key(&canonical).unwrap();
    mock.seed(&key, rec(&canonical, 1, &["alpha"]));

    let flag = Arc::new(AtomicBool::new(true));
    let store = TrustStore::with_catalog(
        Some(mock.clone()),
        root_scope(),
        Arc::new({
            let flag = flag.clone();
            move || flag.load(Ordering::Relaxed)
        }),
        catalog,
    );
    assert!(store.refresh_storage_availability());

    let rows = store.list_records().await.unwrap();
    assert_eq!(rows[0].status, "historical (migration pending)");
    assert!(rows[0].summary.contains("alpha") && rows[0].summary.contains("beta"));
    let desc = store.describe(&canonical).await.unwrap();
    assert_eq!(desc.status, "historical (migration pending)");
    assert!(desc.permissions.contains("beta"));
    assert_eq!(mock.lock().set_calls, 0, "list/describe must never write");
    assert_eq!(mock.read_stored(&key).unwrap()["permission_version"], json!(1));

    let loaded = store.load(&canonical).await.unwrap();
    assert!(loaded.is_granted("alpha") && loaded.is_granted("beta"));
    assert_eq!(mock.lock().set_calls, 1);
    assert_eq!(mock.read_stored(&key).unwrap()["permission_version"], json!(2));

    // Persisted current-version revoke is never replayed by later loads.
    store.revoke(&canonical, &ids(&["beta"])).await.unwrap();
    let again = store.load(&canonical).await.unwrap();
    assert!(again.is_granted("alpha") && !again.is_granted("beta"));
}

#[tokio::test]
async fn pre_io_revoke_latch_cutoff_broadcast_and_failed_revoke_latch_lifecycle() {
    let (_dir, canonical) = ws_dir();
    let canonical_str = canonical.to_str().unwrap().to_string();
    let mock = MockDataStore::new();
    let key = TrustStore::canonical_key(&canonical).unwrap();
    mock.seed(&key, rec(&canonical, 1, &[perm_a(), perm_b()]));

    let root = root_scope();
    let mut rx = root.event_bus().subscribe(&topics::WORKSPACE_TRUST_CHANGED, ScopeFilter::All).unwrap();
    let flag = Arc::new(AtomicBool::new(true));
    let store = TrustStore::new(Some(mock.clone()), root, Arc::new({
        let flag = flag.clone();
        move || flag.load(Ordering::Relaxed)
    }));
    assert!(store.refresh_storage_availability());
    let gate = store.gate();
    let loaded = store.load(&canonical).await.unwrap();
    assert!(loaded.is_granted(perm_a()));
    let _ = rx.recv().await;

    // Pause revoke's first CAS read so latch installation precedes all I/O completion.
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    mock.lock().get_gates.push_back(Gate { entered: entered.clone(), release: release.clone() });

    let s2 = store.clone();
    let ws2 = canonical.clone();
    let a_ids = ids(&[perm_a()]);
    let handle = tokio::spawn(async move { s2.revoke(&ws2, &a_ids).await });
    entered.notified().await;

    let cut = gate.snapshot(&canonical);
    assert!(!cut.is_granted(perm_a()), "latch must hide revoked ID before I/O completes");
    assert!(cut.is_granted(perm_b()));
    assert!(cut.generation > loaded.generation);
    let hint = tokio::time::timeout(std::time::Duration::from_millis(200), rx.recv()).await;
    if let Ok(Some(env)) = hint {
        assert_eq!(env.payload.workspace, canonical_str);
        assert!(env.payload.generation > loaded.generation);
    } else {
        panic!("expected root WORKSPACE_TRUST_CHANGED hint after latch install");
    }
    release.notify_one();
    let outcome = handle.await.unwrap().unwrap();
    assert!(!outcome.is_error && !outcome.durability_failed);
    assert!(!gate.snapshot(&canonical).is_granted(perm_a()));
    assert!(mock.read_stored(&key).unwrap()["permissions"] == json!([perm_b()]));

    // Failed revoke retains latch until a later confirmed explicit grant.
    mock.lock().set_plans.push_back(SetPlan::Fail);
    let failed = store.revoke(&canonical, &ids(&[perm_b()])).await.unwrap();
    assert!(failed.is_error && failed.durability_failed);
    assert!(failed.warning.is_some());
    assert!(!failed.snapshot.is_granted(perm_b()), "failed revoke still hides latched ID");
    assert!(mock.read_stored(&key).unwrap()["permissions"] == json!([perm_b()]));
    // Reloading persisted grants still honors retained latch.
    let reloaded = store.load(&canonical).await.unwrap();
    assert!(!reloaded.is_granted(perm_b()), "retained latch survives reload");

    // Later explicit committed grant supersedes the latch.
    let granted = store.grant(&canonical, &ids(&[perm_b()])).await.unwrap();
    assert!(!granted.is_error);
    assert!(gate.snapshot(&canonical).is_granted(perm_b()));
}

#[tokio::test]
async fn durability_failure_and_ambiguous_error_reconciliation_rules() {
    let (_dir, canonical) = ws_dir();
    let mock = MockDataStore::new();
    let key = TrustStore::canonical_key(&canonical).unwrap();
    mock.seed(&key, rec(&canonical, 1, &[perm_a()]));
    let store = make_store(mock.clone(), Arc::new(AtomicBool::new(true)));
    store.load(&canonical).await.unwrap();

    // CommittedDurabilityFailure adopts visible committed state minus latches with warning.
    mock.lock().set_plans.push_back(SetPlan::Cdf);
    let cdf = store.grant(&canonical, &ids(&[perm_b()])).await.unwrap();
    assert!(cdf.is_error && cdf.durability_failed && cdf.warning.is_some());
    assert!(cdf.snapshot.is_granted(perm_a()) && cdf.snapshot.is_granted(perm_b()));

    // Ambiguous Err with successful read-back adopts verified committed state only.
    mock.lock().set_plans.push_back(SetPlan::Fail);
    let amb = store.grant(&canonical, &ids(&[perm_c()])).await.unwrap();
    assert!(amb.is_error && amb.durability_failed);
    assert!(!amb.snapshot.is_granted(perm_c()));
    assert!(amb.snapshot.is_granted(perm_a()) && amb.snapshot.is_granted(perm_b()));

    // Ambiguous Err with failing read-back drops prior unverified grants to empty and keeps latches.
    mock.lock().set_plans.push_back(SetPlan::FailAndGetFail);
    let before_gen = store.snapshot(&canonical).generation;
    let closed = store.revoke(&canonical, &ids(&[perm_b()])).await.unwrap();
    assert!(closed.is_error && closed.durability_failed);
    assert!(closed.snapshot.permissions.is_empty(), "unverified storage loss must empty cache");
    assert!(closed.snapshot.generation > before_gen);

    // A subsequent verified load confirms persisted state still applies active latches.
    // Persisted state still holds {A, B}; retained latch B must keep B hidden after recovery.
    let verified = store.load(&canonical).await.unwrap();
    assert!(verified.is_granted(perm_a()));
    assert!(!verified.is_granted(perm_b()), "retained latch B survives recovery load");
}

#[tokio::test]
async fn uncommitted_older_grant_cannot_slip_after_newer_revoke_absent_read() {
    let (_dir, canonical) = ws_dir();
    let mock = MockDataStore::new();
    let key = TrustStore::canonical_key(&canonical).unwrap();
    mock.seed(&key, rec(&canonical, 1, &[perm_b()]));
    let store = make_store(mock.clone(), Arc::new(AtomicBool::new(true)));
    store.load(&canonical).await.unwrap();

    // Older grant A is inside `set` BEFORE its write has reached DataStore, holding op_lock.
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    mock.lock().pre_apply_gates.push_back(Gate { entered: entered.clone(), release: release.clone() });
    let s_old = store.clone();
    let ws_old = canonical.clone();
    let a_ids = ids(&[perm_a()]);
    let old_grant = tokio::spawn(async move { s_old.grant(&ws_old, &a_ids).await });
    entered.notified().await;

    // Newer revoke of {A, B} latches immediately (before waiting on op_lock) and queues its CAS.
    // `perm_b` is currently cached, so its disappearance from `snapshot` proves latch installation.
    let s_rev = store.clone();
    let ws_rev = canonical.clone();
    let rev_ids = ids(&[perm_a(), perm_b()]);
    let rev_task = tokio::spawn(async move { s_rev.revoke(&ws_rev, &rev_ids).await });

    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while store.snapshot(&canonical).is_granted(perm_b()) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("revoke latch installed before waiting on op_lock");
    assert!(!store.snapshot(&canonical).is_granted(perm_a()), "latch denial precedes op_lock wait");
    assert_eq!(mock.read_stored(&key).unwrap()["permissions"], json!([perm_b()]), "no write yet");

    // Let older grant commit first; revoke then reads that committed state (never stale Absent).
    release.notify_one();
    old_grant.await.unwrap().unwrap();
    let rev_out = rev_task.await.unwrap().unwrap();
    assert!(!rev_out.is_error && !rev_out.durability_failed);
    assert!(!store.snapshot(&canonical).is_granted(perm_a()), "revoked A never reappears");
    let final_perms = mock.read_stored(&key).unwrap()["permissions"].clone();
    assert_eq!(final_perms, json!([]), "persisted state excludes A after serialized revoke");
}

#[tokio::test]
async fn load_read_during_latch_cannot_republish_revoked_id_after_latch_clears() {
    let (_dir, canonical) = ws_dir();
    let mock = MockDataStore::new();
    let key = TrustStore::canonical_key(&canonical).unwrap();
    mock.seed(&key, rec(&canonical, 1, &[perm_a(), perm_b()]));
    let store = make_store(mock.clone(), Arc::new(AtomicBool::new(true)));
    store.load(&canonical).await.unwrap();

    // Older load L captures stale {A,B} at `get` and stalls holding op_lock.
    let g_enter = Arc::new(Notify::new());
    let g_rel = Arc::new(Notify::new());
    mock.lock().get_gates.push_back(Gate { entered: g_enter.clone(), release: g_rel.clone() });
    let s_load = store.clone();
    let ws_load = canonical.clone();
    let slow_load = tokio::spawn(async move { s_load.load(&ws_load).await });
    g_enter.notified().await;

    // Revoke R latches while L is still blocked on DataStore read; L and R overlap on same seq.
    let s_rev = store.clone();
    let ws_rev = canonical.clone();
    let rev_task = tokio::spawn(async move { s_rev.revoke(&ws_rev, &ids(&[perm_a()])).await });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while store.snapshot(&canonical).is_granted(perm_a()) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("latch visible while older load still in flight");

    // L finishes its stale read first, then R commits; no post-clear stale republish.
    g_rel.notify_one();
    let _ = slow_load.await.unwrap();
    let rev_out = rev_task.await.unwrap().unwrap();
    assert!(!rev_out.is_error);
    let after = store.snapshot(&canonical);
    assert!(!after.is_granted(perm_a()));
    assert!(after.is_granted(perm_b()));
    assert!(mock.read_stored(&key).unwrap()["permissions"] == json!([perm_b()]));
}

#[tokio::test]
async fn historical_readback_does_not_clear_latches_and_failed_migration_fails_closed() {
    let (_dir, canonical) = ws_dir();
    let catalog = PermissionCatalog::new(
        2,
        vec![
            rcode_workspace_trust_contract::PermissionDefinition {
                id: "alpha".into(), introduced_in: 1, retired_in: None, grant_if: None,
            },
            rcode_workspace_trust_contract::PermissionDefinition {
                id: "beta".into(), introduced_in: 2, retired_in: None, grant_if: Some("alpha".into()),
            },
        ],
    )
    .unwrap();
    let mock = MockDataStore::new();
    let key = TrustStore::canonical_key(&canonical).unwrap();
    mock.seed(&key, rec(&canonical, 1, &["alpha"]));
    let store = TrustStore::with_catalog(Some(mock.clone()), root_scope(), Arc::new(|| true), catalog);
    assert!(store.refresh_storage_availability());

    // Failed `load` migration with still-Historical read-back -> Err and empty cache, never raw IDs.
    mock.lock().set_plans.push_back(SetPlan::Fail);
    assert!(store.load(&canonical).await.is_err());
    assert!(store.snapshot(&canonical).permissions.is_empty());

    // Revoke of grant_if-derived `beta` on Historical record: CAS fails and read-back is still
    // Historical `{alpha}` (lacks `beta`), which must NOT prove committed absence or clear latch.
    mock.lock().set_plans.push_back(SetPlan::Fail);
    let out = store.revoke(&canonical, &ids(&["beta"])).await.unwrap();
    assert!(out.is_error && out.durability_failed && out.warning.is_some());
    assert!(out.snapshot.permissions.is_empty());
    assert_eq!(mock.read_stored(&key).unwrap()["permission_version"], json!(1), "no overwrite on fail");

    // A later Current committed record containing `beta` must still honor the retained beta latch.
    mock.seed(&key, json!({
        "path": canonical.to_str().unwrap(),
        "permission_version": 2,
        "permissions": ["alpha", "beta"],
    }));
    let loaded = store.load(&canonical).await.unwrap();
    assert!(loaded.is_granted("alpha") && !loaded.is_granted("beta"));
}

#[tokio::test]
async fn conflict_retries_are_bounded_and_never_use_any() {
    let (_dir, canonical) = ws_dir();
    let mock = MockDataStore::new();
    let key = TrustStore::canonical_key(&canonical).unwrap();
    mock.seed(&key, rec(&canonical, 1, &[]));
    let store = make_store(mock.clone(), Arc::new(AtomicBool::new(true)));

    {
        let mut m = mock.lock();
        for _ in 0..3 {
            m.set_plans.push_back(SetPlan::Conflict);
        }
    }
    let g = store.grant(&canonical, &ids(&[perm_a()])).await.unwrap();
    assert!(!g.is_error);
    assert_eq!(mock.lock().set_calls, 4);
    {
        let m = mock.lock();
        assert_eq!(m.set_values.len(), m.set_calls);
    }
    assert_eq!(mock.lock().any_calls, 0);
    assert!(mock.lock().set_expectations.iter().all(|e| !matches!(e, DataExpectation::Any)));

    // Exhaust retry budget under persistent conflicts -> bounded attempts and non-durable result.
    {
        let mut m = mock.lock();
        m.set_plans.clear();
        for _ in 0..20 {
            m.set_plans.push_back(SetPlan::Conflict);
        }
        m.set_calls = 0;
    }
    let out = store.grant(&canonical, &ids(&[perm_b()])).await.unwrap();
    assert!(out.is_error && out.durability_failed);
    assert_eq!(mock.lock().set_calls, MAX_CAS_ATTEMPTS);
}

#[tokio::test]
async fn master_flag_storage_gating_and_quiesce_lifecycle() {
    let (_dir, canonical) = ws_dir();
    let mock = MockDataStore::new();
    let key = TrustStore::canonical_key(&canonical).unwrap();
    mock.seed(&key, rec(&canonical, 1, &[perm_a()]));
    let flag = Arc::new(AtomicBool::new(false));
    let store = make_store(mock.clone(), flag.clone());

    assert!(store.load(&canonical).await.unwrap().permissions.is_empty());
    assert!(store.snapshot(&canonical).permissions.is_empty());
    assert!(store.grant(&canonical, &ids(&[perm_a()])).await.is_err());
    assert!(store.list_records().await.unwrap().len() == 1);
    assert!(store.describe(&canonical).await.unwrap().permissions.contains(perm_a()));
    assert_eq!(mock.lock().set_calls, 0);

    // Revoke remains allowed while master switch is off.
    let rev = store.revoke(&canonical, &ids(&[perm_a()])).await.unwrap();
    assert!(!rev.is_error);
    assert_eq!(mock.read_stored(&key).unwrap()["permissions"], json!([]));

    // Storage disabled gate/load/mutation behavior.
    flag.store(true, Ordering::Relaxed);
    store.set_storage_enabled(false);
    assert_eq!(store.snapshot(&canonical).generation, 0);
    assert!(store.snapshot(&canonical).permissions.is_empty());
    assert!(store.load(&canonical).await.is_err());
    assert!(store.list_records().await.is_err());
    assert!(store.describe(&canonical).await.is_err());
    store.set_storage_enabled(true);

    // Late store binding.
    let absent = TrustStore::new(None, root_scope(), Arc::new(|| true));
    assert!(!absent.refresh_storage_availability());
    assert!(absent.load(&canonical).await.is_err());
    absent.set_store(mock.clone());
    assert!(absent.refresh_storage_availability());
    assert!(absent.load(&canonical).await.is_ok());

    // Seal rejects new operations; clear_memory drops cache without deleting records.
    store.seal();
    assert!(store.load(&canonical).await.is_err());
    assert!(store.grant(&canonical, &ids(&[perm_a()])).await.is_err());
    assert!(store.revoke(&canonical, &ids(&[perm_a()])).await.is_err());
    store.clear_memory();
    assert_eq!(store.snapshot(&canonical).generation, 0);
    assert!(mock.read_stored(&key).is_some());
}

#[tokio::test]
async fn single_cached_permission_revoke_reports_changed_true() {
    let (_dir, canonical) = ws_dir();
    let mock = MockDataStore::new();
    mock.seed(&TrustStore::canonical_key(&canonical).unwrap(), rec(&canonical, 1, &[perm_a()]));
    let store = make_store(mock, Arc::new(AtomicBool::new(true)));
    store.load(&canonical).await.unwrap();
    let out = store.revoke(&canonical, &ids(&[perm_a()])).await.unwrap();
    assert!(!out.is_error && out.changed, "revoking sole cached permission is an effective change");
    assert!(out.snapshot.permissions.is_empty());

    // Revoking an already-absent ID remains a NoOp.
    let noop = store.revoke(&canonical, &ids(&[perm_a()])).await.unwrap();
    assert!(!noop.changed);
}

#[tokio::test]
async fn hot_master_switch_bumps_generations_and_guards_inflight_load() {
    let (_dir, canonical) = ws_dir();
    let mock = MockDataStore::new();
    let key = TrustStore::canonical_key(&canonical).unwrap();
    mock.seed(&key, rec(&canonical, 1, &[perm_a()]));
    let flag = Arc::new(AtomicBool::new(true));
    let store = make_store(mock.clone(), flag.clone());

    let loaded = store.load(&canonical).await.unwrap();
    assert!(loaded.is_granted(perm_a()));
    let g1 = store.snapshot(&canonical).generation;

    flag.store(false, Ordering::Relaxed);
    let off = store.snapshot(&canonical);
    assert!(off.permissions.is_empty() && off.generation > g1);
    flag.store(true, Ordering::Relaxed);
    let on = store.snapshot(&canonical);
    assert!(on.generation > off.generation, "re-enable never reuses pre-disable generation");
    let max_gen = on.generation.max(loaded.generation);

    // In-flight load across a disable must return empty with a fresh generation.
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    mock.lock().get_gates.push_back(Gate { entered: entered.clone(), release: release.clone() });
    let s2 = store.clone();
    let ws2 = canonical.clone();
    let task = tokio::spawn(async move { s2.load(&ws2).await });
    entered.notified().await;
    flag.store(false, Ordering::Relaxed);
    assert!(store.snapshot(&canonical).permissions.is_empty());
    release.notify_one();
    let returned = task.await.unwrap().unwrap();
    assert!(returned.permissions.is_empty(), "in-flight load must not return non-empty after disable");
    assert!(returned.generation > max_gen);

    flag.store(true, Ordering::Relaxed);
    let reloaded = store.load(&canonical).await.unwrap();
    assert!(reloaded.is_granted(perm_a()));
    assert!(reloaded.generation > returned.generation);
}

#[tokio::test]
async fn gate3_revoke_stamp_precedes_hint_and_survives_lost_hint_regrant() {
    let (_dir, canonical) = ws_dir();
    let mock = MockDataStore::new();
    mock.seed(
        &TrustStore::canonical_key(&canonical).unwrap(),
        rec(&canonical, 1, &[perm_a(), perm_b()]),
    );
    let root = root_scope();
    let mut rx = root
        .event_bus()
        .subscribe(&topics::WORKSPACE_TRUST_CHANGED, ScopeFilter::All)
        .unwrap();
    let store = TrustStore::new(Some(mock.clone()), root, Arc::new(|| true));
    assert!(store.refresh_storage_availability());
    let gate = store.gate();

    let uncached = store.snapshot(&canonical);
    assert_eq!(uncached.generation, 0);
    assert!(!uncached.revocations_known);
    let loaded = store.load(&canonical).await.unwrap();
    assert!(loaded.revocations_known);
    assert_eq!(loaded.revocation_generations.get(perm_a()).copied().unwrap_or(0), 0);
    let admission_stamp = loaded.revocation_generations.get(perm_a()).copied().unwrap_or(0);
    let _ = rx.recv().await; // drain load hint

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    mock.lock().get_gates.push_back(Gate {
        entered: entered.clone(),
        release: release.clone(),
    });
    let s2 = store.clone();
    let ws2 = canonical.clone();
    let a_ids = ids(&[perm_a()]);
    let handle = tokio::spawn(async move { s2.revoke(&ws2, &a_ids).await });
    entered.notified().await;

    let env = tokio::time::timeout(std::time::Duration::from_millis(500), rx.recv())
        .await
        .expect("latch hint emitted before CAS read completes")
        .expect("broadcast channel open");
    let at_hint = gate.snapshot(&canonical);
    assert_eq!(at_hint.generation, env.payload.generation);
    assert_eq!(env.payload.permission_version, at_hint.permission_version);
    assert!(!at_hint.is_granted(perm_a()), "revoked permission absent at hint receipt");
    assert_eq!(
        at_hint.revocation_generations.get(perm_a()).copied(),
        Some(at_hint.generation),
        "revocation stamp published before hint and tied to bumped generation"
    );
    assert!(at_hint.generation > loaded.generation);

    release.notify_one();
    let out = handle.await.unwrap().unwrap();
    assert!(!out.is_error);
    let stamp_after_revoke = out.snapshot.revocation_generations[perm_a()];

    // Simulate a lost Broadcast hint: re-grant commits, consumer only re-queries snapshot.
    let regrant = store.grant(&canonical, &ids(&[perm_a()])).await.unwrap();
    assert!(regrant.snapshot.is_granted(perm_a()));
    assert!(regrant.snapshot.generation > stamp_after_revoke);
    assert!(regrant.snapshot.revocations_known);
    let now_stamp = regrant.snapshot.revocation_generations.get(perm_a()).copied().unwrap_or(0);
    assert!(now_stamp >= stamp_after_revoke);
    assert!(now_stamp > admission_stamp, "admission stamp before revoke is provably stale");

    // Later load and latch-clearing never lower or clear the stamp.
    let refreshed = store.load(&canonical).await.unwrap();
    assert_eq!(refreshed.revocation_generations.get(perm_a()).copied(), Some(now_stamp));
}

#[tokio::test]
async fn gate3_master_off_stamps_all_ten_once_per_epoch_and_retains_on_reenable() {
    let (_dir, canonical) = ws_dir();
    let mock = MockDataStore::new();
    mock.seed(
        &TrustStore::canonical_key(&canonical).unwrap(),
        rec(&canonical, 1, &[perm_a()]),
    );
    let flag = Arc::new(AtomicBool::new(true));
    let store = make_store(mock, flag.clone());

    let loaded = store.load(&canonical).await.unwrap();
    assert!(loaded.is_granted(perm_a()) && loaded.revocations_known);

    flag.store(false, Ordering::Relaxed);
    let off = store.snapshot(&canonical);
    assert!(off.permissions.is_empty());
    assert!(off.revocations_known);
    assert!(off.generation > loaded.generation);
    for id in rcode_workspace_trust_contract::CURRENT_PERMISSIONS {
        assert_eq!(off.revocation_generations.get(id).copied(), Some(off.generation));
    }

    // load/snapshot in the same disabled epoch never re-advance generation or blank stamps.
    let off_load = store.load(&canonical).await.unwrap();
    assert_eq!(off_load.generation, off.generation);
    assert!(off_load.permissions.is_empty());
    assert_eq!(off_load.revocation_generations, off.revocation_generations);

    // Rapid re-enable: stamps preserved, generation advances, load restores persisted grant.
    flag.store(true, Ordering::Relaxed);
    let on = store.snapshot(&canonical);
    assert!(on.generation > off.generation);
    for id in rcode_workspace_trust_contract::CURRENT_PERMISSIONS {
        assert_eq!(on.revocation_generations.get(id).copied(), Some(off.generation));
    }
    let reloaded = store.load(&canonical).await.unwrap();
    assert!(reloaded.is_granted(perm_a()));
    for id in rcode_workspace_trust_contract::CURRENT_PERMISSIONS {
        assert_eq!(reloaded.revocation_generations.get(id).copied(), Some(off.generation));
    }
}

#[tokio::test]
async fn gate3_failed_latch_and_ambiguous_err_keep_stamps_and_mark_unknown() {
    let (_dir, canonical) = ws_dir();
    let mock = MockDataStore::new();
    mock.seed(
        &TrustStore::canonical_key(&canonical).unwrap(),
        rec(&canonical, 1, &[perm_a(), perm_b()]),
    );
    let store = make_store(mock.clone(), Arc::new(AtomicBool::new(true)));
    store.load(&canonical).await.unwrap();

    store.revoke(&canonical, &ids(&[perm_a()])).await.unwrap();
    let stamp_a = store.snapshot(&canonical).revocation_generations[perm_a()];
    store.grant(&canonical, &ids(&[perm_a()])).await.unwrap();
    assert_eq!(store.snapshot(&canonical).revocation_generations[perm_a()], stamp_a);

    // Failed revoke retains latch and its stamp; CDF or failed retention never clears it.
    mock.lock().set_plans.push_back(SetPlan::Fail);
    let failed = store.revoke(&canonical, &ids(&[perm_b()])).await.unwrap();
    assert!(failed.is_error);
    assert!(!failed.snapshot.is_granted(perm_b()));
    let stamp_b = failed.snapshot.revocation_generations.get(perm_b()).copied().unwrap();
    assert!(stamp_b > 0);

    // CommittedDurabilityFailure on an unrelated commit retains all stamps.
    mock.lock().set_plans.push_back(SetPlan::Cdf);
    let cdf = store.grant(&canonical, &ids(&[perm_c()])).await.unwrap();
    assert!(cdf.durability_failed);
    assert_eq!(cdf.snapshot.revocation_generations.get(perm_a()), Some(&stamp_a));
    assert_eq!(cdf.snapshot.revocation_generations.get(perm_b()), Some(&stamp_b));

    // Explicit committed grant clears latch but not stamp.
    store.grant(&canonical, &ids(&[perm_b()])).await.unwrap();
    let after_grant = store.snapshot(&canonical);
    assert!(after_grant.is_granted(perm_b()));
    assert_eq!(after_grant.revocation_generations.get(perm_b()), Some(&stamp_b));

    // Ambiguous set Err + failing read-back: empty permissions, revocations_known=false, prior stamps kept.
    mock.lock().set_plans.push_back(SetPlan::FailAndGetFail);
    let unknown = store.grant(&canonical, &ids(&["config.local.execute"])).await.unwrap();
    assert!(unknown.is_error && unknown.durability_failed);
    assert!(unknown.snapshot.permissions.is_empty());
    assert!(!unknown.snapshot.revocations_known);
    assert_eq!(unknown.snapshot.revocation_generations.get(perm_a()), Some(&stamp_a));
    assert_eq!(unknown.snapshot.revocation_generations.get(perm_b()), Some(&stamp_b));
    let cached = store.snapshot(&canonical);
    assert!(!cached.revocations_known && cached.permissions.is_empty());
}
