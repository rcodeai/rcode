//! Isolated in-memory seams for WTR unit tests (`CTR-INV-07`; no cwd/env mutation, no sibling crates).

#![allow(dead_code)]

use crate::WorkspaceTrustExtension;
use rcode_core::{
    ConfigDocument, ConfigSourceAuthority, CoreError, CoreResult, EventReceiver, Extension, Scope,
    ScopeFilter,
};
use rcode_protocol::{
    ActivityCompletedEvent, DataApplied, DataCommit, DataEntry, DataExpectation, DataMutationOutcome,
    DataNamespace, DataRoot, DataScope, DataStore, ImageInput, OperationContext, OperationIdIssuer,
    OperationResult, SessionCloseOutcome, SessionController, SessionCreateResult, SessionDataAccess,
    SessionDataCapability, SessionDeleteOutcome, SessionId, SessionMeta, SessionModelPatch,
    StoreModelPatchOutcome, TurnAdmissionObserver, TurnCancelOutcome, TurnId, TurnSubmitResult,
};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

fn unsupported(what: &str) -> CoreError {
    CoreError::External {
        extension: "workspace_trust_test".to_string(),
        message: format!("{what} is unsupported in test seam"),
    }
}

fn map_key(scope: DataScope, namespace: &str, key: &str) -> (String, String, String) {
    let scope_tag = match scope {
        DataScope::Local => "local",
        DataScope::Shared => "shared",
    };
    (scope_tag.to_string(), namespace.to_string(), key.to_string())
}

pub struct MemDataStore {
    root: DataRoot,
    pub available: AtomicBool,
    pub fail_sets: AtomicBool,
    records: Mutex<HashMap<(String, String, String), DataEntry>>,
    pub scopes_seen: Mutex<Vec<DataScope>>,
    pub gets: AtomicUsize,
    pub sets: AtomicUsize,
    pub removes: AtomicUsize,
    pub clears: AtomicUsize,
}

impl MemDataStore {
    pub fn new(root_path: &Path) -> Self {
        Self {
            root: DataRoot::new(root_path.to_path_buf()).expect("absolute data root"),
            available: AtomicBool::new(true),
            fail_sets: AtomicBool::new(false),
            records: Mutex::new(HashMap::new()),
            scopes_seen: Mutex::new(Vec::new()),
            gets: AtomicUsize::new(0),
            sets: AtomicUsize::new(0),
            removes: AtomicUsize::new(0),
            clears: AtomicUsize::new(0),
        }
    }

    fn note_scope(&self, scope: DataScope) {
        self.scopes_seen.lock().unwrap().push(scope);
    }

    pub fn local_entries(&self, namespace: &str) -> Vec<(String, Value, u64)> {
        let mut out: Vec<_> = self
            .records
            .lock()
            .unwrap()
            .iter()
            .filter(|((scope, ns, _), _)| scope == "local" && ns == namespace)
            .map(|((_, _, key), entry)| (key.clone(), entry.value.clone(), entry.revision))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    pub fn seed_local(&self, namespace: &str, key: &str, value: Value) {
        let mut records = self.records.lock().unwrap();
        let entry = records.entry(map_key(DataScope::Local, namespace, key)).or_insert(DataEntry {
            value: Value::Null,
            revision: 0,
        });
        entry.value = value;
        entry.revision += 1;
    }

    pub fn reset_counters(&self) {
        self.gets.store(0, Ordering::SeqCst);
        self.sets.store(0, Ordering::SeqCst);
        self.removes.store(0, Ordering::SeqCst);
        self.clears.store(0, Ordering::SeqCst);
        self.scopes_seen.lock().unwrap().clear();
    }
}

#[async_trait::async_trait]
impl DataStore for MemDataStore {
    fn data_root(&self) -> CoreResult<DataRoot> {
        if self.available.load(Ordering::SeqCst) {
            Ok(self.root.clone())
        } else {
            Err(unsupported("data root"))
        }
    }

    async fn extension_dir(&self, scope: DataScope, extension: &str) -> CoreResult<PathBuf> {
        self.note_scope(scope);
        Ok(self.root.path().join("extensions").join(extension))
    }

    async fn get(&self, scope: DataScope, namespace: &DataNamespace, key: &str) -> CoreResult<Option<DataEntry>> {
        self.note_scope(scope);
        self.gets.fetch_add(1, Ordering::SeqCst);
        if !self.available.load(Ordering::SeqCst) {
            return Err(unsupported("DataStore get"));
        }
        Ok(self.records.lock().unwrap().get(&map_key(scope, namespace.as_str(), key)).cloned())
    }

    async fn contains(&self, scope: DataScope, namespace: &DataNamespace, key: &str) -> CoreResult<bool> {
        self.note_scope(scope);
        Ok(self.records.lock().unwrap().contains_key(&map_key(scope, namespace.as_str(), key)))
    }

    async fn keys(&self, scope: DataScope, namespace: &DataNamespace) -> CoreResult<Vec<String>> {
        self.note_scope(scope);
        if !self.available.load(Ordering::SeqCst) {
            return Err(unsupported("DataStore keys"));
        }
        let mut keys: Vec<String> = self
            .records
            .lock()
            .unwrap()
            .keys()
            .filter(|(s, ns, _)| s == (if scope == DataScope::Local { "local" } else { "shared" }) && ns == namespace.as_str())
            .map(|(_, _, key)| key.clone())
            .collect();
        keys.sort();
        Ok(keys)
    }

    async fn set(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome> {
        self.note_scope(scope);
        self.sets.fetch_add(1, Ordering::SeqCst);
        if !self.available.load(Ordering::SeqCst) || self.fail_sets.load(Ordering::SeqCst) {
            return Err(unsupported("DataStore set"));
        }
        let map_key = map_key(scope, namespace.as_str(), key);
        let mut records = self.records.lock().unwrap();
        let current = records.get(&map_key).cloned();
        let allowed = match expectation {
            DataExpectation::Any => true,
            DataExpectation::Absent => current.is_none(),
            DataExpectation::Revision(revision) => {
                current.as_ref().is_some_and(|entry| entry.revision == revision)
            }
        };
        if !allowed {
            return Ok(DataMutationOutcome::Conflict { current });
        }
        let next_revision = current.as_ref().map_or(1, |entry| entry.revision + 1);
        if current.as_ref().is_some_and(|entry| entry.value == value) {
            return Ok(DataMutationOutcome::Unchanged);
        }
        let entry = DataEntry { value, revision: next_revision };
        records.insert(map_key, entry.clone());
        Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Set(entry) }))
    }

    async fn remove(&self, scope: DataScope, namespace: &DataNamespace, key: &str, _expectation: DataExpectation) -> CoreResult<DataMutationOutcome> {
        self.note_scope(scope);
        self.removes.fetch_add(1, Ordering::SeqCst);
        self.records.lock().unwrap().remove(&map_key(scope, namespace.as_str(), key));
        Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Removed }))
    }

    async fn clear(&self, scope: DataScope, namespace: &DataNamespace) -> CoreResult<DataMutationOutcome> {
        self.note_scope(scope);
        self.clears.fetch_add(1, Ordering::SeqCst);
        self.records
            .lock()
            .unwrap()
            .retain(|(s, ns, _), _| !(s == (if scope == DataScope::Local { "local" } else { "shared" }) && ns == namespace.as_str()));
        Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Cleared { removed: 0 } }))
    }

    fn current_session_data(&self, _scope: &Scope) -> CoreResult<Arc<dyn SessionDataCapability>> {
        Err(unsupported("current session data"))
    }

    async fn open_session_data(&self, _scope: &Scope, _session_id: &SessionId) -> CoreResult<Box<dyn SessionDataAccess>> {
        Err(unsupported("open session data"))
    }
}

#[derive(Default)]
pub struct StubSessionController {
    pub live: Mutex<Vec<SessionMeta>>,
    pub list_calls: AtomicUsize,
    pub attach_calls: AtomicUsize,
    pub create_calls: AtomicUsize,
}

#[async_trait::async_trait]
impl SessionController for StubSessionController {
    async fn create_session(
        &self,
        _operation: OperationContext,
        _title: Option<String>,
        _tags: Vec<String>,
        _metadata: BTreeMap<String, String>,
        _directory: Option<PathBuf>,
        _role: Option<String>,
    ) -> CoreResult<OperationResult<SessionCreateResult>> {
        self.create_calls.fetch_add(1, Ordering::SeqCst);
        Err(unsupported("create_session"))
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.live.lock().unwrap().clone())
    }

    async fn attach_session(&self, _operation: OperationContext, _session_id: &SessionId) -> CoreResult<OperationResult<SessionMeta>> {
        self.attach_calls.fetch_add(1, Ordering::SeqCst);
        Err(unsupported("attach_session"))
    }

    async fn close_session(&self, _operation: OperationContext, _session_id: &SessionId, _reason: String) -> CoreResult<OperationResult<SessionCloseOutcome>> {
        Err(unsupported("close_session"))
    }

    async fn delete_session_confirmed(&self, _operation: OperationContext, _session_id: &SessionId) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
        Err(unsupported("delete_session_confirmed"))
    }

    async fn update_session_metadata(&self, _operation: OperationContext, _session_id: &SessionId, _metadata: BTreeMap<String, Option<String>>) -> CoreResult<OperationResult<SessionMeta>> {
        Err(unsupported("update_session_metadata"))
    }

    async fn patch_session_model(&self, _operation: OperationContext, _session_id: &SessionId, _patch: SessionModelPatch) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
        Err(unsupported("patch_session_model"))
    }

    async fn cancel_turn(&self, _operation: OperationContext, _session_id: &SessionId, _turn_id: Option<&TurnId>) -> CoreResult<OperationResult<TurnCancelOutcome>> {
        Err(unsupported("cancel_turn"))
    }

    async fn submit_turn_and_wait(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _turn_id: TurnId,
        _input: String,
        _images: Vec<ImageInput>,
        _source_frontend: String,
        _admission: Option<Arc<dyn TurnAdmissionObserver>>,
    ) -> CoreResult<OperationResult<TurnSubmitResult>> {
        Err(unsupported("submit_turn_and_wait"))
    }
}

pub struct Harness {
    pub root: Scope,
    pub authority: ConfigSourceAuthority,
    pub data_store: Arc<MemDataStore>,
    pub sessions: Arc<StubSessionController>,
    pub extension: Arc<WorkspaceTrustExtension>,
    pub issuer: OperationIdIssuer,
    pub _temp: tempfile::TempDir,
    pub base_dir: PathBuf,
}

impl Harness {
    pub fn unstarted(with_data_store: bool) -> Self {
        let temp = tempfile::tempdir().expect("tempdir");
        let base_dir = std::fs::canonicalize(temp.path()).expect("canonical tempdir");
        let (root, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
        let data_store = Arc::new(MemDataStore::new(&base_dir));
        if with_data_store {
            root.register_service::<dyn DataStore>(data_store.clone()).unwrap();
        }
        let sessions = Arc::new(StubSessionController::default());
        root.register_service::<dyn SessionController>(sessions.clone()).unwrap();
        let extension = Arc::new(WorkspaceTrustExtension::with_base_dir(Some(base_dir.clone())));
        Self { root, authority, data_store, sessions, extension, issuer: OperationIdIssuer::new(), _temp: temp, base_dir }
    }

    pub async fn start(with_data_store: bool) -> Self {
        let harness = Self::unstarted(with_data_store);
        harness.init_and_post_init().await;
        harness
    }

    pub async fn init_and_post_init(&self) {
        self.extension.init(&self.root).await.expect("WTR init");
        self.root.config_store().freeze_startup().expect("freeze startup");
        self.extension.post_init(&self.root).await.expect("WTR post_init");
    }

    pub fn workspace(&self, name: &str) -> PathBuf {
        let dir = self.base_dir.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::canonicalize(&dir).unwrap()
    }

    pub fn add_session(&self, id: &str, directory: Option<PathBuf>) -> SessionMeta {
        let meta = SessionMeta {
            session_id: SessionId(id.to_string()),
            title: None,
            directory,
            created_at_ms: SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        self.sessions.live.lock().unwrap().push(meta.clone());
        meta
    }

    pub fn operation(&self) -> OperationContext {
        OperationContext::new(self.issuer.issue().unwrap())
    }

    pub fn activity_receiver(&self) -> EventReceiver<ActivityCompletedEvent> {
        self.root.event_bus().subscribe(&rcode_protocol::topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap()
    }

    pub async fn run_on(&self, scope: &Scope, line: &str, ctx: rcode_protocol::CommandContext, with_permit: bool) -> CoreResult<rcode_protocol::CommandOutput> {
        let registry: Arc<rcode_protocol::CommandRegistry> = self.root.require_service().unwrap();
        let prepared = registry.prepare(line)?;
        let operation = if with_permit { Some(self.operation()) } else { None };
        registry.execute(scope, operation, &ctx, prepared).await
    }

    pub async fn run(&self, line: &str, ctx: rcode_protocol::CommandContext) -> CoreResult<rcode_protocol::CommandOutput> {
        let registry: Arc<rcode_protocol::CommandRegistry> = self.root.require_service().unwrap();
        let prepared = registry.prepare(line)?;
        let with_permit = prepared.kind() == rcode_protocol::CommandKind::Action;
        let operation = if with_permit { Some(self.operation()) } else { None };
        registry.execute(&self.root, operation, &ctx, prepared).await
    }
}
