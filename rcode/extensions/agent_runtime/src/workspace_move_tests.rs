//! Real runtime lifecycle tests for root `WorkspaceMoves` (`AGT-API-12`, `AGT-ACC-52`).

use crate::config_bindings::SessionSettingsInit;
use crate::memory::InMemorySessionStore;
use crate::runtime::{activated_test_runtime, RuntimeCore};
use crate::util::lock_or_recover;
use async_trait::async_trait;
use rcode_core::{ConfigDocument, CoreError, CoreResult, Scope, ScopeFilter};
use rcode_protocol::{
    topics, ActivityStatus, MoveOutcome, OperationContext, OperationId, OperationIdIssuer, SessionController,
    SessionId, SessionLease, SessionMeta, SessionModelPatch, SessionSettingsInitializer,
    SessionStore, StoreDeleteOutcome, StoreModelPatchOutcome, WorkspaceMoves, WorkspaceScopes,
    WorkspaceStorageEntry,
};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use uuid::Uuid;

static TEST_OPERATION_IDS: LazyLock<OperationIdIssuer> =
    LazyLock::new(OperationIdIssuer::new);

fn next_operation_id() -> OperationId {
    TEST_OPERATION_IDS.issue().expect("issue operation id")
}

fn operation_with_id() -> (OperationContext, OperationId) {
    let id = next_operation_id();
    (OperationContext::new(id.clone()), id)
}

struct TestGate {
    entered: Arc<tokio::sync::Notify>,
    proceed: Arc<tokio::sync::Notify>,
}

impl TestGate {
    fn new() -> (Self, GateControl) {
        let entered = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        (
            Self {
                entered: Arc::clone(&entered),
                proceed: Arc::clone(&proceed),
            },
            GateControl { entered, proceed },
        )
    }

    async fn pause(self) {
        self.entered.notify_one();
        tokio::time::timeout(Duration::from_secs(5), self.proceed.notified())
            .await
            .expect("test gate released before timeout");
    }
}

#[derive(Clone)]
struct GateControl {
    entered: Arc<tokio::sync::Notify>,
    proceed: Arc<tokio::sync::Notify>,
}

enum InjectedFailure {
    Precommit,
    Cancelled,
}

fn store_error(message: impl Into<String>) -> CoreError {
    CoreError::External {
        extension: "session_store".to_string(),
        message: message.into(),
    }
}

/// Session store over the real in-memory lease/data engine, adding controllable move
/// primitives, workspace-binding directory projection and deterministic lifecycle gates.
struct TestMoveStore {
    inner: InMemorySessionStore,
    metas: Mutex<HashMap<SessionId, SessionMeta>>,
    workspaces: Mutex<HashMap<PathBuf, WorkspaceStorageEntry>>,
    storage_base: PathBuf,

    relocate_calls: AtomicUsize,
    session_move_calls: AtomicUsize,
    load_calls: AtomicUsize,

    load_gate: Mutex<Option<TestGate>>,
    lease_gate: Mutex<Option<TestGate>>,
    create_gate: Mutex<Option<TestGate>>,
    delete_gate: Mutex<Option<TestGate>>,
    relocate_gate: Mutex<Option<TestGate>>,
    session_move_gate: Mutex<Option<TestGate>>,
    created_session_id: Mutex<Option<SessionId>>,

    relocate_warning: AtomicBool,
    session_move_warning: AtomicBool,
    next_relocate_failure: Mutex<Option<InjectedFailure>>,
    next_session_move_failure: Mutex<Option<InjectedFailure>>,
}

impl TestMoveStore {
    fn new(storage_base: &Path) -> Self {
        Self {
            inner: InMemorySessionStore::new(),
            metas: Mutex::new(HashMap::new()),
            workspaces: Mutex::new(HashMap::new()),
            storage_base: storage_base.to_path_buf(),
            relocate_calls: AtomicUsize::new(0),
            session_move_calls: AtomicUsize::new(0),
            load_calls: AtomicUsize::new(0),
            load_gate: Mutex::new(None),
            lease_gate: Mutex::new(None),
            create_gate: Mutex::new(None),
            delete_gate: Mutex::new(None),
            relocate_gate: Mutex::new(None),
            session_move_gate: Mutex::new(None),
            created_session_id: Mutex::new(None),
            relocate_warning: AtomicBool::new(false),
            session_move_warning: AtomicBool::new(false),
            next_relocate_failure: Mutex::new(None),
            next_session_move_failure: Mutex::new(None),
        }
    }

    fn bind_workspace(&self, directory: &Path) -> WorkspaceStorageEntry {
        let mut entries = lock_or_recover(&self.workspaces);
        if let Some(existing) = entries.get(directory) {
            return existing.clone();
        }
        let id = Uuid::new_v4().to_string();
        let entry = WorkspaceStorageEntry {
            id: id.clone(),
            directory: directory.to_path_buf(),
            root: self.storage_base.join("workspaces").join(&id),
        };
        entries.insert(directory.to_path_buf(), entry.clone());
        entry
    }

    /// Simulates an offline/manual move outside runtime ownership: only binding metadata
    /// and projected directories change, with no runtime move primitive or notification.
    fn simulate_offline_relocate(&self, from: &Path, to: &Path) -> WorkspaceStorageEntry {
        let mut entries = lock_or_recover(&self.workspaces);
        let mut entry = entries
            .remove(from)
            .expect("source workspace must be bound");
        entry.directory = to.to_path_buf();
        entries.insert(to.to_path_buf(), entry.clone());
        let mut metas = lock_or_recover(&self.metas);
        for meta in metas.values_mut() {
            if meta.directory.as_deref() == Some(from) {
                meta.directory = Some(to.to_path_buf());
            }
        }
        entry
    }

    fn relocate_call_count(&self) -> usize {
        self.relocate_calls.load(Ordering::SeqCst)
    }

    fn session_move_call_count(&self) -> usize {
        self.session_move_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl SessionStore for TestMoveStore {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        self.inner.create_session(meta.clone()).await?;
        let session_id = meta.session_id.clone();
        let directory = meta.directory.clone();
        lock_or_recover(&self.metas).insert(session_id.clone(), meta);
        if let Some(directory) = directory {
            self.bind_workspace(&directory);
        }
        *lock_or_recover(&self.created_session_id) = Some(session_id);
        let create_gate = lock_or_recover(&self.create_gate).take();
        if let Some(gate) = create_gate {
            gate.pause().await;
        }
        Ok(())
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        let mut metas: Vec<SessionMeta> =
            lock_or_recover(&self.metas).values().cloned().collect();
        metas.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
        Ok(metas)
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.load_calls.fetch_add(1, Ordering::SeqCst);
        let load_gate = lock_or_recover(&self.load_gate).take();
        if let Some(gate) = load_gate {
            gate.pause().await;
        }
        lock_or_recover(&self.metas)
            .get(session_id)
            .cloned()
            .ok_or_else(|| store_error(format!("session not found: {}", session_id.0)))
    }

    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        let mut outcome = self.inner.patch_session_model(session_id, patch).await?;
        if let Some(current) = lock_or_recover(&self.metas).get(session_id) {
            outcome.meta.directory = current.directory.clone();
        }
        lock_or_recover(&self.metas).insert(session_id.clone(), outcome.meta.clone());
        Ok(outcome)
    }

    async fn initialize_session_settings(
        &self,
        session_id: &SessionId,
        initializer: &dyn SessionSettingsInitializer,
    ) -> CoreResult<StoreModelPatchOutcome> {
        let mut outcome = self
            .inner
            .initialize_session_settings(session_id, initializer)
            .await?;
        if let Some(current) = lock_or_recover(&self.metas).get(session_id) {
            outcome.meta.directory = current.directory.clone();
        }
        lock_or_recover(&self.metas).insert(session_id.clone(), outcome.meta.clone());
        Ok(outcome)
    }

    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<StoreDeleteOutcome> {
        let delete_gate = lock_or_recover(&self.delete_gate).take();
        if let Some(gate) = delete_gate {
            gate.pause().await;
        }
        let outcome = self.inner.delete_session(session_id).await?;
        if matches!(outcome, StoreDeleteOutcome::Deleted) {
            lock_or_recover(&self.metas).remove(session_id);
        }
        Ok(outcome)
    }

    async fn lease_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Arc<dyn SessionLease>> {
        let lease_gate = lock_or_recover(&self.lease_gate).take();
        if let Some(gate) = lease_gate {
            gate.pause().await;
        }
        self.inner.lease_session(session_id).await
    }

    async fn try_lease_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Arc<dyn SessionLease>> {
        self.inner.try_lease_session(session_id).await
    }

    async fn move_session(
        &self,
        session_id: &SessionId,
        to: &Path,
    ) -> CoreResult<MoveOutcome<SessionMeta>> {
        self.session_move_calls.fetch_add(1, Ordering::SeqCst);
        let session_move_gate = lock_or_recover(&self.session_move_gate).take();
        if let Some(gate) = session_move_gate {
            gate.pause().await;
        }
        let warning = self.session_move_warning.load(Ordering::SeqCst);
        let current = lock_or_recover(&self.metas)
            .get(session_id)
            .cloned()
            .ok_or_else(|| store_error(format!("session not found: {}", session_id.0)))?;
        if current.directory.as_deref() == Some(to) {
            return Ok(MoveOutcome {
                value: current,
                durability_warning: false,
            });
        }
        // Real nonblocking store lease check: a held lease fails fast without waiting or
        // overwriting, and the try-lock is retained across the transfer commit.
        let _lease = self.inner.try_lease_session(session_id).await?;
        if let Some(failure) = lock_or_recover(&self.next_session_move_failure).take() {
            return Err(match failure {
                InjectedFailure::Precommit => store_error("injected session move failure"),
                InjectedFailure::Cancelled => CoreError::Cancelled,
            });
        }
        self.bind_workspace(to);
        let mut updated = current;
        updated.directory = Some(to.to_path_buf());
        lock_or_recover(&self.metas).insert(session_id.clone(), updated.clone());
        Ok(MoveOutcome {
            value: updated,
            durability_warning: warning,
        })
    }

    async fn relocate_workspace(
        &self,
        from: &Path,
        to: &Path,
    ) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        self.relocate_calls.fetch_add(1, Ordering::SeqCst);
        let relocate_gate = lock_or_recover(&self.relocate_gate).take();
        if let Some(gate) = relocate_gate {
            gate.pause().await;
        }
        let warning = self.relocate_warning.load(Ordering::SeqCst);
        if from == to {
            let entry = lock_or_recover(&self.workspaces)
                .get(from)
                .cloned()
                .ok_or_else(|| store_error("unbound workspace source"))?;
            return Ok(MoveOutcome {
                value: entry,
                durability_warning: false,
            });
        }
        let mut entry = lock_or_recover(&self.workspaces)
            .get(from)
            .cloned()
            .ok_or_else(|| store_error("unbound workspace source"))?;
        if lock_or_recover(&self.workspaces)
            .get(to)
            .is_some_and(|other| other.id != entry.id)
        {
            return Err(store_error("destination workspace already bound"));
        }
        // Nonblocking lease checks for every affected session before any mutation.
        let affected: Vec<SessionId> = lock_or_recover(&self.metas)
            .values()
            .filter(|meta| meta.directory.as_deref() == Some(from))
            .map(|meta| meta.session_id.clone())
            .collect();
        let mut held = Vec::new();
        for session_id in &affected {
            held.push(self.inner.try_lease_session(session_id).await?);
        }
        if let Some(failure) = lock_or_recover(&self.next_relocate_failure).take() {
            return Err(match failure {
                InjectedFailure::Precommit => store_error("injected workspace move failure"),
                InjectedFailure::Cancelled => CoreError::Cancelled,
            });
        }
        entry.directory = to.to_path_buf();
        {
            let mut entries = lock_or_recover(&self.workspaces);
            entries.remove(from);
            entries.insert(to.to_path_buf(), entry.clone());
        }
        {
            let mut metas = lock_or_recover(&self.metas);
            for meta in metas.values_mut() {
                if meta.directory.as_deref() == Some(from) {
                    meta.directory = Some(to.to_path_buf());
                }
            }
        }
        drop(held);
        Ok(MoveOutcome {
            value: entry,
            durability_warning: warning,
        })
    }
}

struct TempTree {
    base: PathBuf,
}

impl TempTree {
    fn new() -> Self {
        let raw = std::env::temp_dir().join(format!("rcode-ws03-move-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&raw).expect("create temp workspace base");
        let base = std::fs::canonicalize(&raw).expect("canonicalize temp base");
        Self { base }
    }

    fn dir(&self, name: &str) -> PathBuf {
        let path = self.base.join(name);
        std::fs::create_dir_all(&path).expect("create workspace directory");
        std::fs::canonicalize(path).expect("canonicalize workspace directory")
    }
}

impl Drop for TempTree {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

struct Fixture {
    temp: TempTree,
    root: Scope,
    runtime: Arc<RuntimeCore>,
    store: Arc<TestMoveStore>,
    moves: Arc<dyn WorkspaceMoves>,
}

impl Fixture {
    fn new() -> Self {
        let temp = TempTree::new();
        let root = Scope::new_root(ConfigDocument::new());
        let store = Arc::new(TestMoveStore::new(&temp.base));
        let store_service: Arc<dyn SessionStore> = store.clone();
        root.register_service::<dyn SessionStore>(store_service)
            .expect("register session store");
        let runtime = activated_test_runtime(root.clone());
        let moves = root
            .service::<dyn WorkspaceMoves>()
            .expect("WorkspaceMoves must be registered on root services");
        Self {
            temp,
            root,
            runtime,
            store,
            moves,
        }
    }

    fn dir(&self, name: &str) -> PathBuf {
        self.temp.dir(name)
    }

    fn moves_service(&self) -> Arc<dyn WorkspaceMoves> {
        Arc::clone(&self.moves)
    }
}

fn base_meta(session_id: &SessionId, directory: &Path) -> SessionMeta {
    SessionMeta {
        session_id: session_id.clone(),
        directory: Some(directory.to_path_buf()),
        title: None,
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: serde_json::Map::new(),
    }
}

async fn seed_offline(fixture: &Fixture, session_id: &SessionId, directory: &Path) -> SessionMeta {
    fixture.store.bind_workspace(directory);
    let mut meta = base_meta(session_id, directory);
    let init = SessionSettingsInit::new(&fixture.runtime.config_bindings, fixture.runtime.root.config())
        .expect("build session settings initializer");
    SessionSettingsInitializer::initialize(&init, &mut meta).expect("initialize frozen settings");
    fixture
        .store
        .create_session(meta.clone())
        .await
        .expect("seed offline session");
    meta
}

async fn create_live_session(fixture: &Fixture, directory: &Path) -> SessionId {
    let (operation, _) = operation_with_id();
    let result = fixture
        .runtime
        .create_session(
            operation,
            Some("move-fixture".to_string()),
            Vec::new(),
            BTreeMap::new(),
            Some(directory.to_path_buf()),
            None,
        )
        .await
        .expect("create live session");
    result.outcome.meta.session_id
}

fn assert_admission_rejected(error: CoreError) {
    match error {
        CoreError::External { extension, message } => {
            assert_eq!(extension, "agent_runtime", "unexpected error extension");
            assert!(
                message.starts_with("move admission rejected"),
                "unexpected admission error message: {message}"
            );
        }
        other => panic!("expected move admission rejection, got {other:?}"),
    }
}

fn assert_no_move_events(
    ws_rx: &mut rcode_core::EventReceiver<rcode_protocol::WorkspaceMovedEvent>,
    session_rx: &mut rcode_core::EventReceiver<rcode_protocol::SessionMovedEvent>,
) {
    assert!(ws_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(session_rx.drain_observer_snapshot().unwrap().is_empty());
}

// Spec: AGT-API-12, AGT-ACC-52(a)
#[test]
fn ws03_move_service_is_root_service_with_exact_trait_object() {
    let fixture = Fixture::new();
    let root_moves = fixture
        .root
        .service::<dyn WorkspaceMoves>()
        .expect("root WorkspaceMoves registered");
    assert!(Arc::ptr_eq(&root_moves, &fixture.moves));
    let child = fixture.root.fork();
    let child_moves = child
        .service::<dyn WorkspaceMoves>()
        .expect("child inherits root service without shadowing");
    assert!(Arc::ptr_eq(&child_moves, &root_moves));
}

// Spec: AGT-API-12, AGT-ACC-52(c/d/e)
#[tokio::test]
async fn ws03_workspace_move_commits_and_cold_attach_rebinds_target_scope() {
    let fixture = Fixture::new();
    let from = fixture.dir("source");
    let to = fixture.dir("destination");
    let sid = SessionId::new("ws03-ws-cold");
    seed_offline(&fixture, &sid, &from).await;
    let bound_entry = fixture.store.bind_workspace(&from);

    // First attach initializes nothing further, then close leaves a stored-only session
    // with frozen settings captured from a real runtime lifecycle.
    let (attach_op, _) = operation_with_id();
    let attached = fixture
        .runtime
        .attach_session(attach_op, &sid)
        .await
        .expect("initial attach")
        .outcome;
    let frozen_metadata = attached.metadata.clone();
    let frozen_extra = attached.extra.clone();
    let (close_op, _) = operation_with_id();
    fixture
        .runtime
        .close_session(close_op, &sid, "offline before move".to_string())
        .await
        .expect("close before move");
    assert!(fixture.runtime.live_status_paths(&sid).is_none());

    let mut ws_root_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::Exact(fixture.root.id()))
        .unwrap();
    let mut ws_all_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::All)
        .unwrap();
    let child_scope = fixture.root.fork();
    let mut ws_child_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::Exact(child_scope.id()))
        .unwrap();
    let mut session_move_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::All)
        .unwrap();
    let mut created_obs = fixture
        .root
        .event_bus()
        .subscribe_observer(&topics::SESSION_CREATED, ScopeFilter::All)
        .unwrap();
    let mut closed_obs = fixture
        .root
        .event_bus()
        .subscribe_observer(&topics::SESSION_CLOSED, ScopeFilter::All)
        .unwrap();
    let mut deleted_obs = fixture
        .root
        .event_bus()
        .subscribe_observer(&topics::SESSION_DELETED, ScopeFilter::All)
        .unwrap();

    let (move_op, move_id) = operation_with_id();
    let result = fixture
        .moves
        .move_workspace(move_op, &from, &to)
        .await
        .expect("workspace move must commit");
    assert_eq!(result.operation_id, move_id);
    assert!(!result.outcome.durability_warning);
    assert_eq!(result.outcome.value.id, bound_entry.id);
    assert_eq!(result.outcome.value.root, bound_entry.root);
    assert_eq!(result.outcome.value.directory, to);
    assert_eq!(fixture.store.relocate_call_count(), 1);

    // Cold subscribers / non-root selectors receive nothing; root subscribers receive one.
    let root_events = ws_root_rx.drain_observer_snapshot().unwrap();
    assert_eq!(root_events.len(), 1);
    assert_eq!(ws_all_rx.drain_observer_snapshot().unwrap().len(), 1);
    assert!(ws_child_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(session_move_rx.drain_observer_snapshot().unwrap().is_empty());
    let envelope = &root_events[0];
    assert_eq!(envelope.scope_id, fixture.root.id());
    assert_eq!(envelope.topic, "workspace.moved");
    let payload = envelope.payload.as_ref();
    assert_eq!(payload.operation_id, move_id);
    assert_eq!(payload.source_directory, from);
    assert_eq!(payload.destination_directory, to);
    assert_eq!(payload.workspace_id, bound_entry.id);
    let mut serialized_keys: Vec<String> = serde_json::to_value(payload)
        .unwrap()
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    serialized_keys.sort();
    assert_eq!(
        serialized_keys,
        vec![
            "destination_directory",
            "operation_id",
            "source_directory",
            "workspace_id"
        ]
    );

    // Move synthesized zero session lifecycle events.
    assert!(created_obs.drain_observer_snapshot().unwrap().is_empty());
    assert!(closed_obs.drain_observer_snapshot().unwrap().is_empty());
    assert!(deleted_obs.drain_observer_snapshot().unwrap().is_empty());

    // Offline store projection now reports target directory; no live handle exists yet.
    assert_eq!(
        fixture.store.load_session(&sid).await.unwrap().directory,
        Some(to.clone())
    );
    assert!(fixture.runtime.live_status_paths(&sid).is_none());

    // Cold attach recognizes new canonical directory, fresh Workspace Scope membership,
    // and preserved frozen settings/history metadata without recapturing settings.
    let (reattach_op, _) = operation_with_id();
    let reattached = fixture
        .runtime
        .attach_session(reattach_op, &sid)
        .await
        .expect("cold attach after relocation")
        .outcome;
    assert_eq!(reattached.directory, Some(to.clone()));
    assert_eq!(reattached.metadata, frozen_metadata);
    assert_eq!(reattached.extra, frozen_extra);
    assert_eq!(reattached.session_id, sid);

    let paths = fixture.runtime.live_status_paths(&sid).expect("live paths");
    assert_eq!(paths.directory.as_deref(), Some(to.as_path()));
    let scopes = fixture
        .root
        .service::<dyn WorkspaceScopes>()
        .expect("WorkspaceScopes service");
    assert!(scopes
        .workspace_for_session(&sid, paths.scope_id)
        .is_some());
    assert!(scopes
        .workspace_for_directory(to.to_str().unwrap())
        .is_some());
    assert!(scopes
        .workspace_for_directory(from.to_str().unwrap())
        .is_none());

    // Reattach while live is an idempotent no-op on the same incarnation.
    let (dup_op, _) = operation_with_id();
    let duplicate = fixture
        .runtime
        .attach_session(dup_op, &sid)
        .await
        .expect("idempotent attach")
        .outcome;
    assert_eq!(duplicate.directory, Some(to));
    assert_eq!(
        fixture.runtime.live_status_paths(&sid).unwrap().scope_id,
        paths.scope_id
    );
}

// Spec: AGT-API-12, AGT-ACC-52(c/d)
#[tokio::test]
async fn ws03_session_move_cross_workspace_commits_and_rebinds_cold_attach() {
    let fixture = Fixture::new();
    let from = fixture.dir("src-ws");
    let to = fixture.dir("dst-ws");
    let unrelated = fixture.dir("unrelated-live");
    let sid = SessionId::new("ws03-sess-cross");
    let seeded = seed_offline(&fixture, &sid, &from).await;
    let source_uuid = fixture.store.bind_workspace(&from).id;

    // Another live session in an unrelated workspace neither blocks nor is disturbed.
    let unrelated_id = create_live_session(&fixture, &unrelated).await;

    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::All)
        .unwrap();
    let mut session_root_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::Exact(fixture.root.id()))
        .unwrap();
    let mut closed_obs = fixture
        .root
        .event_bus()
        .subscribe_observer(&topics::SESSION_CLOSED, ScopeFilter::All)
        .unwrap();

    let (move_op, move_id) = operation_with_id();
    let result = fixture
        .moves
        .move_session(move_op, &sid, &to)
        .await
        .expect("session move commits");
    assert_eq!(result.operation_id, move_id);
    assert!(!result.outcome.durability_warning);
    assert_eq!(result.outcome.value.session_id, sid);
    assert_eq!(result.outcome.value.directory, Some(to.clone()));
    assert_eq!(fixture.store.session_move_call_count(), 1);
    assert_eq!(fixture.store.relocate_call_count(), 0);

    assert!(ws_rx.drain_observer_snapshot().unwrap().is_empty());
    let events = session_root_rx.drain_observer_snapshot().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].scope_id, fixture.root.id());
    assert_eq!(events[0].payload.operation_id, move_id);
    assert_eq!(events[0].payload.source_directory, from);
    assert_eq!(events[0].payload.destination_directory, to);
    assert_eq!(events[0].payload.session_id, sid);
    let mut keys: Vec<String> = serde_json::to_value(&*events[0].payload)
        .unwrap()
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    keys.sort();
    assert_eq!(
        keys,
        vec![
            "destination_directory",
            "operation_id",
            "session_id",
            "source_directory"
        ]
    );
    assert!(closed_obs.drain_observer_snapshot().unwrap().is_empty());
    assert!(fixture.runtime.live_status_paths(&unrelated_id).is_some());

    // Cold attach lands on target directory and fresh workspace scope membership.
    let (attach_op, _) = operation_with_id();
    let attached = fixture
        .runtime
        .attach_session(attach_op, &sid)
        .await
        .expect("attach moved session")
        .outcome;
    assert_eq!(attached.directory, Some(to.clone()));
    assert_eq!(attached.metadata, seeded.metadata);
    assert_ne!(fixture.store.bind_workspace(&to).id, source_uuid);
    let paths = fixture.runtime.live_status_paths(&sid).unwrap();
    assert_eq!(paths.directory, Some(to));
}

// Spec: AGT-API-03, AGT-ACC-52(e)
#[tokio::test]
async fn ws03_offline_manual_move_cold_attach_uses_target_projection() {
    let fixture = Fixture::new();
    let from = fixture.dir("manual-src");
    let to = fixture.dir("manual-dst");
    let sid = SessionId::new("ws03-manual-move");
    seed_offline(&fixture, &sid, &from).await;

    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::All)
        .unwrap();
    let mut session_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::All)
        .unwrap();

    // Offline manual move bypasses WorkspaceMoves entirely.
    let moved_entry = fixture.store.simulate_offline_relocate(&from, &to);
    assert_eq!(moved_entry.directory, to);
    assert_no_move_events(&mut ws_rx, &mut session_rx);

    let (attach_op, _) = operation_with_id();
    let attached = fixture
        .runtime
        .attach_session(attach_op, &sid)
        .await
        .expect("cold attach after offline move")
        .outcome;
    assert_eq!(attached.directory, Some(to.clone()));
    let paths = fixture.runtime.live_status_paths(&sid).unwrap();
    assert_eq!(paths.directory, Some(to.clone()));
    let scopes = fixture
        .root
        .service::<dyn WorkspaceScopes>()
        .unwrap();
    assert!(scopes
        .workspace_for_directory(to.to_str().unwrap())
        .is_some());
    assert!(scopes
        .workspace_for_directory(from.to_str().unwrap())
        .is_none());
}

// Spec: AGT-API-12, AGT-ACC-52(b)
#[tokio::test]
async fn ws03_live_but_idle_sessions_reject_moves_without_storage_or_teardown() {
    let fixture = Fixture::new();
    let live_dir = fixture.dir("live-ws");
    let other_dir = fixture.dir("other-ws");
    let dst = fixture.dir("dst-ws");
    let sid = create_live_session(&fixture, &live_dir).await;
    let paths_before = fixture.runtime.live_status_paths(&sid).unwrap();

    // Prove the session holds no store lease across its idle gap.
    let probe = fixture
        .store
        .inner
        .try_lease_session(&sid)
        .await
        .expect("idle session has no store lease");
    probe.release().await.unwrap();
    drop(probe);

    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::All)
        .unwrap();
    let mut session_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::All)
        .unwrap();

    let (ws_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_workspace(ws_op, &live_dir, &dst)
            .await
            .expect_err("live workspace must reject workspace move"),
    );
    let (sess_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_session(sess_op, &sid, &dst)
            .await
            .expect_err("live session must reject session move"),
    );
    assert_eq!(fixture.store.relocate_call_count(), 0);
    assert_eq!(fixture.store.session_move_call_count(), 0);
    assert_no_move_events(&mut ws_rx, &mut session_rx);

    // Session remains live, uncancelled and bound to its original workspace directory.
    assert_eq!(fixture.runtime.live_status_paths(&sid), Some(paths_before));
    let active = fixture
        .runtime
        .list_active_sessions()
        .await
        .expect("list active");
    assert!(active.iter().any(|meta| meta.session_id == sid));

    // A session elsewhere is unaffected; after closing the target it becomes movable.
    let (close_op, _) = operation_with_id();
    let closed = fixture
        .runtime
        .close_session(close_op, &sid, "close to go offline".to_string())
        .await
        .expect("close live session");
    assert!(closed.outcome.closed);
    assert!(fixture.runtime.live_status_paths(&sid).is_none());
    let (re_move_op, _) = operation_with_id();
    let moved = fixture
        .moves
        .move_session(re_move_op, &sid, &other_dir)
        .await
        .expect("closed stored-only session can move");
    assert_eq!(moved.outcome.value.directory, Some(other_dir));
}

// Spec: AGT-API-12, AGT-ACC-52(b)
#[tokio::test]
async fn ws03_in_flight_attach_before_and_after_identity_read_excludes_moves() {
    let fixture = Fixture::new();

    // Phase 1: paused inside load_session before canonical directory is returned to runtime.
    let from1 = fixture.dir("attach-src-1");
    let dst1 = fixture.dir("attach-dst-1");
    let sid1 = SessionId::new("ws03-attach-gate-load");
    seed_offline(&fixture, &sid1, &from1).await;
    let (load_gate, load_ctl) = TestGate::new();
    *lock_or_recover(&fixture.store.load_gate) = Some(load_gate);

    let attach_task = {
        let runtime = Arc::clone(&fixture.runtime);
        let sid = sid1.clone();
        tokio::spawn(async move {
            let (op, _) = operation_with_id();
            runtime.attach_session(op, &sid).await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), load_ctl.entered.notified())
        .await
        .expect("attach reached load_session");
    assert!(fixture.runtime.live_status_paths(&sid1).is_none());

    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::All)
        .unwrap();
    let mut session_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::All)
        .unwrap();
    let (ws_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_workspace(ws_op, &from1, &dst1)
            .await
            .expect_err("workspace move rejected during unknown-dir attach"),
    );
    let (sess_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_session(sess_op, &sid1, &dst1)
            .await
            .expect_err("session move rejected during target attach"),
    );
    assert_eq!(fixture.store.relocate_call_count(), 0);
    assert_eq!(fixture.store.session_move_call_count(), 0);
    assert_no_move_events(&mut ws_rx, &mut session_rx);
    load_ctl.proceed.notify_one();
    tokio::time::timeout(Duration::from_secs(2), attach_task)
        .await
        .expect("attach finished")
        .unwrap()
        .expect("attach succeeded");
    assert!(fixture.runtime.live_status_paths(&sid1).is_some());

    // Phase 2: paused after load_session yielded canonical directory, before live registration.
    let from2 = fixture.dir("attach-src-2");
    let dst2 = fixture.dir("attach-dst-2");
    let sid2 = SessionId::new("ws03-attach-gate-lease");
    seed_offline(&fixture, &sid2, &from2).await;
    let (lease_gate, lease_ctl) = TestGate::new();
    *lock_or_recover(&fixture.store.lease_gate) = Some(lease_gate);

    let attach_task2 = {
        let runtime = Arc::clone(&fixture.runtime);
        let sid = sid2.clone();
        tokio::spawn(async move {
            let (op, _) = operation_with_id();
            runtime.attach_session(op, &sid).await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), lease_ctl.entered.notified())
        .await
        .expect("attach reached standalone lease acquisition");
    // Directory was already loaded, yet session is not yet in the live registry:
    // exclusion must come from the lifecycle reservation, not `sessions` membership.
    assert!(fixture.runtime.live_status_paths(&sid2).is_none());
    let (ws_op2, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_workspace(ws_op2, &from2, &dst2)
            .await
            .expect_err("workspace move rejected during mid-attach"),
    );
    let (sess_op2, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_session(sess_op2, &sid2, &dst2)
            .await
            .expect_err("session move rejected during mid-attach"),
    );
    assert_eq!(fixture.store.relocate_call_count(), 0);
    assert_eq!(fixture.store.session_move_call_count(), 0);
    lease_ctl.proceed.notify_one();
    tokio::time::timeout(Duration::from_secs(2), attach_task2)
        .await
        .expect("second attach finished")
        .unwrap()
        .expect("second attach succeeded");
    assert!(fixture.runtime.live_status_paths(&sid2).is_some());
}

// Spec: AGT-API-12, AGT-ACC-52(b)
#[tokio::test]
async fn ws03_in_flight_create_excludes_moves_until_registration_or_exit() {
    let fixture = Fixture::new();
    let from = fixture.dir("create-src");
    let dst = fixture.dir("create-dst");
    let (create_gate, create_ctl) = TestGate::new();
    *lock_or_recover(&fixture.store.create_gate) = Some(create_gate);

    let create_task = {
        let runtime = Arc::clone(&fixture.runtime);
        let dir = from.clone();
        tokio::spawn(async move {
            let (op, _) = operation_with_id();
            runtime
                .create_session(op, None, Vec::new(), BTreeMap::new(), Some(dir), None)
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), create_ctl.entered.notified())
        .await
        .expect("create reached store persistence");
    let created_id = lock_or_recover(&fixture.store.created_session_id)
        .clone()
        .expect("created session id recorded");
    // Not yet in live registry; admission must reject via create reservation.
    assert!(fixture.runtime.live_status_paths(&created_id).is_none());

    let (ws_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_workspace(ws_op, &from, &dst)
            .await
            .expect_err("workspace move rejected mid-create"),
    );
    let (sess_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_session(sess_op, &created_id, &dst)
            .await
            .expect_err("session move rejected mid-create"),
    );
    assert_eq!(fixture.store.relocate_call_count(), 0);
    assert_eq!(fixture.store.session_move_call_count(), 0);

    create_ctl.proceed.notify_one();
    tokio::time::timeout(Duration::from_secs(2), create_task)
        .await
        .expect("create finished")
        .unwrap()
        .expect("create succeeded");
    assert!(fixture.runtime.live_status_paths(&created_id).is_some());
    let (after_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_workspace(after_op, &from, &dst)
            .await
            .expect_err("newly live session still blocks workspace move"),
    );
    assert_eq!(fixture.store.relocate_call_count(), 0);
}

// Spec: AGT-API-12, AGT-ACC-52(b)
#[tokio::test]
async fn ws03_in_flight_delete_after_live_removal_excludes_then_releases_fence() {
    let fixture = Fixture::new();
    let from = fixture.dir("delete-src");
    let to = fixture.dir("delete-dst");
    let sid = create_live_session(&fixture, &from).await;
    assert!(fixture.runtime.live_status_paths(&sid).is_some());

    let (delete_gate, delete_ctl) = TestGate::new();
    *lock_or_recover(&fixture.store.delete_gate) = Some(delete_gate);
    let delete_task = {
        let runtime = Arc::clone(&fixture.runtime);
        let sid = sid.clone();
        tokio::spawn(async move {
            let (op, _) = operation_with_id();
            runtime.delete_session_confirmed(op, &sid).await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), delete_ctl.entered.notified())
        .await
        .expect("delete reached store delete_session");
    // Handle already removed from live registry, store row still present, lifecycle in-flight.
    assert!(fixture.runtime.live_status_paths(&sid).is_none());

    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::All)
        .unwrap();
    let mut session_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::All)
        .unwrap();
    let (sess_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_session(sess_op, &sid, &to)
            .await
            .expect_err("session move rejected mid-delete"),
    );
    let (ws_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_workspace(ws_op, &from, &to)
            .await
            .expect_err("workspace move rejected mid-delete"),
    );
    assert_eq!(fixture.store.relocate_call_count(), 0);
    assert_eq!(fixture.store.session_move_call_count(), 0);
    assert_no_move_events(&mut ws_rx, &mut session_rx);

    delete_ctl.proceed.notify_one();
    let deleted = tokio::time::timeout(Duration::from_secs(2), delete_task)
        .await
        .expect("delete finished")
        .unwrap()
        .expect("delete succeeded");
    assert_eq!(
        deleted.outcome.status,
        rcode_protocol::SessionDeleteStatus::Deleted
    );

    // Fence cleared on completion and session is gone: workspace now moves cleanly.
    let (after_op, _) = operation_with_id();
    let moved = fixture
        .moves
        .move_workspace(after_op, &from, &to)
        .await
        .expect("workspace move admitted after delete settles");
    assert_eq!(moved.outcome.value.directory, to);
    assert_eq!(ws_rx.drain_observer_snapshot().unwrap().len(), 1);
}

// Spec: AGT-API-12, AGT-ACC-52(c)
#[tokio::test]
async fn ws03_held_store_lease_rejects_moves_fast_without_mutation_or_event() {
    let fixture = Fixture::new();
    let from = fixture.dir("leased-src");
    let to = fixture.dir("leased-dst");
    let sid = SessionId::new("ws03-leased");
    seed_offline(&fixture, &sid, &from).await;

    // Externally hold the store lease on the OFFLINE (not live) session.
    let held = fixture.store.lease_session(&sid).await.unwrap();
    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::All)
        .unwrap();
    let mut session_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::All)
        .unwrap();

    let (sess_op, _) = operation_with_id();
    let sess_err = tokio::time::timeout(
        Duration::from_secs(1),
        fixture.moves.move_session(sess_op, &sid, &to),
    )
    .await
    .expect("leased session move must not wait on lease")
    .expect_err("leased session move must fail");
    assert!(!sess_err.to_string().contains("move admission rejected"));

    let (ws_op, _) = operation_with_id();
    let ws_err = tokio::time::timeout(
        Duration::from_secs(1),
        fixture.moves.move_workspace(ws_op, &from, &to),
    )
    .await
    .expect("leased workspace move must not wait on lease")
    .expect_err("leased workspace move must fail");
    assert!(!ws_err.to_string().contains("move admission rejected"));

    assert_eq!(fixture.store.session_move_call_count(), 1);
    assert_eq!(fixture.store.relocate_call_count(), 1);
    assert_no_move_events(&mut ws_rx, &mut session_rx);
    assert_eq!(
        fixture.store.load_session(&sid).await.unwrap().directory,
        Some(from.clone())
    );
    assert!(lock_or_recover(&fixture.store.workspaces).contains_key(&from));

    held.release().await.unwrap();
    drop(held);
    // Store lease released and prior failures did not leak RAII fences: move now succeeds.
    let (retry_op, _) = operation_with_id();
    let retried = fixture
        .moves
        .move_session(retry_op, &sid, &to)
        .await
        .expect("move succeeds once lease is free");
    assert_eq!(retried.outcome.value.directory, Some(to));
    assert_eq!(session_rx.drain_observer_snapshot().unwrap().len(), 1);
}

// Spec: AGT-API-12, AGT-ACC-52(b)
#[tokio::test]
async fn ws03_overlapping_pending_move_fences_conflicts_and_allows_disjoint_move() {
    let fixture = Fixture::new();
    let src1 = fixture.dir("pending-src-1");
    let dst1 = fixture.dir("pending-dst-1");
    let dst_overlap = fixture.dir("pending-overlap-dst");
    let src2 = fixture.dir("pending-src-2");
    let dst2 = fixture.dir("pending-dst-2");
    let sid1 = SessionId::new("ws03-pending-s1");
    let sid2 = SessionId::new("ws03-pending-s2");
    seed_offline(&fixture, &sid1, &src1).await;
    seed_offline(&fixture, &sid2, &src2).await;

    let (move_gate, move_ctl) = TestGate::new();
    *lock_or_recover(&fixture.store.session_move_gate) = Some(move_gate);
    let mut session_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::All)
        .unwrap();

    let (first_op, first_id) = operation_with_id();
    let first_task = {
        let moves = fixture.moves_service();
        let sid = sid1.clone();
        let dst = dst1.clone();
        tokio::spawn(async move { moves.move_session(first_op, &sid, &dst).await })
    };
    tokio::time::timeout(Duration::from_secs(2), move_ctl.entered.notified())
        .await
        .expect("first move entered store move_session");
    assert_eq!(fixture.store.session_move_call_count(), 1);

    // Overlapping session move for the same session is rejected before store call.
    let (dup_sess_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_session(dup_sess_op, &sid1, &dst_overlap)
            .await
            .expect_err("duplicate session move rejected"),
    );
    // Overlapping workspace move over pending move's source path is also rejected.
    let (overlap_ws_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_workspace(overlap_ws_op, &src1, &dst_overlap)
            .await
            .expect_err("overlapping workspace move rejected"),
    );
    // Attach on the session targeted by a pending move cannot race ahead of settlement.
    let (attach_op, _) = operation_with_id();
    assert!(fixture
        .runtime
        .attach_session(attach_op, &sid1)
        .await
        .is_err());
    assert_eq!(fixture.store.session_move_call_count(), 1);
    assert_eq!(fixture.store.relocate_call_count(), 0);

    // Disjoint workspace move in an unrelated directory completes concurrently:
    // no global lock is held across store awaits and no nested self-lock occurs.
    let (disjoint_op, disjoint_id) = operation_with_id();
    let disjoint = tokio::time::timeout(
        Duration::from_secs(2),
        fixture.moves.move_workspace(disjoint_op, &src2, &dst2),
    )
    .await
    .expect("disjoint workspace move must not block behind unrelated pending move")
    .expect("disjoint workspace move succeeds");
    assert_eq!(disjoint.operation_id, disjoint_id);
    assert_eq!(disjoint.outcome.value.directory, dst2);

    move_ctl.proceed.notify_one();
    let first = tokio::time::timeout(Duration::from_secs(2), first_task)
        .await
        .expect("first move finished")
        .unwrap()
        .expect("first move succeeded");
    assert_eq!(first.operation_id, first_id);
    assert_eq!(first.outcome.value.directory, Some(dst1.clone()));
    // Only the admitted first move ever reached the store primitive: the overlapping
    // session move was rejected pre-store and no retry or second move occurred.
    assert_eq!(fixture.store.session_move_call_count(), 1);
    assert_eq!(
        fixture.store.load_session(&sid1).await.unwrap().directory,
        Some(dst1.clone())
    );
    let events = session_rx.drain_observer_snapshot().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].payload.operation_id, first_id);
    assert_eq!(events[0].payload.session_id, sid1);
    assert_eq!(events[0].payload.source_directory, src1);
    assert_eq!(events[0].payload.destination_directory, dst1);
}

// Spec: AGT-API-12, AGT-ACC-52(b/d)
#[tokio::test]
async fn ws03_dropped_caller_retains_owner_fence_until_commit_and_single_event() {
    let fixture = Fixture::new();
    let from = fixture.dir("dropped-src");
    let to = fixture.dir("dropped-dst");
    let to2 = fixture.dir("dropped-dst-2");
    fixture.store.bind_workspace(&from);

    let (gate, ctl) = TestGate::new();
    *lock_or_recover(&fixture.store.relocate_gate) = Some(gate);
    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::Exact(fixture.root.id()))
        .unwrap();

    let (move_op, move_id) = operation_with_id();
    let caller = {
        let moves = fixture.moves_service();
        let move_from = from.clone();
        let move_to = to.clone();
        tokio::spawn(async move { moves.move_workspace(move_op, &move_from, &move_to).await })
    };
    tokio::time::timeout(Duration::from_secs(2), ctl.entered.notified())
        .await
        .expect("relocate entered store");
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());

    // Caller is gone, but owner task retains the RAII fence through store settlement.
    let (overlap_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_workspace(overlap_op, &from, &to2)
            .await
            .expect_err("pending owner fence still excludes overlapping move"),
    );
    assert_eq!(fixture.store.relocate_call_count(), 1);

    ctl.proceed.notify_one();
    let envelope = tokio::time::timeout(Duration::from_secs(2), ws_rx.recv())
        .await
        .expect("owner published committed event after caller drop")
        .expect("event stream open");
    assert_eq!(envelope.scope_id, fixture.root.id());
    assert_eq!(envelope.payload.operation_id, move_id);
    assert_eq!(envelope.payload.source_directory, from);
    assert_eq!(envelope.payload.destination_directory, to);
    assert!(ws_rx.drain_observer_snapshot().unwrap().is_empty());

    // Once settlement finished, fence clears: reverse/new move is admitted (no-op path).
    let (after_op, _) = operation_with_id();
    let after = fixture
        .moves
        .move_workspace(after_op, &to, &to)
        .await
        .expect("same-path move after owner settlement not admission-blocked");
    assert!(!after.outcome.durability_warning);
    assert!(ws_rx.drain_observer_snapshot().unwrap().is_empty());
}

// Spec: AGT-API-12, AGT-ACC-52(c/d)
#[tokio::test]
async fn ws03_durability_warning_commit_returns_flag_and_unchanged_event_without_retry() {
    let fixture = Fixture::new();
    let from = fixture.dir("warn-ws-src");
    let to = fixture.dir("warn-ws-dst");
    let s_from = fixture.dir("warn-s-src");
    let s_to = fixture.dir("warn-s-dst");
    let sid = SessionId::new("ws03-warn-sess");
    fixture.store.bind_workspace(&from);
    seed_offline(&fixture, &sid, &s_from).await;

    fixture.store.relocate_warning.store(true, Ordering::SeqCst);
    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::Exact(fixture.root.id()))
        .unwrap();
    let mut session_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::Exact(fixture.root.id()))
        .unwrap();

    let (ws_op, ws_id) = operation_with_id();
    let ws_result = fixture
        .moves
        .move_workspace(ws_op, &from, &to)
        .await
        .expect("warning workspace move is Ok, not Err");
    assert_eq!(ws_result.operation_id, ws_id);
    assert!(ws_result.outcome.durability_warning);
    assert_eq!(ws_result.outcome.value.directory, to);
    assert_eq!(fixture.store.relocate_call_count(), 1, "committed move never retried");
    assert_eq!(
        fixture.store.load_session(&sid).await.unwrap().directory.as_ref(),
        Some(&s_from)
    );
    let ws_events = ws_rx.drain_observer_snapshot().unwrap();
    assert_eq!(ws_events.len(), 1);
    assert_eq!(ws_events[0].payload.operation_id, ws_id);
    assert_eq!(ws_events[0].payload.workspace_id, ws_result.outcome.value.id);
    assert_eq!(ws_events[0].payload.destination_directory, to);

    fixture
        .store
        .session_move_warning
        .store(true, Ordering::SeqCst);
    let (s_op, s_id) = operation_with_id();
    let s_result = fixture
        .moves
        .move_session(s_op, &sid, &s_to)
        .await
        .expect("warning session move is Ok, not Err");
    assert_eq!(s_result.operation_id, s_id);
    assert!(s_result.outcome.durability_warning);
    assert_eq!(s_result.outcome.value.directory, Some(s_to.clone()));
    assert_eq!(fixture.store.session_move_call_count(), 1, "no retry on warning");
    // Authoritative state committed and not rolled back despite warning.
    assert_eq!(
        fixture.store.load_session(&sid).await.unwrap().directory,
        Some(s_to.clone())
    );
    let s_events = session_rx.drain_observer_snapshot().unwrap();
    assert_eq!(s_events.len(), 1);
    assert_eq!(s_events[0].payload.operation_id, s_id);
    assert_eq!(s_events[0].payload.source_directory, s_from);
    assert_eq!(s_events[0].payload.destination_directory, s_to);
    assert_eq!(s_events[0].payload.session_id, sid);
    let mut keys: Vec<String> = serde_json::to_value(&*s_events[0].payload)
        .unwrap()
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    keys.sort();
    assert_eq!(keys.len(), 4, "no warning field added to notification payload");
}

// Spec: AGT-API-12, AGT-ACC-52(b/c/d)
#[tokio::test]
async fn ws03_noop_failure_invalid_target_and_cancel_emit_no_events_and_clear_fence() {
    let fixture = Fixture::new();
    let src = fixture.dir("noop-src");
    let dst = fixture.dir("noop-dst");
    fixture.store.bind_workspace(&src);
    let sid = SessionId::new("ws03-noop-sess");
    seed_offline(&fixture, &sid, &src).await;

    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::All)
        .unwrap();
    let mut session_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::All)
        .unwrap();

    // Same-path workspace no-op.
    let (noop_ws_op, _) = operation_with_id();
    let noop_ws = fixture
        .moves
        .move_workspace(noop_ws_op, &src, &src)
        .await
        .expect("same-path workspace no-op");
    assert!(!noop_ws.outcome.durability_warning);
    assert_eq!(noop_ws.outcome.value.directory, src);
    assert_no_move_events(&mut ws_rx, &mut session_rx);

    // Same-path session no-op.
    let (noop_s_op, _) = operation_with_id();
    let noop_s = fixture
        .moves
        .move_session(noop_s_op, &sid, &src)
        .await
        .expect("same-path session no-op");
    assert!(!noop_s.outcome.durability_warning);
    assert_no_move_events(&mut ws_rx, &mut session_rx);

    // Nonexistent destination fails validation before store primitive is called.
    let calls_after_noop = fixture.store.relocate_call_count();
    let missing_to = fixture.temp.base.join("does-not-exist");
    let (bad_to_op, _) = operation_with_id();
    assert!(fixture
        .moves
        .move_workspace(bad_to_op, &src, &missing_to)
        .await
        .is_err());
    assert_eq!(fixture.store.relocate_call_count(), calls_after_noop);
    assert_no_move_events(&mut ws_rx, &mut session_rx);

    // Precommit store error propagates, emits nothing, and clears fence for the next attempt.
    let calls_before_error = fixture.store.relocate_call_count();
    *lock_or_recover(&fixture.store.next_relocate_failure) =
        Some(InjectedFailure::Precommit);
    let (fail_op, _) = operation_with_id();
    let fail_err = fixture
        .moves
        .move_workspace(fail_op, &src, &dst)
        .await
        .expect_err("precommit failure surfaces as Err");
    assert!(fail_err.to_string().contains("injected workspace move failure"));
    assert_eq!(fixture.store.relocate_call_count(), calls_before_error + 1);
    assert_no_move_events(&mut ws_rx, &mut session_rx);
    assert_eq!(
        fixture.store.load_session(&sid).await.unwrap().directory,
        Some(src.clone())
    );

    // Store cancellation precommit returns Cancelled and emits nothing.
    *lock_or_recover(&fixture.store.next_relocate_failure) =
        Some(InjectedFailure::Cancelled);
    let (cancel_op, _) = operation_with_id();
    assert!(matches!(
        fixture.moves.move_workspace(cancel_op, &src, &dst).await,
        Err(CoreError::Cancelled)
    ));
    assert_no_move_events(&mut ws_rx, &mut session_rx);

    // Next real move succeeds immediately on the same source/target paths.
    let (good_op, good_id) = operation_with_id();
    let good = fixture
        .moves
        .move_workspace(good_op, &src, &dst)
        .await
        .expect("fence cleared after failure and cancellation");
    assert_eq!(good.operation_id, good_id);
    assert!(!good.outcome.durability_warning);
    assert_eq!(ws_rx.drain_observer_snapshot().unwrap().len(), 1);
    assert!(session_rx.drain_observer_snapshot().unwrap().is_empty());

    // Session precommit failure likewise emits no session.moved and clears its fence.
    let dst2 = fixture.dir("noop-dst-2");
    *lock_or_recover(&fixture.store.next_session_move_failure) =
        Some(InjectedFailure::Cancelled);
    let (sfail_op, _) = operation_with_id();
    assert!(matches!(
        fixture.moves.move_session(sfail_op, &sid, &dst2).await,
        Err(CoreError::Cancelled)
    ));
    assert!(session_rx.drain_observer_snapshot().unwrap().is_empty());
    let (sretry_op, _) = operation_with_id();
    let sretry = fixture
        .moves
        .move_session(sretry_op, &sid, &dst2)
        .await
        .expect("session fence cleared after cancel");
    assert_eq!(sretry.outcome.value.directory, Some(dst2));
    assert_eq!(session_rx.drain_observer_snapshot().unwrap().len(), 1);
}

// Spec: AGT-API-12, AGT-ACC-52(b) — LiveGate blocker 1 (reservation per token, not per id).
#[tokio::test]
async fn ws03_gate_duplicate_delete_preserves_first_delete_move_exclusion() {
    let fixture = Fixture::new();
    let from = fixture.dir("dup-del-src");
    let to = fixture.dir("dup-del-dst");
    let sid = create_live_session(&fixture, &from).await;

    let (delete_gate, delete_ctl) = TestGate::new();
    *lock_or_recover(&fixture.store.delete_gate) = Some(delete_gate);
    let first_task = {
        let runtime = Arc::clone(&fixture.runtime);
        let sid = sid.clone();
        tokio::spawn(async move {
            let (op, _) = operation_with_id();
            runtime.delete_session_confirmed(op, &sid).await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), delete_ctl.entered.notified())
        .await
        .expect("first delete entered store delete_session");
    // Live handle already removed; first delete's lifecycle reservation is what protects it.
    assert!(fixture.runtime.live_status_paths(&sid).is_none());

    // A duplicate delete fails quickly; dropping ITS reservation must not drop the first's.
    let (dup_op, _) = operation_with_id();
    let dup_result = tokio::time::timeout(
        Duration::from_secs(2),
        fixture.runtime.delete_session_confirmed(dup_op, &sid),
    )
    .await
    .expect("duplicate delete must settle promptly while first is gated");
    assert!(dup_result.is_err(), "duplicate delete must be rejected");
    assert!(fixture.runtime.live_status_paths(&sid).is_none());

    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::All)
        .unwrap();
    let mut session_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::All)
        .unwrap();

    let (sess_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_session(sess_op, &sid, &to)
            .await
            .expect_err("move_session still excluded after duplicate delete returns"),
    );
    let (ws_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_workspace(ws_op, &from, &to)
            .await
            .expect_err("move_workspace still excluded after duplicate delete returns"),
    );
    assert_eq!(fixture.store.session_move_call_count(), 0);
    assert_eq!(fixture.store.relocate_call_count(), 0);
    assert_no_move_events(&mut ws_rx, &mut session_rx);

    // First delete still completes normally and eventually releases its own reservation.
    delete_ctl.proceed.notify_one();
    let deleted = tokio::time::timeout(Duration::from_secs(2), first_task)
        .await
        .expect("first delete finished")
        .unwrap()
        .expect("first delete succeeded");
    assert_eq!(
        deleted.outcome.status,
        rcode_protocol::SessionDeleteStatus::Deleted
    );
    let (after_op, _) = operation_with_id();
    let after = fixture
        .moves
        .move_workspace(after_op, &from, &to)
        .await
        .expect("workspace movable once first delete actually settles");
    assert_eq!(after.outcome.value.directory, to);
    assert_eq!(ws_rx.drain_observer_snapshot().unwrap().len(), 1);
}

// Spec: AGT-API-12, AGT-ACC-52(b/c/d) — LiveGate blocker 2 (reserve before load, immediate reject).
#[tokio::test]
async fn ws03_gate_session_move_reserves_before_source_load_and_rejects_overlap() {
    let fixture = Fixture::new();
    let from = fixture.dir("early-fence-src");
    let to = fixture.dir("early-fence-dst");
    let ws_overlap = fixture.dir("early-fence-ws-overlap");
    let sid = SessionId::new("ws03-early-fence-sess");
    seed_offline(&fixture, &sid, &from).await;

    let (load_gate, load_ctl) = TestGate::new();
    *lock_or_recover(&fixture.store.load_gate) = Some(load_gate);
    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::All)
        .unwrap();
    let mut session_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::All)
        .unwrap();

    let (first_op, first_id) = operation_with_id();
    let first_task = {
        let moves = fixture.moves_service();
        let sid = sid.clone();
        let to = to.clone();
        tokio::spawn(async move { moves.move_session(first_op, &sid, &to).await })
    };
    // Move #1 is now paused inside load_session BEFORE source directory is returned.
    tokio::time::timeout(Duration::from_secs(2), load_ctl.entered.notified())
        .await
        .expect("first session move entered load_session");
    assert_eq!(fixture.store.session_move_call_count(), 0);
    assert!(fixture.runtime.live_status_paths(&sid).is_none());

    // Concurrent move_session to the SAME target must reject IMMEDIATELY (not queue on a
    // per-session async gate) and must not read a stale source or call the store primitive.
    let (second_op, _) = operation_with_id();
    let second_err = tokio::time::timeout(
        Duration::from_secs(2),
        fixture.moves.move_session(second_op, &sid, &to),
    )
    .await
    .expect("concurrent same-id move_session must reject immediately, never wait")
    .expect_err("concurrent same-id move_session must be rejected while first is in-flight");
    assert_admission_rejected(second_err);

    // Unresolved-source reservation also blocks workspace relocation and cold attach.
    let (ws_op, _) = operation_with_id();
    assert_admission_rejected(
        fixture
            .moves
            .move_workspace(ws_op, &from, &ws_overlap)
            .await
            .expect_err("workspace move rejected while session move source is unresolved"),
    );
    let (attach_op, _) = operation_with_id();
    assert!(fixture
        .runtime
        .attach_session(attach_op, &sid)
        .await
        .is_err());
    assert_eq!(fixture.store.session_move_call_count(), 0);
    assert_eq!(fixture.store.relocate_call_count(), 0);
    assert_no_move_events(&mut ws_rx, &mut session_rx);

    // Release #1: exactly one A->B commit and exactly one correlated session.moved event.
    load_ctl.proceed.notify_one();
    let first = tokio::time::timeout(Duration::from_secs(2), first_task)
        .await
        .expect("first move finished")
        .unwrap()
        .expect("first move succeeded");
    assert_eq!(first.operation_id, first_id);
    assert!(!first.outcome.durability_warning);
    assert_eq!(first.outcome.value.directory, Some(to.clone()));
    assert_eq!(fixture.store.session_move_call_count(), 1);
    let events = session_rx.drain_observer_snapshot().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].payload.operation_id, first_id);
    assert_eq!(events[0].payload.session_id, sid);
    assert_eq!(events[0].payload.source_directory, from);
    assert_eq!(events[0].payload.destination_directory, to);

    // A THIRD call AFTER the completed move sees committed source == target and is a clean
    // same-path no-op (Ok, warning false, no new event) rather than an admission rejection.
    let (third_op, third_id) = operation_with_id();
    let third = tokio::time::timeout(
        Duration::from_secs(2),
        fixture.moves.move_session(third_op, &sid, &to),
    )
    .await
    .expect("post-completion same-path call settles")
    .expect("third call is a no-op success, not an admission rejection");
    assert_eq!(third.operation_id, third_id);
    assert!(!third.outcome.durability_warning);
    assert_eq!(third.outcome.value.directory, Some(to));
    assert!(session_rx.drain_observer_snapshot().unwrap().is_empty());
    assert!(ws_rx.drain_observer_snapshot().unwrap().is_empty());
}

// Spec: AGT-API-12, AGT-ACC-52(b/d) — LiveGate blocker 3 (owner holds admission permit for drain).
#[tokio::test]
async fn ws03_gate_move_workspace_owner_tracked_by_shutdown_permit_after_caller_drop() {
    let fixture = Fixture::new();
    let from = fixture.dir("drain-move-src");
    let to = fixture.dir("drain-move-dst");
    fixture.store.bind_workspace(&from);
    let (gate, ctl) = TestGate::new();
    *lock_or_recover(&fixture.store.relocate_gate) = Some(gate);
    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::Exact(fixture.root.id()))
        .unwrap();

    let (move_op, move_id) = operation_with_id();
    let caller = {
        let moves = fixture.moves_service();
        let move_from = from.clone();
        let move_to = to.clone();
        tokio::spawn(async move { moves.move_workspace(move_op, &move_from, &move_to).await })
    };
    tokio::time::timeout(Duration::from_secs(2), ctl.entered.notified())
        .await
        .expect("owner entered store relocate handoff");
    assert!(fixture.runtime.admission.active() >= 1);

    // Caller drops its waiter (peer disconnect / dropped future); detached owner keeps permit.
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());

    let mut shutdown_task = {
        let runtime = Arc::clone(&fixture.runtime);
        tokio::spawn(async move { runtime.shutdown().await })
    };
    // Drain/shutdown must NOT complete while the untracked-looking move owner is still in store.
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut shutdown_task)
            .await
            .is_err(),
        "runtime shutdown completed before admitted move owner settled"
    );
    assert!(ws_rx.drain_observer_snapshot().unwrap().is_empty());

    // Releasing store commit lets owner publish its move event and then drop the permit,
    // unblocking shutdown — the committed event is already visible once shutdown returns.
    ctl.proceed.notify_one();
    tokio::time::timeout(Duration::from_secs(2), shutdown_task)
        .await
        .expect("shutdown completed after move settled")
        .expect("shutdown task joined")
        .expect("shutdown succeeded");
    assert_eq!(fixture.store.relocate_call_count(), 1);
    assert_eq!(fixture.runtime.admission.active(), 0);
    let events = ws_rx.drain_observer_snapshot().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].scope_id, fixture.root.id());
    assert_eq!(events[0].payload.operation_id, move_id);
    assert_eq!(events[0].payload.destination_directory, to);
}

// Spec: AGT-API-12, AGT-ACC-52(c/d) — LiveGate blocker 3 (post-handoff cancel awaits outcome).
#[tokio::test]
async fn ws03_gate_move_session_post_handoff_root_cancel_awaits_committed_outcome() {
    let fixture = Fixture::new();
    let from = fixture.dir("post-cancel-src");
    let to = fixture.dir("post-cancel-dst");
    let sid = SessionId::new("ws03-post-cancel-sess");
    seed_offline(&fixture, &sid, &from).await;

    let (gate, ctl) = TestGate::new();
    *lock_or_recover(&fixture.store.session_move_gate) = Some(gate);
    let mut session_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::All)
        .unwrap();

    let (move_op, move_id) = operation_with_id();
    let caller = {
        let moves = fixture.moves_service();
        let sid = sid.clone();
        let to = to.clone();
        tokio::spawn(async move { moves.move_session(move_op, &sid, &to).await })
    };
    tokio::time::timeout(Duration::from_secs(2), ctl.entered.notified())
        .await
        .expect("session move entered store move_session handoff");

    // Root cancellation arrives AFTER storage handoff, while store commit is still gated.
    fixture.root.cancellation().cancel();
    assert!(session_rx.drain_observer_snapshot().unwrap().is_empty());
    ctl.proceed.notify_one();

    // Owner plain-awaits authoritative store outcome rather than racing cancellation: the
    // committed move returns Ok with its committed outcome and emits its one committed event.
    let result = tokio::time::timeout(Duration::from_secs(2), caller)
        .await
        .expect("post-handoff move settles after commit")
        .unwrap()
        .expect("committed move returns Ok outcome, not spurious Cancelled");
    assert_eq!(result.operation_id, move_id);
    assert!(!result.outcome.durability_warning);
    assert_eq!(result.outcome.value.directory, Some(to.clone()));
    assert_eq!(fixture.store.session_move_call_count(), 1);
    assert_eq!(
        fixture.store.load_session(&sid).await.unwrap().directory,
        Some(to)
    );
    let events = session_rx.drain_observer_snapshot().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].payload.operation_id, move_id);
    assert_eq!(events[0].payload.session_id, sid);
    assert_eq!(fixture.runtime.admission.active(), 0);
}

// Spec: AGT-API-12, AGT-ACC-52(b/d) — LiveGate blocker 3 (pre-handoff root cancel skips store).
#[tokio::test]
async fn ws03_gate_move_session_pre_handoff_root_cancel_skips_store_and_publishes_cancelled_completion() {
    let fixture = Fixture::new();
    let from = fixture.dir("pre-cancel-src");
    let to = fixture.dir("pre-cancel-dst");
    let sid = SessionId::new("ws03-pre-cancel-sess");
    seed_offline(&fixture, &sid, &from).await;

    let (load_gate, load_ctl) = TestGate::new();
    *lock_or_recover(&fixture.store.load_gate) = Some(load_gate);
    let mut session_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::SESSION_MOVED, ScopeFilter::All)
        .unwrap();
    let mut completed_obs = fixture
        .root
        .event_bus()
        .subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::All)
        .unwrap();

    let (move_op, move_id) = operation_with_id();
    let caller = {
        let moves = fixture.moves_service();
        let sid = sid.clone();
        let to = to.clone();
        tokio::spawn(async move { moves.move_session(move_op, &sid, &to).await })
    };
    // Paused in source lookup: storage handoff (store.move_session) has NOT happened yet.
    tokio::time::timeout(Duration::from_secs(2), load_ctl.entered.notified())
        .await
        .expect("session move entered load_session pre-handoff");

    fixture.root.cancellation().cancel();
    load_ctl.proceed.notify_one();
    let outcome = tokio::time::timeout(Duration::from_secs(2), caller)
        .await
        .expect("pre-handoff cancel settles")
        .unwrap();
    assert!(matches!(outcome, Err(CoreError::Cancelled)));
    assert_eq!(fixture.store.session_move_call_count(), 0);
    assert!(session_rx.drain_observer_snapshot().unwrap().is_empty());

    let completions = completed_obs.drain_observer_snapshot().unwrap();
    assert_eq!(completions.len(), 1);
    assert_eq!(completions[0].payload.operation_id, move_id);
    assert_eq!(completions[0].payload.status, ActivityStatus::Cancelled);
    // RAII pending move fence dropped on early cancellation exit.
    assert!(fixture
        .runtime
        .session_move_clear(&sid, Some(from.as_path())));
    assert_eq!(fixture.runtime.admission.active(), 0);
}

// Spec: AGT-API-12, AGT-ACC-52(b/d) — LiveGate blocker 3 (workspace pre-handoff root cancel).
#[tokio::test]
async fn ws03_gate_move_workspace_pre_handoff_root_cancel_rejects_before_store() {
    let fixture = Fixture::new();
    let from = fixture.dir("ws-pre-cancel-src");
    let to = fixture.dir("ws-pre-cancel-dst");
    fixture.store.bind_workspace(&from);
    let mut ws_rx = fixture
        .root
        .event_bus()
        .subscribe(&topics::WORKSPACE_MOVED, ScopeFilter::All)
        .unwrap();

    fixture.root.cancellation().cancel();
    let (move_op, _) = operation_with_id();
    let outcome = fixture
        .moves
        .move_workspace(move_op, &from, &to)
        .await;
    assert!(matches!(outcome, Err(CoreError::Cancelled)));
    assert_eq!(fixture.store.relocate_call_count(), 0);
    assert!(ws_rx.drain_observer_snapshot().unwrap().is_empty());
    assert_eq!(fixture.runtime.admission.active(), 0);
}
