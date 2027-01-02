//! Real-surface W07 acceptance coverage (`SKL-ACC-09..10`) driving the registered
//! `SkillsExtension`, `SkillRegistry`, `skill://` VFS provider, and activation service
//! through controlled CQC (`SourcedConfigReader`) and WTC (`WorkspaceTrustGate`) root services.

use async_trait::async_trait;
use rcode_config_contract::{
    ConfigScope, Disclosure, SourceFlags, SourcedConfigRead, SourcedConfigReadInput,
    SourcedConfigReader, WorkspaceLeaseFuture, WorkspaceProjectionLease,
    WorkspaceProjectionSource, WorkspaceProjectionSubscription, WorkspaceRevisionFuture,
};
use rcode_core::{
    ConfigSourceAuthority, ConfigSnapshot, CoreError, CoreResult, Extension, HookOutcome,
    QuiescePhase, Scope, ScopeFilter,
};
use rcode_protocol::{
    keys as protocol_keys, topics as protocol_topics, AgentContextState, AgentId, ContextMode,
    DataRoot, FileAction, FileOperation, ImageInput, OperationContext, SessionCloseOutcome,
    SessionClosedEvent, SessionController, SessionCreateResult, SessionCreatedEvent,
    SessionDeleteOutcome, SessionId, SessionMeta, SessionModelPatch, StoreModelPatchOutcome,
    TurnAdmissionObserver, TurnCancelOutcome, TurnId, TurnState, TurnSubmitResult,
    VirtualFileForwardTarget, VirtualFileProvider, VirtualFileRegistry, VirtualFileRequest,
    VirtualFileRoute,
};
use rcode_skills::{create_extension, SkillsExtension};
use rcode_skills_contract::{
    hooks as skill_hooks, keys as skill_keys, topics as skill_topics, SkillActivationOrigin,
    SkillActivationService, SkillId, SkillMetadata, SkillOmissionReason, SkillRegistry,
    SkillResourceKind, SkillTrustGate, SkillTrustState, SkillSourceRef,
};
use rcode_workspace_trust_contract::{
    topics as trust_topics, WorkspaceTrustChangedEvent, WorkspaceTrustFuture, WorkspaceTrustGate,
    WorkspaceTrustSnapshot, PERMISSION_CONFIG_LOCAL_SKILLS, PERMISSION_CONFIG_SHARED,
    PERMISSION_CONFIG_SHARED_SKILLS,
};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::{watch, Barrier};

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct ProjectionSlot {
    canonical_cwd: PathBuf,
    state: Mutex<ProjectionState>,
    tx: watch::Sender<u64>,
}

struct ProjectionState {
    revision: u64,
    read: Option<Arc<SourcedConfigRead>>,
    leases: usize,
    total_acquired: usize,
}

impl ProjectionSlot {
    fn new(canonical_cwd: PathBuf, read: Arc<SourcedConfigRead>) -> Self {
        let (tx, _) = watch::channel(10);
        Self {
            canonical_cwd,
            state: Mutex::new(ProjectionState {
                revision: 10,
                read: Some(read),
                leases: 0,
                total_acquired: 0,
            }),
            tx,
        }
    }

    fn set_pair(&self, read: Option<Arc<SourcedConfigRead>>, notify: bool) {
        let rev = {
            let mut state = lock(&self.state);
            state.revision += 1;
            state.read = read;
            state.revision
        };
        if notify {
            let _ = self.tx.send_replace(rev);
        }
    }

    fn add_lease(&self) {
        let mut state = lock(&self.state);
        state.leases += 1;
        state.total_acquired += 1;
    }

    fn lease_counts(&self) -> (usize, usize) {
        let state = lock(&self.state);
        (state.leases, state.total_acquired)
    }
}

impl WorkspaceProjectionSource for ProjectionSlot {
    fn read(&self) -> Option<Arc<SourcedConfigRead>> {
        lock(&self.state).read.clone()
    }

    fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
        let state = lock(&self.state);
        (state.revision, state.read.clone())
    }

    fn current_revision(&self) -> u64 {
        lock(&self.state).revision
    }

    fn changed(&self) -> WorkspaceRevisionFuture<'_> {
        let mut rx = self.tx.subscribe();
        Box::pin(async move {
            if rx.changed().await.is_ok() {
                *rx.borrow_and_update()
            } else {
                0
            }
        })
    }

    fn release_lease(&self) {
        let rev = {
            let mut state = lock(&self.state);
            state.leases = state.leases.saturating_sub(1);
            if state.leases != 0 {
                return;
            }
            state.revision += 1;
            state.read = None;
            state.revision
        };
        // Loader's final lease release publishes `(rev, None)` and wakes subscribers.
        let _ = self.tx.send_replace(rev);
    }
}

#[derive(Default)]
struct CqcStub {
    slots: Mutex<BTreeMap<PathBuf, Arc<ProjectionSlot>>>,
    subscribe_enabled: AtomicBool,
    subscribe_calls: AtomicUsize,
    acquire_calls: AtomicUsize,
}

impl CqcStub {
    fn new() -> Self {
        Self {
            slots: Mutex::new(BTreeMap::new()),
            subscribe_enabled: AtomicBool::new(true),
            subscribe_calls: AtomicUsize::new(0),
            acquire_calls: AtomicUsize::new(0),
        }
    }

    fn upsert_slot(&self, cwd: &Path, read: Arc<SourcedConfigRead>) -> Arc<ProjectionSlot> {
        let mut slots = lock(&self.slots);
        if let Some(slot) = slots.get(cwd) {
            slot.set_pair(Some(read), true);
            return Arc::clone(slot);
        }
        let slot = Arc::new(ProjectionSlot::new(cwd.to_path_buf(), read));
        slots.insert(cwd.to_path_buf(), Arc::clone(&slot));
        slot
    }

    fn publish(&self, cwd: &Path, read: Option<Arc<SourcedConfigRead>>, notify: bool) {
        let slot = lock(&self.slots)
            .get(cwd)
            .cloned()
            .expect("projection slot exists");
        slot.set_pair(read, notify);
    }

    fn lease_counts(&self, cwd: &Path) -> (usize, usize) {
        let slot = lock(&self.slots)
            .get(cwd)
            .cloned()
            .expect("projection slot exists");
        slot.lease_counts()
    }
}

impl SourcedConfigReader for CqcStub {
    fn read(&self, scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
        match scope {
            ConfigScope::Workspace { canonical_cwd } => lock(&self.slots)
                .get(canonical_cwd)
                .and_then(|slot| slot.read()),
            ConfigScope::Global => None,
        }
    }

    fn acquire_workspace<'a>(&'a self, canonical_cwd: &'a Path) -> WorkspaceLeaseFuture<'a> {
        self.acquire_calls.fetch_add(1, Ordering::SeqCst);
        let slot = lock(&self.slots).get(canonical_cwd).cloned();
        Box::pin(async move {
            let slot = slot?;
            slot.add_lease();
            Some(WorkspaceProjectionLease::from_source(
                slot.canonical_cwd.clone(),
                slot,
            ))
        })
    }

    fn subscribe_workspace(&self, canonical_cwd: &Path) -> Option<WorkspaceProjectionSubscription> {
        self.subscribe_calls.fetch_add(1, Ordering::SeqCst);
        if !self.subscribe_enabled.load(Ordering::SeqCst) {
            return None;
        }
        lock(&self.slots)
            .get(canonical_cwd)
            .cloned()
            .map(|slot| WorkspaceProjectionSubscription::from_source(slot))
    }
}

struct WtcStub {
    states: Mutex<BTreeMap<PathBuf, WorkspaceTrustSnapshot>>,
}

impl WtcStub {
    fn new() -> Self {
        Self {
            states: Mutex::new(BTreeMap::new()),
        }
    }

    fn set_grants(&self, cwd: &Path, grants: &[&str]) -> WorkspaceTrustSnapshot {
        let mut states = lock(&self.states);
        let entry = states.entry(cwd.to_path_buf()).or_insert(WorkspaceTrustSnapshot {
            generation: 1,
            permission_version: 1,
            permissions: BTreeSet::new(),
            revocation_generations: BTreeMap::new(),
            revocations_known: true,
        });
        entry.generation += 1;
        entry.permission_version += 1;
        entry.permissions = grants.iter().map(|grant| (*grant).to_string()).collect();
        let generation = entry.generation;
        for permission in rcode_workspace_trust_contract::CURRENT_PERMISSIONS {
            entry
                .revocation_generations
                .insert(permission.to_string(), generation);
        }
        entry.clone()
    }

    fn generation(&self, cwd: &Path) -> u64 {
        self.snapshot(cwd).generation
    }
}

impl WorkspaceTrustGate for WtcStub {
    fn snapshot(&self, w: &Path) -> WorkspaceTrustSnapshot {
        lock(&self.states)
            .get(w)
            .cloned()
            .unwrap_or(WorkspaceTrustSnapshot {
                generation: 1,
                permission_version: 1,
                permissions: BTreeSet::new(),
                revocation_generations: BTreeMap::new(),
                revocations_known: true,
            })
    }

    fn load<'a>(&'a self, w: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
        Box::pin(async move { Ok(self.snapshot(w)) })
    }
}

struct AlwaysTrusted;

impl SkillTrustGate for AlwaysTrusted {
    fn check(&self, _scope: &Scope, _source: &SkillSourceRef) -> CoreResult<SkillTrustState> {
        Ok(SkillTrustState::Trusted)
    }
}

struct SessionControllerStub {
    live: Mutex<Vec<SessionMeta>>,
}

#[async_trait]
impl SessionController for SessionControllerStub {
    async fn create_session(
        &self,
        _operation: OperationContext,
        _title: Option<String>,
        _tags: Vec<String>,
        _metadata: BTreeMap<String, String>,
        _directory: Option<PathBuf>,
        _role: Option<String>,
    ) -> CoreResult<rcode_protocol::OperationResult<SessionCreateResult>> {
        Err(unsupported_session())
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(lock(&self.live).clone())
    }

    async fn attach_session(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
    ) -> CoreResult<rcode_protocol::OperationResult<SessionMeta>> {
        Err(unsupported_session())
    }

    async fn close_session(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _reason: String,
    ) -> CoreResult<rcode_protocol::OperationResult<SessionCloseOutcome>> {
        Err(unsupported_session())
    }

    async fn delete_session_confirmed(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
    ) -> CoreResult<rcode_protocol::OperationResult<SessionDeleteOutcome>> {
        Err(unsupported_session())
    }

    async fn update_session_metadata(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<rcode_protocol::OperationResult<SessionMeta>> {
        Err(unsupported_session())
    }

    async fn patch_session_model(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _patch: SessionModelPatch,
    ) -> CoreResult<rcode_protocol::OperationResult<StoreModelPatchOutcome>> {
        Err(unsupported_session())
    }

    async fn cancel_turn(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _turn_id: Option<&TurnId>,
    ) -> CoreResult<rcode_protocol::OperationResult<TurnCancelOutcome>> {
        Err(unsupported_session())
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
    ) -> CoreResult<rcode_protocol::OperationResult<TurnSubmitResult>> {
        Err(unsupported_session())
    }
}

fn unsupported_session() -> CoreError {
    CoreError::External {
        extension: "test_session_controller".to_string(),
        message: "unsupported operation".to_string(),
    }
}

struct Caller {
    scope: Scope,
    meta: SessionMeta,
    agent: AgentContextState,
    turn: TurnState,
}

impl Caller {
    fn req(&self, path: &str) -> VirtualFileRequest {
        VirtualFileRequest {
            agent: self.agent.clone(),
            turn: self.turn.clone(),
            intent: FileOperation::Read,
            path: path.to_string(),
            detail_max_chars: None,
        }
    }
}

fn caller_for(root: &Scope, session_id: &str, tag: &str, directory: Option<PathBuf>) -> Caller {
    let sid = SessionId::new(session_id);
    let agent_id = AgentId::new(format!("{session_id}-agent"));
    let meta = SessionMeta {
        session_id: sid.clone(),
        title: None,
        directory,
        created_at_ms: 0,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: Map::new(),
    };
    let agent = AgentContextState {
        session_id: sid.clone(),
        agent_id: agent_id.clone(),
        parent_agent_id: None,
        depth: 0,
        context_mode: ContextMode::Isolated,
        allowed_tools: None,
        role: None,
    };
    let turn = TurnState {
        session_id: sid,
        agent_id,
        turn_id: TurnId::new(format!("{session_id}-{tag}-turn")),
        iteration: 0,
        provider: "test".to_string(),
        model: "test".to_string(),
        started_at_ms: 0,
    };
    let scope = root.fork();
    scope.set_local(&protocol_keys::SESSION_META, meta.clone());
    scope.set_local(&protocol_keys::AGENT_CONTEXT, agent.clone());
    scope.set_local(&protocol_keys::TURN_STATE, turn.clone());
    Caller {
        scope,
        meta,
        agent,
        turn,
    }
}

struct Harness {
    root: Scope,
    authority: ConfigSourceAuthority,
    extension: Arc<dyn Extension>,
    reader: Arc<CqcStub>,
    trust: Option<Arc<WtcStub>>,
    controller: Arc<SessionControllerStub>,
    registry: Arc<SkillRegistry>,
    base: PathBuf,
    _base_dir: TempDir,
    _data_dir: TempDir,
}

impl Harness {
    async fn new(
        global_items: Value,
        extra_trusted_subdirs: &[&str],
        with_wtc: bool,
        with_data_root: bool,
        pre_live: Vec<SessionMeta>,
    ) -> Self {
        let base_dir = TempDir::new().expect("base tempdir");
        let base = base_dir.path().canonicalize().expect("canonical base");
        let data_dir = TempDir::new().expect("data tempdir");
        let mut trusted_roots = vec![base.to_string_lossy().to_string()];
        for sub in extra_trusted_subdirs {
            let dir = base.join(sub);
            std::fs::create_dir_all(&dir).expect("create trusted root subdir");
            trusted_roots.push(dir.to_string_lossy().to_string());
        }
        let mut skills = Map::new();
        skills.insert("items".to_string(), global_items);
        skills.insert("trusted_roots".to_string(), json!(trusted_roots));
        let mut document = Map::new();
        document.insert("skills".to_string(), Value::Object(skills));
        let (root, authority) = Scope::new_root_with_config_source(document);
        if with_data_root {
            root.register_service::<DataRoot>(Arc::new(
                DataRoot::new(data_dir.path().to_path_buf()).expect("data root"),
            ))
            .expect("register data root");
        }
        let reader = Arc::new(CqcStub::new());
        let reader_service: Arc<dyn SourcedConfigReader> = reader.clone();
        root.register_service::<dyn SourcedConfigReader>(reader_service)
            .expect("register sourced config reader");
        let trust = with_wtc.then(|| {
            let gate = Arc::new(WtcStub::new());
            let gate_service: Arc<dyn WorkspaceTrustGate> = gate.clone();
            root.register_service::<dyn WorkspaceTrustGate>(gate_service)
                .expect("register workspace trust gate");
            gate
        });
        root.register_service::<dyn SkillTrustGate>(Arc::new(AlwaysTrusted))
            .expect("register external skill trust gate");
        let controller = Arc::new(SessionControllerStub {
            live: Mutex::new(pre_live),
        });
        let controller_service: Arc<dyn SessionController> = controller.clone();
        root.register_service::<dyn SessionController>(controller_service)
            .expect("register session controller");

        let factory = create_extension().expect("factory creates skills extension");
        assert_eq!(factory.name(), "skills");
        let extension: Arc<dyn Extension> = Arc::new(SkillsExtension::with_home(None));
        extension.init(&root).await.expect("init skills");
        extension.post_init(&root).await.expect("post_init skills");
        root.config_store().freeze_startup().expect("freeze startup");
        let registry = root
            .require_service::<SkillRegistry>()
            .expect("skill registry");

        Self {
            root,
            authority,
            extension,
            reader,
            trust,
            controller,
            registry,
            base,
            _base_dir: base_dir,
            _data_dir: data_dir,
        }
    }

    fn workspace(&self, name: &str) -> PathBuf {
        let dir = self.base.join(name);
        std::fs::create_dir_all(&dir).expect("create workspace dir");
        dir.canonicalize().expect("canonicalize workspace")
    }

    fn trust(&self) -> &Arc<WtcStub> {
        self.trust.as_ref().expect("trust gate enabled")
    }

    fn vfs(&self) -> Arc<dyn VirtualFileProvider> {
        self.root
            .require_service::<VirtualFileRegistry>()
            .expect("virtual file registry")
            .get("skill")
            .expect("skill provider")
            .provider()
            .clone()
    }

    fn activations(&self) -> Arc<dyn SkillActivationService> {
        self.root
            .require_service::<dyn SkillActivationService>()
            .expect("activation service")
    }

    fn start_run(&self) -> tokio::task::JoinHandle<CoreResult<()>> {
        let extension = Arc::clone(&self.extension);
        let scope = self.root.clone();
        tokio::spawn(async move { extension.run(scope).await })
    }

    async fn settle_run_start(&self) {
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
    }

    async fn open_session(&self, session_id: &str, cwd: &Path) -> Caller {
        let caller = caller_for(&self.root, session_id, "open", Some(cwd.to_path_buf()));
        lock(&self.controller.live).push(caller.meta.clone());
        self.root
            .event_bus()
            .publish(
                &protocol_topics::SESSION_CREATED,
                &self.root,
                "w07-test",
                None,
                SessionCreatedEvent {
                    meta: caller.meta.clone(),
                    scope_id: caller.scope.id(),
                    operation_id: None,
                },
            )
            .await
            .expect("publish session created");
        caller
    }

    async fn close_session(&self, caller: &Caller) {
        lock(&self.controller.live)
            .retain(|meta| meta.session_id != caller.meta.session_id);
        self.root
            .event_bus()
            .publish(
                &protocol_topics::SESSION_CLOSED,
                &self.root,
                "w07-test",
                None,
                SessionClosedEvent {
                    session_id: caller.meta.session_id.clone(),
                    reason: "test close".to_string(),
                    operation_id: None,
                },
            )
            .await
            .expect("publish session closed");
    }

    async fn reload_global_items(&self, items: Value) {
        let mut document = self.root.config().document().clone();
        let skills = document
            .entry("skills".to_string())
            .or_insert_with(|| json!({}));
        skills
            .as_object_mut()
            .expect("skills object")
            .insert("items".to_string(), items);
        self.authority
            .propose_reload(&self.root, document)
            .await
            .expect("accepted global skills reload");
    }
}

fn layer_doc(items: Value) -> Map<String, Value> {
    let mut skills = Map::new();
    skills.insert("items".to_string(), items);
    // Project scalar overrides (default_enabled / trusted_roots) must be ignored by Skills.
    skills.insert("default_enabled".to_string(), Value::Bool(false));
    skills.insert(
        "trusted_roots".to_string(),
        json!(["/project-override-must-not-be-trusted"]),
    );
    let mut doc = Map::new();
    doc.insert("skills".to_string(), Value::Object(skills));
    doc
}

fn make_read(
    cwd: &Path,
    trust_generation: u64,
    shared: Option<Map<String, Value>>,
    local: Option<Map<String, Value>>,
    fallback: bool,
) -> Arc<SourcedConfigRead> {
    // Deliberately poison the collapsed merged snapshot: consumers must ONLY use layer snapshots.
    let mut collapsed = Map::new();
    collapsed.insert(
        "skills".to_string(),
        json!({"items": {"collapsed-decoy": {
            "name": "Collapsed Decoy", "description": "Must never be used", "body": "decoy-body"
        }}}),
    );
    let global_layer = Some(ConfigSnapshot::detached(
        json!({"skills": {"items": {}}})
            .as_object()
            .expect("object")
            .clone(),
        1,
        0,
    ));
    let has_shared = shared.is_some() && !fallback;
    let has_local = local.is_some() && !fallback;
    Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
        scope: ConfigScope::Workspace {
            canonical_cwd: cwd.to_path_buf(),
        },
        snapshot: ConfigSnapshot::detached(collapsed, 1, 0),
        global_layer,
        project_shared: shared
            .filter(|_| !fallback)
            .map(|doc| ConfigSnapshot::detached(doc, 1, 0)),
        project_local: local
            .filter(|_| !fallback)
            .map(|doc| ConfigSnapshot::detached(doc, 1, 0)),
        aggregate_source: Disclosure::Known(SourceFlags {
            project_shared_file: has_shared,
            project_local_file: has_local,
            ..SourceFlags::default()
        }),
        field_sources: Vec::new(),
        trust_generation: Some(trust_generation),
        global_fallback: fallback,
    }))
}

fn item(name: &str, body: &str) -> Value {
    json!({"name": name, "description": format!("Description for {name}"), "body": body})
}

fn id(raw: &str) -> SkillId {
    SkillId::new(raw).expect("valid skill id")
}

fn catalog_ids(registry: &SkillRegistry, scope: &Scope) -> Vec<String> {
    registry
        .catalog(scope, None)
        .expect("catalog succeeds")
        .entries
        .into_iter()
        .map(|entry| entry.id.as_str().to_string())
        .collect()
}

fn find_entry(
    registry: &SkillRegistry,
    scope: &Scope,
    raw_id: &str,
) -> Option<SkillMetadata> {
    registry
        .catalog(scope, None)
        .expect("catalog succeeds")
        .entries
        .into_iter()
        .find(|entry| entry.id.as_str() == raw_id)
}

async fn wait_until(label: &str, mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(4), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {label}"));
}

fn assert_unavailable(error: CoreError) {
    match error {
        CoreError::External { extension, message } => {
            assert_eq!(extension, "skills");
            assert_eq!(
                message,
                "skill resource is unavailable\nCheck skill://index for trusted, enabled, in-scope skills; ensure ambiguous IDs, resources_dir, and trusted_roots rules are resolved."
            );
        }
        other => panic!("expected skills unavailable error, got {other:?}"),
    }
}

fn assert_no_ambiguous(registry: &SkillRegistry, scope: &Scope, raw_id: &str) {
    let snapshot = registry.catalog(scope, None).expect("catalog");
    assert!(
        !snapshot.omitted.iter().any(|diag| {
            diag.reason == SkillOmissionReason::AmbiguousId
                && diag.id.as_ref().map(|id| id.as_str()) == Some(raw_id)
        }),
        "unexpected AmbiguousId for {raw_id}: {:?}",
        snapshot.omitted
    );
}

async fn assert_vfs_unavailable(
    provider: &Arc<dyn VirtualFileProvider>,
    caller: &Caller,
    raw_id: &str,
) {
    for suffix in ["meta.json", "SKILL.md"] {
        let path = format!("skills/{raw_id}/{suffix}");
        let route_err = provider
            .route(&caller.scope, &caller.req(&path))
            .await
            .expect_err("route must fail closed");
        assert_unavailable(route_err);
        let read_err = provider
            .read(&caller.scope, &caller.req(&path))
            .await
            .expect_err("read must fail closed");
        assert_unavailable(read_err);
    }
    let files = format!("skills/{raw_id}/files/doc.txt");
    assert_unavailable(
        provider
            .route(&caller.scope, &caller.req(&files))
            .await
            .expect_err("files route must fail closed"),
    );
    assert_unavailable(
        provider
            .read(&caller.scope, &caller.req(&files))
            .await
            .expect_err("files read must fail closed"),
    );
}

async fn assert_registry_hidden(
    registry: &SkillRegistry,
    scope: &Scope,
    raw_id: &str,
) {
    assert!(
        find_entry(registry, scope, raw_id).is_none(),
        "{raw_id} must not be listed in catalog"
    );
    assert!(
        !registry
            .catalog(scope, None)
            .expect("catalog")
            .omitted
            .iter()
            .any(|d| d.id.as_ref().map(|id| id.as_str()) == Some(raw_id)),
        "{raw_id} must not appear in omitted diagnostics"
    );
    match registry.get_metadata(scope, &id(raw_id)) {
        Ok(None) | Err(_) => {}
        Ok(Some((_, meta))) => panic!("stale metadata disclosed for {raw_id}: {meta:?}"),
    }
    for kind in [SkillResourceKind::Meta, SkillResourceKind::Body] {
        match registry.load_resource(scope, &id(raw_id), &kind).await {
            Ok(None) | Err(_) => {}
            Ok(Some(content)) => {
                panic!("stale {} bytes disclosed for {raw_id}: {}", kind_label(kind), content.text)
            }
        }
    }
}

fn kind_label(kind: SkillResourceKind) -> &'static str {
    match kind {
        SkillResourceKind::Meta => "meta",
        SkillResourceKind::Body => "body",
    }
}

async fn body_of(
    registry: &SkillRegistry,
    scope: &Scope,
    raw_id: &str,
) -> String {
    registry
        .load_resource(scope, &id(raw_id), &SkillResourceKind::Body)
        .await
        .expect("body load succeeds")
        .expect("body exists")
        .text
}

#[tokio::test]
async fn w07_shared_local_grants_workspace_isolation_and_cwd_resources() {
    let shared_a = layer_doc(json!({
        "shared-one": item("A Shared One", "a-shared-body"),
        "same": item("A Same", "a-same-body"),
        "res": {
            "name": "Resource Skill",
            "description": "Has relative resources",
            "body": "resource-body",
            "resources_dir": "trusted/res"
        },
        "BadKey": item("Bad", "bad-body")
    }));
    let local_a = layer_doc(json!({
        "local-one": item("A Local One", "a-local-body")
    }));
    let shared_b = layer_doc(json!({
        "b-shared-denied": item("B Shared Denied", "b-shared-denied-body")
    }));
    let local_b = layer_doc(json!({
        "only-b": item("B Only", "b-only-body"),
        "same": item("B Same", "b-same-body")
    }));

    let mut global_items = Map::new();
    global_items.insert("global-ok".to_string(), item("Global", "global-body"));
    let h = Harness::new(
        Value::Object(global_items),
        &["a/trusted"],
        true,
        true,
        Vec::new(),
    )
    .await;
    let cwd_a = h.workspace("a");
    let cwd_b = h.workspace("b");
    // 62-byte project key becomes a 65-byte `ws-` id (over the 64-byte cap): omitted alone.
    let mut shared_a = shared_a;
    shared_a
        .get_mut("skills")
        .unwrap()
        .as_object_mut()
        .unwrap()
        .get_mut("items")
        .unwrap()
        .as_object_mut()
        .unwrap()
        .insert("a".repeat(62), item("TooLong", "too-long-body"));

    // A initially has ONLY config.shared.skills (not plain config.shared, not local.skills).
    h.trust().set_grants(&cwd_a, &[PERMISSION_CONFIG_SHARED_SKILLS]);
    h.trust().set_grants(&cwd_b, &[PERMISSION_CONFIG_LOCAL_SKILLS]);
    let gen_a = h.trust().generation(&cwd_a);
    let gen_b = h.trust().generation(&cwd_b);
    h.reader.upsert_slot(
        &cwd_a,
        make_read(&cwd_a, gen_a, Some(shared_a.clone()), Some(local_a.clone()), false),
    );
    h.reader.upsert_slot(
        &cwd_b,
        make_read(&cwd_b, gen_b, Some(shared_b), Some(local_b.clone()), false),
    );

    let run_handle = h.start_run();
    h.settle_run_start().await;
    let caller_a = h.open_session("sess-a", &cwd_a).await;
    let caller_b = h.open_session("sess-b", &cwd_b).await;
    let none_caller = caller_for(&h.root, "sess-none", "main", None);
    let registry = &h.registry;

    wait_until("A shared item visible", || {
        find_entry(registry, &caller_a.scope, "ws-shared-one").is_some()
    })
    .await;

    let a_ids = catalog_ids(registry, &caller_a.scope);
    assert!(a_ids.contains(&"ws-shared-one".to_string()));
    assert!(a_ids.contains(&"ws-res".to_string()));
    assert!(!a_ids.contains(&"ws-local-one".to_string()));
    assert!(!a_ids.contains(&"ws-collapsed-decoy".to_string()));
    assert!(!a_ids.iter().any(|v| v.contains("bad") || v.contains("Bad")));
    assert!(!a_ids.contains(&format!("ws-{}", "a".repeat(62))));

    let shared_meta = find_entry(registry, &caller_a.scope, "ws-shared-one").unwrap();
    assert_eq!(shared_meta.source.workspace, Some(cwd_a.clone()));
    assert!(shared_meta.source.trusted_origin);
    assert_ne!(shared_meta.source.source_id.as_str(), "config");
    assert!(shared_meta.source.source_id.as_str().starts_with("ws-"));
    assert!(shared_meta.source.source_id.as_str().len() <= 64);
    assert!(shared_meta.enabled);
    assert_eq!(body_of(registry, &caller_a.scope, "ws-shared-one").await, "a-shared-body");

    // Relative resources_dir resolves against canonical cwd (not DataRoot), most-specific trusted root.
    let provider = h.vfs();
    let forward = provider
        .route(&caller_a.scope, &caller_a.req("skills/ws-res/files/doc.txt"))
        .await
        .expect("authorized forward route");
    let expected_res = cwd_a.join("trusted/res");
    match forward {
        VirtualFileRoute::Forward(VirtualFileForwardTarget::Disk { path, within }) => {
            assert_eq!(path, expected_res.join("doc.txt"));
            assert_eq!(within, Some(vec![expected_res, cwd_a.join("trusted")]));
        }
        other => panic!("expected disk forward, got {other:?}"),
    }

    // Cross-workspace isolation even with always-Trusted external SkillTrustGate.
    wait_until("B local item visible", || {
        find_entry(registry, &caller_b.scope, "ws-same").is_some()
    })
    .await;
    assert!(find_entry(&h.registry, &caller_b.scope, "ws-shared-one").is_none());
    assert!(find_entry(&h.registry, &caller_b.scope, "ws-only-b").is_some());
    assert!(find_entry(&h.registry, &caller_b.scope, "ws-b-shared-denied").is_none());
    assert_registry_hidden(registry, &caller_b.scope, "ws-shared-one").await;
    assert_registry_hidden(registry, &none_caller.scope, "ws-shared-one").await;
    assert_registry_hidden(registry, &none_caller.scope, "ws-same").await;
    assert!(registry
        .catalog(&none_caller.scope, None)
        .unwrap()
        .entries
        .iter()
        .all(|e| e.source.workspace.is_none()));
    assert_vfs_unavailable(&provider, &caller_b, "ws-shared-one").await;
    assert_vfs_unavailable(&provider, &none_caller, "ws-shared-one").await;

    // Also verify A's and B's identically derived `ws-same` items live in distinct sources.
    let a_same_src = {
        let gen_a = h.trust().generation(&cwd_a);
        let g = h.trust().set_grants(
            &cwd_a,
            &[
                PERMISSION_CONFIG_SHARED_SKILLS,
                PERMISSION_CONFIG_LOCAL_SKILLS,
            ],
        );
        assert!(g.generation > gen_a);
        g.generation
    };
    h.reader.publish(
        &cwd_a,
        Some(make_read(&cwd_a, a_same_src, Some(shared_a.clone()), Some(local_a.clone()), false)),
        true,
    );
    wait_until("both A layers and ws-same visible", || {
        find_entry(registry, &caller_a.scope, "ws-same").is_some()
            && find_entry(registry, &caller_a.scope, "ws-local-one").is_some()
    })
    .await;
    let a_same_src_id = find_entry(registry, &caller_a.scope, "ws-same").unwrap().source.source_id;
    let b_same_src_id = find_entry(registry, &caller_b.scope, "ws-same").unwrap().source.source_id;
    assert_ne!(a_same_src_id, b_same_src_id);
    assert_eq!(body_of(registry, &caller_a.scope, "ws-same").await, "a-same-body");
    assert_eq!(body_of(registry, &caller_b.scope, "ws-same").await, "b-same-body");

    // Revoke shared.skills keeping local.skills: only local layer survives; global skill unaffected.
    let gen = h.trust()
        .set_grants(&cwd_a, &[PERMISSION_CONFIG_LOCAL_SKILLS])
        .generation;
    h.reader.publish(
        &cwd_a,
        Some(make_read(&cwd_a, gen, Some(shared_a.clone()), Some(local_a.clone()), false)),
        true,
    );
    wait_until("A shared withdrawn and local re-admitted under new pin", || {
        find_entry(registry, &caller_a.scope, "ws-shared-one").is_none()
            && find_entry(registry, &caller_a.scope, "ws-same").is_none()
            && find_entry(registry, &caller_a.scope, "ws-local-one").is_some()
    })
    .await;
    assert!(find_entry(registry, &caller_a.scope, "ws-local-one").is_some());
    assert_eq!(body_of(registry, &caller_a.scope, "ws-local-one").await, "a-local-body");
    assert!(find_entry(registry, &caller_a.scope, "global-ok").is_some());
    assert_eq!(body_of(registry, &caller_a.scope, "global-ok").await, "global-body");

    // Plain config.shared (without .skills) never authorizes shared items.
    let gen = h.trust()
        .set_grants(
            &cwd_a,
            &[PERMISSION_CONFIG_SHARED, PERMISSION_CONFIG_LOCAL_SKILLS],
        )
        .generation;
    h.reader.publish(
        &cwd_a,
        Some(make_read(&cwd_a, gen, Some(shared_a), Some(local_a), false)),
        true,
    );
    wait_until("plain config.shared cannot keep shared items", || {
        find_entry(registry, &caller_a.scope, "ws-res").is_none()
            && find_entry(registry, &caller_a.scope, "ws-shared-one").is_none()
            && find_entry(registry, &caller_a.scope, "ws-local-one").is_some()
    })
    .await;
    assert!(find_entry(registry, &caller_b.scope, "ws-same").is_some());

    root_cancel_and_join(&h.root, run_handle).await;
}

#[tokio::test]
async fn w07_global_ws_collision_both_orders_and_same_layer_ambiguity() {
    let shared_a = layer_doc(json!({
        "x": item("Project X", "project-x-body"),
        "keep": item("Project Keep", "project-keep-body"),
        "dup": item("Shared Dup", "shared-dup-body")
    }));
    let local_a = layer_doc(json!({
        "dup": item("Local Dup", "local-dup-body")
    }));
    let shared_b = layer_doc(json!({
        "dup": item("B Dup", "b-dup-body"),
        "same-global": item("B Shared Same", "b-shared-body")
    }));
    let local_b = layer_doc(json!({}));

    let h = Harness::new(
        json!({"global-base": item("Global Base", "global-base-body")}),
        &[],
        true,
        false,
        Vec::new(),
    )
    .await;
    let cwd_a = h.workspace("collision-a");
    let cwd_b = h.workspace("collision-b");
    h.trust().set_grants(
        &cwd_a,
        &[PERMISSION_CONFIG_SHARED_SKILLS, PERMISSION_CONFIG_LOCAL_SKILLS],
    );
    h.trust().set_grants(&cwd_b, &[PERMISSION_CONFIG_SHARED_SKILLS]);

    let gen_a = h.trust().generation(&cwd_a);
    let gen_b = h.trust().generation(&cwd_b);
    h.reader.upsert_slot(
        &cwd_a,
        make_read(&cwd_a, gen_a, Some(shared_a.clone()), Some(local_a.clone()), false),
    );
    h.reader.upsert_slot(
        &cwd_b,
        make_read(&cwd_b, gen_b, Some(shared_b), Some(local_b), false),
    );

    let run_handle = h.start_run();
    h.settle_run_start().await;
    let caller_a = h.open_session("col-a", &cwd_a).await;
    let caller_b = h.open_session("col-b", &cwd_b).await;

    wait_until("project ws-x published first", || {
        find_entry(&h.registry, &caller_a.scope, "ws-x").is_some()
    })
    .await;
    assert_eq!(body_of(&h.registry, &caller_a.scope, "ws-x").await, "project-x-body");

    // Order 1: project ws-x live, THEN literal global skills.items["ws-x"] arrives.
    h.reload_global_items(json!({
        "global-base": item("Global Base", "global-base-body"),
        "ws-x": item("Global WS X", "global-ws-x-body"),
        "ws-y": item("Global WS Y", "global-ws-y-body")
    }))
    .await;

    for caller in [&caller_a, &caller_b] {
        wait_until("global literal ws-x wins uniquely", || {
            find_entry(&h.registry, &caller.scope, "ws-x")
                .map(|m| m.source.workspace.is_none())
                .unwrap_or(false)
        })
        .await;
        assert_no_ambiguous(&h.registry, &caller.scope, "ws-x");
        let (_, meta) = h
            .registry
            .get_metadata(&caller.scope, &id("ws-x"))
            .unwrap()
            .expect("global ws-x metadata");
        assert_eq!(meta.source.workspace, None);
        assert_eq!(
            body_of(&h.registry, &caller.scope, "ws-x").await,
            "global-ws-x-body"
        );
        assert_vfs_global_body(&h, &caller, "ws-x", "global-ws-x-body").await;
    }
    // Non-colliding project sibling stays intact.
    assert!(find_entry(&h.registry, &caller_a.scope, "ws-keep").is_some());
    assert_eq!(
        body_of(&h.registry, &caller_a.scope, "ws-keep").await,
        "project-keep-body"
    );

    // Order 2: global literal ws-y already exists before project key `y` is added/published.
    let gen_a_now = h.trust().generation(&cwd_a);
    let mut shared_a_y = shared_a.clone();
    let shared_items = shared_a_y
        .get_mut("skills")
        .unwrap()
        .as_object_mut()
        .unwrap()
        .get_mut("items")
        .unwrap()
        .as_object_mut()
        .unwrap();
    shared_items.insert("y".to_string(), item("Project Y", "project-y-body"));
    shared_items.insert("y-sibling".to_string(), item("Project Y Sibling", "project-y-sibling"));
    h.reader.publish(
        &cwd_a,
        Some(make_read(&cwd_a, gen_a_now, Some(shared_a_y.clone()), Some(local_a.clone()), false)),
        true,
    );
    // Wait for this exact layer update (via non-colliding sibling) to be reconciled before checking ws-y.
    wait_until("project layer update containing y reconciled", || {
        find_entry(&h.registry, &caller_a.scope, "ws-y-sibling").is_some()
    })
    .await;
    assert_no_ambiguous(&h.registry, &caller_a.scope, "ws-y");
    assert_eq!(
        h.registry
            .get_metadata(&caller_a.scope, &id("ws-y"))
            .unwrap()
            .unwrap()
            .1
            .source
            .workspace,
        None
    );
    assert_eq!(body_of(&h.registry, &caller_a.scope, "ws-y").await, "global-ws-y-body");

    // Same-workspace cross-layer duplicate ws-dup (not global-colliding) -> AmbiguousId for A only.
    assert!(h
        .registry
        .catalog(&caller_a.scope, None)
        .unwrap()
        .omitted
        .iter()
        .any(|d| d.reason == SkillOmissionReason::AmbiguousId
            && d.id.as_ref().map(|id| id.as_str()) == Some("ws-dup")));
    assert!(h
        .registry
        .get_metadata(&caller_a.scope, &id("ws-dup"))
        .is_err());
    let vfs_a = h.vfs();
    assert_unavailable(
        vfs_a
            .read(&caller_a.scope, &caller_a.req("skills/ws-dup/SKILL.md"))
            .await
            .expect_err("ambiguous VFS read fails"),
    );

    // Workspace B has only one `dup` claimant and is never poisoned by A's cross-layer collision.
    assert_eq!(body_of(&h.registry, &caller_b.scope, "ws-dup").await, "b-dup-body");
    assert_no_ambiguous(&h.registry, &caller_b.scope, "ws-dup");
    // A's collision never leaks B's entries into A's catalog.
    assert!(find_entry(&h.registry, &caller_a.scope, "ws-dup").is_none());

    // Remove global literal ws-x -> project ws-x cleanly re-admitted.
    h.reload_global_items(json!({
        "global-base": item("Global Base", "global-base-body"),
        "ws-y": item("Global WS Y", "global-ws-y-body")
    }))
    .await;
    wait_until("project ws-x re-admitted after global claimant removed", || {
        find_entry(&h.registry, &caller_a.scope, "ws-x")
            .map(|m| m.source.workspace == Some(cwd_a.clone()))
            .unwrap_or(false)
    })
    .await;
    assert_eq!(body_of(&h.registry, &caller_a.scope, "ws-x").await, "project-x-body");
    assert_no_ambiguous(&h.registry, &caller_a.scope, "ws-x");

    // Remove `dup` from local layer -> A's AmbiguousId resolves via level-triggered catch-up.
    let gen_a = h.trust().generation(&cwd_a);
    h.reader.publish(
        &cwd_a,
        Some(make_read(&cwd_a, gen_a, Some(shared_a_y), Some(layer_doc(json!({}))), false)),
        true,
    );
    wait_until_body(&h.registry, &caller_a.scope, "ws-dup", "shared-dup-body").await;
    assert_no_ambiguous(&h.registry, &caller_a.scope, "ws-dup");

    root_cancel_and_join(&h.root, run_handle).await;
}

async fn assert_vfs_global_body(h: &Harness, caller: &Caller, raw_id: &str, expected: &str) {
    let snap = h
        .vfs()
        .read(&caller.scope, &caller.req(&format!("skills/{raw_id}/SKILL.md")))
        .await
        .expect("global body read")
        .expect("global body present");
    assert!(snap.text.contains(expected), "unexpected body {}", snap.text);
}

async fn wait_until_body(registry: &SkillRegistry, scope: &Scope, raw_id: &str, expected: &str) {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if let Ok(Some(content)) = registry
                .load_resource(scope, &id(raw_id), &SkillResourceKind::Body)
                .await
            {
                if content.text.contains(expected) {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("body for {raw_id} did not become {expected:?}"));
}

async fn root_cancel_and_join(root: &Scope, handle: tokio::task::JoinHandle<CoreResult<()>>) {
    root.cancel();
    tokio::time::timeout(Duration::from_secs(4), handle)
        .await
        .expect("run task exits on cancellation")
        .expect("run task joins")
        .expect("run returns ok");
}

#[tokio::test]
async fn w07_cold_attach_level_triggered_revision_early_hint_and_lease_release() {
    let h = Harness::new(
        json!({"global-ok": item("Global", "global-body")}),
        &[],
        true,
        false,
        Vec::new(),
    )
    .await;
    let cwd_a = h.workspace("cold-a");
    let cwd_b = h.workspace("live-b");
    let cwd_c = h.workspace("multi-c");
    h.trust().set_grants(&cwd_a, &[PERMISSION_CONFIG_SHARED_SKILLS]);
    h.trust().set_grants(&cwd_b, &[PERMISSION_CONFIG_SHARED_SKILLS]);
    h.trust().set_grants(&cwd_c, &[PERMISSION_CONFIG_SHARED_SKILLS]);

    let shared_a0 = layer_doc(json!({"first": item("First", "first-body")}));
    let shared_b = layer_doc(json!({"b-live": item("B Live", "b-live-body")}));
    let shared_c = layer_doc(json!({"c-item": item("C Item", "c-body")}));
    h.reader.upsert_slot(
        &cwd_a,
        make_read(
            &cwd_a,
            h.trust().generation(&cwd_a),
            Some(shared_a0),
            None,
            false,
        ),
    );
    h.reader.upsert_slot(
        &cwd_b,
        make_read(&cwd_b, h.trust().generation(&cwd_b), Some(shared_b), None, false),
    );
    h.reader.upsert_slot(
        &cwd_c,
        make_read(&cwd_c, h.trust().generation(&cwd_c), Some(shared_c), None, false),
    );

    // Cold attach: live session already present in SessionController BEFORE run starts.
    // No SESSION_CREATED event and no config/trust hints are emitted for this initial bind.
    let cold_caller = caller_for(&h.root, "cold-sess-a", "main", Some(cwd_a.clone()));
    lock(&h.controller.live).push(cold_caller.meta.clone());
    let run_handle = h.start_run();

    wait_until("cold-attach immediate catch-up publishes ws-first", || {
        find_entry(&h.registry, &cold_caller.scope, "ws-first").is_some()
    })
    .await;
    assert_eq!(body_of(&h.registry, &cold_caller.scope, "ws-first").await, "first-body");

    // File-only project inline edit wakes level-triggered changed() with zero config/trust hints.
    let shared_a1 = layer_doc(json!({
        "first": item("First Edited", "edited-body"),
        "added": item("Added", "added-body")
    }));
    h.reader.publish(
        &cwd_a,
        Some(make_read(
            &cwd_a,
            h.trust().generation(&cwd_a),
            Some(shared_a1),
            None,
            false,
        )),
        true,
    );
    wait_until_body(&h.registry, &cold_caller.scope, "ws-first", "edited-body").await;
    wait_until("added item visible via changed()", || {
        find_entry(&h.registry, &cold_caller.scope, "ws-added").is_some()
    })
    .await;

    // Deliver trust hint BEFORE Loader publishes the projection rebuild: old pinned evidence
    // must fail closed immediately and new unbuilt items must never leak.
    let next_gen = h
        .trust()
        .set_grants(
            &cwd_a,
            &[PERMISSION_CONFIG_SHARED_SKILLS, PERMISSION_CONFIG_LOCAL_SKILLS],
        )
        .generation;
    h.root
        .event_bus()
        .publish(
            &trust_topics::WORKSPACE_TRUST_CHANGED,
            &h.root,
            "w07-test",
            None,
            WorkspaceTrustChangedEvent {
                workspace: cwd_a.to_string_lossy().to_string(),
                generation: next_gen,
                permission_version: 2,
            },
        )
        .await
        .expect("publish early trust hint");
    // Old read still carries the previous trust_generation: admission must reject it right now.
    assert_registry_hidden(&h.registry, &cold_caller.scope, "ws-added").await;
    assert!(find_entry(&h.registry, &cold_caller.scope, "ws-unbuilt").is_none());

    // Now publish the rebuilt projection revision with matching trust generation (no extra hint).
    let shared_a2 = layer_doc(json!({
        "first": item("First Edited", "edited-body"),
        "unbuilt": item("Now Built", "built-body")
    }));
    h.reader.publish(
        &cwd_a,
        Some(make_read(&cwd_a, next_gen, Some(shared_a2), None, false)),
        true,
    );
    wait_until("post-publication changed() converges after early hint", || {
        find_entry(&h.registry, &cold_caller.scope, "ws-unbuilt").is_some()
            && find_entry(&h.registry, &cold_caller.scope, "ws-first").is_some()
    })
    .await;
    assert_eq!(body_of(&h.registry, &cold_caller.scope, "ws-unbuilt").await, "built-body");

    // Open B for cross-workspace survival checks, then deliver `(rev, None)` for A only.
    let b_caller = h.open_session("sess-b-live", &cwd_b).await;
    wait_until("B source live", || {
        find_entry(&h.registry, &b_caller.scope, "ws-b-live").is_some()
    })
    .await;
    h.reader.publish(&cwd_a, None, true);
    wait_until("A project sources unpublished on (rev, None)", || {
        find_entry(&h.registry, &cold_caller.scope, "ws-unbuilt").is_none()
            && find_entry(&h.registry, &cold_caller.scope, "ws-first").is_none()
    })
    .await;
    assert_registry_hidden(&h.registry, &cold_caller.scope, "ws-unbuilt").await;
    assert!(find_entry(&h.registry, &b_caller.scope, "ws-b-live").is_some());
    assert!(find_entry(&h.registry, &cold_caller.scope, "global-ok").is_some());
    assert_eq!(body_of(&h.registry, &cold_caller.scope, "global-ok").await, "global-body");

    // Two live sessions on cwd C: first close keeps the lease/source; last close releases it.
    let c1 = h.open_session("sess-c-1", &cwd_c).await;
    let c2 = h.open_session("sess-c-2", &cwd_c).await;
    let c_view = caller_for(&h.root, "c-view", "view", Some(cwd_c.clone()));
    wait_until("C item published", || {
        find_entry(&h.registry, &c_view.scope, "ws-c-item").is_some()
    })
    .await;
    wait_until("single consumer lease per cwd C", || {
        h.reader.lease_counts(&cwd_c).0 == 1
    })
    .await;
    h.close_session(&c1).await;
    for _ in 0..30 {
        assert_eq!(h.reader.lease_counts(&cwd_c).0, 1, "lease kept while C2 live");
        assert!(find_entry(&h.registry, &c_view.scope, "ws-c-item").is_some());
        tokio::task::yield_now().await;
    }
    h.close_session(&c2).await;
    wait_until("last session close drops lease", || {
        h.reader.lease_counts(&cwd_c).0 == 0
    })
    .await;
    wait_until("C sources unpublished after last session close", || {
        find_entry(&h.registry, &c_view.scope, "ws-c-item").is_none()
    })
    .await;
    assert!(find_entry(&h.registry, &b_caller.scope, "ws-b-live").is_some());
    assert!(find_entry(&h.registry, &b_caller.scope, "global-ok").is_some());

    root_cancel_and_join(&h.root, run_handle).await;
}

#[tokio::test]
async fn w07_dropped_hint_revocation_fallback_and_approval_reroute_fail_closed() {
    let h = Harness::new(
        json!({"global-ok": item("Global", "global-body")}),
        &["a/trusted"],
        true,
        true,
        Vec::new(),
    )
    .await;
    let cwd_a = h.workspace("a");
    h.trust().set_grants(&cwd_a, &[PERMISSION_CONFIG_SHARED_SKILLS]);
    let shared_v1 = layer_doc(json!({
        "alpha": {
            "name": "Alpha One",
            "description": "Alpha skill",
            "body": "alpha-body-v1",
            "resources_dir": "trusted/res-alpha"
        }
    }));
    h.reader.upsert_slot(
        &cwd_a,
        make_read(
            &cwd_a,
            h.trust().generation(&cwd_a),
            Some(shared_v1.clone()),
            None,
            false,
        ),
    );

    let run_handle = h.start_run();
    h.settle_run_start().await;
    let caller_a = h.open_session("rev-a", &cwd_a).await;
    let vfs = h.vfs();
    let registry = &h.registry;
    wait_until("initial ws-alpha visible", || {
        find_entry(registry, &caller_a.scope, "ws-alpha").is_some()
    })
    .await;
    assert_eq!(body_of(registry, &caller_a.scope, "ws-alpha").await, "alpha-body-v1");

    // Pre-revocation authorized forward route (analog of a granted approval target).
    let pre_route = vfs
        .route(&caller_a.scope, &caller_a.req("skills/ws-alpha/files/doc.txt"))
        .await
        .expect("initial files route forwards");
    assert!(matches!(pre_route, VirtualFileRoute::Forward(_)));
    let approved_body = vfs
        .read(&caller_a.scope, &caller_a.req("skills/ws-alpha/SKILL.md"))
        .await
        .expect("pre-approval body read")
        .expect("pre-approval body present");
    assert_eq!(
        vfs.default_action(&caller_a.req("skills/ws-alpha/files/doc.txt"))
            .await,
        FileAction::Allow
    );

    // (a) WTC grant revoked + generation bumped BEFORE Loader rebuild: no CQC event, no bus hint.
    let revoked_gen = h.trust().set_grants(&cwd_a, &[]).generation;
    assert_registry_hidden(registry, &caller_a.scope, "ws-alpha").await;
    assert_vfs_unavailable(&vfs, &caller_a, "ws-alpha").await;
    assert_unavailable(
        vfs.read_approved(
            &caller_a.scope,
            &caller_a.req("skills/ws-alpha/SKILL.md"),
            &approved_body.version,
        )
        .await
        .expect_err("version-pinned approved read after revocation must fail closed"),
    );
    assert_eq!(
        vfs.default_action(&caller_a.req("skills/ws-alpha/files/doc.txt"))
            .await,
        FileAction::Allow
    );
    assert!(find_entry(registry, &caller_a.scope, "global-ok").is_some());
    assert_eq!(body_of(registry, &caller_a.scope, "global-ok").await, "global-body");
    let alpha_id = id("ws-alpha");
    assert!(h
        .activations()
        .activate(&caller_a.scope, &alpha_id, SkillActivationOrigin::ExplicitUser)
        .await
        .is_err());
    assert!(caller_a
        .scope
        .get_local(&skill_keys::SKILLS_ACTIVATIONS)
        .unwrap()
        .map_or(true, |map| map.get(&alpha_id).is_none()));

    // Rebuilt projection with fresh trust generation admits the new generation cleanly.
    let rebuild_gen = h
        .trust()
        .set_grants(&cwd_a, &[PERMISSION_CONFIG_SHARED_SKILLS])
        .generation;
    assert!(rebuild_gen > revoked_gen);
    let shared_v2 = layer_doc(json!({
        "alpha": {
            "name": "Alpha Two",
            "description": "Alpha skill v2",
            "body": "alpha-body-v2",
            "resources_dir": "trusted/res-alpha"
        }
    }));
    h.reader.publish(
        &cwd_a,
        Some(make_read(
            &cwd_a,
            rebuild_gen,
            Some(shared_v2.clone()),
            None,
            false,
        )),
        true,
    );
    wait_until_body(registry, &caller_a.scope, "ws-alpha", "alpha-body-v2").await;

    // (b) Dropped-hint rebuild into global-only fallback (is_global_fallback == true) silently:
    // update atomic snapshot_read WITHOUT waking changed() and WITHOUT any bus hint.
    let fallback_read = make_read(&cwd_a, rebuild_gen, Some(shared_v2.clone()), None, true);
    assert!(fallback_read.is_global_fallback());
    h.reader.publish(&cwd_a, Some(fallback_read), false);
    assert_registry_hidden(registry, &caller_a.scope, "ws-alpha").await;
    assert_vfs_unavailable(&vfs, &caller_a, "ws-alpha").await;
    assert_unavailable(
        vfs.read_approved(
            &caller_a.scope,
            &caller_a.req("skills/ws-alpha/SKILL.md"),
            &approved_body.version,
        )
        .await
        .expect_err("approved read during silent fallback must fail closed"),
    );
    assert!(find_entry(registry, &caller_a.scope, "global-ok").is_some());
    assert_eq!(body_of(registry, &caller_a.scope, "global-ok").await, "global-body");

    // And silently to snapshot_read read == None: zero stale metadata/bytes/routes.
    h.reader.publish(&cwd_a, None, false);
    assert_registry_hidden(registry, &caller_a.scope, "ws-alpha").await;
    assert_vfs_unavailable(&vfs, &caller_a, "ws-alpha").await;
    assert_eq!(body_of(registry, &caller_a.scope, "global-ok").await, "global-body");

    // Publish rebuilt projection revision + level-triggered wake restores newly authorized content.
    let shared_v3 = layer_doc(json!({
        "alpha": {
            "name": "Alpha Three",
            "description": "Alpha skill v3",
            "body": "alpha-body-v3",
            "resources_dir": "trusted/res-alpha"
        },
        "beta": item("Beta Restored", "beta-restored-body")
    }));
    h.reader.publish(
        &cwd_a,
        Some(make_read(&cwd_a, rebuild_gen, Some(shared_v3), None, false)),
        true,
    );
    wait_until_body(registry, &caller_a.scope, "ws-alpha", "alpha-body-v3").await;
    wait_until("restored sibling ws-beta visible", || {
        find_entry(registry, &caller_a.scope, "ws-beta").is_some()
    })
    .await;
    assert_eq!(body_of(registry, &caller_a.scope, "ws-beta").await, "beta-restored-body");
    assert!(matches!(
        vfs.route(&caller_a.scope, &caller_a.req("skills/ws-alpha/files/doc.txt"))
            .await
            .expect("restored forward route"),
        VirtualFileRoute::Forward(_)
    ));

    root_cancel_and_join(&h.root, run_handle).await;
}

#[tokio::test]
async fn w07_delayed_before_activate_hook_rechecks_silent_fallback_and_recovers() {
    let h = Harness::new(
        json!({"global-ok": item("Global", "global-body")}),
        &[],
        true,
        false,
        Vec::new(),
    )
    .await;
    let cwd_a = h.workspace("hook-a");
    h.trust().set_grants(&cwd_a, &[PERMISSION_CONFIG_SHARED_SKILLS]);
    let shared_v1 = layer_doc(json!({"alpha": item("Hook Alpha", "hook-body-v1")}));
    let gen = h.trust().generation(&cwd_a);
    h.reader.upsert_slot(
        &cwd_a,
        make_read(&cwd_a, gen, Some(shared_v1.clone()), None, false),
    );

    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let hook_enabled = Arc::new(AtomicBool::new(true));
    let hook_enabled_c = Arc::clone(&hook_enabled);
    let entered_c = Arc::clone(&entered);
    let release_c = Arc::clone(&release);
    h.root
        .hooks()
        .register(&skill_hooks::SKILLS_BEFORE_ACTIVATE, 0, move |_scope, _payload| {
            let enabled = Arc::clone(&hook_enabled_c);
            let entered = Arc::clone(&entered_c);
            let release = Arc::clone(&release_c);
            Box::pin(async move {
                if enabled.load(Ordering::SeqCst) {
                    entered.wait().await;
                    release.wait().await;
                }
                Ok(HookOutcome::Continue)
            })
        })
        .expect("register before_activate hook");

    let run_handle = h.start_run();
    h.settle_run_start().await;
    let caller_a = h.open_session("hook-sess-a", &cwd_a).await;
    wait_until("ws-alpha visible before hook test", || {
        find_entry(&h.registry, &caller_a.scope, "ws-alpha").is_some()
    })
    .await;

    let mut activated_rx = h
        .root
        .event_bus()
        .subscribe(&skill_topics::SKILLS_ACTIVATED, ScopeFilter::All)
        .expect("subscribe activation events");

    let svc = h.activations();
    let scope = caller_a.scope.clone();
    let alpha_id = id("ws-alpha");
    let activation_task = tokio::spawn(async move {
        svc.activate(&scope, &alpha_id, SkillActivationOrigin::ExplicitUser)
            .await
    });

    tokio::time::timeout(Duration::from_secs(3), entered.wait())
        .await
        .expect("hook entered within timeout");

    // Hook is blocked after pre-hook admission: silently switch to global-only fallback with no hint.
    h.reader.publish(
        &cwd_a,
        Some(make_read(&cwd_a, gen, Some(shared_v1), None, true)),
        false,
    );
    assert!(find_entry(&h.registry, &caller_a.scope, "ws-alpha").is_none());
    assert!(h
        .registry
        .get_metadata(&caller_a.scope, &id("ws-alpha"))
        .ok()
        .flatten()
        .is_none());

    release.wait().await;
    let result = tokio::time::timeout(Duration::from_secs(3), activation_task)
        .await
        .expect("activation settles")
        .expect("activation task joins");
    assert!(result.is_err(), "post-hook admission change must deny activation");
    assert!(caller_a
        .scope
        .get_local(&skill_keys::SKILLS_ACTIVATIONS)
        .unwrap()
        .map_or(true, |map| map.get(&id("ws-alpha")).is_none()));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), activated_rx.recv())
            .await
            .is_err(),
        "no skills.activated event may be emitted for denied activation"
    );

    // Recovery control: rebuilt non-fallback revision restores admission and normal activation.
    let shared_v2 = layer_doc(json!({"alpha": item("Hook Alpha 2", "hook-body-v2")}));
    h.reader.publish(
        &cwd_a,
        Some(make_read(&cwd_a, gen, Some(shared_v2), None, false)),
        true,
    );
    wait_until_body(&h.registry, &caller_a.scope, "ws-alpha", "hook-body-v2").await;
    hook_enabled.store(false, Ordering::SeqCst);
    let activated = h
        .activations()
        .activate(&caller_a.scope, &id("ws-alpha"), SkillActivationOrigin::ExplicitUser)
        .await
        .expect("recovered activation succeeds");
    assert_eq!(activated.id, id("ws-alpha"));
    assert!(caller_a
        .scope
        .get_local(&skill_keys::SKILLS_ACTIVATIONS)
        .unwrap()
        .expect("activations map initialized")
        .get(&id("ws-alpha"))
        .is_some());

    root_cancel_and_join(&h.root, run_handle).await;
}

#[tokio::test]
async fn w07_absent_wtc_gate_fails_closed_and_drain_observers_retires_sources() {
    // Part 1: WorkspaceTrustGate service absent -> zero project items even with CQC + external Trusted.
    {
        let h = Harness::new(
            json!({"global-ok": item("Global", "global-body")}),
            &[],
            false,
            false,
            Vec::new(),
        )
        .await;
        let cwd_a = h.workspace("no-wtc-a");
        let shared = layer_doc(json!({"no-trust-item": item("No Trust", "nt-body")}));
        h.reader.upsert_slot(
            &cwd_a,
            make_read(&cwd_a, 1, Some(shared), None, false),
        );
        let caller_a = caller_for(&h.root, "no-wtc-sess", "main", Some(cwd_a.clone()));
        lock(&h.controller.live).push(caller_a.meta.clone());
        let run_handle = h.start_run();

        // Observe actual consumer lease acquisition, then continuously verify fail-closed output.
        wait_until("workspace consumer lease acquired without WTC", || {
            h.reader.lease_counts(&cwd_a).1 >= 1
        })
        .await;
        for _ in 0..30 {
            assert!(find_entry(&h.registry, &caller_a.scope, "ws-no-trust-item").is_none());
            assert!(find_entry(&h.registry, &caller_a.scope, "global-ok").is_some());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_registry_hidden(&h.registry, &caller_a.scope, "ws-no-trust-item").await;
        root_cancel_and_join(&h.root, run_handle).await;
    }

    // Part 2: DrainObservers releases all project sources, drops leases and stops run cleanly.
    {
        let h = Harness::new(
            json!({"global-ok": item("Global", "global-body")}),
            &[],
            true,
            false,
            Vec::new(),
        )
        .await;
        let cwd_a = h.workspace("drain-a");
        h.trust().set_grants(&cwd_a, &[PERMISSION_CONFIG_SHARED_SKILLS]);
        let shared = layer_doc(json!({"drain-item": item("Drain", "drain-body")}));
        h.reader.upsert_slot(
            &cwd_a,
            make_read(
                &cwd_a,
                h.trust().generation(&cwd_a),
                Some(shared),
                None,
                false,
            ),
        );
        let run_handle = h.start_run();
        h.settle_run_start().await;
        let caller_a = h.open_session("drain-sess-a", &cwd_a).await;
        wait_until("drain item visible before quiesce", || {
            find_entry(&h.registry, &caller_a.scope, "ws-drain-item").is_some()
        })
        .await;
        assert_eq!(h.reader.lease_counts(&cwd_a).0, 1);

        h.extension
            .quiesce(&h.root, QuiescePhase::DrainObservers)
            .await
            .expect("DrainObservers quiesce succeeds");
        tokio::time::timeout(Duration::from_secs(4), run_handle)
            .await
            .expect("run exits after DrainObservers seal")
            .expect("run joins")
            .expect("run clean exit");

        assert_eq!(h.reader.lease_counts(&cwd_a).0, 0, "leases dropped on drain");
        assert!(find_entry(&h.registry, &caller_a.scope, "ws-drain-item").is_none());
        assert_registry_hidden(&h.registry, &caller_a.scope, "ws-drain-item").await;
        assert!(find_entry(&h.registry, &caller_a.scope, "global-ok").is_some());
        assert_eq!(body_of(&h.registry, &caller_a.scope, "global-ok").await, "global-body");
    }
}
