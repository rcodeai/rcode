//! Workspace projection lease lifecycle and fallback tests
//! (`AGT-API-03`, `CQC-API-05`, `AGT-ACC-49`).

mod common;

use common::{
    agent_session_settings, as_provider, as_store, config_document, text_response, within,
    FakeProvider, Gate, Harness, MemoryStore, Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_config_contract::{
    ConfigScope, Disclosure, SourcedConfigRead, SourcedConfigReadInput, SourcedConfigReader,
    SourceFlags, WorkspaceLeaseFuture, WorkspaceProjectionLease, WorkspaceProjectionSource,
    WorkspaceProjectionSubscription, WorkspaceRevisionFuture,
};
use rcode_core::{BoxFuture, ConfigSnapshot, CoreError, CoreResult, EventReceiver, Scope};
use rcode_protocol::{
    session_metadata_keys, topics, LlmRequest, LlmResponse, SessionId, SessionMeta, SessionStore,
    TurnCompletionStatus, TurnId,
};
use rcode_workspace_trust_contract::{
    WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustSnapshot,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn root_config() -> AgentRuntimeConfig {
    AgentRuntimeConfig {
        default_provider: "root-provider".to_string(),
        default_model: "root-model".to_string(),
        default_thinking_level: "high".to_string(),
        fallback_models: vec!["root-fb/backup:low".to_string()],
        auto_create_session: true,
        max_retries: 0,
        ..AgentRuntimeConfig::default()
    }
}

fn workspace_config(label: &str) -> AgentRuntimeConfig {
    AgentRuntimeConfig {
        default_provider: format!("ws-provider-{label}"),
        default_model: format!("ws-model-{label}"),
        default_thinking_level: "low".to_string(),
        fallback_models: vec![format!("ws-fb-{label}/backup:max")],
        max_retries: 0,
        ..root_config()
    }
}

fn detached_for(config: &AgentRuntimeConfig, version: u64) -> Arc<ConfigSnapshot> {
    ConfigSnapshot::detached(config_document(config), version, 10_000 + version)
}

fn settings_value(config: &AgentRuntimeConfig) -> Value {
    let mut settings = agent_session_settings(config);
    settings.insert(
        "agent_runtime.model_presets".to_string(),
        serde_json::to_value(&config.model_presets).expect("serialize model presets"),
    );
    Value::Object(settings)
}

fn session_settings(meta: &SessionMeta) -> &Value {
    meta.extra
        .get(session_metadata_keys::SESSION_SETTINGS)
        .expect("runtime-owned session settings")
}

fn success_responder() -> Respond {
    Arc::new(
        |_scope: Scope,
         _request: LlmRequest,
         _index: usize|
         -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async move { Ok(text_response("ok")) })
        },
    )
}

fn legacy_meta(id: &str, directory: Option<PathBuf>) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(id),
        title: Some(format!("{id} title")),
        directory,
        created_at_ms: 7,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: serde_json::Map::new(),
    }
}

fn temp_workspace(label: &str) -> (PathBuf, PathBuf) {
    let raw = std::env::temp_dir().join(format!(
        "rcode-ws-lease-{label}-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(raw.join("nested")).expect("create workspace fixture");
    let canonical = std::fs::canonicalize(&raw).expect("canonical workspace fixture");
    (canonical, raw)
}

fn as_reader(reader: Arc<StubSourcedConfigReader>) -> Arc<dyn SourcedConfigReader> {
    reader
}

fn as_gate(gate: Arc<RecordingTrustGate>) -> Arc<dyn WorkspaceTrustGate> {
    gate
}

async fn assert_silent<T: Send + Sync + 'static>(receiver: &mut EventReceiver<T>) {
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    tokio::select! {
        biased;
        received = receiver.recv() => panic!(
            "expected no broadcast event, received one (open={})",
            received.is_some()
        ),
        _ = tokio::task::yield_now() => {}
    }
}

struct RecordingTrustGate {
    permissions: BTreeSet<String>,
    loads: AtomicUsize,
    load_paths: Mutex<Vec<PathBuf>>,
    order: Arc<Mutex<Vec<String>>>,
}

impl RecordingTrustGate {
    fn new(order: Arc<Mutex<Vec<String>>>) -> Arc<Self> {
        Arc::new(Self {
            permissions: BTreeSet::from(["instructions".to_string()]),
            loads: AtomicUsize::new(0),
            load_paths: Mutex::new(Vec::new()),
            order,
        })
    }

    fn expected_summary(&self) -> String {
        WorkspaceTrustSnapshot {
            generation: 1,
            permission_version: 1,
            permissions: self.permissions.clone(),
            revocation_generations: Default::default(),
            revocations_known: true,
        }
        .summary()
    }

    fn load_count(&self) -> usize {
        self.loads.load(Ordering::SeqCst)
    }
}

impl WorkspaceTrustGate for RecordingTrustGate {
    fn snapshot(&self, _workspace: &Path) -> WorkspaceTrustSnapshot {
        WorkspaceTrustSnapshot {
            generation: 1,
            permission_version: 1,
            permissions: self.permissions.clone(),
            revocation_generations: Default::default(),
            revocations_known: true,
        }
    }

    fn load<'a>(&'a self, workspace: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
        Box::pin(async move {
            self.loads.fetch_add(1, Ordering::SeqCst);
            self.load_paths
                .lock()
                .unwrap()
                .push(workspace.to_path_buf());
            self.order
                .lock()
                .unwrap()
                .push(format!("gate_load:{}", workspace.display()));
            Ok(WorkspaceTrustSnapshot {
                generation: 1,
                permission_version: 1,
                permissions: self.permissions.clone(),
                revocation_generations: Default::default(),
                revocations_known: true,
            })
        })
    }
}

#[derive(Clone)]
enum LeasePlan {
    Projection {
        snapshot: Arc<ConfigSnapshot>,
        global_fallback: bool,
    },
    Unreadable,
    Sealed,
}

struct StubProjectionSource {
    canonical_cwd: PathBuf,
    read: Arc<SourcedConfigRead>,
    read_enabled: bool,
    read_calls: AtomicUsize,
    releases: AtomicUsize,
    revision: AtomicU64,
}

impl StubProjectionSource {
    fn active_leases(&self) -> usize {
        // One source backs one lease handle; an extra release is a test failure via `releases`.
        if self.releases.load(Ordering::SeqCst) == 0 {
            1
        } else {
            0
        }
    }

    fn releases(&self) -> usize {
        self.releases.load(Ordering::SeqCst)
    }

    fn published_read(&self) -> Option<Arc<SourcedConfigRead>> {
        if self.read_enabled && self.releases.load(Ordering::SeqCst) == 0 {
            Some(Arc::clone(&self.read))
        } else {
            None
        }
    }
}

impl WorkspaceProjectionSource for StubProjectionSource {
    fn read(&self) -> Option<Arc<SourcedConfigRead>> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.published_read()
    }

    fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
        (self.current_revision(), self.published_read())
    }

    fn current_revision(&self) -> u64 {
        self.revision.load(Ordering::SeqCst)
    }

    fn changed(&self) -> WorkspaceRevisionFuture<'_> {
        Box::pin(async move { self.current_revision() })
    }

    fn release_lease(&self) {
        self.releases.fetch_add(1, Ordering::SeqCst);
        self.revision.fetch_add(1, Ordering::SeqCst);
    }
}

struct StubSourcedConfigReader {
    canonical_cwd: PathBuf,
    default_plan: LeasePlan,
    queued_plans: Mutex<VecDeque<LeasePlan>>,
    acquire_paths: Mutex<Vec<PathBuf>>,
    sources: Mutex<Vec<Arc<StubProjectionSource>>>,
    read_calls: AtomicUsize,
    order: Arc<Mutex<Vec<String>>>,
}

impl StubSourcedConfigReader {
    fn new(
        canonical_cwd: PathBuf,
        default_plan: LeasePlan,
        order: Arc<Mutex<Vec<String>>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            canonical_cwd,
            default_plan,
            queued_plans: Mutex::new(VecDeque::new()),
            acquire_paths: Mutex::new(Vec::new()),
            sources: Mutex::new(Vec::new()),
            read_calls: AtomicUsize::new(0),
            order,
        })
    }

    fn acquire_paths(&self) -> Vec<PathBuf> {
        self.acquire_paths.lock().unwrap().clone()
    }

    fn sources(&self) -> Vec<Arc<StubProjectionSource>> {
        self.sources.lock().unwrap().clone()
    }
}

impl SourcedConfigReader for StubSourcedConfigReader {
    fn read(&self, _scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        None
    }

    fn acquire_workspace<'a>(&'a self, canonical_cwd: &'a Path) -> WorkspaceLeaseFuture<'a> {
        Box::pin(async move {
            self.acquire_paths
                .lock()
                .unwrap()
                .push(canonical_cwd.to_path_buf());
            self.order
                .lock()
                .unwrap()
                .push(format!("acquire:{}", canonical_cwd.display()));
            let plan = self
                .queued_plans
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| self.default_plan.clone());
            let (snapshot, global_fallback, read_enabled) = match plan {
                LeasePlan::Projection {
                    snapshot,
                    global_fallback,
                } => (snapshot, global_fallback, true),
                LeasePlan::Unreadable => (detached_for(&root_config(), 999), false, false),
                LeasePlan::Sealed => return None,
            };
            let read = Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
                scope: ConfigScope::Workspace {
                    canonical_cwd: canonical_cwd.to_path_buf(),
                },
                snapshot,
                global_layer: None,
                project_shared: None,
                project_local: None,
                aggregate_source: Disclosure::Known(SourceFlags::default()),
                field_sources: Vec::new(),
                trust_generation: Some(1),
                global_fallback,
            }));
            let source = Arc::new(StubProjectionSource {
                canonical_cwd: self.canonical_cwd.clone(),
                read,
                read_enabled,
                read_calls: AtomicUsize::new(0),
                releases: AtomicUsize::new(0),
                revision: AtomicU64::new(1),
            });
            self.sources.lock().unwrap().push(Arc::clone(&source));
            let dyn_source: Arc<dyn WorkspaceProjectionSource> = source;
            Some(WorkspaceProjectionLease::from_source(
                canonical_cwd.to_path_buf(),
                dyn_source,
            ))
        })
    }

    fn subscribe_workspace(
        &self,
        canonical_cwd: &Path,
    ) -> Option<WorkspaceProjectionSubscription> {
        self.sources
            .lock()
            .unwrap()
            .iter()
            .find(|source| source.canonical_cwd == canonical_cwd)
            .map(|source| {
                let dyn_source: Arc<dyn WorkspaceProjectionSource> = source.clone();
                WorkspaceProjectionSubscription::from_source(dyn_source)
            })
    }
}

// Spec: AGT-ACC-49 (a), (b): create acquires before capture, retains across turns, releases on close.
#[tokio::test]
async fn workspace_create_captures_lease_snapshot_and_releases_once_after_turn_drain() {
    within(async {
        let (canonical_dir, raw_dir) = temp_workspace("create");
        let passed_dir = raw_dir.join("nested").join("..");
        let root_cfg = root_config();
        let ws_cfg = workspace_config("create");
        let ws_snapshot = detached_for(&ws_cfg, 41);
        let order = Arc::new(Mutex::new(Vec::new()));
        let gate = RecordingTrustGate::new(Arc::clone(&order));
        let reader = StubSourcedConfigReader::new(
            canonical_dir.clone(),
            LeasePlan::Projection {
                snapshot: Arc::clone(&ws_snapshot),
                global_fallback: false,
            },
            Arc::clone(&order),
        );
        let store = MemoryStore::new();
        let turn_entered = Gate::new();
        let turn_release = Gate::new();
        let entered_for_provider = turn_entered.clone();
        let release_for_provider = turn_release.clone();
        let responder: Respond = Arc::new(
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if index == 1 {
                    let entered = entered_for_provider.clone();
                    let release = release_for_provider.clone();
                    return Box::pin(async move {
                        entered.open();
                        release.wait().await;
                        Ok(text_response(&format!("drained {}", request.model)))
                    });
                }
                Box::pin(async move { Ok(text_response("first ok")) })
            },
        );
        let root_provider = FakeProvider::new("root-provider", success_responder());
        let ws_provider = FakeProvider::new(&ws_cfg.default_provider, responder);
        let setup_reader = as_reader(Arc::clone(&reader));
        let setup_gate = as_gate(Arc::clone(&gate));
        let setup_store = as_store(Arc::clone(&store));
        let root_for_setup = Arc::clone(&root_provider);
        let ws_for_setup = Arc::clone(&ws_provider);
        let harness = Harness::start(&root_cfg, move |root, providers, _tools| {
            root.register_service::<dyn SourcedConfigReader>(setup_reader)
                .expect("register sourced config reader");
            root.register_service::<dyn WorkspaceTrustGate>(setup_gate)
                .expect("register trust gate");
            root.register_service::<dyn SessionStore>(setup_store)
                .expect("register session store");
            providers.declare_provider(as_provider(root_for_setup));
            providers.declare_provider(as_provider(ws_for_setup));
        })
        .await;

        let mut presentations = harness.subscribe(&topics::FRONTEND_PRESENTATION);
        let mut displays = harness.subscribe(&topics::FRONTEND_OUTPUT_DISPLAY);
        let created = harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(passed_dir),
                None,
            )
            .await
            .expect("create workspace session")
            .outcome;
        let meta = created.meta;
        assert_eq!(meta.directory.as_ref(), Some(&canonical_dir));
        assert_eq!(session_settings(&meta), &settings_value(&ws_cfg));
        assert_eq!(
            meta.metadata.get("model").map(String::as_str),
            Some("ws-provider-create/ws-model-create:low")
        );
        assert_eq!(
            created.workspace_trust_summary,
            gate.expected_summary(),
            "fresh create returns inline trust summary"
        );
        assert_eq!(gate.load_count(), 1);
        assert_eq!(reader.acquire_paths(), vec![canonical_dir.clone()]);
        assert_eq!(
            reader.read_calls.load(Ordering::SeqCst),
            0,
            "capture uses lease.read(), never SourcedConfigReader::read"
        );
        {
            let order = order.lock().unwrap();
            let acquire_pos = order.iter().position(|entry| entry.starts_with("acquire:")).unwrap();
            let load_pos = order.iter().position(|entry| entry.starts_with("gate_load:")).unwrap();
            assert!(acquire_pos < load_pos, "lease acquired before summary load");
        }
        let sources = reader.sources();
        assert_eq!(sources.len(), 1);
        let source = Arc::clone(&sources[0]);
        assert_eq!(source.active_leases(), 1);
        assert_eq!(source.releases(), 0);
        assert!(source.read_calls.load(Ordering::SeqCst) >= 1);
        assert!(Arc::ptr_eq(
            source.published_read().unwrap().snapshot(),
            &ws_snapshot
        ));

        // External stale consumer handles must not keep the lease alive or delay release.
        let dyn_source: Arc<dyn WorkspaceProjectionSource> = source.clone();
        let mut subscription = WorkspaceProjectionSubscription::from_source(dyn_source);
        let (initial_rev, initial_read) = subscription.snapshot_read();
        assert_eq!(initial_rev, 1);
        assert!(initial_read.is_some());
        let stale_read = Arc::clone(&ws_snapshot);

        // First ordinary turn completes on workspace defaults; lease remains retained.
        let first_turn = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &meta.session_id,
                TurnId::new("ws-first-turn"),
                "hello".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("first turn on workspace session");
        assert_eq!(first_turn.outcome.turn.status, TurnCompletionStatus::Completed);
        assert_eq!(first_turn.outcome.workspace_trust_summary, None);
        assert_eq!(ws_provider.request(0).model, "ws-model-create");
        assert_eq!(root_provider.call_count(), 0);
        assert_eq!(source.releases(), 0);
        assert_eq!(source.active_leases(), 1);

        // Park a second accepted turn: while it is in flight and the session is live, the lease
        // stays held. close_session then drains/settles it and releases the lease before returning.
        let active_controller = Arc::clone(&harness.controller);
        let active_session = meta.session_id.clone();
        let active_task = tokio::spawn(async move {
            active_controller
                .submit_turn_and_wait(
                    common::operation_context(),
                    &active_session,
                    TurnId::new("ws-parked-turn"),
                    "park".to_string(),
                    Vec::new(),
                    "test".to_string(),
                    None,
                )
                .await
        });
        turn_entered.wait().await;
        assert_eq!(source.releases(), 0, "lease held while accepted turn is active");
        assert_eq!(source.active_leases(), 1);
        assert!(harness
            .controller
            .read_live_session_status(&meta.session_id, false)
            .await
            .expect("live status query")
            .is_some());

        let close_controller = Arc::clone(&harness.controller);
        let close_session = meta.session_id.clone();
        let close_task = tokio::spawn(async move {
            close_controller
                .close_session(common::operation_context(), &close_session, "close".to_string())
                .await
        });
        turn_release.open();
        close_task
            .await
            .expect("close task")
            .expect("close session");
        let _ = active_task.await.expect("active turn task");
        assert_eq!(source.releases(), 1, "lease released exactly once at close");
        assert_eq!(source.active_leases(), 0);
        assert!(
            harness
                .controller
                .read_live_session_status(&meta.session_id, false)
                .await
                .expect("live status query")
                .is_none(),
            "session removed from live set"
        );
        let (final_rev, final_read) = subscription.snapshot_read();
        assert!(final_rev > initial_rev);
        assert!(final_read.is_none(), "terminal release unpublishes source read");
        tokio::time::timeout(Duration::from_secs(1), subscription.changed())
            .await
            .expect("changed after release never hangs");
        assert!(stale_read.document().get("agent_runtime").is_some());
        assert_silent(&mut presentations).await;
        assert_silent(&mut displays).await;

        harness.stop().await;
        assert_eq!(source.releases(), 1, "stop never double-releases closed lease");
        std::fs::remove_dir_all(&canonical_dir).expect("remove workspace fixture");
    })
    .await;
}

// Spec: AGT-ACC-49 (b), (c): attach initializes from lease read, live no-op adds no lease.
#[tokio::test]
async fn workspace_attach_uses_persisted_directory_and_live_noop_acquires_none() {
    within(async {
        let (dir_a, _raw_a) = temp_workspace("attach-a");
        let root_cfg = root_config();
        let ws_cfg = workspace_config("attach");
        let ws_snapshot = detached_for(&ws_cfg, 52);
        let legacy = legacy_meta("stored-attach-lease", Some(dir_a.clone()));
        let store = MemoryStore::new();
        store.create_session(legacy.clone()).await.expect("seed legacy session");

        let order = Arc::new(Mutex::new(Vec::new()));
        let gate = RecordingTrustGate::new(Arc::clone(&order));
        let reader = StubSourcedConfigReader::new(
            dir_a.clone(),
            LeasePlan::Projection {
                snapshot: ws_snapshot,
                global_fallback: false,
            },
            order,
        );
        let provider = FakeProvider::new(&ws_cfg.default_provider, success_responder());
        let root_provider = FakeProvider::new("root-provider", success_responder());
        let setup_reader = as_reader(Arc::clone(&reader));
        let setup_gate = as_gate(Arc::clone(&gate));
        let setup_store = as_store(Arc::clone(&store));
        let provider_for_setup = Arc::clone(&provider);
        let root_for_setup = Arc::clone(&root_provider);
        let harness = Harness::start(&root_cfg, move |root, providers, _tools| {
            root.register_service::<dyn SourcedConfigReader>(setup_reader)
                .expect("register reader");
            root.register_service::<dyn WorkspaceTrustGate>(setup_gate)
                .expect("register gate");
            root.register_service::<dyn SessionStore>(setup_store)
                .expect("register store");
            providers.declare_provider(as_provider(provider_for_setup));
            providers.declare_provider(as_provider(root_for_setup));
        })
        .await;

        let attached = harness
            .controller
            .attach_session(common::operation_context(), &legacy.session_id)
            .await
            .expect("cold attach")
            .outcome;
        assert_eq!(session_settings(&attached), &settings_value(&ws_cfg));
        assert_eq!(
            attached.metadata.get("model").map(String::as_str),
            Some("ws-provider-attach/ws-model-attach:low")
        );
        assert_eq!(reader.acquire_paths(), vec![dir_a.clone()]);
        let sources = reader.sources();
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].active_leases(), 1);
        assert_eq!(gate.load_count(), 0, "attach never computes creation summary");

        let live_noop = harness
            .controller
            .attach_session(common::operation_context(), &legacy.session_id)
            .await
            .expect("live no-op attach")
            .outcome;
        assert_eq!(live_noop, attached);
        assert_eq!(reader.acquire_paths().len(), 1, "live no-op acquires no lease");
        assert_eq!(sources[0].releases(), 0);

        harness
            .controller
            .close_session(common::operation_context(), &legacy.session_id, "close".to_string())
            .await
            .expect("close attached session");
        assert_eq!(sources[0].releases(), 1);

        // Cold re-attach binds a fresh lease; the stale source is not re-released or reused.
        let reattached = harness
            .controller
            .attach_session(common::operation_context(), &legacy.session_id)
            .await
            .expect("cold reattach");
        assert_eq!(reader.acquire_paths().len(), 2);
        let sources_after = reader.sources();
        assert_eq!(sources_after.len(), 2);
        assert_eq!(sources_after[0].releases(), 1);
        assert_eq!(sources_after[1].releases(), 0);
        assert_eq!(sources_after[1].active_leases(), 1);
        assert_eq!(gate.load_count(), 0, "cold reattach never runs summary load");
        assert_eq!(session_settings(&reattached.outcome), &settings_value(&ws_cfg));

        harness
            .controller
            .close_session(common::operation_context(), &legacy.session_id, "close again".to_string())
            .await
            .expect("close reattached session");
        assert_eq!(sources_after[1].releases(), 1);
        assert_eq!(sources_after[0].releases(), 1);
        harness.stop().await;
        std::fs::remove_dir_all(&dir_a).expect("remove workspace fixture");
    })
    .await;
}

// Spec: AGT-ACC-49 (a), (c): pre-live failure rollback releases acquired lease immediately.
#[tokio::test]
async fn workspace_create_and_attach_rollback_release_acquired_lease() {
    within(async {
        let (dir_c, _raw_c) = temp_workspace("rollback");
        let root_cfg = root_config();
        let ws_cfg = workspace_config("rollback");
        let ws_snapshot = detached_for(&ws_cfg, 63);
        let store = MemoryStore::new();
        let mut invalid_legacy = legacy_meta("rollback-invalid-attach", Some(dir_c.clone()));
        invalid_legacy.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            json!({ "agent_runtime.default_model": "" }),
        );
        store
            .create_session(invalid_legacy.clone())
            .await
            .expect("seed invalid stored session");
        let create_calls_before = store.create_session_calls();

        let order = Arc::new(Mutex::new(Vec::new()));
        let reader = StubSourcedConfigReader::new(
            dir_c.clone(),
            LeasePlan::Projection {
                snapshot: ws_snapshot,
                global_fallback: false,
            },
            order,
        );
        let setup_reader = as_reader(Arc::clone(&reader));
        let setup_store = as_store(Arc::clone(&store));
        let harness = Harness::start(&root_cfg, move |root, _providers, _tools| {
            root.register_service::<dyn SourcedConfigReader>(setup_reader)
                .expect("register reader");
            root.register_service::<dyn SessionStore>(setup_store)
                .expect("register store");
        })
        .await;

        let create_error = harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                BTreeMap::from([(
                    session_metadata_keys::MODEL.to_string(),
                    "@missing-preset".to_string(),
                )]),
                Some(dir_c.clone()),
                None,
            )
            .await
            .expect_err("missing preset fails create after lease acquisition");
        assert!(matches!(create_error, CoreError::Config(_)));
        assert_eq!(reader.acquire_paths(), vec![dir_c.clone()]);
        let sources = reader.sources();
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].releases(), 1, "failed create drops lease before return");
        assert_eq!(sources[0].active_leases(), 0);
        assert_eq!(
            store.create_session_calls(),
            create_calls_before,
            "failed create never persisted"
        );
        assert_eq!(
            store.list_sessions().await.expect("list stored after failed create"),
            vec![invalid_legacy.clone()]
        );
        assert!(harness
            .controller
            .list_active_sessions()
            .await
            .expect("active sessions")
            .is_empty());

        let attach_error = harness
            .controller
            .attach_session(common::operation_context(), &invalid_legacy.session_id)
            .await
            .expect_err("invalid stored settings fail attach after lease acquisition");
        assert!(matches!(attach_error, CoreError::Config(_)));
        assert_eq!(reader.acquire_paths().len(), 2);
        let sources = reader.sources();
        assert_eq!(sources.len(), 2);
        assert_eq!(sources[1].releases(), 1, "failed attach drops lease before return");
        assert_eq!(sources[1].active_leases(), 0);
        assert_eq!(
            store.list_sessions().await.expect("list stored after failed attach"),
            vec![invalid_legacy.clone()]
        );
        assert!(harness
            .controller
            .list_active_sessions()
            .await
            .expect("active sessions")
            .is_empty());

        harness.stop().await;
        assert_eq!(sources[0].releases(), 1);
        assert_eq!(sources[1].releases(), 1);
        std::fs::remove_dir_all(&dir_c).expect("remove workspace fixture");
    })
    .await;
}

// Spec: AGT-ACC-49 (d): directory None and absent SourcedConfigReader skip leases and never fail.
#[tokio::test]
async fn workspace_directory_none_or_missing_reader_uses_root_defaults_without_lease() {
    within(async {
        let (dir_d, _raw_d) = temp_workspace("missing-reader");
        let root_cfg = root_config();
        let store = MemoryStore::new();
        let dirless = legacy_meta("dirless-legacy", None);
        let with_dir = legacy_meta("stored-with-dir", Some(dir_d.clone()));
        store.create_session(dirless.clone()).await.expect("seed dirless");
        store
            .create_session(with_dir.clone())
            .await
            .expect("seed dir session");

        // Reader present, but stored persisted directory is None: no lease is acquired.
        let order = Arc::new(Mutex::new(Vec::new()));
        let gate = RecordingTrustGate::new(Arc::clone(&order));
        let reader = StubSourcedConfigReader::new(
            dir_d.clone(),
            LeasePlan::Projection {
                snapshot: detached_for(&workspace_config("should-not-be-used"), 71),
                global_fallback: false,
            },
            order,
        );
        let setup_reader = as_reader(Arc::clone(&reader));
        let setup_gate = as_gate(Arc::clone(&gate));
        let setup_store = as_store(Arc::clone(&store));
        let harness = Harness::start(&root_cfg, move |root, _providers, _tools| {
            root.register_service::<dyn SourcedConfigReader>(setup_reader)
                .expect("register reader");
            root.register_service::<dyn WorkspaceTrustGate>(setup_gate)
                .expect("register gate");
            root.register_service::<dyn SessionStore>(setup_store)
                .expect("register store");
        })
        .await;
        let attached = harness
            .controller
            .attach_session(common::operation_context(), &dirless.session_id)
            .await
            .expect("attach directory=None session")
            .outcome;
        assert_eq!(session_settings(&attached), &settings_value(&root_cfg));
        assert!(reader.acquire_paths().is_empty());
        assert!(reader.sources().is_empty());
        harness
            .controller
            .close_session(common::operation_context(), &dirless.session_id, "close".to_string())
            .await
            .expect("close dirless session");
        harness.stop().await;

        // Reader absent: fresh create with directory Some(D) captures root and succeeds.
        let store2 = MemoryStore::new();
        let setup_store2 = as_store(Arc::clone(&store2));
        let gate2 = RecordingTrustGate::new(Arc::new(Mutex::new(Vec::new())));
        let setup_gate2 = as_gate(Arc::clone(&gate2));
        let no_reader = Harness::start(&root_cfg, move |root, _providers, _tools| {
            root.register_service::<dyn WorkspaceTrustGate>(setup_gate2)
                .expect("register gate");
            root.register_service::<dyn SessionStore>(setup_store2)
                .expect("register store");
        })
        .await;
        let created = no_reader
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(dir_d.clone()),
                None,
            )
            .await
            .expect("create without reader")
            .outcome;
        assert_eq!(session_settings(&created.meta), &settings_value(&root_cfg));
        assert_eq!(created.workspace_trust_summary, gate2.expected_summary());
        assert_eq!(gate2.load_count(), 1);
        no_reader.stop().await;
        std::fs::remove_dir_all(&dir_d).expect("remove workspace fixture");
    })
    .await;
}

// Spec: AGT-ACC-49 (d): sealed acquire (None), lease.read() == None and global fallback reads.
#[tokio::test]
async fn workspace_sealed_unreadable_and_global_fallback_reads_never_fail_or_inject_project() {
    within(async {
        let (dir_e, _raw_e) = temp_workspace("fallbacks");
        let root_cfg = root_config();
        let store = MemoryStore::new();
        let sealed_legacy = legacy_meta("sealed-fallback-attach", Some(dir_e.clone()));
        let unreadable_legacy = legacy_meta("unreadable-fallback-attach", Some(dir_e.clone()));
        store
            .create_session(sealed_legacy.clone())
            .await
            .expect("seed sealed attach session");
        store
            .create_session(unreadable_legacy.clone())
            .await
            .expect("seed unreadable attach session");
        let setup_store = as_store(Arc::clone(&store));

        // 1. Sealed Loader: acquire_workspace resolves None on create and attach.
        let sealed_order = Arc::new(Mutex::new(Vec::new()));
        let sealed_reader = StubSourcedConfigReader::new(
            dir_e.clone(),
            LeasePlan::Sealed,
            sealed_order,
        );
        let setup_sealed = as_reader(Arc::clone(&sealed_reader));
        let sealed_store = Arc::clone(&store);
        let setup_sealed_store = as_store(sealed_store);
        let sealed_harness = Harness::start(&root_cfg, move |root, _providers, _tools| {
            root.register_service::<dyn SourcedConfigReader>(setup_sealed)
                .expect("register sealed reader");
            root.register_service::<dyn SessionStore>(setup_sealed_store)
                .expect("register store");
        })
        .await;
        let created = sealed_harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(dir_e.clone()),
                None,
            )
            .await
            .expect("sealed create falls back")
            .outcome;
        assert_eq!(session_settings(&created.meta), &settings_value(&root_cfg));
        assert_eq!(sealed_reader.acquire_paths(), vec![dir_e.clone()]);
        assert!(sealed_reader.sources().is_empty());
        sealed_harness
            .controller
            .close_session(common::operation_context(), &created.meta.session_id, "close".to_string())
            .await
            .expect("close sealed-created session");
        let sealed_attached = sealed_harness
            .controller
            .attach_session(common::operation_context(), &sealed_legacy.session_id)
            .await
            .expect("sealed attach falls back")
            .outcome;
        assert_eq!(session_settings(&sealed_attached), &settings_value(&root_cfg));
        assert_eq!(sealed_reader.acquire_paths().len(), 2);
        assert!(sealed_reader.sources().is_empty());
        sealed_harness
            .controller
            .close_session(
                common::operation_context(),
                &sealed_legacy.session_id,
                "close".to_string(),
            )
            .await
            .expect("close sealed-attached session");
        sealed_harness.stop().await;

        // 2. lease.read() == None: falls back to root on create and close releases once.
        let unreadable_reader = StubSourcedConfigReader::new(
            dir_e.clone(),
            LeasePlan::Unreadable,
            Arc::new(Mutex::new(Vec::new())),
        );
        let setup_unreadable = as_reader(Arc::clone(&unreadable_reader));
        let unreadable_harness = Harness::start(&root_cfg, move |root, _providers, _tools| {
            root.register_service::<dyn SourcedConfigReader>(setup_unreadable)
                .expect("register unreadable reader");
            root.register_service::<dyn SessionStore>(setup_store)
                .expect("register store");
        })
        .await;
        let unreadable_meta = unreadable_harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(dir_e.clone()),
                None,
            )
            .await
            .expect("unreadable lease create falls back")
            .outcome
            .meta;
        assert_eq!(session_settings(&unreadable_meta), &settings_value(&root_cfg));
        let unreadable_sources = unreadable_reader.sources();
        assert_eq!(unreadable_sources.len(), 1);
        assert_eq!(unreadable_sources[0].releases(), 0, "fallback still holds lease");
        unreadable_harness
            .controller
            .close_session(
                common::operation_context(),
                &unreadable_meta.session_id,
                "close".to_string(),
            )
            .await
            .expect("close unreadable session");
        assert_eq!(unreadable_sources[0].releases(), 1);
        let unreadable_attached = unreadable_harness
            .controller
            .attach_session(common::operation_context(), &unreadable_legacy.session_id)
            .await
            .expect("unreadable lease attach falls back")
            .outcome;
        assert_eq!(session_settings(&unreadable_attached), &settings_value(&root_cfg));
        assert_eq!(unreadable_reader.acquire_paths().len(), 2);
        let unreadable_all_sources = unreadable_reader.sources();
        assert_eq!(unreadable_all_sources.len(), 2);
        assert_eq!(unreadable_all_sources[0].releases(), 1);
        assert_eq!(unreadable_all_sources[1].releases(), 0);
        unreadable_harness
            .controller
            .close_session(
                common::operation_context(),
                &unreadable_legacy.session_id,
                "close".to_string(),
            )
            .await
            .expect("close unreadable attached session");
        assert_eq!(unreadable_sources[0].releases(), 1);
        assert_eq!(unreadable_all_sources[1].releases(), 1);
        unreadable_harness.stop().await;

        // 3. Global fallback read: snapshot is safe global-only (never project values), even when
        // distinct from the process root snapshot, and is still held until close.
        let mut safe_global_cfg = root_cfg.clone();
        safe_global_cfg.default_model = "safe-global-model".to_string();
        let project_cfg = workspace_config("poison-project");
        let fallback_read_cfg = safe_global_cfg;
        let fallback_reader = StubSourcedConfigReader::new(
            dir_e.clone(),
            LeasePlan::Projection {
                snapshot: detached_for(&fallback_read_cfg, 88),
                global_fallback: true,
            },
            Arc::new(Mutex::new(Vec::new())),
        );
        let setup_fallback = as_reader(Arc::clone(&fallback_reader));
        let store3 = MemoryStore::new();
        let setup_store3 = as_store(Arc::clone(&store3));
        let fallback_harness = Harness::start(&root_cfg, move |root, _providers, _tools| {
            root.register_service::<dyn SourcedConfigReader>(setup_fallback)
                .expect("register fallback reader");
            root.register_service::<dyn SessionStore>(setup_store3)
                .expect("register store");
        })
        .await;
        let fallback_meta = fallback_harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(dir_e.clone()),
                None,
            )
            .await
            .expect("global fallback create succeeds")
            .outcome
            .meta;
        assert_eq!(session_settings(&fallback_meta), &settings_value(&fallback_read_cfg));
        assert_ne!(session_settings(&fallback_meta), &settings_value(&project_cfg));
        assert_eq!(
            fallback_meta.metadata.get("model").map(String::as_str),
            Some("root-provider/safe-global-model:high")
        );
        let fallback_sources = fallback_reader.sources();
        assert_eq!(fallback_sources[0].releases(), 0);
        fallback_harness
            .controller
            .close_session(
                common::operation_context(),
                &fallback_meta.session_id,
                "close".to_string(),
            )
            .await
            .expect("close fallback session");
        assert_eq!(fallback_sources[0].releases(), 1);
        fallback_harness.stop().await;
        std::fs::remove_dir_all(&dir_e).expect("remove workspace fixture");
    })
    .await;
}

// Spec: AGT-ACC-49 (e): implicit submit_turn_and_wait auto-create binds lease before capture.
#[tokio::test]
async fn workspace_implicit_auto_create_holds_lease_and_summarizes_once_inline() {
    within(async {
        let canonical_cwd = std::fs::canonicalize(std::env::current_dir().unwrap())
            .expect("canonical process cwd");
        let root_cfg = root_config();
        let ws_cfg = workspace_config("implicit");
        let ws_snapshot = detached_for(&ws_cfg, 91);
        let order = Arc::new(Mutex::new(Vec::new()));
        let gate = RecordingTrustGate::new(Arc::clone(&order));
        let reader = StubSourcedConfigReader::new(
            canonical_cwd.clone(),
            LeasePlan::Projection {
                snapshot: ws_snapshot,
                global_fallback: false,
            },
            Arc::clone(&order),
        );
        let store = MemoryStore::new();
        let ws_provider = FakeProvider::new(&ws_cfg.default_provider, success_responder());
        let root_provider = FakeProvider::new("root-provider", success_responder());
        let setup_reader = as_reader(Arc::clone(&reader));
        let setup_gate = as_gate(Arc::clone(&gate));
        let setup_store = as_store(Arc::clone(&store));
        let ws_for_setup = Arc::clone(&ws_provider);
        let root_for_setup = Arc::clone(&root_provider);
        let harness = Harness::start(&root_cfg, move |root, providers, _tools| {
            root.register_service::<dyn SourcedConfigReader>(setup_reader)
                .expect("register reader");
            root.register_service::<dyn WorkspaceTrustGate>(setup_gate)
                .expect("register gate");
            root.register_service::<dyn SessionStore>(setup_store)
                .expect("register store");
            providers.declare_provider(as_provider(ws_for_setup));
            providers.declare_provider(as_provider(root_for_setup));
        })
        .await;

        let mut presentations = harness.subscribe(&topics::FRONTEND_PRESENTATION);
        let mut displays = harness.subscribe(&topics::FRONTEND_OUTPUT_DISPLAY);
        let session_id = SessionId::new("implicit-lease-session");
        let result = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session_id,
                TurnId::new("implicit-lease-turn"),
                "hello".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("implicit auto-create turn")
            .outcome;
        assert_eq!(result.turn.status, TurnCompletionStatus::Completed);
        assert_eq!(result.workspace_trust_summary, Some(gate.expected_summary()));
        assert_eq!(gate.load_count(), 1, "summary computed exactly once inline");
        assert_eq!(reader.acquire_paths(), vec![canonical_cwd.clone()]);
        let sources = reader.sources();
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].active_leases(), 1);
        assert_eq!(sources[0].releases(), 0, "lease held after auto-create turn");
        assert_eq!(ws_provider.call_count(), 1);
        assert_eq!(ws_provider.request(0).model, "ws-model-implicit");
        assert_eq!(root_provider.call_count(), 0);

        let active = harness
            .controller
            .list_active_sessions()
            .await
            .expect("active sessions");
        assert_eq!(active.len(), 1);
        assert_eq!(session_settings(&active[0]), &settings_value(&ws_cfg));
        let order_log = order.lock().unwrap().clone();
        let acquire_pos = order_log.iter().position(|entry| entry.starts_with("acquire:")).unwrap();
        let load_pos = order_log.iter().position(|entry| entry.starts_with("gate_load:")).unwrap();
        assert!(acquire_pos < load_pos);
        drop(order_log);
        assert_silent(&mut presentations).await;
        assert_silent(&mut displays).await;

        harness
            .controller
            .close_session(common::operation_context(), &session_id, "close".to_string())
            .await
            .expect("close implicit session");
        assert_eq!(sources[0].releases(), 1);
        harness.stop().await;
    })
    .await;
}

// Spec: CQC-API-05 / AGT-API-03: shutdown drain also releases every remaining live lease once.
#[tokio::test]
async fn workspace_shutdown_releases_all_remaining_live_leases_once() {
    within(async {
        let (dir_1, _raw_1) = temp_workspace("shutdown-1");
        let (dir_2, _raw_2) = temp_workspace("shutdown-2");
        let root_cfg = root_config();
        let ws_snapshot = detached_for(&workspace_config("shutdown"), 101);
        let reader = StubSourcedConfigReader::new(
            dir_1.clone(),
            LeasePlan::Projection {
                snapshot: ws_snapshot,
                global_fallback: false,
            },
            Arc::new(Mutex::new(Vec::new())),
        );
        let setup_reader = as_reader(Arc::clone(&reader));
        let harness = Harness::start(&root_cfg, move |root, _providers, _tools| {
            root.register_service::<dyn SourcedConfigReader>(setup_reader)
                .expect("register reader");
        })
        .await;
        let first = harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(dir_1.clone()),
                None,
            )
            .await
            .expect("create first")
            .outcome
            .meta;
        let second = harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(dir_2.clone()),
                None,
            )
            .await
            .expect("create second")
            .outcome
            .meta;
        assert_ne!(first.session_id, second.session_id);
        let sources = reader.sources();
        assert_eq!(sources.len(), 2);
        assert!(sources.iter().all(|source| source.releases() == 0));

        harness.stop().await;
        assert!(sources.iter().all(|source| source.releases() == 1));
        std::fs::remove_dir_all(&dir_1).expect("remove dir 1");
        std::fs::remove_dir_all(&dir_2).expect("remove dir 2");
    })
    .await;
}
