//! W09 workspace `FieldScope` runtime consumption tests (`AGT-ACC-51(b)-(d)`, `CQC-API-05`).

mod common;

use common::{
    as_provider, config_document, text_response, within, FakeProvider, Gate, Harness, Respond,
};
use rcode_agent_runtime::{AgentRoleConfig, AgentRuntimeConfig, RoleScope};
use rcode_config_contract::{
    ConfigScope, Disclosure, SourcedConfigRead, SourcedConfigReadInput, SourcedConfigReader,
    SourceFlags, WorkspaceLeaseFuture, WorkspaceProjectionLease, WorkspaceProjectionSource,
    WorkspaceProjectionSubscription, WorkspaceRevisionFuture,
};
use rcode_core::{BoxFuture, ConfigSnapshot, CoreResult, Scope};
use rcode_protocol::{
    session_metadata_keys, LlmRequest, LlmResponse, SessionMeta, SessionId, TurnCompletionStatus,
    TurnId,
};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

fn root_config() -> AgentRuntimeConfig {
    AgentRuntimeConfig {
        default_provider: "rootprov".to_string(),
        default_model: "root-model".to_string(),
        default_thinking_level: "high".to_string(),
        fallback_models: Vec::new(),
        temperature: Some(0.05),
        max_tokens: Some(50),
        stream_responses: false,
        enable_model_info: false,
        max_retries: 0,
        ..AgentRuntimeConfig::default()
    }
}

fn detached_for(config: &AgentRuntimeConfig, version: u64) -> Arc<ConfigSnapshot> {
    ConfigSnapshot::detached(config_document(config), version, 10_000 + version)
}

fn workspace_role(description: &str, model: &str) -> AgentRoleConfig {
    AgentRoleConfig {
        scope: RoleScope::Main,
        description: description.to_string(),
        model: Some(model.to_string()),
        system_prompt: Some("ws-role-prompt".to_string()),
        temperature: Some(0.42),
        ..AgentRoleConfig::default()
    }
}

fn sourced_read(
    canonical_cwd: &Path,
    snapshot: Arc<ConfigSnapshot>,
    global_fallback: bool,
) -> Arc<SourcedConfigRead> {
    Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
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
    }))
}

struct ProjectionState {
    read: Option<Arc<SourcedConfigRead>>,
    revision: u64,
}

/// Mutable stand-in for Loader's per-workspace projection behind one or more leases.
struct DirProjection {
    canonical_cwd: PathBuf,
    state: Mutex<ProjectionState>,
}

impl DirProjection {
    fn new(canonical_cwd: PathBuf, snapshot: Arc<ConfigSnapshot>) -> Arc<Self> {
        Arc::new(Self {
            canonical_cwd: canonical_cwd.clone(),
            state: Mutex::new(ProjectionState {
                read: Some(sourced_read(&canonical_cwd, snapshot, false)),
                revision: 1,
            }),
        })
    }

    fn read(&self) -> Option<Arc<SourcedConfigRead>> {
        self.state.lock().unwrap().read.clone()
    }

    fn publish(&self, snapshot: Arc<ConfigSnapshot>, global_fallback: bool) {
        let mut state = self.state.lock().unwrap();
        state.read = Some(sourced_read(
            &self.canonical_cwd,
            snapshot,
            global_fallback,
        ));
        state.revision += 1;
    }

    fn set_unreadable(&self) {
        let mut state = self.state.lock().unwrap();
        state.read = None;
        state.revision += 1;
    }
}

struct PerLeaseSource {
    projection: Arc<DirProjection>,
    releases: AtomicUsize,
}

impl WorkspaceProjectionSource for PerLeaseSource {
    fn read(&self) -> Option<Arc<SourcedConfigRead>> {
        if self.releases.load(Ordering::SeqCst) > 0 {
            return None;
        }
        self.projection.read()
    }

    fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
        let state = self.projection.state.lock().unwrap();
        (state.revision, state.read.clone())
    }

    fn current_revision(&self) -> u64 {
        self.projection.state.lock().unwrap().revision
    }

    fn changed(&self) -> WorkspaceRevisionFuture<'_> {
        Box::pin(async move { self.current_revision() })
    }

    fn release_lease(&self) {
        self.releases.fetch_add(1, Ordering::SeqCst);
    }
}

struct MapSourcedConfigReader {
    projections: Mutex<HashMap<PathBuf, Arc<DirProjection>>>,
    acquire_count: AtomicUsize,
}

impl MapSourcedConfigReader {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            projections: Mutex::new(HashMap::new()),
            acquire_count: AtomicUsize::new(0),
        })
    }

    fn insert(&self, projection: Arc<DirProjection>) {
        self.projections
            .lock()
            .unwrap()
            .insert(projection.canonical_cwd.clone(), projection);
    }
}

impl SourcedConfigReader for MapSourcedConfigReader {
    fn read(&self, _scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
        None
    }

    fn acquire_workspace<'a>(&'a self, canonical_cwd: &'a Path) -> WorkspaceLeaseFuture<'a> {
        Box::pin(async move {
            let projection = self
                .projections
                .lock()
                .unwrap()
                .get(canonical_cwd)
                .cloned()?;
            self.acquire_count.fetch_add(1, Ordering::SeqCst);
            let source: Arc<dyn WorkspaceProjectionSource> = Arc::new(PerLeaseSource {
                projection,
                releases: AtomicUsize::new(0),
            });
            Some(WorkspaceProjectionLease::from_source(
                canonical_cwd.to_path_buf(),
                source,
            ))
        })
    }

    fn subscribe_workspace(
        &self,
        _canonical_cwd: &Path,
    ) -> Option<WorkspaceProjectionSubscription> {
        None
    }
}

fn temp_workspace(label: &str) -> PathBuf {
    let raw = std::env::temp_dir().join(format!(
        "rcode-w09-fields-{label}-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&raw).expect("create workspace fixture");
    std::fs::canonicalize(&raw).expect("canonical workspace fixture")
}

async fn create_at(
    harness: &Harness,
    directory: Option<PathBuf>,
    role: Option<&str>,
) -> rcode_core::CoreResult<SessionMeta> {
    Ok(harness
        .controller
        .create_session(
            common::operation_context(),
            None,
            Vec::new(),
            BTreeMap::new(),
            directory,
            role.map(str::to_string),
        )
        .await?
        .outcome
        .meta)
}

async fn run_turn(harness: &Harness, session_id: &SessionId, label: &str) -> TurnCompletionStatus {
    harness
        .controller
        .submit_turn_and_wait(
            common::operation_context(),
            session_id,
            TurnId::new(format!("turn-{label}")),
            format!("hello {label}"),
            Vec::new(),
            "test".to_string(),
            None,
        )
        .await
        .expect("submit turn")
        .outcome
        .turn
        .status
}

fn typed_config(snapshot: &ConfigSnapshot) -> AgentRuntimeConfig {
    snapshot
        .section_or_default::<AgentRuntimeConfig>("agent_runtime")
        .expect("typed agent runtime config from snapshot")
}

// Spec: AGT-ACC-51(b): model alias and main role resolve only from the lease projection,
// while directory=None and Global flags use root/global values.
#[tokio::test]
async fn w09_capture_resolves_alias_and_role_from_projection_and_global_flags_from_root() {
    within(async {
        let dir_a = temp_workspace("capture-a");
        let dir_b = temp_workspace("capture-b");

        let mut root_cfg = root_config();
        root_cfg.model_presets = BTreeMap::from([(
            "rootonly".to_string(),
            vec!["rootprov/root-alias:high".to_string()],
        )]);
        root_cfg.roles = BTreeMap::from([(
            "root_only".to_string(),
            workspace_role("Root-only role", "rootprov/root-role:high"),
        )]);

        // Projection A has @wsalias and role ws_only, neither of which exists in root.
        let mut ws_a_cfg = root_cfg.clone();
        ws_a_cfg.default_provider = "wsprov".to_string();
        ws_a_cfg.default_model = "@wsalias".to_string();
        ws_a_cfg.default_thinking_level = "low".to_string();
        ws_a_cfg.model_presets =
            BTreeMap::from([("wsalias".to_string(), vec!["wsprov/ws-alias:low".to_string()])]);
        ws_a_cfg.roles = BTreeMap::from([(
            "ws_only".to_string(),
            workspace_role("Workspace-only role", "wsprov/ws-role-model:low"),
        )]);
        ws_a_cfg.temperature = Some(0.65);
        ws_a_cfg.max_tokens = Some(111);

        // Projection B references @rootonly without defining it in its own model_presets.
        let mut ws_b_cfg = root_cfg.clone();
        ws_b_cfg.default_provider = "wsprov".to_string();
        ws_b_cfg.default_model = "@rootonly".to_string();
        ws_b_cfg.model_presets = BTreeMap::new();
        ws_b_cfg.roles = BTreeMap::new();

        let snap_a = detached_for(&ws_a_cfg, 101);
        let snap_b = detached_for(&ws_b_cfg, 102);

        let reader = MapSourcedConfigReader::new();
        let proj_a = DirProjection::new(dir_a.clone(), Arc::clone(&snap_a));
        let proj_b = DirProjection::new(dir_b.clone(), Arc::clone(&snap_b));
        reader.insert(proj_a);
        reader.insert(proj_b);

        let ws_provider = FakeProvider::new("wsprov", success_responder());
        let root_provider = FakeProvider::new("rootprov", success_responder());
        let ws_for_setup = Arc::clone(&ws_provider);
        let root_for_setup = Arc::clone(&root_provider);
        let reader_service: Arc<dyn SourcedConfigReader> = reader.clone();
        let harness = Harness::start(&root_cfg, move |root, providers, _tools| {
            root.register_service::<dyn SourcedConfigReader>(reader_service)
                .expect("register sourced config reader");
            providers.declare_provider(as_provider(ws_for_setup));
            providers.declare_provider(as_provider(root_for_setup));
        })
        .await;

        let root_pinned_at_start = harness.root.config();
        let root_typed = typed_config(&root_pinned_at_start);
        assert_eq!(root_typed.stream_responses, false);
        assert_eq!(root_typed.enable_model_info, false);

        // Project-only @preset alias expands from A's projection (absent from root presets).
        let unroled_a = create_at(&harness, Some(dir_a.clone()), None)
            .await
            .expect("create A with project-only preset alias");
        assert_eq!(
            unroled_a.metadata.get(session_metadata_keys::MODEL).map(String::as_str),
            Some("wsprov/ws-alias:low")
        );
        assert_eq!(
            run_turn(&harness, &unroled_a.session_id, "a-alias").await,
            TurnCompletionStatus::Completed
        );
        let a_index = ws_provider.call_count() - 1;
        assert_eq!(ws_provider.request(a_index).model, "ws-alias");
        let a_turn_cfg = typed_config(&ws_provider.scope(a_index).config());
        assert_eq!(a_turn_cfg.temperature, Some(0.65));
        // Global flags on the workspace-pinned typed config stay equal to global root values.
        assert_eq!(a_turn_cfg.stream_responses, root_typed.stream_responses);
        assert_eq!(a_turn_cfg.enable_model_info, root_typed.enable_model_info);
        assert_eq!(a_turn_cfg.enable_mailbox, root_typed.enable_mailbox);
        assert_eq!(a_turn_cfg.max_concurrent_sessions, root_typed.max_concurrent_sessions);
        assert_eq!(a_turn_cfg.auto_create_session, root_typed.auto_create_session);

        // Project-only main role validates and freezes from A's projection.
        let roled_a = create_at(&harness, Some(dir_a.clone()), Some("ws_only"))
            .await
            .expect("create A with projection-only role");
        assert_eq!(
            roled_a.metadata.get(session_metadata_keys::MODEL).map(String::as_str),
            Some("wsprov/ws-role-model:low")
        );
        assert_eq!(
            run_turn(&harness, &roled_a.session_id, "a-role").await,
            TurnCompletionStatus::Completed
        );
        let role_req = ws_provider.request(ws_provider.call_count() - 1);
        assert_eq!(role_req.model, "ws-role-model");
        assert_eq!(role_req.temperature, Some(0.42));

        // Root-only role is rejected on A (A's projection lacks it), and A's role is rejected
        // for an unbound session (root fallback lacks it), while unbound root role succeeds.
        assert!(create_at(&harness, Some(dir_a.clone()), Some("root_only"))
            .await
            .is_err());
        assert!(create_at(&harness, None, Some("ws_only")).await.is_err());
        let unbound_root_role = create_at(&harness, None, Some("root_only"))
            .await
            .expect("directory=None falls back to root roles");
        assert_eq!(
            unbound_root_role
                .metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("rootprov/root-role:high")
        );

        // @rootonly exists in root's presets but not in B's projection: expansion must NOT
        // consult root's preset catalog.
        assert!(create_at(&harness, Some(dir_b.clone()), None).await.is_err());

        // Root ConfigStore and Global-typed values were never mutated by workspace captures.
        assert!(Arc::ptr_eq(&harness.root.config(), &root_pinned_at_start));
        let root_after = typed_config(&harness.root.config());
        assert_eq!(root_after.default_model, "root-model");
        assert_eq!(root_after.model_presets.len(), 1);
        assert_eq!(root_after.stream_responses, false);

        harness.stop().await;
        std::fs::remove_dir_all(&dir_a).ok();
        std::fs::remove_dir_all(&dir_b).ok();
    })
    .await;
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

// Spec: AGT-ACC-51(b)-(d): each turn pins the current lease snapshot Arc (A != B != root),
// in-flight turns keep their pin across mid-turn lease publication without root reload,
// subsequent turns observe the new lease revision, and lease None falls back to root.
#[tokio::test]
async fn w09_turns_pin_current_lease_snapshot_across_republication_and_fallback() {
    within(async {
        let dir_a = temp_workspace("pin-a");
        let dir_b = temp_workspace("pin-b");

        let root_cfg = root_config();
        let mut ws_a1_cfg = root_cfg.clone();
        ws_a1_cfg.temperature = Some(0.65);
        ws_a1_cfg.max_tokens = Some(111);
        let mut ws_b1_cfg = root_cfg.clone();
        ws_b1_cfg.temperature = Some(0.25);
        ws_b1_cfg.max_tokens = Some(222);

        let snap_a1 = detached_for(&ws_a1_cfg, 201);
        let snap_b1 = detached_for(&ws_b1_cfg, 202);

        let reader = MapSourcedConfigReader::new();
        let proj_a = DirProjection::new(dir_a.clone(), Arc::clone(&snap_a1));
        let proj_b = DirProjection::new(dir_b.clone(), Arc::clone(&snap_b1));
        reader.insert(Arc::clone(&proj_a));
        reader.insert(proj_b);

        let park_armed = Arc::new(AtomicBool::new(false));
        let park_entered = Gate::new();
        let park_release = Gate::new();
        let armed_for_responder = Arc::clone(&park_armed);
        let entered_for_responder = park_entered.clone();
        let release_for_responder = park_release.clone();
        let responder: Respond = Arc::new(
            move |_scope: Scope,
                  _request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if armed_for_responder.swap(false, Ordering::SeqCst) {
                    let entered = entered_for_responder.clone();
                    let release = release_for_responder.clone();
                    return Box::pin(async move {
                        entered.open();
                        release.wait().await;
                        Ok(text_response("parked ok"))
                    });
                }
                Box::pin(async move { Ok(text_response("ok")) })
            },
        );

        let provider = FakeProvider::new("rootprov", responder);
        let provider_for_setup = Arc::clone(&provider);
        let reader_service: Arc<dyn SourcedConfigReader> = reader.clone();
        let harness = Harness::start(&root_cfg, move |root, providers, _tools| {
            root.register_service::<dyn SourcedConfigReader>(reader_service)
                .expect("register sourced config reader");
            providers.declare_provider(as_provider(provider_for_setup));
        })
        .await;

        let root_snapshot = harness.root.config();
        let root_version = root_snapshot.version();
        let session_a = create_at(&harness, Some(dir_a.clone()), None)
            .await
            .expect("create session A");
        let session_b = create_at(&harness, Some(dir_b.clone()), None)
            .await
            .expect("create session B");
        let unbound = create_at(&harness, None, None)
            .await
            .expect("create unbound session");

        // Turn 1 on A pins A's exact v1 Arc; B pins B's Arc; unbound pins root.
        assert_eq!(
            run_turn(&harness, &session_a.session_id, "a1").await,
            TurnCompletionStatus::Completed
        );
        let a1_idx = 0;
        assert!(Arc::ptr_eq(
            &provider.scope(a1_idx).config(),
            &snap_a1
        ));
        assert_eq!(
            typed_config(&provider.scope(a1_idx).config()).temperature,
            Some(0.65)
        );

        assert_eq!(
            run_turn(&harness, &session_b.session_id, "b1").await,
            TurnCompletionStatus::Completed
        );
        assert!(Arc::ptr_eq(&provider.scope(1).config(), &snap_b1));
        assert_eq!(
            run_turn(&harness, &unbound.session_id, "u1").await,
            TurnCompletionStatus::Completed
        );
        assert!(Arc::ptr_eq(&provider.scope(2).config(), &root_snapshot));
        assert_eq!(typed_config(&provider.scope(2).config()).temperature, Some(0.05));

        // Park A turn 2 mid-request, publish A v2 on the lease without root config.reloaded.
        let mut ws_a2_cfg = ws_a1_cfg.clone();
        ws_a2_cfg.temperature = Some(0.85);
        ws_a2_cfg.max_tokens = Some(333);
        let snap_a2 = detached_for(&ws_a2_cfg, 203);

        park_armed.store(true, Ordering::SeqCst);
        let active_controller = Arc::clone(&harness.controller);
        let active_session = session_a.session_id.clone();
        let parked_turn = tokio::spawn(async move {
            active_controller
                .submit_turn_and_wait(
                    common::operation_context(),
                    &active_session,
                    TurnId::new("turn-a2-parked"),
                    "park a2".to_string(),
                    Vec::new(),
                    "test".to_string(),
                    None,
                )
                .await
        });
        park_entered.wait().await;
        proj_a.publish(Arc::clone(&snap_a2), false);
        assert!(Arc::ptr_eq(&harness.root.config(), &root_snapshot));
        assert_eq!(harness.root.config().version(), root_version);
        park_release.open();
        let parked_result = parked_turn.await.expect("join parked turn").expect("turn a2");
        assert_eq!(parked_result.outcome.turn.status, TurnCompletionStatus::Completed);
        // In-flight A turn 2 kept v1's exact Arc despite mid-turn lease publication.
        assert!(Arc::ptr_eq(&provider.scope(3).config(), &snap_a1));
        assert_eq!(
            typed_config(&provider.scope(3).config()).temperature,
            Some(0.65)
        );

        // Subsequent A turn observes v2 without any root reload; B and root stay unchanged.
        assert_eq!(
            run_turn(&harness, &session_a.session_id, "a3").await,
            TurnCompletionStatus::Completed
        );
        assert!(Arc::ptr_eq(&provider.scope(4).config(), &snap_a2));
        let a3_req = provider.request(4);
        assert_eq!(typed_config(&provider.scope(4).config()).temperature, Some(0.85));
        assert_eq!(a3_req.max_tokens, Some(333));

        assert_eq!(
            run_turn(&harness, &session_b.session_id, "b2").await,
            TurnCompletionStatus::Completed
        );
        assert!(Arc::ptr_eq(&provider.scope(5).config(), &snap_b1));

        // lease.read() == None: subsequent A turns fall back to current root snapshot and do
        // not fail; global_fallback=true lease snapshots are pinned as-is.
        proj_a.set_unreadable();
        assert_eq!(
            run_turn(&harness, &session_a.session_id, "a-fallback-root").await,
            TurnCompletionStatus::Completed
        );
        assert!(Arc::ptr_eq(&provider.scope(6).config(), &root_snapshot));
        assert_eq!(
            typed_config(&provider.scope(6).config()).temperature,
            Some(0.05)
        );

        let mut fallback_cfg = root_cfg.clone();
        fallback_cfg.temperature = Some(0.05);
        let fallback_snap = detached_for(&fallback_cfg, 204);
        proj_a.publish(Arc::clone(&fallback_snap), true);
        assert_eq!(
            run_turn(&harness, &session_a.session_id, "a-global-fallback").await,
            TurnCompletionStatus::Completed
        );
        assert!(Arc::ptr_eq(&provider.scope(7).config(), &fallback_snap));

        // Root ConfigStore was never written with workspace values.
        assert!(Arc::ptr_eq(&harness.root.config(), &root_snapshot));
        assert_eq!(harness.root.config().version(), root_version);
        assert_eq!(typed_config(&root_snapshot).temperature, Some(0.05));

        harness.stop().await;
        std::fs::remove_dir_all(&dir_a).ok();
        std::fs::remove_dir_all(&dir_b).ok();
    })
    .await;
}
