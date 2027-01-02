use super::*;
use rcode_config_contract::{
    ApplyTiming, ConfigEditor, ConfigScope, Disclosure, EditOutcome, EditorError, EditorFuture,
    EditorReply, EditorStatus, EditorMutationFuture, Inspection, MapKeyCompletion, MapKeySyntax,
    MapSyntax, OverrideHint, PresentationRow, ProjectEditOutcome, ProjectFile, ProjectSaveOutcome,
    ProjectTarget, SafeDisplayValue, SafePathCandidate, SaveConfirmationKey, SaveStatus,
    SaveWarning, SourceFlags,
};
use rcode_core::{ConfigDocument, ConfigPath};
use rcode_protocol::{
    ImageInput, LiveSessionStatus, OperationContext, OperationIdIssuer, OperationResult,
    OperationSource, SessionCloseOutcome, SessionController, SessionCreateResult, SessionDeleteOutcome,
    SessionId, SessionLease, SessionMeta, SessionModelPatch, SessionStore, StoreDeleteOutcome,
    StoreModelPatchOutcome, TurnAdmissionObserver, TurnCancelOutcome, TurnId, TurnSubmitResult,
    WorkspaceScopes,
};
use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

fn w10_block_on<F: Future>(future: F) -> F::Output {
    struct NoopWake;
    impl Wake for NoopWake {
        fn wake(self: Arc<Self>) {}
    }
    let waker = Waker::from(Arc::new(NoopWake));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

struct W10TempDirs(Vec<PathBuf>);

impl W10TempDirs {
    fn create(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let raw = std::env::temp_dir().join(format!(
            "rcode-w10-{label}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&raw).expect("create temp workspace");
        let canonical = std::fs::canonicalize(raw).expect("canonical temp workspace");
        Self(vec![canonical])
    }

    fn path(&self) -> PathBuf {
        self.0[0].clone()
    }
}

impl Drop for W10TempDirs {
    fn drop(&mut self) {
        for dir in &self.0 {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

fn w10_session(id: &str, directory: &Path) -> SessionMeta {
    let mut meta = SessionMeta {
        session_id: SessionId::new(id),
        title: None,
        directory: Some(directory.to_path_buf()),
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: Default::default(),
    };
    meta.extra.insert(
        "canonical_cwd".to_string(),
        "/extra/must/never/be/used".into(),
    );
    meta
}

struct W10SessionStore {
    sessions: Vec<SessionMeta>,
}

#[async_trait::async_trait]
impl SessionStore for W10SessionStore {
    async fn create_session(&self, _meta: SessionMeta) -> CoreResult<()> {
        Err(w10_store_error())
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(self.sessions.clone())
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.sessions
            .iter()
            .find(|meta| &meta.session_id == session_id)
            .cloned()
            .ok_or_else(w10_store_error)
    }

    async fn patch_session_model(
        &self,
        _session_id: &SessionId,
        _patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        Err(w10_store_error())
    }

    async fn delete_session(&self, _session_id: &SessionId) -> CoreResult<StoreDeleteOutcome> {
        Ok(StoreDeleteOutcome::NotFound)
    }

    async fn lease_session(&self, _session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        Err(w10_store_error())
    }
}

fn w10_store_error() -> rcode_core::CoreError {
    rcode_core::CoreError::External {
        extension: "config_command.w10_test".to_string(),
        message: "session unavailable".to_string(),
    }
}

struct W10Workspaces {
    entries: Mutex<Vec<(String, Scope)>>,
    bindings: Mutex<Vec<(SessionId, rcode_core::ScopeId, String)>>,
}

impl W10Workspaces {
    fn with_directories(dirs: &[PathBuf]) -> Self {
        Self {
            entries: Mutex::new(
                dirs.iter()
                    .map(|dir| (dir.to_str().unwrap().to_string(), Scope::new_root(ConfigDocument::new())))
                    .collect(),
            ),
            bindings: Mutex::new(Vec::new()),
        }
    }

    fn bind_session(&self, session_id: &str, session_scope: rcode_core::ScopeId, dir: &Path) {
        self.bindings.lock().unwrap().push((
            SessionId::new(session_id),
            session_scope,
            dir.to_str().unwrap().to_string(),
        ));
    }
}

impl WorkspaceScopes for W10Workspaces {
    fn workspace_for_session(
        &self,
        session_id: &SessionId,
        session_scope: rcode_core::ScopeId,
    ) -> Option<Scope> {
        let bindings = self.bindings.lock().unwrap();
        let dir = bindings
            .iter()
            .find(|(id, bound_scope, _)| id == session_id && *bound_scope == session_scope)
            .map(|(_, _, dir)| dir.clone())?;
        self.workspace_for_directory(&dir)
    }

    fn workspace_for_directory(&self, canonical_cwd: &str) -> Option<Scope> {
        self.entries
            .lock()
            .unwrap()
            .iter()
            .find(|(dir, _)| dir == canonical_cwd)
            .map(|(_, scope)| scope.clone())
    }
}

struct W10Controller {
    live: Vec<(SessionId, rcode_core::ScopeId)>,
}

#[async_trait::async_trait]
impl SessionController for W10Controller {
    async fn read_live_session_status(
        &self,
        session_id: &SessionId,
        _include_background_busy: bool,
    ) -> CoreResult<Option<LiveSessionStatus>> {
        Ok(self
            .live
            .iter()
            .find(|(id, _)| id == session_id)
            .map(|(_, scope_id)| LiveSessionStatus {
                scope_id: *scope_id,
                title: None,
                role: None,
                created_at_ms: 1,
                busy: false,
                turn_active: false,
                primary_model: None,
                background_busy_count: None,
            }))
    }

    async fn create_session(
        &self,
        _operation: OperationContext,
        _title: Option<String>,
        _tags: Vec<String>,
        _metadata: BTreeMap<String, String>,
        _directory: Option<PathBuf>,
        _role: Option<String>,
    ) -> CoreResult<OperationResult<SessionCreateResult>> {
        Err(w10_store_error())
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(Vec::new())
    }

    async fn attach_session(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        Err(w10_store_error())
    }

    async fn close_session(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _reason: String,
    ) -> CoreResult<OperationResult<SessionCloseOutcome>> {
        Err(w10_store_error())
    }

    async fn delete_session_confirmed(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
        Err(w10_store_error())
    }

    async fn update_session_metadata(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        Err(w10_store_error())
    }

    async fn patch_session_model(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _patch: SessionModelPatch,
    ) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
        Err(w10_store_error())
    }

    async fn cancel_turn(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _turn_id: Option<&TurnId>,
    ) -> CoreResult<OperationResult<TurnCancelOutcome>> {
        Err(w10_store_error())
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
        Err(w10_store_error())
    }
}

#[derive(Default)]
struct W10EditorState {
    global_inspect: usize,
    global_status: usize,
    global_set: usize,
    global_save_confirm: usize,
    inspect_scoped: Vec<(Option<String>, ConfigScope)>,
    status_scoped: Vec<ConfigScope>,
    project_sets: Vec<(String, String, ProjectTarget)>,
    project_unsets: Vec<(String, ProjectTarget)>,
    project_saves: Vec<(bool, ProjectTarget)>,
    project_plans: Vec<(SaveConfirmationKey, ProjectTarget)>,
    global_key: Option<SaveConfirmationKey>,
    global_save_requests: usize,
    complete_global: Vec<Vec<String>>,
    complete_scoped: Vec<(Vec<String>, ConfigScope)>,
    expected_cwd_a: Option<PathBuf>,
    unpublished_next: bool,
}

struct W10Editor {
    state: Mutex<W10EditorState>,
    operation_id: OperationId,
}

impl W10Editor {
    fn new(operation_id: OperationId) -> Self {
        Self {
            state: Mutex::new(W10EditorState::default()),
            operation_id,
        }
    }
}

fn empty_inspection() -> Inspection {
    Inspection {
        rows: Vec::<PresentationRow>::new(),
        protected: Vec::new(),
        unavailable: None,
        nested: None,
        effective_origin: Disclosure::Withheld,
    }
}

fn w10_status() -> EditorStatus {
    EditorStatus {
        effective_version: 3,
        pending_paths: Vec::new(),
        override_hint: OverrideHint::None,
        save: SaveStatus {
            unsaved_entries: 0,
            saved_but_masked_entries: 0,
            unsaved_paths: Vec::new(),
            saved_but_masked_paths: Vec::new(),
        },
    }
}

impl ConfigEditor for W10Editor {
    fn inspect<'a>(&'a self, _path: Option<String>) -> EditorFuture<'a, Inspection> {
        self.state.lock().unwrap().global_inspect += 1;
        Box::pin(async { Ok(empty_inspection()) })
    }

    fn status<'a>(&'a self) -> EditorFuture<'a, EditorStatus> {
        self.state.lock().unwrap().global_status += 1;
        Box::pin(async { Ok(w10_status()) })
    }

    fn complete_path<'a>(
        &'a self,
        prefix: &'a [String],
    ) -> EditorFuture<'a, Vec<SafePathCandidate>> {
        self.state.lock().unwrap().complete_global.push(prefix.to_vec());
        Box::pin(async move {
            if prefix == ["wmap"] {
                Ok(vec![SafePathCandidate {
                    path: ConfigPath::new(["wmap"]).unwrap(),
                    key: rcode_config_contract::PresentationKey::new(
                        "wmap",
                        rcode_config_contract::FieldPath::new(&["wmap"]),
                    ),
                    syntax: None,
                    description: "map",
                    configured_keys: vec!["global_leak".to_string()],
                }])
            } else {
                Ok(Vec::new())
            }
        })
    }

    fn set<'a>(
        &'a self,
        _path: String,
        _value: String,
        _source: rcode_protocol::OperationSource,
    ) -> EditorMutationFuture<'a, EditOutcome> {
        self.state.lock().unwrap().global_set += 1;
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::InvalidInput),
            }
        })
    }

    fn unset<'a>(
        &'a self,
        _path: String,
        _source: rcode_protocol::OperationSource,
    ) -> EditorMutationFuture<'a, EditOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn save<'a>(
        &'a self,
        confirmation: Option<SaveConfirmation>,
        _source: rcode_protocol::OperationSource,
    ) -> EditorMutationFuture<'a, SaveOutcome> {
        let state = &self.state;
        let operation_id = self.operation_id.clone();
        Box::pin(async move {
            let mut state = state.lock().unwrap();
            match confirmation {
                None => {
                    let (token, key) = SaveConfirmation::issue();
                    state.global_key = Some(key);
                    state.global_save_requests += 1;
                    EditorReply {
                        operation_id: None,
                        outcome: Ok(SaveOutcome::ConfirmationRequired {
                            token,
                            warnings: Vec::new(),
                            paths: Vec::new(),
                            masked_paths: Vec::new(),
                        }),
                    }
                }
                Some(token) => {
                    let exact = state.global_key.as_ref() == Some(&token.into_key());
                    state.global_save_confirm += 1;
                    EditorReply {
                        operation_id: Some(operation_id.clone()),
                        outcome: if exact {
                            Ok(SaveOutcome::Saved {
                                entry_count: 1,
                                saved_but_masked: 0,
                            })
                        } else {
                            Err(EditorError::InvalidConfirmation)
                        },
                    }
                }
            }
        })
    }

    fn inspect_scoped<'a>(
        &'a self,
        path: Option<String>,
        scope: ConfigScope,
    ) -> EditorFuture<'a, Inspection> {
        self.state.lock().unwrap().inspect_scoped.push((path, scope));
        Box::pin(async {
            let mut inspection = empty_inspection();
            inspection.rows.push(PresentationRow::new(
                rcode_config_contract::PresentationKey::new(
                    "ws.greeting",
                    rcode_config_contract::FieldPath::new(&["ws", "greeting"]),
                ),
                Disclosure::Known(None),
                Disclosure::Known(SafeDisplayValue::string("dark")),
                Disclosure::Known(ApplyTiming::Immediate),
                Disclosure::Known(SourceFlags::default()),
            ));
            Ok(inspection)
        })
    }

    fn status_scoped<'a>(&'a self, scope: ConfigScope) -> EditorFuture<'a, EditorStatus> {
        self.state.lock().unwrap().status_scoped.push(scope);
        Box::pin(async { Ok(w10_status()) })
    }

    fn complete_path_scoped<'a>(
        &'a self,
        prefix: &'a [String],
        scope: ConfigScope,
    ) -> EditorFuture<'a, Vec<SafePathCandidate>> {
        self.state
            .lock()
            .unwrap()
            .complete_scoped
            .push((prefix.to_vec(), scope.clone()));
        let key = match (&self.state.lock().unwrap().expected_cwd_a, &scope) {
            (Some(expected), ConfigScope::Workspace { canonical_cwd }) if expected == canonical_cwd => "key_a",
            _ => "key_other",
        };
        Box::pin(async move {
            if prefix == ["wmap"] {
                Ok(vec![SafePathCandidate {
                    path: ConfigPath::new(["wmap"]).unwrap(),
                    key: rcode_config_contract::PresentationKey::new(
                        "wmap",
                        rcode_config_contract::FieldPath::new(&["wmap"]),
                    ),
                    syntax: None,
                    description: "map",
                    configured_keys: vec![key.to_string()],
                }])
            } else {
                Ok(Vec::new())
            }
        })
    }

    fn set_project<'a>(
        &'a self,
        path: String,
        value: String,
        target: ProjectTarget,
        _source: rcode_protocol::OperationSource,
    ) -> EditorMutationFuture<'a, ProjectEditOutcome> {
        self.state.lock().unwrap().project_sets.push((path, value, target.clone()));
        let operation_id = self.operation_id.clone();
        Box::pin(async move {
            EditorReply {
                operation_id: Some(operation_id),
                outcome: Ok(ProjectEditOutcome {
                    canonical_cwd: target.canonical_cwd,
                    file: target.file,
                    revision: 9,
                }),
            }
        })
    }

    fn unset_project<'a>(
        &'a self,
        path: String,
        target: ProjectTarget,
        _source: rcode_protocol::OperationSource,
    ) -> EditorMutationFuture<'a, ProjectEditOutcome> {
        self.state.lock().unwrap().project_unsets.push((path, target.clone()));
        let operation_id = self.operation_id.clone();
        Box::pin(async move {
            EditorReply {
                operation_id: Some(operation_id),
                outcome: Ok(ProjectEditOutcome {
                    canonical_cwd: target.canonical_cwd,
                    file: target.file,
                    revision: 10,
                }),
            }
        })
    }

    fn save_project<'a>(
        &'a self,
        confirmation: Option<SaveConfirmation>,
        target: ProjectTarget,
        _source: rcode_protocol::OperationSource,
    ) -> EditorMutationFuture<'a, ProjectSaveOutcome> {
        let state = &self.state;
        let operation_id = self.operation_id.clone();
        Box::pin(async move {
            let mut state = state.lock().unwrap();
            state.project_saves.push((confirmation.is_some(), target.clone()));
            match confirmation {
                None => {
                    let (token, key) = SaveConfirmation::issue();
                    state.project_plans.push((key, target));
                    EditorReply {
                        operation_id: None,
                        outcome: Ok(ProjectSaveOutcome::ConfirmationRequired {
                            token,
                            warnings: vec![SaveWarning::PlaintextCredential],
                            paths: vec![ConfigPath::new(["ws", "key"]).unwrap()],
                            masked_paths: Vec::new(),
                        }),
                    }
                }
                Some(token) => {
                    let key = token.into_key();
                    let found = state
                        .project_plans
                        .iter()
                        .position(|(expected, bound)| expected == &key && bound == &target);
                    let matched = if let Some(index) = found {
                        state.project_plans.remove(index);
                        true
                    } else {
                        false
                    };
                    let unpublished = std::mem::take(&mut state.unpublished_next);
                    EditorReply {
                        operation_id: Some(operation_id),
                        outcome: if !matched {
                            Err(EditorError::InvalidConfirmation)
                        } else if unpublished {
                            Ok(ProjectSaveOutcome::SavedUnpublished {
                                entry_count: 2,
                                saved_but_masked: 1,
                            })
                        } else {
                            Ok(ProjectSaveOutcome::Saved {
                                entry_count: 2,
                                saved_but_masked: 1,
                                revision: 42,
                            })
                        },
                    }
                }
            }
        })
    }
}

fn w10_execute(
    registry: &CommandRegistry,
    scope: &Scope,
    caller: &mut CommandCaller,
    ctx: &CommandContext,
    input: &str,
) -> CallerCommandResult {
    let prepared = registry.prepare(input).expect("valid /config invocation");
    w10_block_on(registry.execute_caller(scope, caller, None, ctx, prepared))
        .expect("caller command execution")
}

fn w10_context(session_id: Option<&str>) -> CommandContext {
    CommandContext {
        session_id: session_id.map(SessionId::new),
        extra: Default::default(),
    }
}

struct W10Rig {
    root: Scope,
    registry: CommandRegistry,
    editor: Arc<W10Editor>,
    workspaces: Arc<W10Workspaces>,
    cwd_a: PathBuf,
    cwd_b: PathBuf,
    _dir_a: W10TempDirs,
    _dir_b: W10TempDirs,
}

fn w10_rig(operation_id: OperationId) -> W10Rig {
    let dir_a = W10TempDirs::create("ws-a");
    let dir_b = W10TempDirs::create("ws-b");
    let cwd_a = dir_a.path();
    let cwd_b = dir_b.path();
    let root = Scope::new_root(ConfigDocument::new());
    let editor = Arc::new(W10Editor::new(operation_id));
    let editor_service: Arc<dyn ConfigEditor> = editor.clone();
    root.register_service::<dyn ConfigEditor>(editor_service).unwrap();
    let store: Arc<dyn SessionStore> = Arc::new(W10SessionStore {
        sessions: vec![
            w10_session("session-a", &cwd_a),
            w10_session("session-b", &cwd_b),
            w10_session("session-sibling", &cwd_a),
        ],
    });
    root.register_service::<dyn SessionStore>(store).unwrap();
    let workspaces = Arc::new(W10Workspaces::with_directories(&[cwd_a.clone(), cwd_b.clone()]));
    let scope_a = root.fork().id();
    let scope_b = root.fork().id();
    workspaces.bind_session("session-a", scope_a, &cwd_a);
    workspaces.bind_session("session-b", scope_b, &cwd_b);
    let controller: Arc<dyn SessionController> = Arc::new(W10Controller {
        live: vec![
            (SessionId::new("session-a"), scope_a),
            (SessionId::new("session-b"), scope_b),
        ],
    });
    root.register_service::<dyn SessionController>(controller).unwrap();
    let ws_service: Arc<dyn WorkspaceScopes> = workspaces.clone();
    root.register_service::<dyn WorkspaceScopes>(ws_service).unwrap();
    let registry = CommandRegistry::new();
    registry.register_caller(Arc::new(ConfigCommand::new())).unwrap();
    W10Rig {
        root,
        registry,
        editor,
        workspaces,
        cwd_a,
        cwd_b,
        _dir_a: dir_a,
        _dir_b: dir_b,
    }
}

#[test]
fn w10_scope_and_target_require_verified_session_and_active_projection() {
    let issuer = OperationIdIssuer::new();
    let rig = w10_rig(issuer.issue().unwrap());
    let mut caller = CommandCaller::with_source(OperationSource::rpc());
    let ctx_a = w10_context(Some("session-a"));

    let shown = w10_execute(&rig.registry, &rig.root, &mut caller, &ctx_a, "/config show --scope workspace");
    assert!(!shown.output.is_error, "{}", shown.output.content);
    {
        let state = rig.editor.state.lock().unwrap();
        assert_eq!(
            state.inspect_scoped.as_slice(),
            &[(None, ConfigScope::Workspace { canonical_cwd: rig.cwd_a.clone() })]
        );
        assert_eq!(state.global_inspect, 0);
    }

    for bad in [
        w10_context(None),
        w10_context(Some("missing-session")),
    ] {
        let denied = w10_execute(&rig.registry, &rig.root, &mut caller, &bad, "/config show --scope workspace");
        assert!(denied.output.is_error);
        assert_eq!(denied.operation_id, None);
        let status_denied = w10_execute(&rig.registry, &rig.root, &mut caller, &bad, "/config status --scope workspace");
        assert_eq!(status_denied.operation_id, None);
        let set_denied = w10_execute(&rig.registry, &rig.root, &mut caller, &bad, "/config set --target project-local ws.key 1");
        assert!(set_denied.output.is_error);
        assert_eq!(set_denied.operation_id, None);
    }
    // A stored, non-live sibling sharing session A's exact cwd cannot borrow workspace A.
    let sibling = w10_context(Some("session-sibling"));
    let sibling_show = w10_execute(&rig.registry, &rig.root, &mut caller, &sibling, "/config show --scope workspace");
    assert!(sibling_show.output.is_error);
    assert_eq!(sibling_show.operation_id, None);
    let sibling_set = w10_execute(&rig.registry, &rig.root, &mut caller, &sibling, "/config set --target project-local ws.key 3");
    assert!(sibling_set.output.is_error);
    assert_eq!(sibling_set.operation_id, None);

    // Inactive workspace: Session B exists but its projection binding is absent.
    rig.workspaces.entries.lock().unwrap().retain(|(dir, _)| dir != rig.cwd_b.to_str().unwrap());
    let inactive = w10_execute(&rig.registry, &rig.root, &mut caller, &w10_context(Some("session-b")), "/config status --scope workspace");
    assert_eq!(inactive.operation_id, None);
    {
        let state = rig.editor.state.lock().unwrap();
        assert_eq!(state.inspect_scoped.len(), 1);
        assert!(state.status_scoped.is_empty());
        assert_eq!(state.global_inspect, 0);
        assert_eq!(state.global_status, 0);
        assert!(state.project_sets.is_empty());
    }

    let set_project = w10_execute(
        &rig.registry,
        &rig.root,
        &mut caller,
        &ctx_a,
        "/config set --target project-local ws.key 1",
    );
    assert_eq!(set_project.operation_id.is_some(), true);
    let unset_project = w10_execute(
        &rig.registry,
        &rig.root,
        &mut caller,
        &ctx_a,
        "/config unset ws.key --target project-shared",
    );
    assert!(unset_project.operation_id.is_some());
    {
        let state = rig.editor.state.lock().unwrap();
        assert_eq!(state.project_sets.len(), 1);
        assert_eq!(state.project_sets[0].2, ProjectTarget { canonical_cwd: rig.cwd_a.clone(), file: ProjectFile::Local });
        assert_eq!(state.project_unsets[0].1, ProjectTarget { canonical_cwd: rig.cwd_a.clone(), file: ProjectFile::Shared });
        assert_eq!(state.global_set, 0);
    }
    // Ordinary writes without --target stay global even for an attached workspace Session.
    let global_set = w10_execute(&rig.registry, &rig.root, &mut caller, &ctx_a, "/config set ws.key 2");
    assert_eq!(global_set.output.is_error, true);
    assert_eq!(rig.editor.state.lock().unwrap().global_set, 1);
    // `--scope` never redirects writes and is rejected by grammar on set.
    assert!(rig.registry.prepare("/config set --scope workspace ws.key 2").is_err());
    assert!(rig.registry.prepare("/config show --workspace /tmp/x").is_err());
    assert!(rig.registry.prepare("/config show --target project-local").is_err());
}

#[test]
fn w10_project_save_guard_retains_token_until_matching_session_and_target() {
    let issuer = OperationIdIssuer::new();
    let rig = w10_rig(issuer.issue().unwrap());
    let mut caller = CommandCaller::with_source(OperationSource::rpc());
    let ctx_a = w10_context(Some("session-a"));
    let mut poisoned = ctx_a.clone();
    poisoned.extra.insert("cwd".to_string(), rig.cwd_b.to_str().unwrap().to_string().into());

    let preview = w10_execute(&rig.registry, &rig.root, &mut caller, &poisoned, "/config save --target project-shared");
    assert_eq!(preview.operation_id, None);
    assert!(preview.output.content.contains("project shared"), "{}", preview.output.content);
    assert!(caller.has_confirmation());

    for (bad_ctx, command) in [
        (ctx_a.clone(), "/config save confirm --target project-local"),
        (w10_context(Some("session-b")), "/config save confirm --target project-shared"),
        (w10_context(None), "/config save confirm --target project-shared"),
        (ctx_a.clone(), "/config save confirm"),
    ] {
        let mismatch = w10_execute(&rig.registry, &rig.root, &mut caller, &bad_ctx, command);
        assert_eq!(mismatch.operation_id, None, "{command}");
        assert!(!mismatch.output.is_error, "{command}");
        assert!(caller.has_confirmation(), "token must survive {command}");
        assert_eq!(rig.editor.state.lock().unwrap().project_saves.len(), 1, "{command}");
    }

    let confirmed = w10_execute(&rig.registry, &rig.root, &mut caller, &poisoned, "/config save confirm --target project-shared");
    assert!(confirmed.operation_id.is_some());
    assert!(!confirmed.output.is_error, "{}", confirmed.output.content);
    assert!(confirmed.output.content.contains("project shared"));
    assert!(confirmed.output.content.contains("revision 42"));
    assert!(!confirmed.output.content.to_lowercase().contains("reload"));
    assert!(!caller.has_confirmation(), "matching confirm consumes once");
    {
        let state = rig.editor.state.lock().unwrap();
        assert_eq!(state.project_saves.len(), 2);
        assert!(state.project_saves[1].0, "confirm passes the original token");
        assert_eq!(state.project_saves[1].1.file, ProjectFile::Shared);
        assert_eq!(state.project_saves[1].1.canonical_cwd, rig.cwd_a);
    }
    // Replay with the consumed token commits zero additional saves.
    let replay = w10_execute(&rig.registry, &rig.root, &mut caller, &ctx_a, "/config save confirm --target project-shared");
    assert_eq!(replay.operation_id, None);
    assert_eq!(rig.editor.state.lock().unwrap().project_saves.len(), 2);

    // Plain root overlay continuation is not confused with project targets or sessions.
    w10_execute(&rig.registry, &rig.root, &mut caller, &ctx_a, "/config save");
    assert!(caller.has_confirmation());
    let cross_kind = w10_execute(&rig.registry, &rig.root, &mut caller, &ctx_a, "/config save confirm --target project-local");
    assert!(caller.has_confirmation(), "explicit --target must not consume root token");
    assert_eq!(cross_kind.operation_id, None);
    let root_ok = w10_execute(&rig.registry, &rig.root, &mut caller, &w10_context(None), "/config save confirm");
    assert!(root_ok.operation_id.is_some(), "{}", root_ok.output.content);
    assert!(!caller.has_confirmation());
    assert_eq!(rig.editor.state.lock().unwrap().global_save_confirm, 1);
    assert_eq!(rig.editor.state.lock().unwrap().global_save_requests, 1);
}

#[test]
fn w10_project_save_receipts_cover_saved_unpublished_and_caller_isolation() {
    let issuer = OperationIdIssuer::new();
    let rig = w10_rig(issuer.issue().unwrap());
    rig.editor.state.lock().unwrap().unpublished_next = true;
    let mut caller1 = CommandCaller::default();
    let mut caller2 = CommandCaller::default();
    let ctx_a = w10_context(Some("session-a"));
    let ctx_b = w10_context(Some("session-b"));

    w10_execute(&rig.registry, &rig.root, &mut caller1, &ctx_a, "/config save --target project-local");
    w10_execute(&rig.registry, &rig.root, &mut caller2, &ctx_b, "/config save --target project-shared");
    assert!(caller1.has_confirmation() && caller2.has_confirmation());
    // A different target on the same caller fails closed without touching the pending token.
    let denied = w10_execute(&rig.registry, &rig.root, &mut caller1, &ctx_a, "/config save confirm --target project-shared");
    assert_eq!(denied.operation_id, None);
    assert!(caller1.has_confirmation());
    // The second caller's confirmation is unaffected by the first caller's confirm.
    let unpublished = w10_execute(&rig.registry, &rig.root, &mut caller1, &ctx_a, "/config save confirm --target project-local");
    assert!(unpublished.output.content.contains("Do not retry"), "{}", unpublished.output.content);
    assert!(!unpublished.output.content.contains("revision"));
    assert!(!caller1.has_confirmation());
    assert!(caller2.has_confirmation());
    let second = w10_execute(&rig.registry, &rig.root, &mut caller2, &ctx_b, "/config save confirm --target project-shared");
    assert!(second.operation_id.is_some());
    assert!(!caller2.has_confirmation());
}

fn w10_map_registry() -> rcode_config_contract::BindingRegistry {
    use rcode_config_contract::{
        ApplyTiming, BindingRegistry, Candidate, DeclaredInputs,
        DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey,
        FieldNull, FieldPath, OwnerDeclaration, PartialSection, PersistenceSensitivity,
        PresentationDeclaration, PresentationKey, SectionAbsent, SectionNull, UnknownFields,
    };
    use rcode_core::ConfigResolutionContext;
    static MAP_SYNTAX: MapSyntax = MapSyntax {
        key: MapKeySyntax { non_empty: true, rule: None },
        value: rcode_config_contract::InputSyntax::String,
        key_completion: MapKeyCompletion::ConfiguredIds,
        rule: None,
    };
    fn value(_candidate: &Candidate<'_>, _inputs: &DeclaredInputs<'_>) -> rcode_core::CoreResult<String> {
        Ok(String::new())
    }
    let registry = BindingRegistry::new();
    let field = FieldKey::new("wmap");
    let path = FieldPath::new(&["wmap"]);
    let fact = FactKey::<String>::new("wmap.final");
    let owner = registry.register_owner(OwnerDeclaration::new(
        "wmap",
        "wmap",
        "validate.wmap",
        SectionAbsent::Reject,
        SectionNull::Reject,
        PartialSection::RequireComplete,
        UnknownFields::Reject,
        vec![FieldDeclaration::new(
            field,
            path,
            fact.id(),
            None,
            FieldAbsent::Required,
            FieldNull::Reject,
            ApplyTiming::Immediate,
            None,
            DisclosurePolicy::OwnerSafeProjection,
            PersistenceSensitivity::Ordinary,
        )],
    ));
    owner.register_fact(FactDeclaration::new(fact, ConfigResolutionContext::new(None), [], [], value)).unwrap();
    owner.register_presentation(
        PresentationDeclaration::new(PresentationKey::new("wmap", path), "map keys", [fact.id()], [field])
            .with_syntax(rcode_config_contract::InputSyntax::Map(&MAP_SYNTAX)),
    ).unwrap();
    registry
}

#[test]
fn w10_completion_uses_only_child_scope_command_context_for_scoped_keys() {
    let issuer = OperationIdIssuer::new();
    let dir_a = W10TempDirs::create("wmap-a");
    let cwd_a = dir_a.path();
    let rig_root = Scope::new_root(ConfigDocument::new());
    let editor = Arc::new(W10Editor::new(issuer.issue().unwrap()));
    editor.state.lock().unwrap().expected_cwd_a = Some(cwd_a.clone());
    let editor_service: Arc<dyn ConfigEditor> = editor.clone();
    rig_root.register_service::<dyn ConfigEditor>(editor_service).unwrap();
    let store: Arc<dyn SessionStore> = Arc::new(W10SessionStore {
        sessions: vec![w10_session("session-a", &cwd_a)],
    });
    rig_root.register_service::<dyn SessionStore>(store).unwrap();
    let workspaces = Arc::new(W10Workspaces::with_directories(std::slice::from_ref(&cwd_a)));
    let session_scope_a = rig_root.fork().id();
    workspaces.bind_session("session-a", session_scope_a, &cwd_a);
    let controller: Arc<dyn SessionController> = Arc::new(W10Controller {
        live: vec![(SessionId::new("session-a"), session_scope_a)],
    });
    rig_root.register_service::<dyn SessionController>(controller).unwrap();
    let ws_service: Arc<dyn WorkspaceScopes> = workspaces;
    rig_root.register_service::<dyn WorkspaceScopes>(ws_service).unwrap();
    rig_root.register_service(Arc::new(w10_map_registry())).unwrap();
    let command = ConfigCommand::new();
    let context = rcode_protocol::CommandInputContext {
        preceding: vec!["show".to_string()],
        active: Some("wmap.".to_string()),
        raw_root_key: None,
    };

    // Root Scope has no CommandContext service: falls back to global complete_path only,
    // making zero workspace-scoped requests and exposing no workspace-only keys.
    assert!(rig_root.service::<CommandContext>().is_none());
    let root_sources = w10_block_on(command.input_sources_for_input(&rig_root, &context));
    assert!(!root_sources.iter().flat_map(|s| &s.candidates).any(|c| c.value.contains("key_a")));
    {
        let state = editor.state.lock().unwrap();
        assert!(state.complete_scoped.is_empty());
        assert_eq!(state.complete_global.len(), 1, "global fallback used when unbound");
    }

    // Trusted child Scope with session A routes enrichment exclusively to A's workspace scope.
    let child_a = rig_root.fork();
    child_a.register_service(Arc::new(w10_context(Some("session-a")))).unwrap();
    let scoped_sources = w10_block_on(command.input_sources_for_input(&child_a, &context));
    assert!(scoped_sources.iter().flat_map(|s| &s.candidates).any(|c| c.value.ends_with("key_a")));
    assert_eq!(rig_root.service::<CommandContext>().and_then(|ctx| ctx.session_id.clone()), None);

    // Sibling child without session_id never inherits session A's context or cached cwd.
    let child_none = rig_root.fork();
    child_none.register_service(Arc::new(w10_context(None))).unwrap();
    let none_sources = w10_block_on(command.input_sources_for_input(&child_none, &context));
    assert!(!none_sources.iter().flat_map(|s| &s.candidates).any(|c| c.value.contains("key_a")));
    let after_none = editor.state.lock().unwrap().complete_scoped.len();
    assert_eq!(after_none, 1, "unbound child makes zero complete_path_scoped calls");

    // Raw root-map key slot resolves workspace keys under child session identity, and falls back
    // to global complete_path when unbound without touching workspace scope.
    let raw_ctx = rcode_protocol::CommandInputContext {
        preceding: vec!["set".to_string(), "wmap".to_string()],
        active: Some("k".to_string()),
        raw_root_key: Some(rcode_protocol::CommandRawRootKey {
            source_key: "config_values".to_string(),
            key_argument: "path".to_string(),
            key_value: "wmap".to_string(),
        }),
    };
    let child_raw = rig_root.fork();
    child_raw.register_service(Arc::new(w10_context(Some("session-a")))).unwrap();
    let raw_sources = w10_block_on(command.raw_syntax_sources_for_input(&child_raw, &raw_ctx));
    assert_eq!(raw_sources[0].entries[0].configured_keys, vec!["key_a".to_string()]);
    let raw_root_sources = w10_block_on(command.raw_syntax_sources_for_input(&rig_root, &raw_ctx));
    assert!(!raw_root_sources[0].entries[0].configured_keys.iter().any(|k| k == "key_a"));
    let state = editor.state.lock().unwrap();
    assert_eq!(state.complete_scoped.len(), 2);
    assert!(state.complete_scoped.iter().all(|(_, scope)| matches!(
        scope,
        ConfigScope::Workspace { canonical_cwd } if canonical_cwd == &cwd_a
    )));
    assert_eq!(state.complete_global.len(), 3);
}
