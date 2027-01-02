//! `CLI-ACC-30`: CLI-local `/workspace mv` and `/session mv` dispatch, private
//! durability warnings, owner-rejection boundaries and zero-mutation guarantees.

use super::*;
use crate::commands::Command as CliCommand;
use crate::surface::{InputEvent, OutputKind, Surface, UiView};
use async_trait::async_trait;
use rcode_core::{ConfigDocument, CoreError, CoreResult, ScopeFilter};
use rcode_protocol::{
    topics, CommandArgKind, CommandCompletionContext, CommandKind, CommandOutput, CommandRegistry,
    CompletionSession, MoveOutcome, OperationId, OperationResult, SessionId, SessionLease, SessionMeta,
    SessionModelPatch, SessionStore, StoreDeleteOutcome, StoreModelPatchOutcome, WorkspaceMovedEvent,
    WorkspaceNamespaces, WorkspaceStorage, WorkspaceStorageEntry, WorkspaceStorageTransaction,
    WorkspaceMoves,
};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

// --- Capturing surface wrapper (exact private-write observation over Plain or TUI) ---

struct MemWriter(Arc<Mutex<Vec<u8>>>);

impl tokio::io::AsyncWrite for MemWriter {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        self.0.lock().expect("mem writer lock").extend_from_slice(buf);
        std::task::Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

fn plain_mem_surface() -> crate::plain::PlainSurface {
    crate::plain::PlainSurface::new(
        Box::new(tokio::io::BufReader::new(tokio::io::empty())),
        Box::new(MemWriter(Arc::new(Mutex::new(Vec::new())))),
    )
}

struct CaptureSurface<S> {
    inner: Arc<tokio::sync::Mutex<S>>,
    privates: Arc<Mutex<Vec<String>>>,
    notices: Arc<Mutex<Vec<String>>>,
    presentations: Arc<Mutex<Vec<String>>>,
}

struct CaptureHandles {
    privates: Arc<Mutex<Vec<String>>>,
    notices: Arc<Mutex<Vec<String>>>,
    presentations: Arc<Mutex<Vec<String>>>,
}

fn capture_surface<S: Surface + 'static>(surface: S) -> (Box<dyn Surface>, CaptureHandles) {
    let privates = Arc::new(Mutex::new(Vec::new()));
    let notices = Arc::new(Mutex::new(Vec::new()));
    let presentations = Arc::new(Mutex::new(Vec::new()));
    let inner = Arc::new(tokio::sync::Mutex::new(surface));
    let wrapper = CaptureSurface {
        inner,
        privates: Arc::clone(&privates),
        notices: Arc::clone(&notices),
        presentations: Arc::clone(&presentations),
    };
    (Box::new(wrapper), CaptureHandles { privates, notices, presentations })
}

#[async_trait]
impl<S: Surface> Surface for CaptureSurface<S> {
    fn accepts_input_while_busy(&self) -> bool {
        self.inner.try_lock().map(|s| s.accepts_input_while_busy()).unwrap_or(true)
    }

    async fn set_approvals(&mut self, requests: &[rcode_protocol::ApprovalRequest]) -> CoreResult<()> {
        self.inner.lock().await.set_approvals(requests).await
    }

    async fn write(&mut self, kind: OutputKind, content: &str, stream_chunk: bool) -> CoreResult<()> {
        self.notices.lock().expect("notices lock").push(content.to_string());
        self.inner.lock().await.write(kind, content, stream_chunk).await
    }

    async fn write_private(&mut self, text: &str) -> CoreResult<()> {
        self.privates.lock().expect("privates lock").push(text.to_string());
        self.inner.lock().await.write_private(text).await
    }

    async fn write_presentation(
        &mut self,
        session_id: Option<&SessionId>,
        output: &CommandOutput,
    ) -> CoreResult<()> {
        self.presentations
            .lock()
            .expect("presentations lock")
            .push(output.content.clone());
        self.inner.lock().await.write_presentation(session_id, output).await
    }

    async fn finish_stream(&mut self) -> CoreResult<()> {
        self.inner.lock().await.finish_stream().await
    }

    async fn show_prompt(&mut self, prompt: &str) -> CoreResult<()> {
        self.inner.lock().await.show_prompt(prompt).await
    }

    fn set_input_preview_generation(&mut self, generation: Option<u64>) {
        if let Ok(mut inner) = self.inner.try_lock() {
            inner.set_input_preview_generation(generation);
        }
    }

    fn set_trust_completion_granted(&mut self, granted: &BTreeSet<String>) {
        if let Ok(mut inner) = self.inner.try_lock() {
            inner.set_trust_completion_granted(granted);
        }
    }

    fn completion_draft(&self) -> Option<(String, usize)> {
        self.inner.try_lock().ok()?.completion_draft()
    }

    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> {
        self.inner.lock().await.next_input().await
    }

    fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()> {
        let mut inner = self.inner.try_lock().map_err(|_| CoreError::External {
            extension: "frontend_cli_test".to_string(),
            message: "surface busy during capture sync".to_string(),
        })?;
        inner.sync(view)
    }

    #[cfg(feature = "tui")]
    fn echo_submitted(&mut self, input: &str) -> std::io::Result<()> {
        self.inner
            .try_lock()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "surface busy"))?
            .echo_submitted(input)
    }
}

// --- Spy stores proving no direct WorkspaceStorage / SessionStore fallback ---

fn test_error(message: &str) -> CoreError {
    CoreError::External { extension: "frontend_cli_move_test".to_string(), message: message.to_string() }
}

#[derive(Default)]
struct FallbackSpyStore {
    move_session_calls: AtomicUsize,
    relocate_workspace_calls: AtomicUsize,
    delete_session_calls: AtomicUsize,
}

#[async_trait]
impl SessionStore for FallbackSpyStore {
    async fn create_session(&self, _meta: SessionMeta) -> CoreResult<()> {
        Err(test_error("create_session must not be called by move"))
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Err(test_error("list_sessions must not be called by move"))
    }

    async fn load_session(&self, _session_id: &SessionId) -> CoreResult<SessionMeta> {
        Err(test_error("load_session must not be used by move"))
    }

    async fn update_session_metadata(
        &self,
        _session_id: &SessionId,
        _metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<SessionMeta> {
        Err(test_error("update_session_metadata must not be used"))
    }

    async fn patch_session_model(
        &self,
        _session_id: &SessionId,
        _patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        Err(test_error("patch_session_model must not be used"))
    }

    async fn delete_session(&self, _session_id: &SessionId) -> CoreResult<StoreDeleteOutcome> {
        self.delete_session_calls.fetch_add(1, Ordering::SeqCst);
        Err(test_error("delete_session must not be called by move"))
    }

    async fn lease_session(&self, _session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        Err(test_error("lease_session must not be called by move"))
    }

    async fn move_session(&self, _session_id: &SessionId, _to: &Path) -> CoreResult<MoveOutcome<SessionMeta>> {
        self.move_session_calls.fetch_add(1, Ordering::SeqCst);
        Err(test_error("direct SessionStore::move_session fallback called"))
    }

    async fn relocate_workspace(&self, _from: &Path, _to: &Path) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        self.relocate_workspace_calls.fetch_add(1, Ordering::SeqCst);
        Err(test_error("direct SessionStore::relocate_workspace fallback called"))
    }
}

#[derive(Default)]
struct FallbackWorkspaceStorage {
    transaction_calls: AtomicUsize,
}

#[async_trait]
impl WorkspaceStorage for FallbackWorkspaceStorage {
    async fn lookup(&self, _directory: &Path) -> CoreResult<Option<WorkspaceStorageEntry>> {
        Err(test_error("WorkspaceStorage::lookup must not be used"))
    }
    async fn list(&self) -> CoreResult<Vec<WorkspaceStorageEntry>> {
        Err(test_error("WorkspaceStorage::list must not be used"))
    }
    async fn ensure(&self, _directory: &Path) -> CoreResult<WorkspaceStorageEntry> {
        Err(test_error("WorkspaceStorage::ensure must not be used"))
    }
    async fn transaction(&self) -> CoreResult<Box<dyn WorkspaceStorageTransaction>> {
        self.transaction_calls.fetch_add(1, Ordering::SeqCst);
        Err(test_error("WorkspaceStorage transaction relocate fallback called"))
    }
    fn workspace_namespaces(&self, _entry: &WorkspaceStorageEntry) -> CoreResult<Arc<dyn WorkspaceNamespaces>> {
        Err(test_error("WorkspaceStorage::workspace_namespaces must not be used"))
    }
}

// --- Mock root WorkspaceMoves ---

#[derive(Default)]
struct MoveRecorder {
    ws_calls: Mutex<Vec<(OperationId, bool, PathBuf, PathBuf)>>,
    session_calls: Mutex<Vec<(OperationId, bool, SessionId, PathBuf)>>,
    ws_warning: AtomicBool,
    session_warning: AtomicBool,
    ws_error: Mutex<Option<String>>,
    session_error: Mutex<Option<String>>,
    publish_owner_event: AtomicBool,
    scope: Mutex<Option<Scope>>,
}

fn sample_meta(id: &str, dir: &Path) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(id),
        title: Some("cached title".to_string()),
        created_at_ms: 7,
        directory: Some(dir.to_path_buf()),
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: serde_json::Map::new(),
    }
}

fn sample_entry(dir: &Path) -> WorkspaceStorageEntry {
    WorkspaceStorageEntry {
        id: "3f6b2c1a-8d4e-4f90-a123-456789abcdef".to_string(),
        directory: dir.to_path_buf(),
        root: PathBuf::from("/data-root/workspaces/3f6b2c1a-8d4e-4f90-a123-456789abcdef"),
    }
}

#[async_trait]
impl WorkspaceMoves for MoveRecorder {
    async fn move_workspace(
        &self,
        operation: OperationContext,
        from: &Path,
        to: &Path,
    ) -> CoreResult<OperationResult<MoveOutcome<WorkspaceStorageEntry>>> {
        let owner = operation.is_completion_owner();
        let op_id = operation.operation_id().clone();
        self.ws_calls
            .lock()
            .expect("ws calls")
            .push((op_id.clone(), owner, from.to_path_buf(), to.to_path_buf()));
        if let Some(message) = self.ws_error.lock().expect("ws err").clone() {
            return Err(test_error(&message));
        }
        let warning = self.ws_warning.load(Ordering::SeqCst);
        if self.publish_owner_event.load(Ordering::SeqCst) {
            let scope = self.scope.lock().expect("scope").clone().expect("scope present");
            scope
                .event_bus()
                .publish(
                    &topics::WORKSPACE_MOVED,
                    &scope,
                    "owner-test",
                    None,
                    WorkspaceMovedEvent {
                        operation_id: op_id.clone(),
                        source_directory: from.to_path_buf(),
                        destination_directory: to.to_path_buf(),
                        workspace_id: sample_entry(to).id,
                    },
                )
                .await?;
        }
        Ok(OperationResult {
            operation_id: op_id,
            outcome: MoveOutcome { value: sample_entry(to), durability_warning: warning },
        })
    }

    async fn move_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        to: &Path,
    ) -> CoreResult<OperationResult<MoveOutcome<SessionMeta>>> {
        let owner = operation.is_completion_owner();
        let op_id = operation.operation_id().clone();
        self.session_calls
            .lock()
            .expect("session calls")
            .push((op_id.clone(), owner, session_id.clone(), to.to_path_buf()));
        if let Some(message) = self.session_error.lock().expect("session err").clone() {
            return Err(test_error(&message));
        }
        let warning = self.session_warning.load(Ordering::SeqCst);
        if self.publish_owner_event.load(Ordering::SeqCst) {
            let scope = self.scope.lock().expect("scope").clone().expect("scope present");
            scope
                .event_bus()
                .publish(
                    &topics::SESSION_MOVED,
                    &scope,
                    "owner-test",
                    None,
                    rcode_protocol::SessionMovedEvent {
                        operation_id: op_id.clone(),
                        source_directory: PathBuf::from("/src/dir"),
                        destination_directory: to.to_path_buf(),
                        session_id: session_id.clone(),
                    },
                )
                .await?;
        }
        Ok(OperationResult {
            operation_id: op_id,
            outcome: MoveOutcome { value: sample_meta(&session_id.0, to), durability_warning: warning },
        })
    }
}

fn install_move_services(scope: &Scope) -> (Arc<MoveRecorder>, Arc<FallbackSpyStore>, Arc<FallbackWorkspaceStorage>) {
    let recorder = Arc::new(MoveRecorder {
        scope: Mutex::new(Some(scope.clone())),
        ..MoveRecorder::default()
    });
    let moves: Arc<dyn WorkspaceMoves> = recorder.clone();
    scope.register_service::<dyn WorkspaceMoves>(moves).expect("WorkspaceMoves registers");
    let store = Arc::new(FallbackSpyStore::default());
    let store_trait: Arc<dyn SessionStore> = store.clone();
    scope.register_service::<dyn SessionStore>(store_trait).expect("Scope session store registers");
    let ws = Arc::new(FallbackWorkspaceStorage::default());
    let ws_trait: Arc<dyn WorkspaceStorage> = ws.clone();
    scope.register_service::<dyn WorkspaceStorage>(ws_trait).expect("WorkspaceStorage registers");
    (recorder, store, ws)
}

// --- Helpers ---

fn ui_for(scope: &Scope, surface: Box<dyn Surface>) -> Ui {
    Ui::new(
        scope.clone(),
        Arc::new(Mutex::new(CliState::default())),
        Arc::new(DrainControl::new()),
        surface,
        EventStreams::subscribe(scope).expect("event subscriptions"),
        Arc::new(ConfigResolutionContext::new(None)),
    )
}

#[derive(Debug, PartialEq)]
struct StateSnapshot {
    focused: Option<SessionId>,
    sessions: Vec<SessionMeta>,
    preferred: Option<PathBuf>,
    busy: HashSet<SessionId>,
}

fn snapshot(ui: &Ui) -> StateSnapshot {
    let state = lock(&ui.state);
    StateSnapshot {
        focused: state.focused.clone(),
        sessions: state.sessions.clone(),
        preferred: state.preferred_session_directory.clone(),
        busy: state.busy.clone(),
    }
}

fn seed_focused_state(ui: &Ui, dir: &Path) {
    let mut state = lock(&ui.state);
    state.sessions = vec![sample_meta("s-focused", dir), sample_meta("s-target-long", dir)];
    state.focused = Some(SessionId::new("s-focused"));
    state.preferred_session_directory = Some(dir.to_path_buf());
    state.session_directory_preference_initialized = true;
}

fn shell_quote(raw: &Path) -> String {
    format!("\"{}\"", raw.to_string_lossy().replace('"', "\\\""))
}

async fn run_line(ui: &mut Ui, line: &str) {
    ui.handle_input(InputEvent::Line(line.to_string())).await.expect("line handling succeeds");
}

fn assert_fallbacks_zero(store: &FallbackSpyStore, ws: &FallbackWorkspaceStorage) {
    assert_eq!(store.move_session_calls.load(Ordering::SeqCst), 0, "no SessionStore::move_session fallback");
    assert_eq!(store.relocate_workspace_calls.load(Ordering::SeqCst), 0, "no SessionStore::relocate_workspace fallback");
    assert_eq!(store.delete_session_calls.load(Ordering::SeqCst), 0, "move never deletes sessions");
    assert_eq!(ws.transaction_calls.load(Ordering::SeqCst), 0, "no WorkspaceStorage transaction relocate fallback");
}

// --- Descriptor & grammar & zero-I/O completion coverage ---

#[test]
fn ws03_move_descriptors_are_cli_local_only_and_complete_without_fs_io() {
    let temp = tempfile::tempdir().expect("tempdir");
    let unique_dir = temp.path().join("ws03-unique-never-complete-me");
    std::fs::create_dir(&unique_dir).expect("fixture dir");

    let registry = CommandRegistry::new();
    for tui in [false, true] {
        let view = crate::commands::command_view(Some(&registry), tui);
        assert!(view.is_local_spelling("/workspace"));
        assert!(view.is_local_spelling("/session"));
        assert!(!view.is_registered_spelling("/workspace"));
        assert!(registry.get("/workspace").is_none());
        assert!(registry.get("/session").is_none());
        assert!(registry.specs().iter().all(|spec| spec.name != "/workspace"));

        let specs = view.specs();
        let ws = specs.iter().find(|spec| spec.name == "/workspace").expect("local /workspace spec");
        assert!(ws.aliases.is_empty());
        assert_eq!(ws.grammar.alternatives.len(), 1);
        let names: Vec<&str> = ws.grammar.alternatives[0].arguments.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(names, vec!["action", "from", "to"]);
        assert!(ws.grammar.alternatives[0].arguments[1..].iter().all(|a| a.candidate_source.is_none()));
        assert!(matches!(
            &ws.grammar.alternatives[0].arguments[0].kind,
            CommandArgKind::Literal { value, .. } if value == "mv"
        ));

        for bad in [
            "/workspace",
            "/workspace rm",
            "/workspace mv",
            "/workspace mv only-from",
            "/workspace mv a b surplus",
            "/workspace mv \"unclosed b",
            "/session mv",
            "/session mv only",
            "/session mv id dest extra",
        ] {
            assert!(crate::commands::parse(bad, &specs).is_err(), "{bad} must fail grammar");
        }

        let parsed = crate::commands::parse("/workspace mv \"a b\" \"c d\"", &specs).unwrap();
        let inv = match &parsed {
            CliCommand::Invocation(inv) => inv,
            other => panic!("expected invocation, got {other:?}"),
        };
        assert_eq!(inv.arguments.iter().map(|a| a.value.as_str()).collect::<Vec<_>>(), ["mv", "a b", "c d"]);
        assert_eq!(Ui::cli_command_kind(inv), CommandKind::Action);

        let session_mv = crate::commands::parse("/session mv \"s-abc\" \"to dir\"", &specs).unwrap();
        let s_inv = match &session_mv {
            CliCommand::Invocation(inv) => inv,
            other => panic!("expected session invocation, got {other:?}"),
        };
        assert_eq!(Ui::cli_command_kind(s_inv), CommandKind::Action);
        assert!(s_inv.arguments.iter().any(|a| a.name == "session_id" && a.value == "s-abc"));

        // Completion: syntax for action, known session IDs for session slot, zero filesystem candidates.
        let context = CommandCompletionContext {
            sessions: vec![CompletionSession {
                id: SessionId::new("sess-alpha-known"),
                title: None,
                directory: Some(unique_dir.clone()),
                focused: true,
                busy: false,
            }],
            ..CommandCompletionContext::default()
        };
        let ws_action = rcode_protocol::complete_input("/workspace ", "/workspace ".len(), specs, &context).unwrap();
        assert!(ws_action.candidates.iter().any(|c| c.insert_text == "mv"), "syntax offers mv: {ws_action:?}");
        let ws_paths = rcode_protocol::complete_input("/workspace mv ", "/workspace mv ".len(), specs, &context).unwrap();
        assert!(ws_paths.candidates.is_empty(), "from path browsing is forbidden: {ws_paths:?}");
        let session_slot = rcode_protocol::complete_input("/session mv ", "/session mv ".len(), specs, &context).unwrap();
        assert!(session_slot.candidates.iter().any(|c| c.insert_text == "sess-alpha-known"), "session slot offers known IDs: {session_slot:?}");
        let to_paths = rcode_protocol::complete_input("/session mv sess-alpha-known ", "/session mv sess-alpha-known ".len(), specs, &context).unwrap();
        assert!(to_paths.candidates.is_empty(), "to path browsing is forbidden: {to_paths:?}");
    }
}

// --- Pre-admission rejection & root delegation / path resolution coverage ---

#[tokio::test]
async fn ws03_invalid_and_missing_dest_rejected_before_admission_and_service_absence_is_private() {
    let temp = tempfile::tempdir().expect("tempdir");
    let src = temp.path().join("from dir");
    let dst = temp.path().join("to dir");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    let file_dest = temp.path().join("regular-file");
    std::fs::write(&file_dest, b"marker").unwrap();

    // With WorkspaceMoves registered: malformed/path errors never reach it.
    let scope = Scope::new_root(ConfigDocument::new());
    let (recorder, store, ws) = install_move_services(&scope);
    let (surface, handles) = capture_surface(plain_mem_surface());
    let mut ui = ui_for(&scope, surface);
    seed_focused_state(&ui, &src);
    let before = snapshot(&ui);

    let file_dest_str = shell_quote(&file_dest);
    let src_str = shell_quote(&src);
    let dst_str = shell_quote(&dst);
    for bad in [
        "/workspace mv".to_string(),
        format!("/workspace mv {src_str}"),
        format!("/workspace mv {src_str} {dst_str} extra"),
        format!("/workspace mv \"\" {dst_str}"),
        format!("/workspace mv {src_str} \"\""),
        format!("/workspace mv {src_str} {}", shell_quote(&temp.path().join("absent-dst"))),
        format!("/workspace mv {src_str} {file_dest_str}"),
        "/session mv".to_string(),
        "/session mv only-id".to_string(),
        format!("/session mv \"\" {dst_str}"),
        format!("/session mv s-focused {file_dest_str}"),
        format!("/session mv s-focused {dst_str} extra"),
    ] {
        run_line(&mut ui, &bad).await;
    }
    assert!(recorder.ws_calls.lock().unwrap().is_empty(), "no pre-admission failures may delegate");
    assert!(recorder.session_calls.lock().unwrap().is_empty());
    assert_fallbacks_zero(&store, &ws);
    assert_eq!(snapshot(&ui), before);
    assert!(handles.presentations.lock().unwrap().is_empty());
    assert!(!handles.privates.lock().unwrap().is_empty(), "path/destination failures surface privately");

    // Service absence on valid paths: private unavailable notice, no fallback, no op ID created.
    let bare_scope = Scope::new_root(ConfigDocument::new());
    let store2 = Arc::new(FallbackSpyStore::default());
    scope_register_store_only(&bare_scope, &store2);
    let ws2 = Arc::new(FallbackWorkspaceStorage::default());
    let ws2_trait: Arc<dyn WorkspaceStorage> = ws2.clone();
    bare_scope.register_service::<dyn WorkspaceStorage>(ws2_trait).expect("ws2 registers");
    let (surface2, handles2) = capture_surface(plain_mem_surface());
    let mut bare_ui = ui_for(&bare_scope, surface2);
    seed_focused_state(&bare_ui, &src);
    let before2 = snapshot(&bare_ui);

    run_line(&mut bare_ui, &format!("/workspace mv {src_str} {dst_str}")).await;
    run_line(&mut bare_ui, &format!("/session mv s-focused {dst_str}")).await;

    let privates2 = handles2.privates.lock().unwrap();
    assert_eq!(privates2.iter().filter(|p| p.as_str() == super::workspace_move::MOVE_SERVICE_UNAVAILABLE).count(), 2, "{privates2:?}");
    assert!(privates2.iter().all(|p| !p.contains("do not retry")));
    drop(privates2);
    assert!(handles2.presentations.lock().unwrap().is_empty());
    assert_fallbacks_zero(&store2, &ws2);
    assert_eq!(snapshot(&bare_ui), before2);
}

fn scope_register_store_only(scope: &Scope, store: &Arc<FallbackSpyStore>) {
    let store_trait: Arc<dyn SessionStore> = store.clone();
    scope.register_service::<dyn SessionStore>(store_trait).expect("SessionStore registers");
}

#[tokio::test]
async fn ws03_quoted_relative_and_missing_sources_resolve_and_delegate_once_with_root_operation() {
    let temp = tempfile::tempdir().expect("tempdir");
    let src = temp.path().join("existing from dir");
    let dst = temp.path().join("existing to dir");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    let canonical_dst = dst.canonicalize().unwrap();
    let canonical_src = src.canonicalize().unwrap();

    let scope = Scope::new_root(ConfigDocument::new());
    let (recorder, store, ws) = install_move_services(&scope);
    let (surface, _handles) = capture_surface(plain_mem_surface());
    let mut ui = ui_for(&scope, surface);
    seed_focused_state(&ui, &src);
    let before = snapshot(&ui);

    run_line(&mut ui, &format!("/workspace mv {} {}", shell_quote(&src), shell_quote(&dst))).await;

    // Missing source with quoted relative spelling against process cwd (destination canonical dir `.`).
    let cwd = std::env::current_dir().unwrap().canonicalize().unwrap();
    let relative_missing = "ws03-definitely-missing-src/./child/../leaf";
    let expected_missing = cwd.join("ws03-definitely-missing-src/leaf");
    assert!(!expected_missing.exists());
    run_line(&mut ui, &format!("/workspace mv \"{relative_missing}\" {}", shell_quote(&dst))).await;

    // Exact session ID: known session "s-target-long" exists; "s-target" must not be prefix-resolved.
    run_line(&mut ui, &format!("/session mv s-target {}", shell_quote(&dst))).await;

    let ws_calls = recorder.ws_calls.lock().unwrap();
    assert_eq!(ws_calls.len(), 2);
    assert_eq!(ws_calls[0].2, canonical_src);
    assert_eq!(ws_calls[0].3, canonical_dst);
    assert!(ws_calls.iter().all(|(_, owner, _, _)| *owner), "delegated context owns root completion");
    assert_eq!(ws_calls[1].2, expected_missing, "absent source is lexically normalized from process cwd");
    assert_eq!(ws_calls[1].3, canonical_dst);
    assert_ne!(ws_calls[0].0, ws_calls[1].0, "each move issues a fresh operation ID");
    drop(ws_calls);

    let session_calls = recorder.session_calls.lock().unwrap();
    assert_eq!(session_calls.len(), 1);
    assert_eq!(session_calls[0].2, SessionId::new("s-target"));
    assert_eq!(session_calls[0].3, canonical_dst);
    assert!(session_calls[0].1);
    drop(session_calls);

    assert_fallbacks_zero(&store, &ws);
    assert_eq!(snapshot(&ui), before, "delegation result never mutates local state");
}

// --- Owner rejection & durability warning tests (Plain + TUI) ---

#[tokio::test]
async fn ws03_owner_rejections_and_noop_stay_private_without_retry_or_events() {
    let temp = tempfile::tempdir().expect("tempdir");
    let src = temp.path().join("src");
    let dst = temp.path().join("dst");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    let src_s = shell_quote(&src);
    let dst_s = shell_quote(&dst);

    let scope = Scope::new_root(ConfigDocument::new());
    let (recorder, store, ws) = install_move_services(&scope);
    let mut moved_ws = scope.event_bus().subscribe_observer(&topics::WORKSPACE_MOVED, ScopeFilter::All).unwrap();
    let mut moved_s = scope.event_bus().subscribe_observer(&topics::SESSION_MOVED, ScopeFilter::All).unwrap();
    let mut act = scope.event_bus().subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
    let mut msgs = scope.event_bus().subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();

    let (surface, handles) = capture_surface(plain_mem_surface());
    let mut ui = ui_for(&scope, surface);
    seed_focused_state(&ui, &src);
    let before = snapshot(&ui);

    *recorder.ws_error.lock().unwrap() = Some("workspace has live or leased sessions".to_string());
    *recorder.session_error.lock().unwrap() = Some("session is currently leased".to_string());
    run_line(&mut ui, &format!("/workspace mv {src_s} {dst_s}")).await;
    run_line(&mut ui, &format!("/session mv s-focused {src_s}")).await;

    {
        let privates = handles.privates.lock().unwrap();
        assert_eq!(privates.iter().filter(|p| p.contains("workspace has live or leased sessions")).count(), 1, "{privates:?}");
        assert_eq!(privates.iter().filter(|p| p.contains("session is currently leased")).count(), 1, "{privates:?}");
        assert!(privates.iter().all(|p| !p.contains("do not retry")));
    }
    assert_eq!(recorder.ws_calls.lock().unwrap().len(), 1, "owner rejection is never retried");
    assert_eq!(recorder.session_calls.lock().unwrap().len(), 1);

    // No-op with durability_warning=false emits no warning and nothing local.
    *recorder.ws_error.lock().unwrap() = None;
    *recorder.session_error.lock().unwrap() = None;
    handles.privates.lock().unwrap().clear();
    run_line(&mut ui, &format!("/workspace mv {src_s} {dst_s}")).await;
    run_line(&mut ui, &format!("/session mv s-focused {dst_s}")).await;
    assert!(handles.privates.lock().unwrap().is_empty(), "warning=false/no-op writes nothing locally");
    assert!(handles.presentations.lock().unwrap().is_empty());
    assert_eq!(recorder.ws_calls.lock().unwrap().len(), 2, "no automatic extra call");

    assert_fallbacks_zero(&store, &ws);
    assert_eq!(snapshot(&ui), before);
    for count in [
        moved_ws.drain_observer_snapshot().unwrap().len(),
        moved_s.drain_observer_snapshot().unwrap().len(),
        act.drain_observer_snapshot().unwrap().len(),
        msgs.drain_observer_snapshot().unwrap().len(),
    ] {
        assert_eq!(count, 0, "CLI synthesizes no move/lifecycle/operation events or messages");
    }
}

#[tokio::test]
async fn ws03_plain_durability_warning_exact_once_and_owner_event_unchanged() {
    let temp = tempfile::tempdir().expect("tempdir");
    let src = temp.path().join("src");
    let dst = temp.path().join("dst");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    let src_s = shell_quote(&src);
    let dst_s = shell_quote(&dst);

    let scope = Scope::new_root(ConfigDocument::new());
    let (recorder, store, ws) = install_move_services(&scope);
    recorder.publish_owner_event.store(true, Ordering::SeqCst);
    recorder.ws_warning.store(true, Ordering::SeqCst);
    recorder.session_warning.store(true, Ordering::SeqCst);

    let mut moved_ws = scope.event_bus().subscribe_observer(&topics::WORKSPACE_MOVED, ScopeFilter::All).unwrap();
    let mut moved_s = scope.event_bus().subscribe_observer(&topics::SESSION_MOVED, ScopeFilter::All).unwrap();
    let mut act = scope.event_bus().subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
    let mut msgs = scope.event_bus().subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();

    let (surface, handles) = capture_surface(plain_mem_surface());
    let mut ui = ui_for(&scope, surface);
    seed_focused_state(&ui, &src);
    let before = snapshot(&ui);

    run_line(&mut ui, &format!("/workspace mv {src_s} {dst_s}")).await;

    {
        let privates = handles.privates.lock().unwrap();
        let warnings: Vec<_> = privates.iter().filter(|p| p.contains("do not retry")).collect();
        assert_eq!(warnings.len(), 1, "exactly one local warning: {privates:?}");
        let text = warnings[0];
        assert_eq!(text, super::workspace_move::MOVE_DURABILITY_WARNING);
        assert!(text.contains("already committed"));
        assert!(text.contains("directory sync failed"));
        assert!(text.contains("power loss may lose"));
        assert_eq!(privates.len(), 1, "no duplicate success notice alongside warning");
    }
    assert!(handles.presentations.lock().unwrap().is_empty());
    assert!(handles.notices.lock().unwrap().iter().all(|n| !n.contains("do not retry")), "warning is not duplicated via notice writes");

    let ws_events = moved_ws.drain_observer_snapshot().unwrap();
    assert_eq!(ws_events.len(), 1, "owner emits single workspace.moved, CLI does not duplicate it");
    let payload = serde_json::to_value(&*ws_events[0].payload).unwrap();
    let obj = payload.as_object().unwrap();
    assert_eq!(obj.len(), 4);
    assert!(obj.get("durability_warning").is_none(), "event payload is unchanged with no warning field");

    // Session move with warning=true also warns exactly once.
    run_line(&mut ui, &format!("/session mv s-focused {dst_s}")).await;
    let privates = handles.privates.lock().unwrap();
    assert_eq!(privates.iter().filter(|p| p.contains("do not retry")).count(), 2);
    assert_eq!(privates.len(), 2);
    drop(privates);

    let s_events = moved_s.drain_observer_snapshot().unwrap();
    assert_eq!(s_events.len(), 1);
    let s_payload = serde_json::to_value(&*s_events[0].payload).unwrap();
    assert!(s_payload.get("durability_warning").is_none());

    assert_eq!(recorder.ws_calls.lock().unwrap().len(), 1, "no retry on durability warning");
    assert_eq!(recorder.session_calls.lock().unwrap().len(), 1);
    assert!(act.drain_observer_snapshot().unwrap().is_empty());
    assert!(msgs.drain_observer_snapshot().unwrap().is_empty());
    assert_fallbacks_zero(&store, &ws);
    assert_eq!(snapshot(&ui), before);
}

#[cfg(feature = "tui")]
#[tokio::test]
async fn ws03_tui_durability_warning_exact_once_and_unchanged_focus() {
    let temp = tempfile::tempdir().expect("tempdir");
    let src = temp.path().join("src");
    let dst = temp.path().join("dst");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    let src_s = shell_quote(&src);
    let dst_s = shell_quote(&dst);

    let scope = Scope::new_root(ConfigDocument::new());
    let (recorder, store, ws) = install_move_services(&scope);
    recorder.ws_warning.store(true, Ordering::SeqCst);
    recorder.session_warning.store(true, Ordering::SeqCst);
    let mut act = scope.event_bus().subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
    let mut msgs = scope.event_bus().subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();

    let tui = crate::tui::TuiSurface::new_test(&crate::config::CliConfig::default());
    let (surface, handles) = capture_surface(tui);
    let mut ui = ui_for(&scope, surface);
    seed_focused_state(&ui, &src);
    ui.refresh_command_view().expect("command view refreshes");
    ui.sync().expect("initial TUI sync");
    let before = snapshot(&ui);

    ui.handle_input(InputEvent::SubmittedLine {
        line: format!("/workspace mv {src_s} {dst_s}"),
        preview_generation: None,
    })
    .await
    .expect("TUI workspace move succeeds");

    {
        let privates = handles.privates.lock().unwrap();
        let warnings: Vec<_> = privates.iter().filter(|p| p.contains("do not retry")).collect();
        assert_eq!(warnings.len(), 1, "TUI shows exactly one durability warning: {privates:?}");
        assert_eq!(warnings[0].as_str(), super::workspace_move::MOVE_DURABILITY_WARNING);
        assert!(warnings[0].contains("already committed") && warnings[0].contains("power loss may lose"));
        assert_eq!(privates.len(), 1, "no extra local success notice");
    }
    assert!(handles.presentations.lock().unwrap().is_empty());

    // durability_warning=false on TUI emits no warning.
    recorder.session_warning.store(false, Ordering::SeqCst);
    handles.privates.lock().unwrap().clear();
    ui.handle_input(InputEvent::SubmittedLine {
        line: format!("/session mv s-focused {dst_s}"),
        preview_generation: None,
    })
    .await
    .expect("TUI session no-warning move succeeds");
    assert!(handles.privates.lock().unwrap().is_empty(), "durability_warning=false emits nothing locally on TUI");

    // session warning=true on TUI via SubmittedLine ingress too.
    recorder.session_warning.store(true, Ordering::SeqCst);
    ui.handle_input(InputEvent::SubmittedLine {
        line: format!("/session mv s-focused {dst_s}"),
        preview_generation: None,
    })
    .await
    .expect("TUI session warning move succeeds");
    assert_eq!(handles.privates.lock().unwrap().iter().filter(|p| p.contains("do not retry")).count(), 1);

    assert_eq!(snapshot(&ui), before, "TUI focus/cached metadata/preferred directory unchanged");
    assert_fallbacks_zero(&store, &ws);
    assert!(act.drain_observer_snapshot().unwrap().is_empty());
    assert!(msgs.drain_observer_snapshot().unwrap().is_empty());
}
