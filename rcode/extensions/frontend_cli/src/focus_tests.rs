use super::*;
use async_trait::async_trait;
use rcode_core::{ConfigDocument, ScopeFilter};
use rcode_protocol::{
    AgentId, CommandArgKind, CommandOutput, DialogMessage, LlmResponseChunkEvent,
    SessionClosedEvent, SessionCreatedEvent, SessionLease, SessionMeta, SharedCommand,
    StatusBarItemProvider,
};
use serde_json::{json, Map, Value};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const WAIT: Duration = Duration::from_secs(5);

fn meta(id: &str, title: Option<&str>) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(id),
        title: title.map(str::to_string),
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: Map::new(),
    }
}

fn fixture_error() -> CoreError {
    CoreError::External {
        extension: "frontend_cli_test".to_string(),
        message: "fixture failure".to_string(),
    }
}

struct TestController {
    live: Mutex<Vec<SessionMeta>>,
    stored: Vec<SessionMeta>,
    attached: Mutex<Vec<SessionId>>,
    loaded: Mutex<Vec<SessionId>>,
    created: Mutex<usize>,
    fail_attach: Option<SessionId>,
    fail_seed: Option<SessionId>,
}

#[async_trait]
impl SessionController for TestController {
    async fn create_session(
        &self,
        title: Option<String>,
        _tags: Vec<String>,
        _metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        let created = {
            let mut created = self.created.lock().expect("created lock");
            *created += 1;
            *created
        };
        let meta = meta(&format!("session-created-{created}"), title.as_deref());
        self.live.lock().expect("live lock").push(meta.clone());
        Ok(meta)
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(self.live.lock().expect("live lock").clone())
    }

    async fn attach_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.attached.lock().expect("attached lock").push(session_id.clone());
        if self.fail_attach.as_ref() == Some(session_id) {
            return Err(fixture_error());
        }
        let meta = self.live.lock().expect("live lock").iter()
            .find(|meta| &meta.session_id == session_id)
            .cloned()
            .or_else(|| self.stored.iter().find(|meta| &meta.session_id == session_id).cloned())
            .ok_or_else(fixture_error)?;
        let mut live = self.live.lock().expect("live lock");
        if !live.iter().any(|existing| &existing.session_id == session_id) {
            live.push(meta.clone());
        }
        Ok(meta)
    }

    async fn close_session(&self, session_id: &SessionId, _reason: String) -> CoreResult<()> {
        self.live.lock().expect("live lock").retain(|meta| &meta.session_id != session_id);
        Ok(())
    }

    async fn cancel_turn(
        &self,
        _session_id: &SessionId,
        _turn_id: Option<&TurnId>,
    ) -> CoreResult<bool> {
        Ok(false)
    }

    async fn load_session_messages(&self, session_id: &SessionId) -> CoreResult<Vec<DialogMessage>> {
        self.loaded.lock().expect("loaded lock").push(session_id.clone());
        if self.fail_seed.as_ref() == Some(session_id) {
            return Err(fixture_error());
        }
        Ok(vec![DialogMessage::user(format!("history for {}", session_id.0), 1)])
    }
}

struct TestStore {
    sessions: Mutex<Vec<SessionMeta>>,
}

#[async_trait]
impl SessionStore for TestStore {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        self.sessions.lock().expect("store lock").push(meta);
        Ok(())
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(self.sessions.lock().expect("store lock").clone())
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.sessions.lock().expect("store lock").iter()
            .find(|meta| &meta.session_id == session_id).cloned().ok_or_else(fixture_error)
    }

    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<()> {
        self.sessions.lock().expect("store lock").retain(|meta| &meta.session_id != session_id);
        Ok(())
    }

    async fn lease_session(&self, _session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        Err(fixture_error())
    }
}

#[derive(Clone)]
struct ViewSnapshot {
    focused: Option<SessionId>,
    sessions: Vec<SessionId>,
    local_state_dir: PathBuf,
    status: BTreeMap<String, String>,
}

#[derive(Default)]
struct SurfaceLog {
    seeded: Vec<(SessionId, Vec<DialogMessage>)>,
    forgotten: Vec<SessionId>,
    writes: Vec<String>,
    prompt_explicit_at_seed: Vec<bool>,
}

struct TestSurface {
    input: mpsc::UnboundedReceiver<InputEvent>,
    views: mpsc::UnboundedSender<ViewSnapshot>,
    log: Arc<Mutex<SurfaceLog>>,
    prompt_explicit: bool,
}

#[async_trait]
impl Surface for TestSurface {
    fn accepts_input_while_busy(&self) -> bool { true }
    fn isolates_session_transcripts(&self) -> bool { true }
    fn supports_status_bar(&self) -> bool { true }

    async fn write(&mut self, _kind: OutputKind, content: &str, _chunk: bool) -> CoreResult<()> {
        self.log.lock().expect("surface lock").writes.push(content.to_string());
        Ok(())
    }

    async fn seed_session_history(
        &mut self,
        session_id: &SessionId,
        messages: &[DialogMessage],
    ) -> CoreResult<()> {
        let mut log = self.log.lock().expect("surface lock");
        log.seeded.push((session_id.clone(), messages.to_vec()));
        log.prompt_explicit_at_seed.push(self.prompt_explicit);
        Ok(())
    }

    async fn forget_session(&mut self, session_id: &SessionId) -> CoreResult<()> {
        self.log.lock().expect("surface lock").forgotten.push(session_id.clone());
        Ok(())
    }

    async fn finish_stream(&mut self) -> CoreResult<()> { Ok(()) }
    async fn show_prompt(&mut self, _prompt: &str) -> CoreResult<()> { Ok(()) }
    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> { Ok(self.input.recv().await) }

    fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()> {
        self.prompt_explicit = view.prompt_explicit;
        let _ = self.views.send(ViewSnapshot {
            focused: view.focused.cloned(),
            sessions: view.sessions.iter().map(|meta| meta.session_id.clone()).collect(),
            local_state_dir: view.config.local_state_dir.clone(),
            status: (*view.status_items).clone(),
        });
        Ok(())
    }
}

struct TestStatus(&'static str);

impl StatusBarItemProvider for TestStatus {
    fn key(&self) -> &'static str { self.0 }

    fn value(&self, _scope: &Scope, session_id: Option<&SessionId>) -> Option<String> {
        let id = session_id.map(|id| id.0.as_str()).unwrap_or("no-focus-id");
        Some(match self.0 {
            "session" => id.to_string(),
            "turn_status" if id == "session-full-a" || session_id.is_none() => {
                format!("turn running in {id}")
            }
            "background_busy" if id == "session-full-b" => "1 background session(s) busy".to_string(),
            _ => String::new(),
        })
    }
}

#[derive(Clone, Copy)]
enum CloseResult { Deleted, Partial }

struct TestCloseCommand {
    spec: CommandSpec,
    result: CloseResult,
}

#[async_trait]
impl SharedCommand for TestCloseCommand {
    fn spec(&self) -> &CommandSpec { &self.spec }

    async fn execute(
        &self,
        scope: &Scope,
        context: &CommandContext,
        args: Option<&str>,
    ) -> CoreResult<CommandOutput> {
        let output = |content: &str, is_error: bool, extra: Map<String, Value>| CommandOutput {
            content: content.to_string(), is_error, extra,
        };
        let Some(args) = args else {
            return Ok(output("warning: /close confirm [id] deletes session data", false, Map::new()));
        };
        let mut args = args.split_whitespace();
        if args.next() != Some("confirm") {
            return Ok(output("usage: /close confirm [id]", true, Map::new()));
        }
        let target = args.next().map(SessionId::new).or_else(|| context.session_id.clone());
        if args.next().is_some() || target.is_none() {
            return Ok(output("usage: /close confirm [id]", true, Map::new()));
        }
        let target = target.expect("target is present");
        let controller = scope.require_service::<dyn SessionController>()?;
        let store = scope.require_service::<dyn SessionStore>()?;
        let mut stale_meta = store.load_session(&target).await.ok();
        let closed = controller.list_active_sessions().await?.iter()
            .any(|meta| meta.session_id == target);
        if closed {
            controller.close_session(&target, "test close".to_string()).await?;
            scope.event_bus().publish(
                &topics::SESSION_CLOSED,
                scope,
                "frontend_cli_test",
                None,
                SessionClosedEvent { session_id: target.clone(), reason: "test close".to_string() },
            ).await?;
        }
        let deleted = matches!(self.result, CloseResult::Deleted);
        if deleted {
            store.delete_session(&target).await?;
            if let Some(mut stale_meta) = stale_meta.take() {
                stale_meta.created_at_ms = stale_meta.created_at_ms.saturating_add(1);
                scope.event_bus().publish(
                    &topics::SESSION_CREATED,
                    scope,
                    "frontend_cli_test",
                    None,
                    SessionCreatedEvent { meta: stale_meta, scope_id: scope.id() },
                ).await?;
            }
            scope.event_bus().publish(
                &topics::LLM_RESPONSE_CHUNK,
                scope,
                "frontend_cli_test",
                None,
                LlmResponseChunkEvent {
                    session_id: target.clone(),
                    agent_id: AgentId::new("agent-0"),
                    turn_id: TurnId::new("turn-old"),
                    delta: "late deleted content".to_string(),
                },
            ).await?;
        }
        let mut extra = Map::new();
        extra.insert("session_closed".to_string(), Value::Bool(closed));
        extra.insert("session_deleted".to_string(), Value::Bool(deleted));
        Ok(output(if deleted { "session deleted" } else { "session closed but deletion failed" }, !deleted, extra))
    }
}

struct Harness {
    scope: Scope,
    state: Arc<Mutex<CliState>>,
    controller: Arc<TestController>,
    log: Arc<Mutex<SurfaceLog>>,
    input: mpsc::UnboundedSender<InputEvent>,
    views: mpsc::UnboundedReceiver<ViewSnapshot>,
    task: JoinHandle<CoreResult<()>>,
    initial: ViewSnapshot,
}

impl Harness {
    async fn start(
        directory: &Path,
        live: Vec<SessionMeta>,
        stored: Vec<SessionMeta>,
        fail_attach: Option<&str>,
        fail_seed: Option<&str>,
        registry: Option<Arc<CommandRegistry>>,
        status: Option<Arc<StatusBarRegistry>>,
    ) -> Self {
        let expected_session_ids = live.iter().chain(&stored)
            .map(|meta| meta.session_id.clone())
            .collect::<Vec<_>>();
        let config = CliConfig {
            prompt: "{bold}custom> ".to_string(),
            local_state_dir: directory.to_path_buf(),
            ..CliConfig::default()
        };
        let mut document = ConfigDocument::new();
        document.insert(CONFIG_NAMESPACE.to_string(), serde_json::to_value(config).expect("config serializes"));
        let scope = Scope::new_root(document);
        let controller = Arc::new(TestController {
            live: Mutex::new(live),
            stored: stored.clone(),
            attached: Mutex::new(Vec::new()),
            loaded: Mutex::new(Vec::new()),
            created: Mutex::new(0),
            fail_attach: fail_attach.map(SessionId::new),
            fail_seed: fail_seed.map(SessionId::new),
        });
        let controller_service: Arc<dyn SessionController> = controller.clone();
        scope.register_service::<dyn SessionController>(controller_service).expect("controller registers");
        let store: Arc<dyn SessionStore> = Arc::new(TestStore { sessions: Mutex::new(stored) });
        scope.register_service::<dyn SessionStore>(store).expect("store registers");
        if let Some(registry) = registry {
            scope.register_service::<CommandRegistry>(registry).expect("registry registers");
        }
        if let Some(status) = status {
            scope.register_service::<StatusBarRegistry>(status).expect("status registers");
        }
        let state = Arc::new(Mutex::new(CliState::default()));
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let (input, input_rx) = mpsc::unbounded_channel();
        let (views_tx, mut views) = mpsc::unbounded_channel();
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let ui = Ui::new(
            scope.clone(),
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(TestSurface {
                input: input_rx,
                views: views_tx,
                log: Arc::clone(&log),
                prompt_explicit: false,
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        let task = tokio::spawn(ui.run());
        let initial = loop {
            let view = tokio::time::timeout(WAIT, views.recv()).await
                .expect("startup view arrives").expect("surface remains open");
            if expected_session_ids.iter().all(|id| view.sessions.contains(id)) {
                break view;
            }
        };
        Self { scope, state, controller, log, input, views, task, initial }
    }

    fn send(&self, input: &str) {
        self.input.send(InputEvent::Line(input.to_string())).expect("surface accepts input");
    }

    async fn next_view(&mut self, predicate: impl Fn(&ViewSnapshot) -> bool) -> ViewSnapshot {
        loop {
            let view = tokio::time::timeout(WAIT, self.views.recv()).await
                .expect("view arrives").expect("surface remains open");
            if predicate(&view) { return view; }
        }
    }

    async fn finish(self) {
        self.send("/exit");
        tokio::time::timeout(WAIT, self.task).await
            .expect("frontend exits").expect("frontend task joins").expect("frontend succeeds");
    }
}

fn state_file(directory: &Path) -> PathBuf { directory.join("frontend-cli-state.json") }

fn read_state(directory: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(state_file(directory)).expect("state file reads"))
        .expect("state JSON parses")
}

fn close_registry(result: CloseResult) -> Arc<CommandRegistry> {
    let registry = Arc::new(CommandRegistry::new());
    registry.register(Arc::new(TestCloseCommand {
        spec: CommandSpec {
            name: "/close".to_string(), aliases: Vec::new(),
            usage: "/close confirm [id]".to_string(), summary: "delete a session".to_string(),
            takes_argument: true, arg_kind: CommandArgKind::Custom,
        },
        result,
    })).expect("close command registers");
    registry
}

struct TestNewCommand {
    spec: CommandSpec,
}

#[async_trait]
impl SharedCommand for TestNewCommand {
    fn spec(&self) -> &CommandSpec { &self.spec }

    async fn execute(
        &self,
        scope: &Scope,
        _context: &CommandContext,
        args: Option<&str>,
    ) -> CoreResult<CommandOutput> {
        let controller = scope.require_service::<dyn SessionController>()?;
        let meta = controller.create_session(args.map(str::to_owned), Vec::new(), BTreeMap::new()).await?;
        let mut extra = Map::new();
        extra.insert("created_session_id".to_string(), Value::String(meta.session_id.0.clone()));
        Ok(CommandOutput {
            content: format!("registered new session {}", meta.session_id.0),
            is_error: false,
            extra,
        })
    }
}

fn new_registry() -> Arc<CommandRegistry> {
    let registry = Arc::new(CommandRegistry::new());
    registry.register(Arc::new(TestNewCommand {
        spec: CommandSpec {
            name: "/new".to_string(),
            aliases: Vec::new(),
            usage: "/new [title]".to_string(),
            summary: "create a session".to_string(),
            takes_argument: true,
            arg_kind: CommandArgKind::Custom,
        },
    })).expect("new command registers");
    registry
}

#[tokio::test]
async fn restart_restores_live_or_stored_focus_using_discovery_and_history() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", Some("first"));
    let b = meta("session-b", Some("second"));
    let first = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    let first_log = Arc::clone(&first.log);
    first.send("/switch session-b");
    first.finish().await;
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-b");
    assert!(first_log.lock().expect("surface lock").prompt_explicit_at_seed.iter().all(|explicit| *explicit));

    let stored = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    assert_eq!(stored.initial.focused, Some(b.session_id.clone()));
    assert_eq!(*stored.controller.attached.lock().expect("attached lock"), vec![b.session_id.clone()]);
    assert!(stored.log.lock().expect("surface lock").seeded.iter().any(|(id, messages)| {
        id == &b.session_id && messages == &vec![DialogMessage::user("history for session-b", 1)]
    }));
    assert_eq!(*stored.controller.created.lock().expect("created lock"), 0);
    stored.finish().await;

    let live = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a, b.clone()], None, None, None, None).await;
    assert_eq!(live.initial.focused, Some(b.session_id.clone()));
    assert!(live.controller.attached.lock().expect("attached lock").is_empty());
    assert!(live.controller.loaded.lock().expect("loaded lock").contains(&b.session_id));
    live.finish().await;
}

#[tokio::test]
async fn stale_corrupt_and_failed_restore_use_normal_focus_without_creating_sessions() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    std::fs::write(state_file(directory.path()), br#"{"last_focused_session":"unknown"}"#).expect("fixture writes");
    let stale = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    assert_eq!(stale.initial.focused, Some(a.session_id.clone()));
    assert!(stale.controller.attached.lock().expect("attached lock").is_empty());
    assert_eq!(*stale.controller.created.lock().expect("created lock"), 0);
    stale.finish().await;

    let corrupt = br#"{"last_focused_session":42,"private":"do-not-display"}"#;
    std::fs::write(state_file(directory.path()), corrupt).expect("corrupt fixture writes");
    let broken = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    assert_eq!(broken.initial.focused, Some(a.session_id.clone()));
    let notices = broken.log.lock().expect("surface lock").writes.join("\n");
    assert!(notices.contains("local state"));
    assert!(!notices.contains("do-not-display"));
    let directory_text = directory.path().display().to_string();
    assert!(!notices.contains(directory_text.as_str()));
    broken.finish().await;
    assert_eq!(std::fs::read(state_file(directory.path())).expect("corrupt state remains").as_slice(), corrupt);

    for (fail_attach, fail_seed) in [(Some("session-b"), None), (None, Some("session-b"))] {
        std::fs::write(state_file(directory.path()), br#"{"last_focused_session":"session-b"}"#).expect("fixture writes");
        let failed = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], fail_attach, fail_seed, None, None).await;
        assert_eq!(failed.initial.focused, Some(a.session_id.clone()));
        assert_eq!(*failed.controller.created.lock().expect("created lock"), 0);
        let notices = failed.log.lock().expect("surface lock").writes.join("\n");
        assert!(!notices.contains("session-b"));
        failed.finish().await;
    }
}

#[tokio::test]
async fn hot_directory_switch_does_not_migrate_state_or_change_focus() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let first = directory.path().join("first");
    let second = directory.path().join("second");
    std::fs::create_dir_all(&second).expect("destination directory exists");
    let incoming = br#"{"other":"kept","last_focused_session":"unrelated"}"#;
    std::fs::write(state_file(&second), incoming).expect("destination fixture writes");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let mut harness = Harness::start(&first, vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    let old = std::fs::read(state_file(&first)).expect("startup state exists");
    harness.scope.config_store().freeze_startup().expect("configuration freezes");
    let config = CliConfig { local_state_dir: second.clone(), ..CliConfig::default() };
    let mut document = ConfigDocument::new();
    document.insert(CONFIG_NAMESPACE.to_string(), serde_json::to_value(config).expect("config serializes"));
    harness.scope.config_store().propose_reload(&harness.scope, document).await.expect("directory reload commits");
    let view = harness.next_view(|view| view.local_state_dir == second).await;
    assert_eq!(view.focused, Some(a.session_id));
    assert_eq!(std::fs::read(state_file(&second)).expect("incoming remains").as_slice(), incoming);
    harness.send("/switch session-b");
    harness.finish().await;
    assert_eq!(read_state(&second), json!({"other":"kept", "last_focused_session":"session-b"}));
    assert_eq!(std::fs::read(state_file(&first)).expect("old remains"), old);
}

#[tokio::test]
async fn tui_status_projection_hides_ids_and_preserves_shared_values() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-full-a", None);
    let b = meta("session-full-b", Some("friendly title"));
    let registry = Arc::new(StatusBarRegistry::new());
    for key in ["session", "turn_status", "background_busy"] {
        registry.register(Arc::new(TestStatus(key))).expect("status provider registers");
    }
    let mut harness = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, None, Some(registry.clone())).await;
    assert_eq!(harness.initial.status.get("session").map(String::as_str), Some("session"));
    assert_eq!(harness.initial.status.get("turn_status").map(String::as_str), Some("turn running"));
    assert!(!harness.initial.status.values().any(|value| value.contains(a.session_id.0.as_str())));
    let shared = registry.items(&harness.scope, Some(&a.session_id));
    assert_eq!(shared.get("session").map(String::as_str), Some("session-full-a"));
    assert_eq!(shared.get("turn_status").map(String::as_str), Some("turn running in session-full-a"));
    harness.send("/switch session-full-b");
    let idle = harness.next_view(|view| view.focused.as_ref() == Some(&b.session_id)).await;
    assert_eq!(idle.status.get("session").map(String::as_str), Some("friendly title"));
    assert_eq!(idle.status.get("turn_status").map(String::as_str), Some(""));
    assert_eq!(idle.status.get("background_busy").map(String::as_str), Some("1 background session(s) busy"));
    harness.finish().await;
}

#[tokio::test]
async fn registered_new_focus_is_displayed_persisted_and_submits_to_created_session() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", Some("first"));
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        Some(new_registry()),
        None,
    ).await;
    assert_eq!(harness.initial.focused, Some(a.session_id.clone()));
    let mut submitted = harness.scope.event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let created = SessionId::new("session-created-1");
    harness.send("/new beta");
    let view = harness.next_view(|view| {
        view.focused.as_ref() == Some(&created) && view.sessions.contains(&created)
    }).await;
    assert_eq!(view.focused, Some(created.clone()));
    assert_eq!(*harness.controller.attached.lock().expect("attached lock"), vec![created.clone()]);
    assert_eq!(*harness.controller.loaded.lock().expect("loaded lock"), vec![a.session_id.clone(), created.clone()]);

    harness.send("target created session");
    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await.expect("submission is published").expect("submitted channel is open");
    assert_eq!(submitted.payload.session_id, created);
    assert_eq!(submitted.payload.input, "target created session");
    harness.finish().await;
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-created-1");
}

#[tokio::test]
async fn confirmed_deletion_updates_focus_and_partial_close_preserves_history() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let deleted = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, Some(close_registry(CloseResult::Deleted)), None).await;
    let state = Arc::clone(&deleted.state);
    let log = Arc::clone(&deleted.log);
    deleted.send("/close confirm");
    deleted.finish().await;
    assert_eq!(lock(&state).focused, Some(b.session_id.clone()));
    assert!(!lock(&state).sessions.iter().any(|meta| meta.session_id == a.session_id));
    assert_eq!(log.lock().expect("surface lock").forgotten, vec![a.session_id.clone()]);
    assert!(!log.lock().expect("surface lock").writes.iter().any(|line| line.contains("late deleted content")));
    assert!(!log.lock().expect("surface lock").writes.iter().any(|line| line.contains("session session-a created")));
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-b");

    std::fs::write(state_file(directory.path()), br#"{"last_focused_session":"session-a"}"#).expect("fixture writes");
    let partial = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, Some(close_registry(CloseResult::Partial)), None).await;
    let state = Arc::clone(&partial.state);
    let log = Arc::clone(&partial.log);
    partial.send("/close confirm");
    partial.finish().await;
    assert_eq!(lock(&state).focused, Some(b.session_id));
    assert!(lock(&state).sessions.iter().any(|meta| meta.session_id == a.session_id));
    assert!(log.lock().expect("surface lock").forgotten.is_empty());
}

#[tokio::test]
async fn a_new_session_can_reuse_an_id_after_deleted_events_are_discarded() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let mut harness = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, Some(close_registry(CloseResult::Deleted)), None).await;
    harness.send("/close confirm");
    harness.next_view(|view| view.focused.as_ref() == Some(&b.session_id)).await;
    let log = Arc::clone(&harness.log);
    harness.send("/config");
    harness.next_view(|_| log.lock().expect("surface lock").writes.iter().any(|line| line.starts_with("config v"))).await;
    assert!(!log.lock().expect("surface lock").writes.iter().any(|line| line.contains("late deleted content")));

    let mut recreated = a.clone();
    recreated.created_at_ms = a.created_at_ms + 1;
    harness.controller.live.lock().expect("live lock").push(recreated.clone());
    harness.scope.require_service::<dyn SessionStore>().expect("store service")
        .create_session(recreated.clone()).await.expect("session recreated");
    harness.scope.event_bus().publish(
        &topics::SESSION_CREATED,
        &harness.scope,
        "frontend_cli_test",
        None,
        SessionCreatedEvent { meta: recreated, scope_id: harness.scope.id() },
    ).await.expect("creation event publishes");
    harness.next_view(|view| view.sessions.contains(&a.session_id)).await;
    harness.scope.event_bus().publish(
        &topics::LLM_RESPONSE_CHUNK,
        &harness.scope,
        "frontend_cli_test",
        None,
        LlmResponseChunkEvent {
            session_id: a.session_id,
            agent_id: AgentId::new("agent-new"),
            turn_id: TurnId::new("turn-new"),
            delta: "new incarnation content".to_string(),
        },
    ).await.expect("new content publishes");
    harness.finish().await;
    assert!(log.lock().expect("surface lock").writes.iter().any(|line| line.contains("new incarnation content")));
}

#[tokio::test]
async fn confirmed_close_removes_stored_only_targets_and_clears_the_last_focus() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let stored = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, Some(close_registry(CloseResult::Deleted)), None).await;
    let state = Arc::clone(&stored.state);
    let log = Arc::clone(&stored.log);
    let controller = Arc::clone(&stored.controller);
    stored.send("/close confirm session-b");
    stored.finish().await;
    assert_eq!(lock(&state).focused, Some(a.session_id.clone()));
    assert!(!lock(&state).sessions.iter().any(|meta| meta.session_id == b.session_id));
    assert_eq!(log.lock().expect("surface lock").forgotten, vec![b.session_id]);
    assert!(controller.attached.lock().expect("attached lock").is_empty());
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-a");

    let last = Harness::start(directory.path(), vec![a.clone()], vec![a], None, None, Some(close_registry(CloseResult::Deleted)), None).await;
    let state = Arc::clone(&last.state);
    last.send("/close confirm");
    last.finish().await;
    assert!(lock(&state).focused.is_none());
    assert!(read_state(directory.path()).get("last_focused_session").is_none());
}

#[tokio::test]
async fn state_io_failure_does_not_block_a_focus_change() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let harness = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a, b.clone()], None, None, None, None).await;
    std::fs::remove_file(state_file(directory.path())).expect("startup state removed");
    std::fs::create_dir(state_file(directory.path())).expect("unreadable state fixture");
    let state = Arc::clone(&harness.state);
    let log = Arc::clone(&harness.log);
    harness.send("/switch session-b");
    harness.finish().await;
    assert_eq!(lock(&state).focused, Some(b.session_id));
    assert!(state_file(directory.path()).is_dir());
    let log = log.lock().expect("surface lock");
    let diagnostic = log.writes.iter().find(|line| line.contains("local state")).expect("diagnostic shown");
    assert!(!diagnostic.contains("session-b"));
    let directory_text = directory.path().display().to_string();
    assert!(!diagnostic.contains(directory_text.as_str()));
}

#[tokio::test]
async fn bare_and_invalid_close_results_do_not_change_frontend_focus() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let harness = Harness::start(directory.path(), vec![a.clone()], vec![a.clone()], None, None, Some(close_registry(CloseResult::Deleted)), None).await;
    let state = Arc::clone(&harness.state);
    let log = Arc::clone(&harness.log);
    let controller = Arc::clone(&harness.controller);
    harness.send("/close");
    harness.send("/close session-a");
    harness.send("/close confirm session-a extra");
    harness.finish().await;
    assert_eq!(lock(&state).focused, Some(a.session_id.clone()));
    assert!(controller.live.lock().expect("live lock").iter().any(|meta| meta.session_id == a.session_id));
    assert!(log.lock().expect("surface lock").forgotten.is_empty());
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-a");
}

#[test]
fn close_bookkeeping_requires_exact_confirmation_syntax() {
    let focused = SessionId::new("focused");
    assert_eq!(confirmed_close_target(Some("confirm"), Some(&focused)), Some(focused.clone()));
    assert_eq!(confirmed_close_target(Some("confirm explicit"), Some(&focused)), Some(SessionId::new("explicit")));
    assert!(confirmed_close_target(None, Some(&focused)).is_none());
    assert!(confirmed_close_target(Some("focused"), Some(&focused)).is_none());
    assert!(confirmed_close_target(Some("confirm explicit extra"), Some(&focused)).is_none());
    assert!(confirmed_close_target(Some("confirm"), None).is_none());
}
