//! Tool preview transport, isolation, and inspector-refresh behavior (`CLI-API-10`).

use super::*;
use rcode_core::{ConfigDocument, EventTopic};
use rcode_protocol::{
    LlmResponseChunkEvent, LlmThinkingChunkEvent, SessionClosedEvent, SubagentSpawnedEvent,
    ToolPresentation, ToolPresentationMode, ToolPresentationStatus, ToolPreview, ToolPreviewKind,
    ToolReference, TurnId,
};

#[derive(Clone)]
struct PresentationWrite {
    session_id: Option<SessionId>,
    execution_id: String,
    status: ToolPresentationStatus,
    revision: u64,
    preview: Option<ToolPreview>,
    result_markdown: Option<String>,
}

#[derive(Default)]
struct PreviewLog {
    presentations: Vec<PresentationWrite>,
    generic_writes: Vec<String>,
}

struct PreviewSurface {
    log: Arc<Mutex<PreviewLog>>,
    tui: bool,
}

impl PreviewSurface {
    fn new(log: Arc<Mutex<PreviewLog>>, tui: bool) -> Self {
        Self { log, tui }
    }
}

#[async_trait::async_trait]
impl Surface for PreviewSurface {
    fn accepts_input_while_busy(&self) -> bool {
        true
    }

    fn isolates_session_transcripts(&self) -> bool {
        self.tui
    }

    fn supports_status_bar(&self) -> bool {
        self.tui
    }

    async fn write(
        &mut self,
        _kind: OutputKind,
        content: &str,
        _stream_chunk: bool,
    ) -> CoreResult<()> {
        self.log
            .lock()
            .expect("preview log")
            .generic_writes
            .push(content.to_string());
        Ok(())
    }

    async fn finish_stream(&mut self) -> CoreResult<()> {
        Ok(())
    }

    async fn write_tool_presentation(
        &mut self,
        session_id: Option<&SessionId>,
        presentation: &ToolPresentation,
        _show_tool_output: bool,
    ) -> CoreResult<()> {
        self.log
            .lock()
            .expect("preview log")
            .presentations
            .push(PresentationWrite {
                session_id: session_id.cloned(),
                execution_id: presentation.execution_id.clone(),
                status: presentation.status,
                revision: presentation.revision,
                preview: presentation.preview.clone(),
                result_markdown: presentation.result_markdown.clone(),
            });
        Ok(())
    }

    async fn show_prompt(&mut self, _prompt: &str) -> CoreResult<()> {
        Ok(())
    }

    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> {
        std::future::pending().await
    }

    fn sync(&mut self, _view: &UiView<'_>) -> CoreResult<()> {
        Ok(())
    }
}

async fn publish<T: Send + Sync + 'static>(
    scope: &Scope,
    topic: &EventTopic<T>,
    payload: T,
) {
    scope
        .event_bus()
        .publish(topic, scope, "tool-preview-test", None, payload)
        .await
        .expect("event publishes");
}

fn tool_presentation(
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    execution_id: &str,
    is_root: bool,
    revision: u64,
    status: ToolPresentationStatus,
) -> ToolPresentation {
    ToolPresentation {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        execution_id: execution_id.to_string(),
        call_id: format!("call-{execution_id}"),
        name: "read_file".to_string(),
        title: "Read file".to_string(),
        summary: String::new(),
        is_root,
        truncated: false,
        revision,
        mode: ToolPresentationMode::Collapsible,
        status,
        references: Vec::new(),
        parent_execution_id: None,
        content: None,
        duration_ms: None,
        turn_interval: None,
        preview: None,
        result_markdown: None,
    }
}

fn with_preview(mut presentation: ToolPresentation, message: &str) -> ToolPresentation {
    presentation.preview = Some(ToolPreview {
        title: "Preview".to_string(),
        message: message.to_string(),
        max_lines: 2,
        kind: ToolPreviewKind::Tool,
    });
    presentation
}

fn preview_message(presentation: &Option<ToolPreview>) -> Option<&str> {
    presentation.as_ref().map(|preview| preview.message.as_str())
}

fn new_ui(
    scope: &Scope,
    session_id: &SessionId,
    focused: bool,
    surface: PreviewSurface,
) -> (Ui, Arc<Mutex<CliState>>) {
    let state = Arc::new(Mutex::new(CliState::default()));
    if focused {
        lock(&state).focused = Some(session_id.clone());
    }
    let events = EventStreams::subscribe(scope).expect("event subscriptions");
    let ui = Ui::new(
        scope.clone(),
        Arc::clone(&state),
        Arc::new(DrainControl::new()),
        Box::new(surface),
        events,
        Arc::new(ConfigResolutionContext::new(None)),
    );
    (ui, state)
}

async fn send_tool(ui: &mut Ui, event_id: u64, scope: &Scope, presentation: ToolPresentation) {
    ui.handle_event_in_scope(
        event_id,
        BusEvent::ToolPresentation(Arc::new(presentation)),
        scope.id(),
        scope.lineage(),
    )
    .await
    .expect("presentation handled");
}

#[tokio::test]
async fn real_bus_delivers_root_preview_revisions_and_ignores_child_previews() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let agent_scope = session_scope.fork();
    let turn_scope = agent_scope.fork();
    let child_scope = turn_scope.fork();
    let child_turn_scope = child_scope.fork();
    let session_id = SessionId::new("preview-bus");
    let turn_id = TurnId::new("root-turn");
    let root_agent = AgentId::new("root-agent");
    let child_agent = AgentId::new("child-agent");
    let log = Arc::new(Mutex::new(PreviewLog::default()));
    let (mut ui, _state) = new_ui(
        &scope,
        &session_id,
        true,
        PreviewSurface::new(Arc::clone(&log), true),
    );
    ui.live_session_scopes.insert(
        session_id.clone(),
        LiveSessionScope::new(session_scope.id(), 0),
    );

    let started = with_preview(
        tool_presentation(
            &session_id,
            &root_agent,
            &turn_id,
            "exec-root",
            true,
            0,
            ToolPresentationStatus::Running,
        ),
        "first preview",
    );
    let updated = with_preview(
        tool_presentation(
            &session_id,
            &root_agent,
            &turn_id,
            "exec-root",
            true,
            1,
            ToolPresentationStatus::Running,
        ),
        "second preview",
    );
    let mut completed = tool_presentation(
        &session_id,
        &root_agent,
        &turn_id,
        "exec-root",
        true,
        2,
        ToolPresentationStatus::Succeeded,
    );
    completed.result_markdown = Some("**framed result**".to_string());
    let child_tool = with_preview(
        tool_presentation(
            &session_id,
            &child_agent,
            &turn_id,
            "exec-child",
            false,
            0,
            ToolPresentationStatus::Running,
        ),
        "child preview",
    );
    let child_chunk = LlmResponseChunkEvent {
        session_id: session_id.clone(),
        agent_id: child_agent,
        llm_call_id: None,
        turn_id: turn_id.clone(),
        delta: "child-answer-secret".to_string(),
    };

    publish(&turn_scope, &topics::TOOL_PRESENTATION_STARTED, started).await;
    publish(&turn_scope, &topics::TOOL_PRESENTATION_UPDATED, updated).await;
    publish(
        &turn_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        completed,
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        child_tool,
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::LLM_RESPONSE_CHUNK,
        child_chunk,
    )
    .await;

    for _ in 0..5 {
        let event = ui
            .events
            .next()
            .await
            .expect("stream is open")
            .expect("published event is delivered");
        ui.handle_enveloped_event(event)
            .await
            .expect("event is handled");
    }

    let log = log.lock().expect("preview log");
    assert_eq!(log.presentations.len(), 3, "only root revisions reach surface");
    assert_eq!(
        log.presentations
            .iter()
            .map(|write| (
                write.execution_id.as_str(),
                write.status,
                write.revision,
                preview_message(&write.preview).map(str::to_string),
                write.result_markdown.clone(),
            ))
            .collect::<Vec<_>>(),
        vec![
            (
                "exec-root",
                ToolPresentationStatus::Running,
                0,
                Some("first preview".to_string()),
                None,
            ),
            (
                "exec-root",
                ToolPresentationStatus::Running,
                1,
                Some("second preview".to_string()),
                None,
            ),
            (
                "exec-root",
                ToolPresentationStatus::Succeeded,
                2,
                None,
                Some("**framed result**".to_string()),
            ),
        ]
    );
    assert!(log.generic_writes.is_empty());
    drop(log);
    assert!(ui
        .tool_presentations
        .contains_key(&(session_id.clone(), "exec-root".to_string())));
    assert!(!ui
        .tool_presentations
        .contains_key(&(session_id.clone(), "exec-child".to_string())));
    let summary = ui
        .tool_summaries
        .iter()
        .find(|row| row.execution_id == "exec-root")
        .expect("root summary retained");
    assert!(summary.content.is_none());
    assert!(summary.preview.is_none());
    assert!(summary.result_markdown.is_none());
}

#[tokio::test]
async fn stale_and_sealed_preview_revisions_are_ignored() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let agent_scope = session_scope.fork();
    let turn_scope = agent_scope.fork();
    let session_id = SessionId::new("stale-preview");
    let turn_id = TurnId::new("turn-1");
    let agent_id = AgentId::new("agent-1");
    let log = Arc::new(Mutex::new(PreviewLog::default()));
    let (mut ui, _state) = new_ui(
        &scope,
        &session_id,
        true,
        PreviewSurface::new(Arc::clone(&log), true),
    );
    ui.live_session_scopes.insert(
        session_id.clone(),
        LiveSessionScope::new(session_scope.id(), 0),
    );

    let started = with_preview(
        tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-stale",
            true,
            1,
            ToolPresentationStatus::Running,
        ),
        "v1",
    );
    ui.handle_event_in_scope(
        1,
        BusEvent::ToolPresentation(Arc::new(started.clone())),
        turn_scope.id(),
        turn_scope.lineage(),
    )
    .await
    .expect("start handled");

    let duplicate = with_preview(
        tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-stale",
            true,
            1,
            ToolPresentationStatus::Running,
        ),
        "duplicate",
    );
    ui.handle_event_in_scope(
        2,
        BusEvent::ToolPresentation(Arc::new(duplicate)),
        turn_scope.id(),
        turn_scope.lineage(),
    )
    .await
    .expect("duplicate revision handled");

    let v2 = with_preview(
        tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-stale",
            true,
            2,
            ToolPresentationStatus::Running,
        ),
        "v2",
    );
    ui.handle_event_in_scope(
        3,
        BusEvent::ToolPresentation(Arc::new(v2)),
        turn_scope.id(),
        turn_scope.lineage(),
    )
    .await
    .expect("v2 handled");

    let stale = with_preview(
        tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-stale",
            true,
            1,
            ToolPresentationStatus::Running,
        ),
        "old",
    );
    ui.handle_event_in_scope(
        4,
        BusEvent::ToolPresentation(Arc::new(stale)),
        turn_scope.id(),
        turn_scope.lineage(),
    )
    .await
    .expect("stale revision handled");

    let mut terminal = tool_presentation(
        &session_id,
        &agent_id,
        &turn_id,
        "exec-stale",
        true,
        3,
        ToolPresentationStatus::Succeeded,
    );
    terminal.result_markdown = Some("**done**".to_string());
    ui.handle_event_in_scope(
        5,
        BusEvent::ToolPresentation(Arc::new(terminal)),
        turn_scope.id(),
        turn_scope.lineage(),
    )
    .await
    .expect("terminal handled");

    let late = with_preview(
        tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-stale",
            true,
            4,
            ToolPresentationStatus::Running,
        ),
        "late",
    );
    ui.handle_event_in_scope(
        6,
        BusEvent::ToolPresentation(Arc::new(late)),
        turn_scope.id(),
        turn_scope.lineage(),
    )
    .await
    .expect("late revision handled");

    let log = log.lock().expect("preview log");
    assert_eq!(
        log.presentations
            .iter()
            .map(|write| (
                write.revision,
                write.status,
                preview_message(&write.preview).map(str::to_string),
                write.result_markdown.clone(),
            ))
            .collect::<Vec<_>>(),
        vec![
            (
                1,
                ToolPresentationStatus::Running,
                Some("v1".to_string()),
                None,
            ),
            (
                2,
                ToolPresentationStatus::Running,
                Some("v2".to_string()),
                None,
            ),
            (
                3,
                ToolPresentationStatus::Succeeded,
                None,
                Some("**done**".to_string()),
            ),
        ]
    );
    drop(log);
    let stored = ui
        .tool_presentations
        .get(&(session_id.clone(), "exec-stale".to_string()))
        .expect("stored row");
    assert_eq!(stored.status, ToolPresentationStatus::Succeeded);
    assert_eq!(stored.revision, 3);
    assert!(stored.preview.is_none());
    assert_eq!(stored.result_markdown.as_deref(), Some("**done**"));
    let summary = ui
        .tool_summaries
        .iter()
        .find(|row| row.execution_id == "exec-stale")
        .expect("summary");
    assert!(summary.content.is_none());
    assert!(summary.preview.is_none());
    assert!(summary.result_markdown.is_none());
}

#[tokio::test]
async fn plain_surface_skips_running_revision_updates() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let agent_scope = session_scope.fork();
    let turn_scope = agent_scope.fork();
    let session_id = SessionId::new("plain-preview");
    let turn_id = TurnId::new("turn-plain");
    let agent_id = AgentId::new("agent-1");
    let log = Arc::new(Mutex::new(PreviewLog::default()));
    let (mut ui, _state) = new_ui(
        &scope,
        &session_id,
        true,
        PreviewSurface::new(Arc::clone(&log), false),
    );
    ui.live_session_scopes.insert(
        session_id.clone(),
        LiveSessionScope::new(session_scope.id(), 0),
    );

    let started = with_preview(
        tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-plain",
            true,
            0,
            ToolPresentationStatus::Running,
        ),
        "preview one",
    );
    let update = with_preview(
        tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-plain",
            true,
            1,
            ToolPresentationStatus::Running,
        ),
        "preview two",
    );
    let mut completed = tool_presentation(
        &session_id,
        &agent_id,
        &turn_id,
        "exec-plain",
        true,
        2,
        ToolPresentationStatus::Succeeded,
    );
    completed.summary = "finished".to_string();
    ui.handle_event_in_scope(
        1,
        BusEvent::ToolPresentation(Arc::new(started)),
        turn_scope.id(),
        turn_scope.lineage(),
    )
    .await
    .expect("start handled");
    ui.handle_event_in_scope(
        2,
        BusEvent::ToolPresentation(Arc::new(update)),
        turn_scope.id(),
        turn_scope.lineage(),
    )
    .await
    .expect("running update handled");
    ui.handle_event_in_scope(
        3,
        BusEvent::ToolPresentation(Arc::new(completed)),
        turn_scope.id(),
        turn_scope.lineage(),
    )
    .await
    .expect("terminal handled");

    let log = log.lock().expect("preview log");
    assert_eq!(
        log.presentations
            .iter()
            .map(|write| (write.revision, write.status))
            .collect::<Vec<_>>(),
        vec![
            (0, ToolPresentationStatus::Running),
            (2, ToolPresentationStatus::Succeeded),
        ],
        "Plain receives one start and one terminal snapshot per execution"
    );
    assert_eq!(
        preview_message(&log.presentations[0].preview),
        Some("preview one")
    );
    assert!(log.generic_writes.is_empty());
}

#[tokio::test]
async fn parallel_executions_keep_independent_preview_state() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let agent_scope = session_scope.fork();
    let turn_scope = agent_scope.fork();
    let session_id = SessionId::new("parallel-preview");
    let turn_id = TurnId::new("turn-parallel");
    let agent_id = AgentId::new("agent-1");
    let log = Arc::new(Mutex::new(PreviewLog::default()));
    let (mut ui, _state) = new_ui(
        &scope,
        &session_id,
        true,
        PreviewSurface::new(Arc::clone(&log), true),
    );
    ui.live_session_scopes.insert(
        session_id.clone(),
        LiveSessionScope::new(session_scope.id(), 0),
    );

    let mut a = tool_presentation(
        &session_id,
        &agent_id,
        &turn_id,
        "exec-a",
        true,
        0,
        ToolPresentationStatus::Running,
    );
    a.call_id = "shared-call".to_string();
    let mut b = tool_presentation(
        &session_id,
        &agent_id,
        &turn_id,
        "exec-b",
        true,
        0,
        ToolPresentationStatus::Running,
    );
    b.call_id = "shared-call".to_string();
    send_tool(&mut ui, 1, &turn_scope, with_preview(a.clone(), "a0")).await;
    send_tool(&mut ui, 2, &turn_scope, with_preview(b.clone(), "b0")).await;
    let mut a1 = with_preview(a, "a1");
    a1.revision = 1;
    send_tool(&mut ui, 3, &turn_scope, a1).await;
    let mut b1 = with_preview(b, "b1");
    b1.revision = 1;
    send_tool(&mut ui, 4, &turn_scope, b1).await;
    let mut a_done = tool_presentation(
        &session_id,
        &agent_id,
        &turn_id,
        "exec-a",
        true,
        2,
        ToolPresentationStatus::Succeeded,
    );
    a_done.call_id = "shared-call".to_string();
    send_tool(&mut ui, 5, &turn_scope, a_done).await;
    let mut b2 = with_preview(
        tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-b",
            true,
            2,
            ToolPresentationStatus::Running,
        ),
        "b2",
    );
    b2.call_id = "shared-call".to_string();
    send_tool(&mut ui, 6, &turn_scope, b2).await;

    let log = log.lock().expect("preview log");
    assert_eq!(
        log.presentations
            .iter()
            .map(|write| (
                write.execution_id.as_str(),
                write.revision,
                preview_message(&write.preview).map(str::to_string),
            ))
            .collect::<Vec<_>>(),
        vec![
            ("exec-a", 0, Some("a0".to_string())),
            ("exec-b", 0, Some("b0".to_string())),
            ("exec-a", 1, Some("a1".to_string())),
            ("exec-b", 1, Some("b1".to_string())),
            ("exec-a", 2, None),
            ("exec-b", 2, Some("b2".to_string())),
        ]
    );
    drop(log);
    let a = ui
        .tool_presentations
        .get(&(session_id.clone(), "exec-a".to_string()))
        .expect("a stored");
    let b = ui
        .tool_presentations
        .get(&(session_id.clone(), "exec-b".to_string()))
        .expect("b stored");
    assert_eq!(a.status, ToolPresentationStatus::Succeeded);
    assert!(a.preview.is_none());
    assert_eq!(b.status, ToolPresentationStatus::Running);
    assert_eq!(
        b.preview.as_ref().map(|preview| preview.message.as_str()),
        Some("b2")
    );
}

#[tokio::test]
async fn child_previews_and_text_never_touch_root_tool_state_or_transcript() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let root_agent_scope = session_scope.fork();
    let root_turn_scope = root_agent_scope.fork();
    let child_scope = root_turn_scope.fork();
    let child_turn_scope = child_scope.fork();
    let session_id = SessionId::new("child-isolation");
    let turn_id = TurnId::new("root-turn");
    let parent = AgentId::new("root-agent");
    let child = AgentId::new("child-agent");
    let log = Arc::new(Mutex::new(PreviewLog::default()));
    let (mut ui, _state) = new_ui(
        &scope,
        &session_id,
        true,
        PreviewSurface::new(Arc::clone(&log), true),
    );
    ui.live_session_scopes.insert(
        session_id.clone(),
        LiveSessionScope::new(session_scope.id(), 0),
    );

    let mut launch = with_preview(
        tool_presentation(
            &session_id,
            &parent,
            &turn_id,
            "exec-launch",
            true,
            0,
            ToolPresentationStatus::Running,
        ),
        "root preview",
    );
    launch.mode = ToolPresentationMode::Reference;
    launch.references = vec![ToolReference::Subagent {
        child_agent_id: child.clone(),
    }];
    ui.handle_event_in_scope(
        1,
        BusEvent::ToolPresentation(Arc::new(launch)),
        root_turn_scope.id(),
        root_turn_scope.lineage(),
    )
    .await
    .expect("launch handled");
    ui.handle_event_in_scope(
        2,
        BusEvent::SubagentSpawned(Arc::new(SubagentSpawnedEvent {
            session_id: session_id.clone(),
            parent_agent_id: parent.clone(),
            child_agent_id: child.clone(),
            depth: 1,
            context_mode: rcode_protocol::ContextMode::Isolated,
            task_summary: "inspect".to_string(),
            operation_id: None,
        })),
        child_scope.id(),
        child_scope.lineage(),
    )
    .await
    .expect("spawn handled");

    let mut child_tool = with_preview(
        tool_presentation(
            &session_id,
            &child,
            &turn_id,
            "exec-child-tool",
            false,
            0,
            ToolPresentationStatus::Running,
        ),
        "child tool preview",
    );
    child_tool.parent_execution_id = Some("exec-launch".to_string());
    ui.handle_event_in_scope(
        3,
        BusEvent::ToolPresentation(Arc::new(child_tool)),
        child_turn_scope.id(),
        child_turn_scope.lineage(),
    )
    .await
    .expect("child tool handled");
    ui.handle_event_in_scope(
        4,
        BusEvent::LlmThinking(Arc::new(LlmThinkingChunkEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            delta: "child-thinking-secret".to_string(),
        })),
        child_turn_scope.id(),
        child_turn_scope.lineage(),
    )
    .await
    .expect("child thinking handled");
    ui.handle_event_in_scope(
        5,
        BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            llm_call_id: None,
            turn_id: turn_id.clone(),
            delta: "child-answer-secret".to_string(),
        })),
        child_turn_scope.id(),
        child_turn_scope.lineage(),
    )
    .await
    .expect("child answer handled");

    let log = log.lock().expect("preview log");
    assert_eq!(log.presentations.len(), 1);
    assert_eq!(log.presentations[0].execution_id, "exec-launch");
    assert_eq!(
        preview_message(&log.presentations[0].preview),
        Some("root preview")
    );
    assert!(log.generic_writes.is_empty());
    drop(log);
    let launch = ui
        .tool_presentations
        .get(&(session_id.clone(), "exec-launch".to_string()))
        .expect("launch still tracked");
    assert_eq!(launch.status, ToolPresentationStatus::Running);
    assert_eq!(
        launch.preview.as_ref().map(|preview| preview.message.as_str()),
        Some("root preview")
    );
    assert!(!ui
        .tool_presentations
        .contains_key(&(session_id.clone(), "exec-child-tool".to_string())));
}

#[tokio::test]
async fn selected_inspector_refreshes_on_owner_tool_updates_without_deducing_nested_text() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let agent_scope = session_scope.fork();
    let turn_scope = agent_scope.fork();
    let child_scope = turn_scope.fork();
    let child_turn_scope = child_scope.fork();
    let background_session_scope = scope.fork();
    let background_agent_scope = background_session_scope.fork();
    let background_turn_scope = background_agent_scope.fork();
    let background_child_scope = background_turn_scope.fork();
    let background_child_turn_scope = background_child_scope.fork();
    let session_id = SessionId::new("inspector-preview");
    let background_session_id = SessionId::new("background-preview");
    let turn_id = TurnId::new("root-turn");
    let background_turn_id = TurnId::new("background-turn");
    let root_agent = AgentId::new("root-agent");
    let selected_child = AgentId::new("selected-child");
    let other_child = AgentId::new("other-child");
    let log = Arc::new(Mutex::new(PreviewLog::default()));
    let (mut ui, _state) = new_ui(
        &scope,
        &session_id,
        true,
        PreviewSurface::new(Arc::clone(&log), true),
    );
    ui.live_session_scopes.insert(
        session_id.clone(),
        LiveSessionScope::new(session_scope.id(), 0),
    );
    ui.live_session_scopes.insert(
        background_session_id.clone(),
        LiveSessionScope::new(background_session_scope.id(), 0),
    );
    ui.subagent_focus = Some(SubagentFocusKey {
        session_id: session_id.clone(),
        scope_id: session_scope.id(),
    });
    ui.subagent_focus_generation = 1;
    ui.subagent_selection_generation = 2;
    ui.subagent_revision = 5;
    ui.subagent_inspector_open = true;
    ui.subagent_selected = Some(selected_child.clone());

    let root_tool = with_preview(
        tool_presentation(
            &session_id,
            &root_agent,
            &turn_id,
            "exec-root",
            true,
            0,
            ToolPresentationStatus::Running,
        ),
        "root preview",
    );
    ui.handle_event_in_scope(
        1,
        BusEvent::ToolPresentation(Arc::new(root_tool)),
        turn_scope.id(),
        turn_scope.lineage(),
    )
    .await
    .expect("root tool handled");
    assert_eq!(ui.subagent_revision, 5);

    let other_tool = with_preview(
        tool_presentation(
            &session_id,
            &other_child,
            &turn_id,
            "exec-other",
            false,
            0,
            ToolPresentationStatus::Running,
        ),
        "other child preview",
    );
    ui.handle_event_in_scope(
        2,
        BusEvent::ToolPresentation(Arc::new(other_tool)),
        child_turn_scope.id(),
        child_turn_scope.lineage(),
    )
    .await
    .expect("other child tool handled");
    assert_eq!(ui.subagent_revision, 5);

    let selected_tool = with_preview(
        tool_presentation(
            &session_id,
            &selected_child,
            &turn_id,
            "exec-selected",
            false,
            0,
            ToolPresentationStatus::Running,
        ),
        "selected child preview",
    );
    ui.handle_event_in_scope(
        3,
        BusEvent::ToolPresentation(Arc::new(selected_tool)),
        child_turn_scope.id(),
        child_turn_scope.lineage(),
    )
    .await
    .expect("selected child tool handled");
    assert_eq!(ui.subagent_revision, 6);
    let request = match &*ui.subagent_request.borrow() {
        SubagentHydrationCommand::Refresh(request) => request.clone(),
        _ => panic!("selected owner update requests inspector refresh"),
    };
    assert_eq!(request.revision, 6);
    assert_eq!(request.selected_child, Some(selected_child.clone()));
    assert_eq!(request.focus.session_id, session_id);
    assert_eq!(ui.subagent_selection_generation, 2);
    assert_eq!(ui.subagent_selected, Some(selected_child.clone()));
    assert!(!ui
        .tool_presentations
        .contains_key(&(session_id.clone(), "exec-selected".to_string())));

    let background_tool = with_preview(
        tool_presentation(
            &background_session_id,
            &selected_child,
            &background_turn_id,
            "exec-background",
            false,
            0,
            ToolPresentationStatus::Running,
        ),
        "background selected preview",
    );
    ui.handle_event_in_scope(
        4,
        BusEvent::ToolPresentation(Arc::new(background_tool)),
        background_child_turn_scope.id(),
        background_child_turn_scope.lineage(),
    )
    .await
    .expect("background child tool handled");
    assert_eq!(ui.subagent_revision, 6);
    assert_eq!(ui.subagent_selected, Some(selected_child));

    let log = log.lock().expect("preview log");
    assert_eq!(log.presentations.len(), 1, "child previews write no surface row");
    assert_eq!(log.presentations[0].execution_id, "exec-root");
    assert!(log.generic_writes.is_empty(), "no nested text is deduced");
}

#[tokio::test]
async fn background_preview_writes_isolate_by_session_and_plain_drops_background() {
    let scope = Scope::new_root(ConfigDocument::new());
    let focused_scope = scope.fork();
    let background_scope = scope.fork();
    let background_agent_scope = background_scope.fork();
    let background_turn_scope = background_agent_scope.fork();
    let focused_session = SessionId::new("focused-session");
    let background_session = SessionId::new("background-session");
    let turn_id = TurnId::new("background-turn");
    let agent_id = AgentId::new("background-agent");
    let log = Arc::new(Mutex::new(PreviewLog::default()));
    let (mut ui, _state) = new_ui(
        &scope,
        &focused_session,
        true,
        PreviewSurface::new(Arc::clone(&log), true),
    );
    ui.live_session_scopes.insert(
        focused_session.clone(),
        LiveSessionScope::new(focused_scope.id(), 0),
    );
    ui.live_session_scopes.insert(
        background_session.clone(),
        LiveSessionScope::new(background_scope.id(), 0),
    );
    let background_tool = with_preview(
        tool_presentation(
            &background_session,
            &agent_id,
            &turn_id,
            "exec-background",
            true,
            0,
            ToolPresentationStatus::Running,
        ),
        "background preview",
    );
    ui.handle_event_in_scope(
        1,
        BusEvent::ToolPresentation(Arc::new(background_tool.clone())),
        background_turn_scope.id(),
        background_turn_scope.lineage(),
    )
    .await
    .expect("background root tool handled");
    {
        let log = log.lock().expect("preview log");
        assert_eq!(log.presentations.len(), 1);
        assert_eq!(log.presentations[0].session_id, Some(background_session.clone()));
        assert_eq!(
            preview_message(&log.presentations[0].preview),
            Some("background preview")
        );
        assert!(log.generic_writes.is_empty());
    }
    assert!(ui
        .tool_presentations
        .contains_key(&(background_session.clone(), "exec-background".to_string())));
    assert!(ui
        .tool_summaries
        .iter()
        .all(|row| row.session_id != background_session));

    let plain_log = Arc::new(Mutex::new(PreviewLog::default()));
    let (mut plain_ui, _plain_state) = new_ui(
        &scope,
        &focused_session,
        true,
        PreviewSurface::new(Arc::clone(&plain_log), false),
    );
    plain_ui.live_session_scopes.insert(
        focused_session,
        LiveSessionScope::new(focused_scope.id(), 0),
    );
    plain_ui.live_session_scopes.insert(
        background_session,
        LiveSessionScope::new(background_scope.id(), 0),
    );
    plain_ui
        .handle_event_in_scope(
            1,
            BusEvent::ToolPresentation(Arc::new(background_tool)),
            background_turn_scope.id(),
            background_turn_scope.lineage(),
        )
        .await
        .expect("background presentation handled on plain");
    let plain_log = plain_log.lock().expect("plain preview log");
    assert!(plain_log.presentations.is_empty());
    assert!(plain_log.generic_writes.is_empty());
}

#[tokio::test]
async fn late_preview_after_session_close_is_fenced() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let agent_scope = session_scope.fork();
    let turn_scope = agent_scope.fork();
    let session_id = SessionId::new("closed-preview");
    let turn_id = TurnId::new("turn-close");
    let agent_id = AgentId::new("agent-1");
    let log = Arc::new(Mutex::new(PreviewLog::default()));
    let (mut ui, state) = new_ui(
        &scope,
        &session_id,
        true,
        PreviewSurface::new(Arc::clone(&log), true),
    );
    ui.live_session_scopes.insert(
        session_id.clone(),
        LiveSessionScope::new(session_scope.id(), 0),
    );
    let started = with_preview(
        tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-close",
            true,
            0,
            ToolPresentationStatus::Running,
        ),
        "before close",
    );
    ui.handle_event_in_scope(
        10,
        BusEvent::ToolPresentation(Arc::new(started)),
        turn_scope.id(),
        turn_scope.lineage(),
    )
    .await
    .expect("start handled");
    {
        let mut state = lock(&state);
        state.busy.insert(session_id.clone());
        state.active_turns.insert(session_id.clone(), turn_id.clone());
    }
    ui.handle_event_in_scope(
        20,
        BusEvent::SessionClosed(Arc::new(SessionClosedEvent {
            session_id: session_id.clone(),
            reason: "test close".to_string(),
            operation_id: None,
        })),
        session_scope.id(),
        session_scope.lineage(),
    )
    .await
    .expect("close handled");
    assert!(ui.tool_presentations.is_empty());
    let late = with_preview(
        tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-close",
            true,
            1,
            ToolPresentationStatus::Running,
        ),
        "after close",
    );
    ui.handle_event_in_scope(
        30,
        BusEvent::ToolPresentation(Arc::new(late)),
        turn_scope.id(),
        turn_scope.lineage(),
    )
    .await
    .expect("late preview handled");
    assert!(ui.tool_presentations.is_empty());
    let log = log.lock().expect("preview log");
    assert_eq!(log.presentations.len(), 1);
    assert_eq!(
        preview_message(&log.presentations[0].preview),
        Some("before close")
    );
}
