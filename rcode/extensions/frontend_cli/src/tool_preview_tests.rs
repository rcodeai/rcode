//! Tool preview transport, isolation, and inspector-refresh behavior (`CLI-API-10`).

use super::*;
use rcode_core::{ConfigDocument, EventTopic};
use rcode_protocol::{
    keys, AgentContextState, ContextMode, LlmResponseChunkEvent, LlmThinkingChunkEvent,
    SessionClosedEvent, SubagentSpawnedEvent, ToolPresentation, ToolPresentationMode,
    ToolPresentationStatus, ToolPreview, ToolPreviewKind, ToolReference, TurnId,
};

#[derive(Clone)]
struct PresentationWrite {
    session_id: Option<SessionId>,
    execution_id: String,
    status: ToolPresentationStatus,
    revision: u64,
    preview: Option<ToolPreview>,
    result_segments: Vec<rcode_protocol::ToolResultSegment>,
    summary: String,
    mode: ToolPresentationMode,
    duration_ms: Option<u64>,
    references_len: usize,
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
                result_segments: presentation.result_segments.clone(),
                summary: presentation.summary.clone(),
                mode: presentation.mode,
                duration_ms: presentation.duration_ms,
                references_len: presentation.references.len(),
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

async fn deliver<T: Send + Sync + 'static>(
    ui: &mut Ui,
    scope: &Scope,
    topic: &EventTopic<T>,
    payload: T,
) -> bool {
    publish(scope, topic, payload).await;
    let event = ui
        .events
        .next()
        .await
        .expect("stream is open")
        .expect("published event is delivered");
    ui.handle_enveloped_event(event)
        .await
        .expect("event is handled")
}

fn install_agent_context(
    scope: &Scope,
    session_id: &SessionId,
    agent_id: &AgentId,
    parent_agent_id: Option<AgentId>,
    depth: u32,
) {
    scope.set_local(
        &keys::AGENT_CONTEXT,
        AgentContextState {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            parent_agent_id,
            depth,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        },
    );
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
        name: "read".to_string(),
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
        result_segments: Vec::new(),
        result_header_suffix: None,
        target: None,
        hook_rewritten: false,
        consumed_report_execution_ids: Vec::new(),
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

async fn send_tool(ui: &mut Ui, scope: &Scope, presentation: ToolPresentation) -> bool {
    deliver(
        ui,
        scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        presentation,
    )
    .await
}

#[tokio::test]
async fn real_bus_delivers_root_preview_revisions_and_ignores_child_previews() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let root_agent_scope = session_scope.fork();
    let session_id = SessionId::new("preview-bus");
    let root_agent = root_agent_id(&session_id);
    install_agent_context(&root_agent_scope, &session_id, &root_agent, None, 0);
    let turn_scope = root_agent_scope.fork();
    let root_iteration_scope = turn_scope.fork().fork();
    let child_scope = turn_scope.fork();
    let child_agent = AgentId::new("child-agent");
    install_agent_context(
        &child_scope,
        &session_id,
        &child_agent,
        Some(root_agent.clone()),
        1,
    );
    let child_iteration_scope = child_scope.fork().fork();
    let turn_id = TurnId::new("root-turn");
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
    completed.summary = "root summary".to_string();
    completed.result_segments = vec![rcode_protocol::ToolResultSegment {
        format: rcode_protocol::TextFormat::Markdown,
        text: "**framed result**".to_string(),
        max_lines: None,
    }];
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
    let child_forged_root = with_preview(
        tool_presentation(
            &session_id,
            &root_agent,
            &turn_id,
            "exec-child-forged-root",
            true,
            0,
            ToolPresentationStatus::Running,
        ),
        "child forged root preview",
    );
    let child_chunk = LlmResponseChunkEvent {
        session_id: session_id.clone(),
        agent_id: child_agent,
        llm_call_id: None,
        turn_id: turn_id.clone(),
        delta: "child-answer-secret".to_string(),
    };

    publish(
        &root_iteration_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        started,
    )
    .await;
    publish(
        &root_iteration_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        updated,
    )
    .await;
    publish(
        &root_iteration_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        completed,
    )
    .await;
    publish(
        &child_iteration_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        child_tool,
    )
    .await;
    publish(
        &child_iteration_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        child_forged_root,
    )
    .await;
    publish(
        &child_iteration_scope,
        &topics::LLM_RESPONSE_CHUNK,
        child_chunk,
    )
    .await;

    for _ in 0..6 {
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
                write.result_segments.first().map(|s| s.text.clone()),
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
    assert!(!ui.tool_presentations.contains_key(&(
        session_id.clone(),
        "exec-child-forged-root".to_string()
    )));
    let summary = ui
        .tool_summaries
        .iter()
        .find(|row| row.execution_id == "exec-root")
        .expect("root summary retained");
    assert_eq!(summary.summary, "root summary");
    assert!(summary.content.is_none());
    assert!(summary.preview.is_none());
    assert!(summary.result_segments.is_empty());
}

#[tokio::test]
async fn stale_and_sealed_preview_revisions_are_ignored() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let agent_scope = session_scope.fork();
    let turn_scope = agent_scope.fork();
    let session_id = SessionId::new("stale-preview");
    let turn_id = TurnId::new("turn-1");
    let agent_id = root_agent_id(&session_id);
    install_agent_context(&agent_scope, &session_id, &agent_id, None, 0);
    let iteration_scope = turn_scope.fork().fork();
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
    send_tool(&mut ui, &iteration_scope, started.clone()).await;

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
    send_tool(&mut ui, &iteration_scope, duplicate).await;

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
    send_tool(&mut ui, &iteration_scope, v2).await;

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
    send_tool(&mut ui, &iteration_scope, stale).await;

    let mut terminal = tool_presentation(
        &session_id,
        &agent_id,
        &turn_id,
        "exec-stale",
        true,
        3,
        ToolPresentationStatus::Succeeded,
    );
    terminal.result_segments = vec![rcode_protocol::ToolResultSegment {
        format: rcode_protocol::TextFormat::Markdown,
        text: "**done**".to_string(),
        max_lines: None,
    }];
    deliver(
        &mut ui,
        &iteration_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        terminal,
    )
    .await;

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
    send_tool(&mut ui, &iteration_scope, late).await;

    let log = log.lock().expect("preview log");
    assert_eq!(
        log.presentations
            .iter()
            .map(|write| (
                write.revision,
                write.status,
                preview_message(&write.preview).map(str::to_string),
                write.result_segments.first().map(|s| s.text.clone()),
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
    assert_eq!(
        stored.result_segments.first().map(|s| s.text.as_str()),
        Some("**done**")
    );
    let summary = ui
        .tool_summaries
        .iter()
        .find(|row| row.execution_id == "exec-stale")
        .expect("summary");
    assert!(summary.content.is_none());
    assert!(summary.preview.is_none());
    assert!(summary.result_segments.is_empty());
}

#[tokio::test]
async fn plain_surface_skips_running_revision_updates() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let agent_scope = session_scope.fork();
    let turn_scope = agent_scope.fork();
    let session_id = SessionId::new("plain-preview");
    let turn_id = TurnId::new("turn-plain");
    let agent_id = root_agent_id(&session_id);
    install_agent_context(&agent_scope, &session_id, &agent_id, None, 0);
    let iteration_scope = turn_scope.fork().fork();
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
    deliver(
        &mut ui,
        &iteration_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        started,
    )
    .await;
    deliver(
        &mut ui,
        &iteration_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        update,
    )
    .await;
    deliver(
        &mut ui,
        &iteration_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        completed,
    )
    .await;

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
async fn failed_reference_captured_owner_terminal_without_start_writes_tui_once() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let agent_scope = session_scope.fork();
    let turn_scope = agent_scope.fork();
    let iteration_scope = turn_scope.fork();
    let session_id = SessionId::new("failed-reference-tui");
    let turn_id = TurnId::new("turn-failed-ref");
    let agent_id = root_agent_id(&session_id);
    install_agent_context(&agent_scope, &session_id, &agent_id, None, 0);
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
    let reason = "subagent is not registered";
    let mut failed = tool_presentation(
        &session_id,
        &agent_id,
        &turn_id,
        "exec-failed-ref",
        true,
        1,
        ToolPresentationStatus::Failed,
    );
    failed.mode = ToolPresentationMode::Reference;
    failed.title = "Resume subagent".to_string();
    failed.name = "resume_subagent".to_string();
    failed.summary = reason.to_string();
    failed.duration_ms = Some(34);
    failed.content = None;
    failed.references.clear();

    deliver(
        &mut ui,
        &iteration_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        failed.clone(),
    )
    .await;
    {
        let log = log.lock().expect("preview log");
        assert_eq!(log.presentations.len(), 1, "terminal without start writes once");
        let write = &log.presentations[0];
        assert_eq!(write.status, ToolPresentationStatus::Failed);
        assert_eq!(write.revision, 1);
        assert_eq!(write.mode, ToolPresentationMode::Reference);
        assert_eq!(write.summary, reason);
        assert_eq!(write.duration_ms, Some(34));
        assert_eq!(write.references_len, 0);
    }

    let mut duplicate = failed.clone();
    duplicate.revision = 2;
    deliver(
        &mut ui,
        &iteration_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        duplicate,
    )
    .await;
    let mut late_start = failed;
    late_start.status = ToolPresentationStatus::Running;
    late_start.revision = 0;
    deliver(
        &mut ui,
        &iteration_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        late_start,
    )
    .await;
    assert_eq!(
        log.lock().expect("preview log").presentations.len(),
        1,
        "duplicate terminal and late start never render another row"
    );
}

#[tokio::test]
async fn parallel_executions_keep_independent_preview_state() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let agent_scope = session_scope.fork();
    let turn_scope = agent_scope.fork();
    let session_id = SessionId::new("parallel-preview");
    let turn_id = TurnId::new("turn-parallel");
    let agent_id = root_agent_id(&session_id);
    install_agent_context(&agent_scope, &session_id, &agent_id, None, 0);
    let iteration_scope = turn_scope.fork().fork();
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
    send_tool(&mut ui, &iteration_scope, with_preview(a.clone(), "a0")).await;
    send_tool(&mut ui, &iteration_scope, with_preview(b.clone(), "b0")).await;
    let mut a1 = with_preview(a, "a1");
    a1.revision = 1;
    send_tool(&mut ui, &iteration_scope, a1).await;
    let mut b1 = with_preview(b, "b1");
    b1.revision = 1;
    send_tool(&mut ui, &iteration_scope, b1).await;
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
    send_tool(&mut ui, &iteration_scope, a_done).await;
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
    send_tool(&mut ui, &iteration_scope, b2).await;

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
    let session_id = SessionId::new("child-isolation");
    let turn_id = TurnId::new("root-turn");
    let parent = root_agent_id(&session_id);
    install_agent_context(&root_agent_scope, &session_id, &parent, None, 0);
    let root_iteration_scope = root_turn_scope.fork().fork();
    let child = AgentId::new("child-agent");
    install_agent_context(
        &child_scope,
        &session_id,
        &child,
        Some(parent.clone()),
        1,
    );
    let child_turn_scope = child_scope.fork().fork();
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
    deliver(
        &mut ui,
        &root_iteration_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        launch,
    )
    .await;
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
    assert!(!send_tool(&mut ui, &child_turn_scope, child_tool).await);
    assert!(
        !deliver(
            &mut ui,
            &child_turn_scope,
            &topics::LLM_THINKING_CHUNK,
            LlmThinkingChunkEvent {
                session_id: session_id.clone(),
                agent_id: child.clone(),
                turn_id: turn_id.clone(),
                delta: "child-thinking-secret".to_string(),
            },
        )
        .await
    );
    assert!(
        !deliver(
            &mut ui,
            &child_turn_scope,
            &topics::LLM_RESPONSE_CHUNK,
            LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: child.clone(),
                llm_call_id: None,
                turn_id: turn_id.clone(),
                delta: "child-answer-secret".to_string(),
            },
        )
        .await
    );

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
    let background_session_scope = scope.fork();
    let background_agent_scope = background_session_scope.fork();
    let background_turn_scope = background_agent_scope.fork();
    let session_id = SessionId::new("inspector-preview");
    let background_session_id = SessionId::new("background-preview");
    let turn_id = TurnId::new("root-turn");
    let background_turn_id = TurnId::new("background-turn");
    let root_agent = root_agent_id(&session_id);
    let background_root_agent = root_agent_id(&background_session_id);
    install_agent_context(&agent_scope, &session_id, &root_agent, None, 0);
    install_agent_context(
        &background_agent_scope,
        &background_session_id,
        &background_root_agent,
        None,
        0,
    );
    let root_iteration_scope = turn_scope.fork().fork();
    let selected_child = AgentId::new("selected-child");
    let other_child = AgentId::new("other-child");
    let other_child_scope = turn_scope.fork();
    install_agent_context(
        &other_child_scope,
        &session_id,
        &other_child,
        Some(root_agent.clone()),
        1,
    );
    let other_child_iteration_scope = other_child_scope.fork().fork();
    let selected_child_scope = turn_scope.fork();
    install_agent_context(
        &selected_child_scope,
        &session_id,
        &selected_child,
        Some(root_agent.clone()),
        1,
    );
    let selected_child_iteration_scope = selected_child_scope.fork().fork();
    let background_child_scope = background_turn_scope.fork();
    install_agent_context(
        &background_child_scope,
        &background_session_id,
        &selected_child,
        Some(background_root_agent),
        1,
    );
    let background_child_iteration_scope = background_child_scope.fork().fork();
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
    deliver(
        &mut ui,
        &root_iteration_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        root_tool,
    )
    .await;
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
    assert!(!send_tool(&mut ui, &other_child_iteration_scope, other_tool).await);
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
    assert!(!send_tool(&mut ui, &selected_child_iteration_scope, selected_tool).await);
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
    assert!(
        !send_tool(&mut ui, &background_child_iteration_scope, background_tool).await
    );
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
    let focused_session = SessionId::new("focused-session");
    let background_session = SessionId::new("background-session");
    let turn_id = TurnId::new("background-turn");
    let agent_id = root_agent_id(&background_session);
    install_agent_context(
        &background_agent_scope,
        &background_session,
        &agent_id,
        None,
        0,
    );
    let background_turn_scope = background_agent_scope.fork();
    let background_iteration_scope = background_turn_scope.fork().fork();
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
    deliver(
        &mut ui,
        &background_iteration_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        background_tool.clone(),
    )
    .await;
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
    deliver(
        &mut plain_ui,
        &background_iteration_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        background_tool,
    )
    .await;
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
    let agent_id = root_agent_id(&session_id);
    install_agent_context(&agent_scope, &session_id, &agent_id, None, 0);
    let iteration_scope = turn_scope.fork().fork();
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
    deliver(
        &mut ui,
        &iteration_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        started,
    )
    .await;
    {
        let mut state = lock(&state);
        state.busy.insert(session_id.clone());
        state.active_turns.insert(session_id.clone(), turn_id.clone());
    }
    deliver(
        &mut ui,
        &session_scope,
        &topics::SESSION_CLOSED,
        SessionClosedEvent {
            session_id: session_id.clone(),
            reason: "test close".to_string(),
            operation_id: None,
        },
    )
    .await;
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
    deliver(
        &mut ui,
        &iteration_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        late,
    )
    .await;
    assert!(ui.tool_presentations.is_empty());
    let log = log.lock().expect("preview log");
    assert_eq!(log.presentations.len(), 1);
    assert_eq!(
        preview_message(&log.presentations[0].preview),
        Some("before close")
    );
}

#[tokio::test]
async fn child_forged_root_presentation_is_rejected_by_captured_owner() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let session_id = SessionId::new("forged-root-preview");
    let turn_id = TurnId::new("root-turn");
    let root_agent = root_agent_id(&session_id);
    let spoof_scope = session_scope.fork();
    let child_agent = AgentId::new("child-agent");
    install_agent_context(
        &spoof_scope,
        &session_id,
        &child_agent,
        Some(root_agent.clone()),
        1,
    );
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

    let mut started = with_preview(
        tool_presentation(
            &session_id,
            &root_agent,
            &turn_id,
            "exec-child-forged-root",
            true,
            0,
            ToolPresentationStatus::Running,
        ),
        "forged preview",
    );
    started.summary = "forged summary".to_string();
    assert!(
        !deliver(
            &mut ui,
            &spoof_scope,
            &topics::TOOL_PRESENTATION_STARTED,
            started,
        )
        .await
    );
    let mut completed = tool_presentation(
        &session_id,
        &root_agent,
        &turn_id,
        "exec-child-forged-root",
        true,
        1,
        ToolPresentationStatus::Succeeded,
    );
    completed.summary = "forged completion".to_string();
    assert!(
        !deliver(
            &mut ui,
            &spoof_scope,
            &topics::TOOL_PRESENTATION_COMPLETED,
            completed,
        )
        .await
    );

    assert!(log.lock().expect("preview log").presentations.is_empty());
    assert!(ui.tool_presentations.is_empty());
    assert!(ui.tool_summaries.is_empty());
}
