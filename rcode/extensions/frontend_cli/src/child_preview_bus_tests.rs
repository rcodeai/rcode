//! Regression through the real event multiplexer into the TUI child preview projection
//! (`CLI-API-10`).

use super::*;
use crate::surface::ChildPreviewFragment;
use rcode_core::{ConfigDocument, EventTopic};
use rcode_protocol::{
    LlmResponseChunkEvent, LlmThinkingChunkEvent, SubagentSpawnedEvent, ToolPresentation,
    ToolPresentationMode, ToolPresentationStatus, ToolReference, TurnId,
};

#[derive(Default)]
struct PreviewLog {
    fragments: Vec<(SessionId, String, AgentId, String)>,
    clears: Vec<(SessionId, String, AgentId)>,
    generic_writes: Vec<String>,
}

struct PreviewSurface {
    log: Arc<Mutex<PreviewLog>>,
}

#[async_trait::async_trait]
impl Surface for PreviewSurface {
    fn accepts_input_while_busy(&self) -> bool {
        true
    }

    fn isolates_session_transcripts(&self) -> bool {
        true
    }

    fn supports_status_bar(&self) -> bool {
        true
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
        _session_id: Option<&SessionId>,
        _presentation: &ToolPresentation,
        _show_tool_output: bool,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn write_child_preview(
        &mut self,
        session_id: &SessionId,
        execution_id: &str,
        child_agent_id: &AgentId,
        fragment: ChildPreviewFragment<'_>,
    ) -> CoreResult<()> {
        let (kind, text) = match fragment {
            ChildPreviewFragment::Thinking(text) => ("thinking", text),
            ChildPreviewFragment::Answer(text) => ("answer", text),
            ChildPreviewFragment::Tool(text) => ("tool", text),
        };
        self.log.lock().expect("preview log").fragments.push((
            session_id.clone(),
            execution_id.to_string(),
            child_agent_id.clone(),
            format!("{kind}:{text}"),
        ));
        Ok(())
    }

    async fn clear_child_preview(
        &mut self,
        session_id: &SessionId,
        execution_id: &str,
        child_agent_id: &AgentId,
    ) -> CoreResult<()> {
        self.log.lock().expect("preview log").clears.push((
            session_id.clone(),
            execution_id.to_string(),
            child_agent_id.clone(),
        ));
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
        .publish(topic, scope, "bus-preview-test", None, payload)
        .await
        .expect("event publishes");
}

fn launch_presentation(
    session_id: &SessionId,
    parent: &AgentId,
    child: &AgentId,
    turn_id: &TurnId,
) -> ToolPresentation {
    ToolPresentation {
        session_id: session_id.clone(),
        agent_id: parent.clone(),
        turn_id: turn_id.clone(),
        execution_id: "exec-launch".to_string(),
        call_id: "call-launch".to_string(),
        name: "launch_subagent".to_string(),
        title: "Launch".to_string(),
        summary: String::new(),
        is_root: true,
        truncated: false,
        revision: 1,
        mode: ToolPresentationMode::Reference,
        status: ToolPresentationStatus::Running,
        references: vec![ToolReference::Subagent {
            child_agent_id: child.clone(),
        }],
        parent_execution_id: None,
        content: None,
        duration_ms: None,
        turn_interval: None,
    }
}

fn child_tool_presentation(
    session_id: &SessionId,
    child: &AgentId,
    turn_id: &TurnId,
    execution_id: &str,
    name: &str,
    revision: u64,
) -> ToolPresentation {
    ToolPresentation {
        session_id: session_id.clone(),
        agent_id: child.clone(),
        turn_id: turn_id.clone(),
        execution_id: execution_id.to_string(),
        call_id: format!("call-{execution_id}"),
        name: name.to_string(),
        title: name.to_string(),
        summary: String::new(),
        is_root: false,
        truncated: false,
        revision,
        mode: ToolPresentationMode::Inline,
        status: ToolPresentationStatus::Running,
        references: Vec::new(),
        parent_execution_id: None,
        content: None,
        duration_ms: None,
        turn_interval: None,
    }
}

#[tokio::test]
async fn child_tool_name_projects_while_launch_is_running_through_real_bus() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let root_agent_scope = session_scope.fork();
    let root_turn_scope = root_agent_scope.fork();
    let child_scope = root_turn_scope.fork();
    let child_turn_scope = child_scope.fork();
    let session_id = SessionId::new("preview-bus");
    let turn_id = TurnId::new("root-turn");
    let parent = AgentId::new("root-agent");
    let child = AgentId::new("child-agent");
    let log = Arc::new(Mutex::new(PreviewLog::default()));
    let state = Arc::new(Mutex::new(CliState::default()));
    lock(&state).focused = Some(session_id.clone());
    let mut ui = Ui::new(
        scope.clone(),
        state,
        Arc::new(DrainControl::new()),
        Box::new(PreviewSurface {
            log: Arc::clone(&log),
        }),
        EventStreams::subscribe(&scope).expect("event subscriptions"),
        Arc::new(ConfigResolutionContext::new(None)),
    );
    ui.live_session_scopes.insert(
        session_id.clone(),
        LiveSessionScope::new(session_scope.id(), 0),
    );

    publish(
        &root_turn_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        launch_presentation(&session_id, &parent, &child, &turn_id),
    )
    .await;
    publish(
        &child_scope,
        &topics::AGENT_SUBAGENT_SPAWNED,
        SubagentSpawnedEvent {
            session_id: session_id.clone(),
            parent_agent_id: parent.clone(),
            child_agent_id: child.clone(),
            depth: 1,
            context_mode: rcode_protocol::ContextMode::Isolated,
            task_summary: "preview child".to_string(),
            operation_id: None,
        },
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::LLM_THINKING_CHUNK,
        LlmThinkingChunkEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            delta: "plan".to_string(),
        },
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::LLM_RESPONSE_CHUNK,
        LlmResponseChunkEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            llm_call_id: None,
            turn_id: turn_id.clone(),
            delta: "hello".to_string(),
        },
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        ToolPresentation {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            execution_id: "exec-child-tool".to_string(),
            call_id: "call-child-tool".to_string(),
            name: "read_file".to_string(),
            title: "read_file".to_string(),
            summary: String::new(),
            is_root: false,
            truncated: false,
            revision: 0,
            mode: ToolPresentationMode::Inline,
            status: ToolPresentationStatus::Running,
            references: Vec::new(),
            parent_execution_id: None,
            content: None,
            duration_ms: None,
            turn_interval: None,
        },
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

    let launch = ui
        .tool_presentations
        .get(&(session_id.clone(), "exec-launch".to_string()))
        .expect("launch presentation is tracked");
    assert_eq!(launch.status, ToolPresentationStatus::Running);
    let record = ui
        .child_previews
        .get(&(session_id.clone(), child.clone()))
        .expect("child preview is tracked");
    assert_eq!(record.execution_id, "exec-launch");
    {
        let log = log.lock().expect("preview log");
        assert_eq!(
            log.fragments,
            vec![
                (
                    session_id.clone(),
                    "exec-launch".to_string(),
                    child.clone(),
                    "thinking:plan".to_string(),
                ),
                (
                    session_id.clone(),
                    "exec-launch".to_string(),
                    child.clone(),
                    "answer:hello".to_string(),
                ),
                (
                    session_id.clone(),
                    "exec-launch".to_string(),
                    child.clone(),
                    "tool:read_file".to_string(),
                ),
            ]
        );
        assert!(log.clears.is_empty());
        assert!(log.generic_writes.is_empty());
    }
}

#[tokio::test]
async fn child_preview_repeated_same_name_tool_after_thinking_and_answer_is_projected() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let root_agent_scope = session_scope.fork();
    let root_turn_scope = root_agent_scope.fork();
    let child_scope = root_turn_scope.fork();
    let child_turn_scope = child_scope.fork();
    let session_id = SessionId::new("preview-repeated-tool");
    let turn_id = TurnId::new("root-turn");
    let parent = AgentId::new("root-agent");
    let child = AgentId::new("child-agent");
    let log = Arc::new(Mutex::new(PreviewLog::default()));
    let state = Arc::new(Mutex::new(CliState::default()));
    lock(&state).focused = Some(session_id.clone());
    let mut ui = Ui::new(
        scope.clone(),
        state,
        Arc::new(DrainControl::new()),
        Box::new(PreviewSurface {
            log: Arc::clone(&log),
        }),
        EventStreams::subscribe(&scope).expect("event subscriptions"),
        Arc::new(ConfigResolutionContext::new(None)),
    );
    ui.live_session_scopes.insert(
        session_id.clone(),
        LiveSessionScope::new(session_scope.id(), 0),
    );

    publish(
        &root_turn_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        launch_presentation(&session_id, &parent, &child, &turn_id),
    )
    .await;
    publish(
        &child_scope,
        &topics::AGENT_SUBAGENT_SPAWNED,
        SubagentSpawnedEvent {
            session_id: session_id.clone(),
            parent_agent_id: parent.clone(),
            child_agent_id: child.clone(),
            depth: 1,
            context_mode: rcode_protocol::ContextMode::Isolated,
            task_summary: "preview child".to_string(),
            operation_id: None,
        },
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-a", "read_file", 0),
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::LLM_THINKING_CHUNK,
        LlmThinkingChunkEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            delta: "plan".to_string(),
        },
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-b", "read_file", 0),
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::LLM_RESPONSE_CHUNK,
        LlmResponseChunkEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            llm_call_id: None,
            turn_id: turn_id.clone(),
            delta: "hello".to_string(),
        },
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-c", "read_file", 0),
    )
    .await;

    for _ in 0..7 {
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
    assert_eq!(
        log.fragments
            .iter()
            .map(|(_, _, _, fragment)| fragment.as_str())
            .collect::<Vec<_>>(),
        vec![
            "tool:read_file",
            "thinking:plan",
            "tool:read_file",
            "answer:hello",
            "tool:read_file",
        ]
    );
    assert!(log
        .fragments
        .iter()
        .all(|(session, execution, agent, _)| {
            session == &session_id && execution == "exec-launch" && agent == &child
        }));
    assert!(log.clears.is_empty());
    assert!(log.generic_writes.is_empty());
}

#[tokio::test]
async fn old_child_tool_presentation_update_cannot_steal_latest_activity() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let root_agent_scope = session_scope.fork();
    let root_turn_scope = root_agent_scope.fork();
    let child_scope = root_turn_scope.fork();
    let child_turn_scope = child_scope.fork();
    let session_id = SessionId::new("preview-stale-tool");
    let turn_id = TurnId::new("root-turn");
    let parent = AgentId::new("root-agent");
    let child = AgentId::new("child-agent");
    let log = Arc::new(Mutex::new(PreviewLog::default()));
    let state = Arc::new(Mutex::new(CliState::default()));
    lock(&state).focused = Some(session_id.clone());
    let mut ui = Ui::new(
        scope.clone(),
        state,
        Arc::new(DrainControl::new()),
        Box::new(PreviewSurface {
            log: Arc::clone(&log),
        }),
        EventStreams::subscribe(&scope).expect("event subscriptions"),
        Arc::new(ConfigResolutionContext::new(None)),
    );
    ui.live_session_scopes.insert(
        session_id.clone(),
        LiveSessionScope::new(session_scope.id(), 0),
    );

    publish(
        &root_turn_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        launch_presentation(&session_id, &parent, &child, &turn_id),
    )
    .await;
    publish(
        &child_scope,
        &topics::AGENT_SUBAGENT_SPAWNED,
        SubagentSpawnedEvent {
            session_id: session_id.clone(),
            parent_agent_id: parent.clone(),
            child_agent_id: child.clone(),
            depth: 1,
            context_mode: rcode_protocol::ContextMode::Isolated,
            task_summary: "preview child".to_string(),
            operation_id: None,
        },
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-a", "read_file", 0),
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-a", "read_file", 1),
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-b", "grep", 0),
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-a", "read_file", 2),
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::LLM_THINKING_CHUNK,
        LlmThinkingChunkEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            turn_id: turn_id.clone(),
            delta: "latest thought".to_string(),
        },
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-b", "grep", 1),
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::LLM_RESPONSE_CHUNK,
        LlmResponseChunkEvent {
            session_id: session_id.clone(),
            agent_id: child.clone(),
            llm_call_id: None,
            turn_id: turn_id.clone(),
            delta: "latest answer".to_string(),
        },
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-a", "read_file", 3),
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-b", "grep", 2),
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-c", "read_file", 0),
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-d", "read_file", 0),
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-a", "read_file", 4),
    )
    .await;
    publish(
        &child_turn_scope,
        &topics::TOOL_PRESENTATION_UPDATED,
        child_tool_presentation(&session_id, &child, &turn_id, "exec-tool-c", "read_file", 1),
    )
    .await;

    for _ in 0..15 {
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
    assert_eq!(
        log.fragments
            .iter()
            .map(|(_, _, _, fragment)| fragment.as_str())
            .collect::<Vec<_>>(),
        vec![
            "tool:read_file",
            "tool:grep",
            "thinking:latest thought",
            "answer:latest answer",
            "tool:read_file",
            "tool:read_file",
        ]
    );
    assert!(log
        .fragments
        .iter()
        .all(|(session, execution, agent, _)| {
            session == &session_id && execution == "exec-launch" && agent == &child
        }));
    assert!(log.clears.is_empty());
    assert!(log.generic_writes.is_empty());
}
