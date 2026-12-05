//! Interactive frontend state machine: command handling, scoped event rendering, and
//! prompt/turn synchronization.
//!
//! Spec: CLI-API-03, CLI-API-04, CLI-ACC-01..03, CLI-ACC-05..12

use crate::bus::{BusEvent, EventStreams};
use crate::checkpoint::DrainControl;
use crate::commands::{parse, Command, HELP_TEXT};
use crate::config::{CliConfig, CONFIG_NAMESPACE};
use crate::history::History;
use crate::state::{lock, new_turn_id, session_label, CliState};
use crate::surface::{InputEvent, OutputKind, Surface, UiView};
use crate::FRONTEND_SOURCE;
use rcode_core::{
    ConfigReloadOutcome, ConfigReloadStatus, ConfigReloader, ConfigSnapshot, CoreError,
    CoreResult, HookOutcome, InterruptSignalPayload, Scope, HOOK_SIGNAL_INTERRUPT,
};
use rcode_protocol::hooks;
use rcode_protocol::topics;
use rcode_protocol::{
    session_metadata_keys, CommandContext, CommandRegistry, CommandSpec, FrontendOutputDisplayEvent,
    FrontendOutputHookPayload, ModelSpec, SessionController, SessionId, TurnCompletionStatus,
    TurnSubmittedEvent,
};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

const MODEL_USAGE: &str =
    "usage: /model [<provider/model[:level]> [fallback1 ...] | fallbacks <spec1,spec2,...|clear> | reset]";

enum LineOutcome {
    Continue,
    Exit,
}

enum Step {
    Cancelled,
    IngressClosed,
    ConfigChanged(bool),
    Event(CoreResult<Option<BusEvent>>),
    Input(CoreResult<Option<InputEvent>>),
}

/// Deferred history failure so the admission permit releases before any awaited notice.
enum HistoryFailure {
    Save(PathBuf, std::io::Error),
    Load(PathBuf, std::io::Error),
}

/// Drives one interactive frontend instance over an injected or process terminal.
pub(crate) struct Ui {
    scope: Scope,
    state: Arc<Mutex<CliState>>,
    control: Arc<DrainControl>,
    surface: Box<dyn Surface>,
    events: EventStreams,
    config_rx: watch::Receiver<Arc<ConfigSnapshot>>,
    config_watch_open: bool,
    config_version: u64,
    command_specs: Vec<CommandSpec>,
    stream_open: bool,
    /// Sessions whose active turn produced assistant text (prevents duplicate fallback text).
    turn_text: HashSet<SessionId>,
    interrupt_count: u64,
}

impl Ui {
    pub(crate) fn new(
        scope: Scope,
        state: Arc<Mutex<CliState>>,
        control: Arc<DrainControl>,
        surface: Box<dyn Surface>,
        events: EventStreams,
    ) -> Self {
        let config_rx = scope.config_store().subscribe();
        let config_version = scope.config().version();
        let command_specs = scope
            .service::<CommandRegistry>()
            .map(|registry| registry.specs())
            .unwrap_or_default();
        Self {
            scope,
            state,
            control,
            surface,
            events,
            config_rx,
            config_watch_open: true,
            config_version,
            command_specs,
            stream_open: false,
            turn_text: HashSet::new(),
            interrupt_count: 0,
        }
    }

    /// Runs the renderer and input loop until `/exit`, EOF, or root cancellation
    /// (`CLI-API-01`, `CLI-ACC-01`).
    pub(crate) async fn run(mut self) -> CoreResult<()> {
        self.apply_config()?;
        self.initialize_history().await?;
        self.seed_sessions().await;
        self.sync()?;
        self.show_prompt().await?;
        let mut ingress_open = !self.control.is_latched();

        loop {
            let accepts_input = ingress_open
                && (self.focused_is_idle() || self.surface.accepts_input_while_busy());
            let step = tokio::select! {
                biased;
                _ = self.scope.cancellation().cancelled() => Step::Cancelled,
                _ = self.control.wait_latched(), if ingress_open => Step::IngressClosed,
                changed = self.config_rx.changed(), if self.config_watch_open => {
                    Step::ConfigChanged(changed.is_ok())
                }
                event = self.events.next() => Step::Event(event),
                input = self.surface.next_input(), if accepts_input => Step::Input(input),
            };
            match step {
                Step::Cancelled => break,
                Step::IngressClosed => {
                    // Checkpoint preparation sealed external input; the loop keeps rendering
                    // admitted events until the root cancellation arrives (`CLI-API-05`).
                    ingress_open = false;
                }
                Step::ConfigChanged(true) => {
                    self.apply_config()?;
                    self.apply_history_change().await?;
                    self.sync()?;
                }
                Step::ConfigChanged(false) => self.config_watch_open = false,
                Step::Event(result) => {
                    let Some(event) = result? else { break };
                    let wrote = self.handle_event(event).await?;
                    if wrote && !self.stream_open && self.focused_is_idle() {
                        self.show_prompt().await?;
                    }
                    self.sync()?;
                }
                Step::Input(result) => {
                    let Some(input) = result? else {
                        self.scope.request_shutdown();
                        break;
                    };
                    if matches!(self.handle_input(input).await?, LineOutcome::Exit) {
                        break;
                    }
                    self.sync()?;
                }
            }
        }
        self.finish_stream().await?;
        Ok(())
    }

    /// Adopts sessions that already existed before this frontend subscribed (`CLI-API-03`).
    async fn seed_sessions(&mut self) {
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            return;
        };
        match controller.list_active_sessions().await {
            Ok(sessions) => {
                let mut state = lock(&self.state);
                for meta in sessions {
                    state.upsert_session(meta);
                }
            }
            Err(error) => {
                tracing::debug!(%error, "unable to list sessions at CLI startup");
            }
        }
    }

    /// Applies the latest committed `"frontend_cli"` snapshot without restarting (`CLI-ACC-03`).
    fn apply_config(&mut self) -> CoreResult<()> {
        let snapshot = self.scope.config();
        let config = match snapshot.section::<CliConfig>(CONFIG_NAMESPACE) {
            Ok(Some(config)) => config,
            Ok(None) => CliConfig::default(),
            Err(_) => {
                tracing::warn!(
                    "invalid 'frontend_cli' configuration; keeping previous values"
                );
                return Ok(());
            }
        };
        self.config_version = snapshot.version();
        lock(&self.state).config = config;
        Ok(())
    }

    /// Loads the startup history sink before the loop (`CLI-API-04`, `CLI-ACC-11`).
    async fn initialize_history(&mut self) -> CoreResult<()> {
        let (configured, already_initialized) = {
            let state = lock(&self.state);
            (state.config.history_file.clone(), state.history_initialized)
        };
        if already_initialized {
            // A checkpoint restore already seeded the active in-memory sink; startup must not
            // re-load or replace it (`CLI-API-05`).
            return Ok(());
        }
        {
            let mut state = lock(&self.state);
            state.history_initialized = true;
            state.history_last_configured = configured.clone();
        }
        match configured {
            Some(path) => match History::load(&path) {
                Ok(history) => {
                    let mut state = lock(&self.state);
                    state.history = history;
                    state.history_path = Some(path);
                }
                Err(error) => {
                    lock(&self.state).history_path = None;
                    self.history_load_failure(&path, &error).await?;
                }
            },
            None => {
                lock(&self.state).history_path = None;
            }
        }
        Ok(())
    }

    /// Applies the effective history switch exactly once per committed path change
    /// (`CLI-API-04`). Never retries a failed path automatically.
    async fn apply_history_change(&mut self) -> CoreResult<()> {
        let (initialized, configured, last_configured) = {
            let state = lock(&self.state);
            (
                state.history_initialized,
                state.config.history_file.clone(),
                state.history_last_configured.clone(),
            )
        };
        if !initialized || configured == last_configured {
            return Ok(());
        }
        // StopIngress suspends new config-driven switches; an already-admitted switch may
        // finish and is joined by `DrainProducers` (`CLI-API-05`).
        let Some(permit) = self.control.try_admit() else {
            return Ok(());
        };

        // Record the observed change before any I/O so duplicate watch/reload notifications
        // cannot repeat the switch.
        lock(&self.state).history_last_configured = configured.clone();

        let mut failure = None;
        let outgoing = lock(&self.state).history_path.clone();
        if let Some(old_path) = outgoing {
            // The mutex guard is scoped to the synchronous atomic save; no guard is held
            // across an await point.
            let saved = {
                let state = lock(&self.state);
                state.history.save(&old_path)
            };
            if let Err(error) = saved {
                lock(&self.state).history_path = None;
                failure = Some(HistoryFailure::Save(old_path, error));
            }
        }

        if failure.is_none() {
            match configured {
                Some(new_path) => match History::load(&new_path) {
                    Ok(history) => {
                        let mut state = lock(&self.state);
                        state.history = history;
                        state.history_path = Some(new_path);
                    }
                    Err(error) => {
                        // The outgoing save has completed; keep its contents in memory, leave
                        // the incoming destination untouched, and disable persistence.
                        lock(&self.state).history_path = None;
                        failure = Some(HistoryFailure::Load(new_path, error));
                    }
                },
                None => {
                    lock(&self.state).history_path = None;
                }
            }
        }
        drop(permit);
        self.report_history_failure(failure).await
    }

    /// The single explicit `/reload` recovery load, never automatic (`CLI-API-04`,
    /// `CLI-ACC-06`, `CLI-ACC-11`).
    async fn retry_history_after_reload(&mut self) -> CoreResult<()> {
        let configured = lock(&self.state).config.history_file.clone();
        let Some(path) = configured else {
            return Ok(());
        };
        let active = lock(&self.state).history_path.is_some();
        if active {
            return Ok(());
        }
        let Some(permit) = self.control.try_admit() else {
            return Ok(());
        };
        let failure = match History::load(&path) {
            Ok(history) => {
                let mut state = lock(&self.state);
                state.history = history;
                state.history_path = Some(path);
                None
            }
            Err(error) => Some(HistoryFailure::Load(path, error)),
        };
        drop(permit);
        self.report_history_failure(failure).await
    }

    async fn report_history_failure(
        &mut self,
        failure: Option<HistoryFailure>,
    ) -> CoreResult<()> {
        match failure {
            Some(HistoryFailure::Save(path, error)) => {
                self.history_save_failure(&path, &error).await?;
            }
            Some(HistoryFailure::Load(path, error)) => {
                self.history_load_failure(&path, &error).await?;
            }
            None => {}
        }
        Ok(())
    }

    async fn history_load_failure(
        &mut self,
        path: &Path,
        error: &std::io::Error,
    ) -> CoreResult<()> {
        self.notice(&format!(
            "history file '{}' could not be loaded: {error}; history persistence disabled",
            path.display()
        ))
        .await?;
        Ok(())
    }

    async fn history_save_failure(
        &mut self,
        path: &Path,
        error: &std::io::Error,
    ) -> CoreResult<()> {
        self.notice(&format!(
            "history file '{}' could not be saved: {error}; history persistence disabled",
            path.display()
        ))
        .await?;
        Ok(())
    }

    fn sync(&mut self) -> CoreResult<()> {
        let state = lock(&self.state);
        let view = UiView {
            config: &state.config,
            config_version: self.config_version,
            command_specs: &self.command_specs,
            sessions: &state.sessions,
            history: state.history.entries(),
            focused: state.focused.as_ref(),
            active_turns: &state.active_turns,
            busy: &state.busy,
        };
        self.surface.sync(&view)
    }

    fn focused_is_idle(&self) -> bool {
        let state = lock(&self.state);
        match state.focused.as_ref() {
            Some(session_id) => {
                !state.active_turns.contains_key(session_id)
                    && !state.busy.contains(session_id)
            }
            None => true,
        }
    }

    fn is_focused(&self, session_id: &SessionId) -> bool {
        lock(&self.state).focused.as_ref() == Some(session_id)
    }

    fn show_tool_output(&self) -> bool {
        lock(&self.state).config.show_tool_output
    }

    fn show_subagent_tree(&self) -> bool {
        lock(&self.state).config.show_subagent_tree
    }

    async fn show_prompt(&mut self) -> CoreResult<()> {
        self.finish_stream().await?;
        let prompt = lock(&self.state).config.prompt.clone();
        self.surface.show_prompt(&prompt).await
    }

    async fn finish_stream(&mut self) -> CoreResult<bool> {
        if !self.stream_open {
            return Ok(false);
        }
        self.stream_open = false;
        self.surface.finish_stream().await?;
        Ok(true)
    }

    async fn write_line(&mut self, kind: OutputKind, text: &str) -> CoreResult<()> {
        self.render_event_content(kind, None, text.to_string(), false)
            .await?;
        Ok(())
    }

    async fn notice(&mut self, text: &str) -> CoreResult<bool> {
        self.write_line(OutputKind::Notice, text).await?;
        Ok(true)
    }

    /// Invokes `frontend.on_output_display` before user-visible event output (`CLI-API-03`).
    async fn render_event_content(
        &mut self,
        kind: OutputKind,
        session_id: Option<SessionId>,
        content: String,
        is_stream_chunk: bool,
    ) -> CoreResult<bool> {
        self.render_content(kind, session_id, content, is_stream_chunk, true)
            .await
    }

    /// Shared renderer; `publish` is false when mirroring another producer's display event so
    /// the frontend does not re-broadcast content it merely consumed (`CLI-API-01`).
    async fn render_content(
        &mut self,
        kind: OutputKind,
        session_id: Option<SessionId>,
        content: String,
        is_stream_chunk: bool,
        publish: bool,
    ) -> CoreResult<bool> {
        if content.is_empty() {
            return Ok(false);
        }
        let mut closed_stream = false;
        if !is_stream_chunk {
            closed_stream = self.finish_stream().await?;
        }
        let mut payload = FrontendOutputHookPayload { session_id, content, is_stream_chunk };
        if let Err(error) = self
            .scope
            .hooks()
            .trigger(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, &self.scope, &mut payload)
            .await
        {
            tracing::warn!(%error, "frontend.on_output_display hook failed");
        }
        if payload.content.is_empty() {
            return Ok(closed_stream);
        }
        let FrontendOutputHookPayload { session_id, content, is_stream_chunk } = payload;
        let ends_with_newline = content.ends_with('\n');
        self.surface.write(kind, &content, is_stream_chunk).await?;
        if publish && !is_stream_chunk {
            publish_display(&self.scope, session_id, content, false).await;
        }
        if is_stream_chunk {
            self.stream_open = !ends_with_newline;
        }
        Ok(true)
    }

    async fn handle_event(&mut self, event: BusEvent) -> CoreResult<bool> {
        match event {
            BusEvent::SessionCreated(payload) => {
                let meta = payload.meta.clone();
                let session_id = meta.session_id.clone();
                let title = meta.title.clone();
                let is_new = lock(&self.state).upsert_session(meta);
                if !is_new {
                    return Ok(false);
                }
                let text = match title {
                    Some(title) if !title.is_empty() => {
                        format!("session {} created ({title})", session_id.0)
                    }
                    _ => format!("session {} created", session_id.0),
                };
                self.notice(&text).await
            }
            BusEvent::SessionClosed(payload) => {
                let session_id = payload.session_id.clone();
                let (known, was_focused) = {
                    let mut state = lock(&self.state);
                    let was_focused = state.focused.as_ref() == Some(&session_id);
                    let known = state.remove_session(&session_id);
                    (known, was_focused)
                };
                if !known {
                    return Ok(false);
                }
                self.turn_text.remove(&session_id);
                if was_focused {
                    self.finish_stream().await?;
                }
                let text = format!("session {} closed ({})", session_id.0, payload.reason);
                self.notice(&text).await?;
                Ok(true)
            }
            BusEvent::SessionMetadataUpdated(meta) => {
                // Spec: CLI-API-03
                lock(&self.state).upsert_session(meta);
                Ok(false)
            }
            BusEvent::TurnStarted(payload) => {
                lock(&self.state).busy.insert(payload.session_id.clone());
                Ok(false)
            }
            BusEvent::TurnCompleted(payload) => {
                let session_id = payload.session_id.clone();
                let focused = {
                    let mut state = lock(&self.state);
                    state.busy.remove(&session_id);
                    if state.active_turns.get(&session_id) == Some(&payload.turn_id) {
                        state.active_turns.remove(&session_id);
                    }
                    state.focused.as_ref() == Some(&session_id)
                };
                let had_text = self.turn_text.remove(&session_id);
                if !focused {
                    return Ok(false);
                }
                self.finish_stream().await?;
                match payload.status {
                    TurnCompletionStatus::Completed => {
                        if !had_text {
                            if let Some(content) = payload
                                .final_content
                                .as_ref()
                                .filter(|content| !content.is_empty())
                            {
                                self.render_event_content(
                                    OutputKind::Content,
                                    Some(session_id.clone()),
                                    content.clone(),
                                    false,
                                )
                                .await?;
                            }
                        }
                    }
                    TurnCompletionStatus::Failed => {
                        let detail = payload.error.as_deref().unwrap_or("unknown error");
                        self.render_event_content(
                            OutputKind::Error,
                            Some(session_id.clone()),
                            format!("turn failed: {detail}"),
                            false,
                        )
                        .await?;
                    }
                    TurnCompletionStatus::Cancelled => {
                        self.render_event_content(
                            OutputKind::Notice,
                            Some(session_id.clone()),
                            "turn cancelled.".to_string(),
                            false,
                        )
                        .await?;
                    }
                    TurnCompletionStatus::MaxIterationsReached => {
                        self.render_event_content(
                            OutputKind::Notice,
                            Some(session_id.clone()),
                            "turn stopped after reaching the iteration limit.".to_string(),
                            false,
                        )
                        .await?;
                    }
                    TurnCompletionStatus::ShortCircuited => {
                        self.render_event_content(
                            OutputKind::Notice,
                            Some(session_id.clone()),
                            "turn short-circuited.".to_string(),
                            false,
                        )
                        .await?;
                    }
                }
                // Signal the run loop to restore the prompt once the focused session is idle
                // (CLI-ACC-02).
                Ok(true)
            }
            BusEvent::LlmChunk(payload) => {
                if !self.is_focused(&payload.session_id) {
                    return Ok(false);
                }
                let wrote = self
                    .render_event_content(
                        OutputKind::Content,
                        Some(payload.session_id.clone()),
                        payload.delta.clone(),
                        true,
                    )
                    .await?;
                if wrote {
                    self.turn_text.insert(payload.session_id.clone());
                }
                Ok(wrote)
            }
            BusEvent::LlmCompleted(payload) => {
                if !self.is_focused(&payload.session_id) {
                    return Ok(false);
                }
                let mut wrote = self.finish_stream().await?;
                if !self.turn_text.contains(&payload.session_id)
                    && !payload.message.content.is_empty()
                {
                    wrote |= self
                        .render_event_content(
                            OutputKind::Content,
                            Some(payload.session_id.clone()),
                            payload.message.content.clone(),
                            false,
                        )
                        .await?;
                    if wrote {
                        self.turn_text.insert(payload.session_id.clone());
                    }
                }
                Ok(wrote)
            }
            BusEvent::LlmError(payload) => {
                if !self.is_focused(&payload.session_id) {
                    return Ok(false);
                }
                let text = if payload.retryable {
                    format!("llm error: {} (retryable)", payload.message)
                } else {
                    format!("llm error: {}", payload.message)
                };
                self.render_event_content(
                    OutputKind::Error,
                    Some(payload.session_id.clone()),
                    text,
                    false,
                )
                .await
            }
            BusEvent::ToolStarted(payload) => {
                if !self.is_focused(&payload.session_id) || !self.show_tool_output() {
                    return Ok(false);
                }
                self.render_event_content(
                    OutputKind::Content,
                    Some(payload.session_id.clone()),
                    format!("[tool] {} started", payload.call.name),
                    false,
                )
                .await
            }
            BusEvent::ToolOutput(payload) => {
                if !self.is_focused(&payload.session_id) || !self.show_tool_output() {
                    return Ok(false);
                }
                self.render_event_content(
                    OutputKind::Content,
                    Some(payload.session_id.clone()),
                    payload.chunk.clone(),
                    true,
                )
                .await
            }
            BusEvent::ToolCompleted(payload) => {
                if !self.is_focused(&payload.session_id) {
                    return Ok(false);
                }
                let show = self.show_tool_output();
                if !show && !payload.result.is_error {
                    return Ok(false);
                }
                let name = payload.result.name.clone();
                let (kind, text) = if payload.result.is_error {
                    let snippet = truncate_chars(&payload.result.output, 200);
                    let text = if show && !snippet.is_empty() {
                        format!("[tool] {name} error: {snippet}")
                    } else {
                        format!("[tool] {name} error")
                    };
                    (OutputKind::Error, text)
                } else {
                    (
                        OutputKind::Content,
                        format!("[tool] {name} ok ({} ms)", payload.duration_ms),
                    )
                };
                self.render_event_content(
                    kind,
                    Some(payload.session_id.clone()),
                    text,
                    false,
                )
                .await
            }
            BusEvent::SubagentSpawned(payload) => {
                if !self.is_focused(&payload.session_id) || !self.show_subagent_tree() {
                    return Ok(false);
                }
                let indent =
                    "  ".repeat(usize::try_from(payload.depth).unwrap_or(8).min(8));
                self.render_event_content(
                    OutputKind::Content,
                    Some(payload.session_id.clone()),
                    format!(
                        "{indent}[subagent] {} spawned: {}",
                        payload.child_agent_id.0, payload.task_summary
                    ),
                    false,
                )
                .await
            }
            BusEvent::SubagentCompleted(payload) => {
                if !self.is_focused(&payload.session_id) || !self.show_subagent_tree() {
                    return Ok(false);
                }
                self.render_event_content(
                    OutputKind::Content,
                    Some(payload.session_id.clone()),
                    format!(
                        "[subagent] {} {:?}",
                        payload.child_agent_id.0, payload.status
                    ),
                    false,
                )
                .await
            }
            BusEvent::OutputDisplay(payload, source) => {
                if source == FRONTEND_SOURCE {
                    return Ok(false);
                }
                let applies = match payload.session_id.as_ref() {
                    Some(session_id) => self.is_focused(session_id),
                    None => true,
                };
                if !applies {
                    return Ok(false);
                }
                let content = payload.content.clone();
                let is_stream_chunk = payload.is_stream_chunk;
                let session_id = payload.session_id.clone();
                self.render_content(
                    OutputKind::Content,
                    session_id,
                    content,
                    is_stream_chunk,
                    false,
                )
                .await
            }
            BusEvent::ConfigReloaded(payload) => {
                self.apply_config()?;
                self.apply_history_change().await?;
                self.notice(&format!(
                    "config reloaded: v{} -> v{}",
                    payload.previous_version, payload.new_version
                ))
                .await
            }
            BusEvent::ConfigReloadFailed(payload) => {
                // A rejected candidate leaves the effective snapshot unchanged; never retry
                // history persistence from an automatic event.
                self.apply_config()?;
                self.notice(&format!("config reload failed: {}", payload.reason))
                    .await
            }
        }
    }

    async fn handle_input(&mut self, input: InputEvent) -> CoreResult<LineOutcome> {
        match input {
            InputEvent::Line(line) => self.handle_line(&line).await,
            InputEvent::Quit => {
                self.scope.request_shutdown();
                Ok(LineOutcome::Exit)
            }
            InputEvent::NextSession => {
                self.focus_next_session().await?;
                Ok(LineOutcome::Continue)
            }
            InputEvent::Interrupt => self.handle_interrupt().await,
        }
    }

    /// Cooperative two-tier interrupt: cancel the focused turn or fall through to shutdown
    /// (`CORE-API-08`, `CLI-ACC-01`).
    async fn handle_interrupt(&mut self) -> CoreResult<LineOutcome> {
        self.interrupt_count = self.interrupt_count.saturating_add(1);
        let mut payload = InterruptSignalPayload {
            count: self.interrupt_count,
            handled_by: None,
        };
        let outcome = self
            .scope
            .hooks()
            .trigger(&HOOK_SIGNAL_INTERRUPT, &self.scope, &mut payload)
            .await?;
        if outcome == HookOutcome::Continue {
            self.scope.request_shutdown();
            return Ok(LineOutcome::Exit);
        }
        self.notice("cancelling active turn...").await?;
        Ok(LineOutcome::Continue)
    }

    async fn focus_next_session(&mut self) -> CoreResult<()> {
        let next = {
            let state = lock(&self.state);
            if state.sessions.is_empty() {
                None
            } else {
                let len = state.sessions.len();
                let index = state
                    .focused
                    .as_ref()
                    .and_then(|focused| {
                        state
                            .sessions
                            .iter()
                            .position(|meta| &meta.session_id == focused)
                    })
                    .map_or(0, |index| (index + 1) % len);
                Some(state.sessions[index].session_id.clone())
            }
        };
        match next {
            Some(session_id) => {
                self.finish_stream().await?;
                lock(&self.state).focused = Some(session_id.clone());
                self.notice(&format!("focused session {}", session_id.0))
                    .await?;
            }
            None => {
                self.notice("no active sessions.").await?;
            }
        }
        if self.focused_is_idle() {
            self.show_prompt().await?;
        }
        Ok(())
    }

    async fn handle_line(&mut self, line: &str) -> CoreResult<LineOutcome> {
        let trimmed = line.trim();
        if !trimmed.is_empty() {
            // History recording is external ingress: it is admitted before `StopIngress` and
            // joined by `DrainProducers`, never started afterwards (`CLI-API-05`).
            if let Some(_permit) = self.control.try_admit() {
                lock(&self.state).history.push(trimmed);
            }
        }
        if trimmed.is_empty() {
            if self.focused_is_idle() {
                self.show_prompt().await?;
            }
            return Ok(LineOutcome::Continue);
        }

        let command = parse(trimmed);
        if !self.focused_is_idle() && matches!(&command, Command::Prompt(_)) {
            self.notice("a turn is already running; wait for it to finish")
                .await?;
            return Ok(LineOutcome::Continue);
        }
        if !matches!(
            &command,
            Command::Config
                | Command::Switch(_)
                | Command::Exit
                | Command::Prompt(_)
                | Command::Empty
        ) {
            if let Some(registry) = self.scope.service::<CommandRegistry>() {
                let context = CommandContext {
                    session_id: lock(&self.state).focused.clone(),
                    ..CommandContext::default()
                };
                match registry.execute(&self.scope, &context, trimmed).await {
                    Ok(output) => {
                        self.notice(&output.content).await?;
                    }
                    Err(error) => {
                        self.notice(&error.to_string()).await?;
                    }
                }
                self.finish_command().await?;
                return Ok(LineOutcome::Continue);
            }
        }

        match command {
            Command::Help => {
                self.notice(HELP_TEXT).await?;
                self.finish_command().await?;
            }
            Command::Config => self.show_config().await?,
            Command::Reload => self.reload_config().await?,
            Command::New(title) => self.create_session(title).await?,
            Command::Sessions => self.list_sessions().await?,
            Command::Switch(session_id) => self.switch_session(session_id).await?,
            Command::Close(session_id) => self.close_session(session_id).await?,
            Command::Model(arguments) => self.update_model(arguments).await?,
            Command::Exit => {
                self.scope.request_shutdown();
                return Ok(LineOutcome::Exit);
            }
            Command::Prompt(input) => self.submit_prompt(input).await?,
            Command::Empty => {
                if self.focused_is_idle() {
                    self.show_prompt().await?;
                }
            }
            Command::Unknown(name) => {
                self.notice(&format!("unknown command: {name} (try /help)"))
                    .await?;
                self.finish_command().await?;
            }
        }
        Ok(LineOutcome::Continue)
    }

    async fn finish_command(&mut self) -> CoreResult<()> {
        self.sync()?;
        if self.focused_is_idle() {
            self.show_prompt().await?;
        }
        Ok(())
    }

    async fn submit_prompt(&mut self, input: String) -> CoreResult<()> {
        if self.control.is_latched() {
            self.finish_command().await?;
            return Ok(());
        }
        let Some(session_id) = self.ensure_focused_session().await? else {
            self.finish_command().await?;
            return Ok(());
        };
        // `StopIngress` latches new submissions; a submission admitted before the latch holds
        // this permit until the publication future settles (`CLI-API-05`).
        let Some(permit) = self.control.try_admit() else {
            self.finish_command().await?;
            return Ok(());
        };
        let turn_id = new_turn_id();
        lock(&self.state)
            .active_turns
            .insert(session_id.clone(), turn_id.clone());
        let payload = TurnSubmittedEvent {
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            input,
            source_frontend: FRONTEND_SOURCE.to_string(),
        };
        #[cfg(test)]
        self.control.wait_publish_gate().await;
        let published = self
            .scope
            .event_bus()
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                &self.scope,
                FRONTEND_SOURCE,
                None,
                payload,
            )
            .await;
        drop(permit);
        match published {
            Ok(_) => self.sync(),
            Err(error) => {
                lock(&self.state).active_turns.remove(&session_id);
                self.notice(&format!("failed to submit turn: {error}"))
                    .await?;
                self.finish_command().await
            }
        }
    }

    async fn ensure_focused_session(&mut self) -> CoreResult<Option<SessionId>> {
        let focused = { lock(&self.state).focused.clone() };
        if let Some(session_id) = focused {
            return Ok(Some(session_id));
        }
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            self.notice("no active session; use /new").await?;
            return Ok(None);
        };
        match controller
            .create_session(None, Vec::new(), BTreeMap::new())
            .await
        {
            Ok(meta) => {
                let session_id = meta.session_id.clone();
                lock(&self.state).upsert_session(meta);
                self.notice(&format!("created session {}", session_id.0))
                    .await?;
                Ok(Some(session_id))
            }
            Err(error) => {
                self.notice(&format!("failed to create session: {error}"))
                    .await?;
                Ok(None)
            }
        }
    }

    async fn show_config(&mut self) -> CoreResult<()> {
        let rendered = {
            let state = lock(&self.state);
            serde_json::to_string_pretty(&state.config).map_err(|error| {
                CoreError::Config(format!(
                    "unable to render frontend_cli configuration: {error}"
                ))
            })?
        };
        self.notice(&format!("config v{}\n{rendered}", self.config_version))
            .await?;
        self.finish_command().await
    }

    async fn reload_config(&mut self) -> CoreResult<()> {
        match self.scope.service::<dyn ConfigReloader>() {
            Some(reloader) => {
                if self.control.is_latched() {
                    self.finish_command().await?;
                    return Ok(());
                }
                // `StopIngress` latches new external commands; an admitted `/reload` keeps
                // its permit until `reload_now` settles (`CLI-API-05`).
                let Some(permit) = self.control.try_admit() else {
                    self.finish_command().await?;
                    return Ok(());
                };
                let reloaded = reloader.reload_now().await;
                drop(permit);
                match reloaded {
                    Ok(outcome) => {
                        // Apply effective changes before reporting and before the single
                        // explicit recovery load (`CLI-API-04`, `CLI-ACC-10`).
                        self.apply_config()?;
                        self.apply_history_change().await?;
                        self.notice(&format_reload_outcome(&outcome)).await?;
                    }
                    Err(error) => {
                        // A failed reload may still be preceded by an effective config change;
                        // apply it, then perform the same explicit history recovery.
                        self.apply_config()?;
                        self.apply_history_change().await?;
                        self.notice(&format!("config reload failed: {error}"))
                            .await?;
                    }
                }
            }
            None => {
                self.apply_config()?;
                self.apply_history_change().await?;
                self.notice("config reloader unavailable").await?;
            }
        }
        self.retry_history_after_reload().await?;
        self.finish_command().await
    }

    async fn create_session(&mut self, title: Option<String>) -> CoreResult<()> {
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            self.notice("session controller unavailable").await?;
            self.finish_command().await?;
            return Ok(());
        };
        match controller
            .create_session(title, Vec::new(), BTreeMap::new())
            .await
        {
            Ok(meta) => {
                let session_id = meta.session_id.clone();
                let label = session_label(&meta);
                self.finish_stream().await?;
                {
                    let mut state = lock(&self.state);
                    state.upsert_session(meta);
                    state.focused = Some(session_id);
                }
                self.notice(&format!("created session {label}")).await?;
            }
            Err(error) => {
                self.notice(&format!("failed to create session: {error}"))
                    .await?;
            }
        }
        self.finish_command().await
    }

    async fn list_sessions(&mut self) -> CoreResult<()> {
        if let Some(controller) = self.scope.service::<dyn SessionController>() {
            match controller.list_active_sessions().await {
                Ok(sessions) => {
                    let mut state = lock(&self.state);
                    for meta in sessions {
                        state.upsert_session(meta);
                    }
                }
                Err(error) => {
                    self.notice(&format!("failed to list sessions: {error}"))
                        .await?;
                }
            }
        }
        let rendered = {
            let state = lock(&self.state);
            if state.sessions.is_empty() {
                None
            } else {
                let mut text = String::from("sessions:");
                for meta in &state.sessions {
                    let marker = if state.focused.as_ref() == Some(&meta.session_id) {
                        '*'
                    } else {
                        ' '
                    };
                    text.push('\n');
                    text.push_str(&format!("{marker} {}", session_label(meta)));
                }
                Some(text)
            }
        };
        match rendered {
            Some(text) => {
                self.notice(&text).await?;
            }
            None => {
                self.notice("no active sessions.").await?;
            }
        }
        self.finish_command().await
    }

    async fn switch_session(&mut self, session_id: Option<String>) -> CoreResult<()> {
        let Some(session_id) = session_id else {
            self.notice("usage: /switch <session-id>").await?;
            self.finish_command().await?;
            return Ok(());
        };
        let target = SessionId::new(session_id.clone());
        if !self.is_known_session(&target) {
            if let Some(controller) = self.scope.service::<dyn SessionController>() {
                if let Ok(sessions) = controller.list_active_sessions().await {
                    let mut state = lock(&self.state);
                    for meta in sessions {
                        state.upsert_session(meta);
                    }
                }
            }
        }
        if self.is_known_session(&target) {
            self.finish_stream().await?;
            lock(&self.state).focused = Some(target);
            self.notice(&format!("focused session {session_id}"))
                .await?;
        } else {
            self.notice(&format!("unknown session: {session_id} (use /sessions)"))
                .await?;
        }
        self.finish_command().await
    }

    fn is_known_session(&self, session_id: &SessionId) -> bool {
        lock(&self.state)
            .sessions
            .iter()
            .any(|meta| &meta.session_id == session_id)
    }

    // Spec: CLI-API-06
    async fn update_model(&mut self, arguments: Option<String>) -> CoreResult<()> {
        let session = {
            let state = lock(&self.state);
            state
                .focused
                .as_ref()
                .and_then(|focused| {
                    state
                        .sessions
                        .iter()
                        .find(|session| &session.session_id == focused)
                })
                .cloned()
        };
        let Some(session) = session else {
            self.notice("no session is focused").await?;
            self.finish_command().await?;
            return Ok(());
        };

        let mut parts = arguments.as_deref().unwrap_or_default().split_whitespace();
        let Some(first) = parts.next() else {
            let model = session.metadata.get(session_metadata_keys::MODEL);
            let fallbacks = session.metadata.get(session_metadata_keys::MODEL_FALLBACKS);
            let text = match (model, fallbacks) {
                (None, None) => format!(
                    "session {} inherits global agent_runtime defaults\n{MODEL_USAGE}",
                    session.session_id.0
                ),
                (model, fallbacks) => format!(
                    "session {} model override: {}\nsession {} model_fallbacks override: {}\n{MODEL_USAGE}",
                    session.session_id.0,
                    model.map_or("inherited from global agent_runtime defaults", String::as_str),
                    session.session_id.0,
                    fallbacks.map_or("inherited from global agent_runtime defaults", String::as_str),
                ),
            };
            self.notice(&text).await?;
            self.finish_command().await?;
            return Ok(());
        };

        let mut metadata = session.metadata.clone();
        let confirmation = match first {
            "reset" => {
                if parts.next().is_some() {
                    self.notice(MODEL_USAGE).await?;
                    self.finish_command().await?;
                    return Ok(());
                }
                metadata.remove(session_metadata_keys::MODEL);
                metadata.remove(session_metadata_keys::MODEL_FALLBACKS);
                format!(
                    "reset model overrides for session {}; inheriting global agent_runtime defaults",
                    session.session_id.0
                )
            }
            "fallbacks" => {
                let Some(raw_fallbacks) = parts.next() else {
                    self.notice(MODEL_USAGE).await?;
                    self.finish_command().await?;
                    return Ok(());
                };
                if parts.next().is_some() {
                    self.notice(MODEL_USAGE).await?;
                    self.finish_command().await?;
                    return Ok(());
                }
                if raw_fallbacks == "clear" {
                    metadata.remove(session_metadata_keys::MODEL_FALLBACKS);
                    format!("cleared model fallbacks for session {}", session.session_id.0)
                } else {
                    let fallback_specs = match ModelSpec::parse_list(raw_fallbacks) {
                        Ok(specs) => specs,
                        Err(error) => {
                            self.notice(&format!("invalid model specification: {error}"))
                                .await?;
                            self.finish_command().await?;
                            return Ok(());
                        }
                    };
                    metadata.insert(
                        session_metadata_keys::MODEL_FALLBACKS.to_string(),
                        ModelSpec::format_list(&fallback_specs),
                    );
                    format!("updated model fallbacks for session {}", session.session_id.0)
                }
            }
            primary_raw => {
                let primary = match ModelSpec::parse(primary_raw) {
                    Ok(spec) => spec,
                    Err(error) => {
                        self.notice(&format!("invalid model specification: {error}"))
                            .await?;
                        self.finish_command().await?;
                        return Ok(());
                    }
                };
                let mut fallback_specs = Vec::new();
                for raw_fallback in parts {
                    match ModelSpec::parse(raw_fallback) {
                        Ok(spec) => fallback_specs.push(spec),
                        Err(error) => {
                            self.notice(&format!("invalid model specification: {error}"))
                                .await?;
                            self.finish_command().await?;
                            return Ok(());
                        }
                    }
                }
                metadata.insert(session_metadata_keys::MODEL.to_string(), primary.to_string());
                if fallback_specs.is_empty() {
                    metadata.remove(session_metadata_keys::MODEL_FALLBACKS);
                } else {
                    metadata.insert(
                        session_metadata_keys::MODEL_FALLBACKS.to_string(),
                        ModelSpec::format_list(&fallback_specs),
                    );
                }
                format!("updated model configuration for session {}", session.session_id.0)
            }
        };

        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            self.notice("session controller unavailable").await?;
            self.finish_command().await?;
            return Ok(());
        };
        match controller
            .update_session_metadata(&session.session_id, metadata)
            .await
        {
            Ok(meta) => {
                lock(&self.state).upsert_session(meta);
                self.notice(&confirmation).await?;
            }
            Err(error) => {
                self.notice(&format!(
                    "failed to update model for session {}: {error}",
                    session.session_id.0
                ))
                .await?;
            }
        }
        self.finish_command().await
    }

    async fn close_session(&mut self, session_id: Option<String>) -> CoreResult<()> {
        let focused = { lock(&self.state).focused.clone() };
        let target = match session_id {
            Some(session_id) => SessionId::new(session_id),
            None => match focused {
                Some(focused) => focused,
                None => {
                    self.notice("no active session to close").await?;
                    self.finish_command().await?;
                    return Ok(());
                }
            },
        };
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            self.notice("session controller unavailable").await?;
            self.finish_command().await?;
            return Ok(());
        };
        match controller
            .close_session(&target, "closed from frontend_cli".to_string())
            .await
        {
            Ok(()) => {
                self.finish_stream().await?;
                self.turn_text.remove(&target);
                lock(&self.state).remove_session(&target);
                self.notice(&format!("closed session {}", target.0))
                    .await?;
            }
            Err(error) => {
                self.notice(&format!(
                    "failed to close session {}: {error}",
                    target.0
                ))
                .await?;
            }
        }
        self.finish_command().await
    }
}

/// Formats an explicit `/reload` outcome without configuration values or history contents
/// (`CLI-ACC-10`).
fn format_reload_outcome(outcome: &ConfigReloadOutcome) -> String {
    let status = match outcome.status {
        ConfigReloadStatus::Applied => "Applied",
        ConfigReloadStatus::Partial => "Partial",
        ConfigReloadStatus::Unchanged => "Unchanged",
    };
    let mut text = format!("config reloaded: {status} (version {})", outcome.version);
    if !outcome.pending_paths.is_empty() {
        text.push_str("; pending restart-required paths: ");
        for (path_index, path) in outcome.pending_paths.iter().enumerate() {
            if path_index > 0 {
                text.push_str(", ");
            }
            for (segment_index, segment) in path.segments().iter().enumerate() {
                if segment_index > 0 {
                    text.push('.');
                }
                text.push_str(segment.as_str());
            }
        }
    }
    text
}

/// Publishes completed user-visible output so observers mirror the terminal (`CLI-API-01`).
///
/// Takes `&Scope` rather than `&Ui` so the extension `run` future remains `Send` without
/// requiring the injected `Surface`/terminal writers to be `Sync` (`CTR-INV-07`).
async fn publish_display(
    scope: &Scope,
    session_id: Option<SessionId>,
    content: String,
    is_stream_chunk: bool,
) {
    let payload = FrontendOutputDisplayEvent {
        session_id,
        content,
        is_stream_chunk,
    };
    if let Err(error) = scope
        .event_bus()
        .publish(
            &topics::FRONTEND_OUTPUT_DISPLAY,
            scope,
            FRONTEND_SOURCE,
            None,
            payload,
        )
        .await
    {
        tracing::warn!(
            topic = "frontend.output.display",
            %error,
            "failed to publish CLI output"
        );
    }
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    let mut characters = text.chars();
    let mut truncated = String::new();
    for _ in 0..max_chars {
        match characters.next() {
            Some(character) => truncated.push(character),
            None => return truncated,
        }
    }
    if characters.next().is_some() {
        truncated.push('…');
    }
    truncated
}

#[cfg(test)]
mod checkpoint_tests {
    use super::*;
    use rcode_core::{ConfigDocument, ScopeFilter};
    use std::time::Duration;
    use tokio::sync::Notify;

    const WAIT: Duration = Duration::from_secs(5);

    struct SilentSurface;

    #[async_trait::async_trait]
    impl Surface for SilentSurface {
        fn accepts_input_while_busy(&self) -> bool {
            true
        }

        async fn write(
            &mut self,
            _kind: OutputKind,
            _content: &str,
            _stream_chunk: bool,
        ) -> CoreResult<()> {
            Ok(())
        }

        async fn finish_stream(&mut self) -> CoreResult<()> {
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

    #[tokio::test]
    async fn stop_ingress_returns_before_gated_submission_and_drain_producers_joins_it() {
        let scope = Scope::new_root(ConfigDocument::new());
        let control = Arc::new(DrainControl::new());
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(SessionId::new("s-1"));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut submitted = scope
            .event_bus()
            .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
            .expect("submission subscription");

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        control.install_publish_gate(Arc::clone(&entered), Arc::clone(&release));

        let mut ui = Ui::new(
            scope.clone(),
            Arc::clone(&state),
            Arc::clone(&control),
            Box::new(SilentSurface),
            events,
        );
        let submission =
            tokio::spawn(async move { ui.submit_prompt("hello".to_string()).await });
        tokio::time::timeout(WAIT, entered.notified())
            .await
            .expect("admitted publication entered its gate");

        control.stop_ingress();
        assert!(!scope.cancellation().is_cancelled());

        let mut drain = Box::pin(control.drain_producers());
        for _ in 0..3 {
            tokio::select! {
                biased;
                _ = drain.as_mut() => {
                    panic!("DrainProducers completed before the publication released")
                }
                _ = tokio::task::yield_now() => {}
            }
        }

        release.notify_one();
        tokio::time::timeout(WAIT, drain)
            .await
            .expect("DrainProducers joins the admitted publication");
        tokio::time::timeout(WAIT, submission)
            .await
            .expect("submission future completes")
            .expect("submission task joins")
            .expect("submission succeeds");

        let envelope = tokio::time::timeout(WAIT, submitted.recv())
            .await
            .expect("submission event is delivered")
            .expect("submission stream stays open");
        assert_eq!(envelope.payload.input, "hello");
        assert_eq!(lock(&state).active_turns.len(), 1);
        assert!(!scope.cancellation().is_cancelled());
    }
}
