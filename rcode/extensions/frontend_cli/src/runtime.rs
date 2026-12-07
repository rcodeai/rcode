//! Interactive frontend state machine: command handling, scoped event rendering, and
//! prompt/turn synchronization.
//!
//! Spec: CLI-API-03, CLI-API-04, CLI-ACC-01..03, CLI-ACC-05..12

use crate::bus::{BusEvent, EventStreams};
use crate::checkpoint::DrainControl;
use crate::commands::{parse, Command, HELP_TEXT};
use crate::config::{read_section, CliConfig, CONFIG_NAMESPACE};
use crate::history::History;
use crate::state::{lock, new_turn_id, session_label, CliState};
use crate::surface::{InputEvent, OutputKind, Surface, UiView};
use crate::FRONTEND_SOURCE;
use rcode_core::{
    ConfigReloadOutcome, ConfigReloadStatus, ConfigReloader, ConfigResolutionContext,
    ConfigSnapshot, CoreError, CoreResult, HookOutcome, InterruptSignalPayload, Scope,
    HOOK_SIGNAL_INTERRUPT,
};
use rcode_protocol::hooks;
#[cfg(feature = "tui")]
use rcode_protocol::StatusBarRegistry;
use rcode_protocol::topics;
use rcode_protocol::{
    session_metadata_keys, AgentId, CommandContext, CommandRegistry, CommandSpec,
    FrontendOutputDisplayEvent, FrontendOutputHookPayload, ModelSpec, SessionController, SessionId,
    SessionStore, TurnCompletionStatus, TurnId, TurnSubmittedEvent,
};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

const MODEL_USAGE: &str =
    "usage: /model [<provider/model[:level]> [fallback1 ...] | fallbacks <spec1,spec2,...|clear> | reset]";

#[cfg(feature = "tui")]
const THINKING_USAGE: &str = "usage: /thinking [on|off]";

/// Identity of answer bookkeeping: session, agent, and turn. A turn may issue several provider
/// calls (the tool loop), which are separated at completion boundaries; subagents run under
/// their own agent and turn IDs.
type AnswerKey = (SessionId, AgentId, TurnId);

fn answer_key(session_id: &SessionId, agent_id: &AgentId, turn_id: &TurnId) -> AnswerKey {
    (session_id.clone(), agent_id.clone(), turn_id.clone())
}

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
    resolution: Arc<ConfigResolutionContext>,
    surface: Box<dyn Surface>,
    events: EventStreams,
    config_rx: watch::Receiver<Arc<ConfigSnapshot>>,
    config_watch_open: bool,
    config_version: u64,
    #[cfg(feature = "tui")]
    parsed_config_snapshot: Arc<ConfigSnapshot>,
    command_specs: Vec<CommandSpec>,
    open_streams: HashSet<Option<SessionId>>,
    stored_only_sessions: HashSet<SessionId>,
    seeded_history: HashSet<SessionId>,
    /// Calls whose answer text was already rendered as stream chunks; cleared when that call's
    /// completion is handled so only the same call is deduplicated.
    streamed_answers: HashSet<AnswerKey>,
    /// Turns whose latest completed model response text was rendered; drives the turn-level
    /// `final_content` fallback only when no final response text reached the transcript.
    rendered_answers: HashSet<AnswerKey>,
    /// Temporary TUI-local `/thinking` choice; `None` follows the effective configuration.
    #[cfg(feature = "tui")]
    thinking_override: Option<bool>,
    interrupt_count: u64,
}

impl Ui {
    pub(crate) fn new(
        scope: Scope,
        state: Arc<Mutex<CliState>>,
        control: Arc<DrainControl>,
        surface: Box<dyn Surface>,
        events: EventStreams,
        resolution: Arc<ConfigResolutionContext>,
    ) -> Self {
        let config_rx = scope.config_store().subscribe();
        let config_snapshot = scope.config();
        let config_version = config_snapshot.version();
        let command_specs = scope
            .service::<CommandRegistry>()
            .map(|registry| registry.specs())
            .unwrap_or_default();
        Self {
            scope,
            state,
            control,
            resolution,
            surface,
            events,
            config_rx,
            config_watch_open: true,
            config_version,
            #[cfg(feature = "tui")]
            parsed_config_snapshot: config_snapshot,
            command_specs,
            open_streams: HashSet::new(),
            stored_only_sessions: HashSet::new(),
            seeded_history: HashSet::new(),
            streamed_answers: HashSet::new(),
            rendered_answers: HashSet::new(),
            #[cfg(feature = "tui")]
            thinking_override: None,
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
                    if wrote && !self.focused_stream_open() && self.focused_is_idle() {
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

    /// Adopts active and persisted sessions that existed before this frontend subscribed (`CLI-API-03`).
    async fn seed_sessions(&mut self) {
        if let Err(error) = self.refresh_sessions(true, true).await {
            tracing::debug!(%error, "unable to seed sessions at CLI startup");
        }
    }

    async fn refresh_sessions(
        &mut self,
        include_stored: bool,
        auto_focus_active: bool,
    ) -> CoreResult<()> {
        let previous_focus = if auto_focus_active {
            lock(&self.state).focused.clone()
        } else {
            None
        };
        let mut list_error = None;
        if let Some(controller) = self.scope.service::<dyn SessionController>() {
            match controller.list_active_sessions().await {
                Ok(sessions) => {
                    let mut state = lock(&self.state);
                    for meta in sessions {
                        let session_id = meta.session_id.clone();
                        state.upsert_session_with_focus(meta, auto_focus_active);
                        self.stored_only_sessions.remove(&session_id);
                    }
                }
                Err(error) => {
                    tracing::debug!(%error, "unable to list active sessions");
                    list_error = Some(error);
                }
            }
        }
        if include_stored {
            if let Some(store) = self.scope.service::<dyn SessionStore>() {
                match store.list_sessions().await {
                    Ok(sessions) => {
                        let mut state = lock(&self.state);
                        for meta in sessions {
                            let session_id = meta.session_id.clone();
                            if !state
                                .sessions
                                .iter()
                                .any(|known| known.session_id == session_id)
                            {
                                state.upsert_session_with_focus(meta, false);
                                self.stored_only_sessions.insert(session_id);
                            }
                        }
                    }
                    Err(error) => {
                        tracing::debug!(%error, "unable to list stored sessions");
                        if list_error.is_none() {
                            list_error = Some(error);
                        }
                    }
                }
            }
        }
        let focused = if auto_focus_active {
            lock(&self.state).focused.clone()
        } else {
            None
        };
        if auto_focus_active && previous_focus.is_none() {
            if let Some(session_id) = focused {
                self.seed_and_focus_session(&session_id).await?;
            }
        }
        if let Some(error) = list_error {
            return Err(error);
        }
        Ok(())
    }

    async fn seed_and_focus_session(&mut self, session_id: &SessionId) -> CoreResult<()> {
        if self.surface.isolates_session_transcripts()
            && !self.seeded_history.contains(session_id)
        {
            let messages = match self.scope.service::<dyn SessionController>() {
                Some(controller) => controller.load_session_messages(session_id).await?,
                None => Vec::new(),
            };
            self.surface.seed_session_history(session_id, &messages).await?;
            self.seeded_history.insert(session_id.clone());
        }
        self.surface.focus_session(Some(session_id)).await
    }

    /// Applies the latest committed `"frontend_cli"` snapshot without restarting (`CLI-ACC-03`).
    fn apply_config(&mut self) -> CoreResult<()> {
        let snapshot = self.scope.config();
        #[cfg(feature = "tui")]
        let previous_version = self.config_version;
        let config = match read_section(
            snapshot.raw_section(CONFIG_NAMESPACE),
            &self.resolution,
        ) {
            Ok(Some(config)) => config,
            Ok(None) => CliConfig::default(),
            Err(error) => {
                tracing::warn!(
                    %error,
                    "invalid 'frontend_cli' configuration; keeping previous values"
                );
                return Ok(());
            }
        };
        self.config_version = snapshot.version();
        #[cfg(feature = "tui")]
        {
            self.parsed_config_snapshot = Arc::clone(&snapshot);
            if self.config_version != previous_version {
                // Each newer effective version, including an effective `Partial`, replaces the
                // temporary `/thinking` choice; repeated observations of the same version,
                // rejected reloads, `Unchanged`, and pending-only `Partial` do not
                // (`CLI-API-02`, `CLI-ACC-16`).
                self.thinking_override = None;
            }
        }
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
        #[cfg(feature = "tui")]
        let status_items = if self.surface.supports_status_bar() {
            let focused = {
                let state = lock(&self.state);
                state.focused.clone()
            };
            self.scope
                .service::<StatusBarRegistry>()
                .map_or_else(BTreeMap::new, |registry| {
                    registry.items(&self.scope, focused.as_ref())
                })
        } else {
            BTreeMap::new()
        };

        let state = lock(&self.state);
        let view = UiView {
            config: &state.config,
            command_specs: &self.command_specs,
            sessions: &state.sessions,
            history: state.history.entries(),
            focused: state.focused.as_ref(),
            #[cfg(feature = "tui")]
            show_thinking: self.thinking_override.unwrap_or(state.config.show_thinking),
            #[cfg(feature = "tui")]
            prompt_explicit: self
                .parsed_config_snapshot
                .raw_section(CONFIG_NAMESPACE)
                .and_then(|section| section.as_object())
                .is_some_and(|section| section.contains_key("prompt")),
            #[cfg(feature = "tui")]
            status_items: &status_items,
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
    fn focused_stream_open(&self) -> bool {
        if self.surface.isolates_session_transcripts() {
            let state = lock(&self.state);
            self.open_streams
                .iter()
                .any(|session_id| session_id.as_ref() == state.focused.as_ref())
        } else {
            !self.open_streams.is_empty()
        }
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

    async fn finish_stream_for(&mut self, session_id: Option<&SessionId>) -> CoreResult<bool> {
        if self.surface.isolates_session_transcripts() {
            if !self
                .open_streams
                .iter()
                .any(|open| open.as_ref() == session_id)
            {
                return Ok(false);
            }
            self.open_streams
                .retain(|open| open.as_ref() != session_id);
            self.surface.finish_session_stream(session_id).await?;
            return Ok(true);
        }
        if self.open_streams.is_empty() {
            return Ok(false);
        }
        self.open_streams.clear();
        self.surface.finish_stream().await?;
        Ok(true)
    }

    async fn finish_stream(&mut self) -> CoreResult<bool> {
        if self.surface.isolates_session_transcripts() {
            let focused = lock(&self.state).focused.clone();
            return self.finish_stream_for(focused.as_ref()).await;
        }
        if self.open_streams.is_empty() {
            return Ok(false);
        }
        self.open_streams.clear();
        self.surface.finish_stream().await?;
        Ok(true)
    }

    /// Drops answer bookkeeping for a session that no longer exists.
    fn forget_session_answers(&mut self, session_id: &SessionId) {
        self.streamed_answers.retain(|key| &key.0 != session_id);
        self.rendered_answers.retain(|key| &key.0 != session_id);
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
            closed_stream = self.finish_stream_for(session_id.as_ref()).await?;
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
        self.surface
            .write_session(session_id.as_ref(), kind, &content, is_stream_chunk)
            .await?;
        if is_stream_chunk {
            if ends_with_newline {
                self.open_streams.remove(&session_id);
            } else {
                self.open_streams.insert(session_id);
            }
        } else if publish {
            publish_display(&self.scope, session_id, content, false).await;
        }
        Ok(true)
    }

    async fn handle_event(&mut self, event: BusEvent) -> CoreResult<bool> {
        match event {
            BusEvent::SessionCreated(payload) => {
                let meta = payload.meta.clone();
                let session_id = meta.session_id.clone();
                let title = meta.title.clone();
                let focused_before = lock(&self.state).focused.clone();
                let is_new = lock(&self.state).upsert_session(meta);
                self.seeded_history.insert(session_id.clone());
                self.stored_only_sessions.remove(&session_id);
                let focused_after = lock(&self.state).focused.clone();
                if focused_before != focused_after {
                    if let Some(focused) = focused_after.as_ref() {
                        self.seed_and_focus_session(focused).await?;
                    } else {
                        self.surface.focus_session(None).await?;
                    }
                }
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
                let focused_before = lock(&self.state).focused.clone();
                if focused_before.as_ref() == Some(&session_id)
                    || self.surface.isolates_session_transcripts()
                {
                    self.finish_stream_for(Some(&session_id)).await?;
                }
                let (known, focused_after) = {
                    let mut state = lock(&self.state);
                    let known = state.remove_session(&session_id);
                    (known, state.focused.clone())
                };
                self.stored_only_sessions.remove(&session_id);
                self.seeded_history.remove(&session_id);
                self.open_streams
                    .retain(|open| open.as_ref() != Some(&session_id));
                self.forget_session_answers(&session_id);
                if focused_before != focused_after {
                    if let Some(focused) = focused_after.as_ref() {
                        self.seed_and_focus_session(focused).await?;
                    } else {
                        self.surface.focus_session(None).await?;
                    }
                }
                if !known {
                    return Ok(false);
                }
                let text = format!("session {} closed ({})", session_id.0, payload.reason);
                self.notice(&text).await?;
                Ok(true)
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
                let key = answer_key(&session_id, &payload.agent_id, &payload.turn_id);
                let rendered = self.rendered_answers.remove(&key);
                let streamed = self.streamed_answers.remove(&key);
                let had_final_text = rendered || streamed;
                if !focused && !self.surface.isolates_session_transcripts() {
                    return Ok(false);
                }
                self.finish_stream_for(Some(&session_id)).await?;
                match payload.status {
                    TurnCompletionStatus::Completed => {
                        if !had_final_text {
                            if let Some(content) = payload
                                .final_content
                                .as_ref()
                                .filter(|content| !content.is_empty())
                            {
                                self.render_content(
                                    OutputKind::Content,
                                    Some(session_id.clone()),
                                    content.clone(),
                                    false,
                                    focused,
                                )
                                .await?;
                            }
                        }
                    }
                    TurnCompletionStatus::Failed => {
                        let detail = payload.error.as_deref().unwrap_or("unknown error");
                        self.render_content(
                            OutputKind::Error,
                            Some(session_id.clone()),
                            format!("turn failed: {detail}"),
                            false,
                            focused,
                        )
                        .await?;
                    }
                    TurnCompletionStatus::Cancelled => {
                        self.render_content(
                            OutputKind::Notice,
                            Some(session_id.clone()),
                            "turn cancelled.".to_string(),
                            false,
                            focused,
                        )
                        .await?;
                    }
                    TurnCompletionStatus::MaxIterationsReached => {
                        self.render_content(
                            OutputKind::Notice,
                            Some(session_id.clone()),
                            "turn stopped after reaching the iteration limit.".to_string(),
                            false,
                            focused,
                        )
                        .await?;
                    }
                    TurnCompletionStatus::ShortCircuited => {
                        self.render_content(
                            OutputKind::Notice,
                            Some(session_id.clone()),
                            "turn short-circuited.".to_string(),
                            false,
                            focused,
                        )
                        .await?;
                    }
                }
                self.surface
                    .finish_session_block(Some(&session_id))
                    .await?;
                // Signal the run loop to restore the prompt once the focused session is idle
                // (CLI-ACC-02).
                Ok(focused)
            }
            BusEvent::SessionMetadataUpdated(meta) => {
                // Spec: CLI-API-03
                lock(&self.state).upsert_session(meta);
                Ok(false)
            }
            BusEvent::TurnStarted(payload) => {
                let key = answer_key(&payload.session_id, &payload.agent_id, &payload.turn_id);
                self.streamed_answers.remove(&key);
                self.rendered_answers.remove(&key);
                lock(&self.state).busy.insert(payload.session_id.clone());
                Ok(false)
            }
            BusEvent::StatusBarUpdated => Ok(false),
            BusEvent::LlmChunk(payload) => {
                let focused = self.is_focused(&payload.session_id);
                if !focused && !self.surface.isolates_session_transcripts() {
                    return Ok(false);
                }
                let wrote = self
                    .render_content(
                        OutputKind::Content,
                        Some(payload.session_id.clone()),
                        payload.delta.clone(),
                        true,
                        focused,
                    )
                    .await?;
                if wrote {
                    self.streamed_answers.insert(answer_key(
                        &payload.session_id,
                        &payload.agent_id,
                        &payload.turn_id,
                    ));
                }
                Ok(focused && wrote)
            }
            #[cfg(feature = "tui")]
            BusEvent::LlmThinking(payload) => {
                // Thinking never enters generic output, answer fallback bookkeeping, or the
                // output relay; the TUI surface retains it in its session transcript
                // (`CLI-API-07`, `CLI-ACC-16`).
                if self.surface.supports_status_bar() {
                    self.surface.write_thinking(&payload).await?;
                }
                Ok(false)
            }
            BusEvent::LlmCompleted(payload) => {
                let focused = self.is_focused(&payload.session_id);
                if !focused && !self.surface.isolates_session_transcripts() {
                    return Ok(false);
                }
                let key = answer_key(&payload.session_id, &payload.agent_id, &payload.turn_id);
                // Only this call's own stream chunks suppress its completion text; a later
                // call in the same turn (for example after a tool result) still renders.
                let streamed = self.streamed_answers.remove(&key);
                let mut rendered = streamed;
                let mut wrote = self
                    .finish_stream_for(Some(&payload.session_id))
                    .await?;
                if !streamed && !payload.message.content.is_empty() {
                    let content_wrote = self
                        .render_content(
                            OutputKind::Content,
                            Some(payload.session_id.clone()),
                            payload.message.content.clone(),
                            false,
                            focused,
                        )
                        .await?;
                    rendered = content_wrote;
                    wrote |= content_wrote;
                }
                // The latest completed call decides whether the turn-level `final_content`
                // fallback would duplicate already-rendered response text.
                if rendered {
                    self.rendered_answers.insert(key);
                } else {
                    self.rendered_answers.remove(&key);
                }
                Ok(focused && wrote)
            }
            BusEvent::LlmError(payload) => {
                let focused = self.is_focused(&payload.session_id);
                if !focused && !self.surface.isolates_session_transcripts() {
                    return Ok(false);
                }
                let text = if payload.retryable {
                    format!("llm error: {} (retryable)", payload.message)
                } else {
                    format!("llm error: {}", payload.message)
                };
                let wrote = self
                    .render_content(
                        OutputKind::Error,
                        Some(payload.session_id.clone()),
                        text,
                        false,
                        focused,
                    )
                    .await?;
                Ok(focused && wrote)
            }
            BusEvent::ToolStarted(payload) => {
                let focused = self.is_focused(&payload.session_id);
                if (!focused && !self.surface.isolates_session_transcripts())
                    || !self.show_tool_output()
                {
                    return Ok(false);
                }
                let wrote = self
                    .render_content(
                        OutputKind::Content,
                        Some(payload.session_id.clone()),
                        format!("[tool] {} started", payload.call.name),
                        false,
                        focused,
                    )
                    .await?;
                Ok(focused && wrote)
            }
            BusEvent::ToolOutput(payload) => {
                let focused = self.is_focused(&payload.session_id);
                if (!focused && !self.surface.isolates_session_transcripts())
                    || !self.show_tool_output()
                {
                    return Ok(false);
                }
                let wrote = self
                    .render_content(
                        OutputKind::Content,
                        Some(payload.session_id.clone()),
                        payload.chunk.clone(),
                        true,
                        focused,
                    )
                    .await?;
                Ok(focused && wrote)
            }
            BusEvent::ToolCompleted(payload) => {
                let focused = self.is_focused(&payload.session_id);
                if !focused && !self.surface.isolates_session_transcripts() {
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
                let wrote = self
                    .render_content(
                        kind,
                        Some(payload.session_id.clone()),
                        text,
                        false,
                        focused,
                    )
                    .await?;
                Ok(focused && wrote)
            }
            BusEvent::SubagentSpawned(payload) => {
                let focused = self.is_focused(&payload.session_id);
                if (!focused && !self.surface.isolates_session_transcripts())
                    || !self.show_subagent_tree()
                {
                    return Ok(false);
                }
                let indent =
                    "  ".repeat(usize::try_from(payload.depth).unwrap_or(8).min(8));
                let wrote = self
                    .render_content(
                        OutputKind::Content,
                        Some(payload.session_id.clone()),
                        format!(
                            "{indent}[subagent] {} spawned: {}",
                            payload.child_agent_id.0, payload.task_summary
                        ),
                        false,
                        focused,
                    )
                    .await?;
                Ok(focused && wrote)
            }
            BusEvent::SubagentCompleted(payload) => {
                // Subagent turns never publish `TurnCompleted`, so their answer bookkeeping
                // would otherwise outlive the child scope.
                self.streamed_answers.retain(|key| {
                    !(&key.0 == &payload.session_id && &key.1 == &payload.child_agent_id)
                });
                self.rendered_answers.retain(|key| {
                    !(&key.0 == &payload.session_id && &key.1 == &payload.child_agent_id)
                });
                let focused = self.is_focused(&payload.session_id);
                if (!focused && !self.surface.isolates_session_transcripts())
                    || !self.show_subagent_tree()
                {
                    return Ok(false);
                }
                let wrote = self
                    .render_content(
                        OutputKind::Content,
                        Some(payload.session_id.clone()),
                        format!(
                            "[subagent] {} {:?}",
                            payload.child_agent_id.0, payload.status
                        ),
                        false,
                        focused,
                    )
                    .await?;
                Ok(focused && wrote)
            }
            BusEvent::OutputDisplay(payload, source) => {
                if source == FRONTEND_SOURCE {
                    return Ok(false);
                }
                let focused = match payload.session_id.as_ref() {
                    Some(session_id) => self.is_focused(session_id),
                    None => true,
                };
                if !focused && !self.surface.isolates_session_transcripts() {
                    return Ok(false);
                }
                let content = payload.content.clone();
                let is_stream_chunk = payload.is_stream_chunk;
                let session_id = payload.session_id.clone();
                let wrote = self
                    .render_content(
                        OutputKind::Content,
                        session_id,
                        content,
                        is_stream_chunk,
                        false,
                    )
                    .await?;
                Ok(focused && wrote)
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

    async fn focus_session_target(&mut self, target: SessionId) -> CoreResult<bool> {
        if self.stored_only_sessions.contains(&target) {
            let Some(controller) = self.scope.service::<dyn SessionController>() else {
                self.notice("session controller unavailable").await?;
                return Ok(false);
            };
            match controller.attach_session(&target).await {
                Ok(meta) => {
                    lock(&self.state).upsert_session_with_focus(meta, false);
                    self.stored_only_sessions.remove(&target);
                }
                Err(error) => {
                    self.notice(&format!("failed to attach session {}: {error}", target.0))
                        .await?;
                    return Ok(false);
                }
            }
        }
        if !self.surface.isolates_session_transcripts() {
            self.finish_stream().await?;
        }
        lock(&self.state).focused = Some(target.clone());
        self.seed_and_focus_session(&target).await?;
        Ok(true)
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
                if self.focus_session_target(session_id.clone()).await? {
                    self.notice(&format!("focused session {}", session_id.0))
                        .await?;
                }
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

        // Catch up already-committed effective versions before acting on this command so a
        // temporary `/thinking` choice recorded now is logically newer than an earlier commit
        // whose watch notification has not been processed yet (`CLI-API-02`, `CLI-ACC-16`).
        self.apply_config()?;
        let command = parse(trimmed);
        if !self.focused_is_idle() && matches!(&command, Command::Prompt(_)) {
            self.notice("a turn is already running; wait for it to finish")
                .await?;
            return Ok(LineOutcome::Continue);
        }
        let locally_handled = matches!(
            &command,
            Command::Config
                | Command::Switch(_)
                | Command::Exit
                | Command::Prompt(_)
                | Command::Empty
        );
        #[cfg(feature = "tui")]
        let locally_handled = locally_handled || matches!(&command, Command::Thinking(_));
        if !locally_handled {
            if let Some(registry) = self.scope.service::<CommandRegistry>() {
                if matches!(&command, Command::Sessions) {
                    if let Err(error) = self.refresh_sessions(true, false).await {
                        self.notice(&format!("failed to list sessions: {error}"))
                            .await?;
                    }
                }

                let context = CommandContext {
                    session_id: lock(&self.state).focused.clone(),
                    ..CommandContext::default()
                };
                match registry.execute(&self.scope, &context, trimmed).await {
                    Ok(output) => {
                        // `/help` delegates to the registry, which only knows shared commands.
                        // Advertise the TUI-local `/thinking` command on that surface without
                        // registering it or duplicating text a shared command already lists.
                        #[cfg(feature = "tui")]
                        let output = if matches!(&command, Command::Help)
                            && self.surface.supports_status_bar()
                            && !output.content.contains("/thinking")
                        {
                            let mut output = output;
                            if let Some(entry) = crate::commands::registry_help_entry("/thinking") {
                                output.content.push('\n');
                                output.content.push_str(&entry);
                            }
                            output
                        } else {
                            output
                        };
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
            #[cfg(feature = "tui")]
            Command::Thinking(argument) => self.set_thinking(argument).await?,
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
            self.seed_and_focus_session(&session_id).await?;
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
                self.seeded_history.insert(session_id.clone());
                self.stored_only_sessions.remove(&session_id);
                self.seed_and_focus_session(&session_id).await?;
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
                    state.focused = Some(session_id.clone());
                }
                self.seeded_history.insert(session_id.clone());
                self.stored_only_sessions.remove(&session_id);
                self.seed_and_focus_session(&session_id).await?;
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
        if let Err(error) = self.refresh_sessions(true, false).await {
            self.notice(&format!("failed to list sessions: {error}"))
                .await?;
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
            if let Err(error) = self.refresh_sessions(true, false).await {
                self.notice(&format!("failed to list sessions: {error}"))
                    .await?;
            }
        }
        if !self.is_known_session(&target) {
            if let Some(controller) = self.scope.service::<dyn SessionController>() {
                match controller.attach_session(&target).await {
                    Ok(meta) => {
                        lock(&self.state).upsert_session_with_focus(meta, false);
                        self.stored_only_sessions.remove(&target);
                    }
                    Err(error) => {
                        tracing::debug!(%error, session_id = %target.0, "unable to attach session during switch");
                    }
                }
            }
        }
        if self.is_known_session(&target) {
            if self.focus_session_target(target.clone()).await? {
                self.notice(&format!("focused session {session_id}"))
                    .await?;
            }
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

    /// TUI-local `/thinking [on|off]` preference; never mutates configuration (`CLI-API-06`,
    /// `CLI-ACC-16`).
    #[cfg(feature = "tui")]
    async fn set_thinking(&mut self, argument: Option<String>) -> CoreResult<()> {
        // Apply an already committed effective version first: the temporary choice must be
        // logically newer than that commit even if its watch notification is still pending.
        self.apply_config()?;
        if !self.surface.supports_status_bar() {
            // `/thinking` is a TUI-only local command, never a plain-mode command.
            self.notice("unknown command: /thinking (try /help)").await?;
            self.finish_command().await?;
            return Ok(());
        }
        let current = self
            .thinking_override
            .unwrap_or_else(|| lock(&self.state).config.show_thinking);
        let enabled = match argument.as_deref() {
            None => !current,
            Some("on") => true,
            Some("off") => false,
            Some(_) => {
                self.notice(THINKING_USAGE).await?;
                self.finish_command().await?;
                return Ok(());
            }
        };
        self.thinking_override = Some(enabled);
        self.notice(if enabled {
            "thinking display enabled"
        } else {
            "thinking display disabled"
        })
        .await?;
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
                if self.surface.isolates_session_transcripts() {
                    self.finish_stream_for(Some(&target)).await?;
                } else {
                    self.finish_stream().await?;
                }
                let focused_before = lock(&self.state).focused.clone();
                let focused_after = {
                    let mut state = lock(&self.state);
                    state.remove_session(&target);
                    state.focused.clone()
                };
                self.stored_only_sessions.remove(&target);
                self.seeded_history.remove(&target);
                self.open_streams
                    .retain(|open| open.as_ref() != Some(&target));
                self.forget_session_answers(&target);
                if focused_before != focused_after {
                    if let Some(focused) = focused_after.as_ref() {
                        self.seed_and_focus_session(focused).await?;
                    } else {
                        self.surface.focus_session(None).await?;
                    }
                }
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
            Arc::new(ConfigResolutionContext::new(None)),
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

#[cfg(test)]
mod transcript_isolation_tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{
        AgentId, DialogMessage, LlmResponseChunkEvent, SessionMeta, TokenUsage,
        TurnCompletedEvent, TurnId,
    };

    #[derive(Default)]
    struct SurfaceLog {
        writes: Vec<(Option<SessionId>, OutputKind, String, bool)>,
        finished: Vec<Option<SessionId>>,
        finished_blocks: Vec<Option<SessionId>>,
        seeded: Vec<(SessionId, Vec<DialogMessage>)>,
        focused: Vec<Option<SessionId>>,
        prompts: Vec<String>,
    }

    struct IsolatingSurface {
        log: Arc<Mutex<SurfaceLog>>,
    }

    #[async_trait::async_trait]
    impl Surface for IsolatingSurface {
        fn accepts_input_while_busy(&self) -> bool {
            true
        }

        fn isolates_session_transcripts(&self) -> bool {
            true
        }

        async fn write(
            &mut self,
            kind: OutputKind,
            content: &str,
            stream_chunk: bool,
        ) -> CoreResult<()> {
            self.log
                .lock()
                .expect("surface log lock")
                .writes
                .push((None, kind, content.to_string(), stream_chunk));
            Ok(())
        }

        async fn write_session(
            &mut self,
            session_id: Option<&SessionId>,
            kind: OutputKind,
            content: &str,
            stream_chunk: bool,
        ) -> CoreResult<()> {
            self.log
                .lock()
                .expect("surface log lock")
                .writes
                .push((session_id.cloned(), kind, content.to_string(), stream_chunk));
            Ok(())
        }

        async fn seed_session_history(
            &mut self,
            session_id: &SessionId,
            messages: &[DialogMessage],
        ) -> CoreResult<()> {
            self.log
                .lock()
                .expect("surface log lock")
                .seeded
                .push((session_id.clone(), messages.to_vec()));
            Ok(())
        }

        async fn focus_session(&mut self, session_id: Option<&SessionId>) -> CoreResult<()> {
            self.log
                .lock()
                .expect("surface log lock")
                .focused
                .push(session_id.cloned());
            Ok(())
        }

        async fn finish_stream(&mut self) -> CoreResult<()> {
            self.log
                .lock()
                .expect("surface log lock")
                .finished
                .push(None);
            Ok(())
        }

        async fn finish_session_stream(
            &mut self,
            session_id: Option<&SessionId>,
        ) -> CoreResult<()> {
            self.log
                .lock()
                .expect("surface log lock")
                .finished
                .push(session_id.cloned());
            Ok(())
        }
        async fn finish_session_block(
            &mut self,
            session_id: Option<&SessionId>,
        ) -> CoreResult<()> {
            self.log
                .lock()
                .expect("surface log lock")
                .finished_blocks
                .push(session_id.cloned());
            Ok(())
        }

        async fn show_prompt(&mut self, prompt: &str) -> CoreResult<()> {
            self.log
                .lock()
                .expect("surface log lock")
                .prompts
                .push(prompt.to_string());
            Ok(())
        }

        async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> {
            std::future::pending().await
        }

        fn sync(&mut self, _view: &UiView<'_>) -> CoreResult<()> {
            Ok(())
        }
    }

    struct HistoryController {
        messages: Vec<DialogMessage>,
        loaded: Mutex<Vec<SessionId>>,
    }

    #[async_trait::async_trait]
    impl SessionController for HistoryController {
        async fn create_session(
            &self,
            _title: Option<String>,
            _tags: Vec<String>,
            _metadata: BTreeMap<String, String>,
        ) -> CoreResult<SessionMeta> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "create_session is not used by this test".to_string(),
            })
        }

        async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
            Ok(Vec::new())
        }

        async fn attach_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: format!("session is not stored: {}", session_id.0),
            })
        }

        async fn close_session(&self, _session_id: &SessionId, _reason: String) -> CoreResult<()> {
            Ok(())
        }

        async fn cancel_turn(
            &self,
            _session_id: &SessionId,
            _turn_id: Option<&TurnId>,
        ) -> CoreResult<bool> {
            Ok(false)
        }

        async fn load_session_messages(
            &self,
            session_id: &SessionId,
        ) -> CoreResult<Vec<DialogMessage>> {
            self.loaded
                .lock()
                .expect("history controller lock")
                .push(session_id.clone());
            Ok(self.messages.clone())
        }
    }

    fn session_meta(id: &str) -> SessionMeta {
        SessionMeta {
            session_id: SessionId::new(id),
            title: Some(id.to_string()),
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }

    #[tokio::test]
    async fn background_events_stay_scoped_and_focus_paths_seed_history() {
        let scope = Scope::new_root(ConfigDocument::new());
        let state = Arc::new(Mutex::new(CliState::default()));
        let first = SessionId::new("s-1");
        let background = SessionId::new("s-2");
        {
            let mut state = lock(&state);
            state.sessions = vec![session_meta("s-1"), session_meta("s-2")];
            state.focused = Some(first.clone());
        }
        let history = vec![DialogMessage::user("historical message", 1)];
        let controller = Arc::new(HistoryController {
            messages: history.clone(),
            loaded: Mutex::new(Vec::new()),
        });
        let service: Arc<dyn SessionController> = controller.clone();
        scope
            .register_service::<dyn SessionController>(service)
            .expect("controller service registers");
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope,
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(IsolatingSurface { log: Arc::clone(&log) }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        let wrote = ui
            .handle_event(BusEvent::StatusBarUpdated)
            .await
            .expect("status update handles");
        assert!(!wrote);
        assert!(log.lock().expect("surface log lock").writes.is_empty());

        let wrote = ui
            .handle_event(BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                session_id: background.clone(),
                agent_id: AgentId::new("agent-0"),
                turn_id: TurnId::new("turn-1"),
                delta: "background chunk".to_string(),
            })))
            .await
            .expect("background chunk handles");
        assert!(!wrote);
        assert!(ui.open_streams.contains(&Some(background.clone())));
        assert!(!ui.focused_stream_open());

        let wrote = ui
            .handle_event(BusEvent::TurnCompleted(Arc::new(TurnCompletedEvent {
                session_id: background.clone(),
                agent_id: AgentId::new("agent-0"),
                turn_id: TurnId::new("turn-1"),
                status: TurnCompletionStatus::Completed,
                final_content: Some("background chunk".to_string()),
                error: None,
                total_usage: TokenUsage::default(),
            })))
            .await
            .expect("background completion handles");
        assert!(!wrote);
        assert!(ui.open_streams.is_empty());
        {
            let log = log.lock().expect("surface log lock");
            assert_eq!(
                log.writes,
                vec![(
                    Some(background.clone()),
                    OutputKind::Content,
                    "background chunk".to_string(),
                    true,
                )]
            );
            assert_eq!(log.finished, vec![Some(background.clone())]);
            assert_eq!(log.finished_blocks, vec![Some(background.clone())]);
            assert!(log.prompts.is_empty());
        }

        ui.switch_session(Some(background.0.clone()))
            .await
            .expect("session switch succeeds");
        ui.focus_next_session()
            .await
            .expect("next-session focus succeeds");

        assert_eq!(
            controller.loaded.lock().expect("history controller lock").as_slice(),
            &[background.clone(), first.clone()]
        );
        assert_eq!(
            lock(&state).focused.as_ref(),
            Some(&first),
            "NextSession restores focus to the first session"
        );
        let log = log.lock().expect("surface log lock");
        assert_eq!(
            log.seeded,
            vec![(background.clone(), history.clone()), (first.clone(), history)]
        );
        assert_eq!(
            log.focused,
            vec![Some(background), Some(first)]
        );
    }
}

#[cfg(all(test, feature = "tui"))]
mod thinking_tests {
    use super::*;
    use rcode_core::{ConfigDocument, ScopeFilter};
    use rcode_protocol::{
        AgentId, DialogMessage, FinishReason, LlmResponseChunkEvent, LlmResponseCompletedEvent,
        LlmThinkingChunkEvent, TokenUsage, ToolCallRequest, TurnCompletedEvent, TurnId,
    };
    use std::time::Duration;

    #[derive(Default)]
    struct ThinkingLog {
        thinking: Vec<(SessionId, String)>,
        writes: Vec<(Option<SessionId>, String, bool)>,
        views: Vec<bool>,
    }

    struct ThinkingSurface {
        log: Arc<Mutex<ThinkingLog>>,
        tui: bool,
    }

    #[async_trait::async_trait]
    impl Surface for ThinkingSurface {
        fn accepts_input_while_busy(&self) -> bool {
            true
        }

        fn isolates_session_transcripts(&self) -> bool {
            true
        }

        fn supports_status_bar(&self) -> bool {
            self.tui
        }

        async fn write(
            &mut self,
            kind: OutputKind,
            content: &str,
            stream_chunk: bool,
        ) -> CoreResult<()> {
            self.write_session(None, kind, content, stream_chunk).await
        }

        async fn write_session(
            &mut self,
            session_id: Option<&SessionId>,
            _kind: OutputKind,
            content: &str,
            stream_chunk: bool,
        ) -> CoreResult<()> {
            self.log
                .lock()
                .expect("thinking log lock")
                .writes
                .push((session_id.cloned(), content.to_string(), stream_chunk));
            Ok(())
        }

        async fn write_thinking(
            &mut self,
            event: &LlmThinkingChunkEvent,
        ) -> CoreResult<()> {
            self.log
                .lock()
                .expect("thinking log lock")
                .thinking
                .push((event.session_id.clone(), event.delta.clone()));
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

        fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()> {
            self.log
                .lock()
                .expect("thinking log lock")
                .views
                .push(view.show_thinking);
            Ok(())
        }
    }

    fn scope_with(show_thinking: bool) -> Scope {
        let config = CliConfig {
            show_thinking,
            ..CliConfig::default()
        };
        let mut document = ConfigDocument::new();
        document.insert(
            "frontend_cli".to_string(),
            serde_json::to_value(&config).expect("CLI config serializes"),
        );
        Scope::new_root(document)
    }

    fn ui(
        scope: &Scope,
        state: Arc<Mutex<CliState>>,
        log: Arc<Mutex<ThinkingLog>>,
        tui: bool,
    ) -> Ui {
        let events = EventStreams::subscribe(scope).expect("event subscriptions");
        Ui::new(
            scope.clone(),
            state,
            Arc::new(DrainControl::new()),
            Box::new(ThinkingSurface { log, tui }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        )
    }

    fn display_show_thinking(ui: &Ui) -> bool {
        ui.thinking_override
            .unwrap_or_else(|| lock(&ui.state).config.show_thinking)
    }

    #[tokio::test]
    async fn override_survives_same_version_and_resets_on_the_next_effective_version() {
        let scope = scope_with(true);
        let state = Arc::new(Mutex::new(CliState::default()));
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        ui.apply_config().expect("initial config applies");
        assert!(display_show_thinking(&ui));

        ui.handle_line("/thinking off")
            .await
            .expect("thinking off applies");
        assert_eq!(ui.thinking_override, Some(false));
        assert!(
            lock(&ui.state).config.show_thinking,
            "a local command must never mutate configuration"
        );
        assert!(!display_show_thinking(&ui));

        // Repeated observations of the same version never reset the temporary choice.
        ui.apply_config().expect("same version applies");
        ui.apply_config().expect("same version applies again");
        assert_eq!(ui.thinking_override, Some(false));

        // A real committed version replaces the choice with the effective configured value,
        // even though the commit leaves `show_thinking` unchanged.
        scope
            .config_store()
            .freeze_startup()
            .expect("config store freezes");
        let reloaded = CliConfig {
            prompt: "reloaded> ".to_string(),
            show_thinking: true,
            ..CliConfig::default()
        };
        let mut document = ConfigDocument::new();
        document.insert(
            "frontend_cli".to_string(),
            serde_json::to_value(&reloaded).expect("CLI config serializes"),
        );
        scope
            .config_store()
            .propose_reload(&scope, document)
            .await
            .expect("reload commits a new effective version");
        ui.apply_config().expect("newer version applies");
        assert_eq!(ui.thinking_override, None);
        assert!(display_show_thinking(&ui));
        ui.sync().expect("sync observes the restored preference");
        assert_eq!(
            log.lock().expect("thinking log lock").views.last(),
            Some(&true)
        );

        // A bare toggle operates on the restored effective value.
        ui.handle_line("/thinking")
            .await
            .expect("bare thinking toggles");
        assert_eq!(ui.thinking_override, Some(false));

        // Invalid usage reports usage without changing the preference.
        ui.handle_line("/thinking sideways")
            .await
            .expect("invalid usage is handled");
        assert_eq!(ui.thinking_override, Some(false));
        assert!(!display_show_thinking(&ui));
    }

    #[tokio::test]
    async fn thinking_is_not_answer_text_and_keeps_completion_fallback() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let background = SessionId::new("s-2");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        ui.apply_config().expect("initial config applies");
        let mut output = scope
            .event_bus()
            .subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)
            .expect("output subscription");

        for (session_id, delta) in [
            (session.clone(), "reasoning"),
            (background.clone(), "background reasoning"),
        ] {
            let wrote = ui
                .handle_event(BusEvent::LlmThinking(Arc::new(LlmThinkingChunkEvent {
                    session_id: session_id.clone(),
                    agent_id: AgentId::new("agent-0"),
                    turn_id: TurnId::new("turn-1"),
                    delta: delta.to_string(),
                })))
                .await
                .expect("thinking handles");
            assert!(!wrote);
        }

        {
            let log = log.lock().expect("thinking log lock");
            assert_eq!(
                log.thinking,
                vec![
                    (session.clone(), "reasoning".to_string()),
                    (background, "background reasoning".to_string()),
                ]
            );
            assert!(
                log.writes.is_empty(),
                "thinking must not use generic output"
            );
        }
        assert!(
            ui.streamed_answers.is_empty() && ui.rendered_answers.is_empty(),
            "thinking is not answer bookkeeping"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), output.recv())
                .await
                .is_err(),
            "thinking must not relay through frontend.output.display"
        );

        let wrote = ui
            .handle_event(BusEvent::TurnCompleted(Arc::new(TurnCompletedEvent {
                session_id: session.clone(),
                agent_id: AgentId::new("agent-0"),
                turn_id: TurnId::new("turn-1"),
                status: TurnCompletionStatus::Completed,
                final_content: Some("answer".to_string()),
                error: None,
                total_usage: TokenUsage::default(),
            })))
            .await
            .expect("turn completion handles");
        assert!(wrote);
        let log = log.lock().expect("thinking log lock");
        assert!(
            log.writes.iter().any(|(session_id, content, stream_chunk)| {
                session_id.as_ref() == Some(&session)
                    && content == "answer"
                    && !stream_chunk
            }),
            "completed-answer fallback must still render"
        );
    }

    fn completed_response(
        session: &SessionId,
        agent: &str,
        turn: &str,
        content: &str,
        finish_reason: FinishReason,
        tool_calls: Vec<ToolCallRequest>,
        timestamp_ms: u64,
    ) -> BusEvent {
        BusEvent::LlmCompleted(Arc::new(LlmResponseCompletedEvent {
            session_id: session.clone(),
            agent_id: AgentId::new(agent),
            turn_id: TurnId::new(turn),
            message: DialogMessage::assistant(content, tool_calls, timestamp_ms),
            finish_reason,
            usage: TokenUsage::default(),
        }))
    }

    fn completion(session: &SessionId, agent: &str, turn: &str, content: &str) -> BusEvent {
        BusEvent::TurnCompleted(Arc::new(TurnCompletedEvent {
            session_id: session.clone(),
            agent_id: AgentId::new(agent),
            turn_id: TurnId::new(turn),
            status: TurnCompletionStatus::Completed,
            final_content: Some(content.to_string()),
            error: None,
            total_usage: TokenUsage::default(),
        }))
    }

    #[tokio::test]
    async fn non_stream_tool_call_does_not_suppress_the_next_calls_answer() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        ui.apply_config().expect("initial config applies");

        let tool_call = ToolCallRequest {
            id: "call-1".to_string(),
            name: "grep".to_string(),
            arguments: serde_json::Map::new(),
        };
        assert!(
            ui.handle_event(completed_response(
                &session,
                "agent-0",
                "turn-1",
                "I'll check",
                FinishReason::ToolCalls,
                vec![tool_call],
                1,
            ))
            .await
            .expect("first call handles")
        );
        assert!(
            !ui.handle_event(BusEvent::LlmThinking(Arc::new(LlmThinkingChunkEvent {
                session_id: session.clone(),
                agent_id: AgentId::new("agent-0"),
                turn_id: TurnId::new("turn-1"),
                delta: "reasoning".to_string(),
            })))
            .await
            .expect("thinking handles")
        );
        assert!(
            ui.handle_event(completed_response(
                &session,
                "agent-0",
                "turn-1",
                "Here's the result",
                FinishReason::Stop,
                Vec::new(),
                2,
            ))
            .await
            .expect("second call handles")
        );
        assert!(
            ui.handle_event(completion(&session, "agent-0", "turn-1", "Here's the result"))
                .await
                .expect("turn completion handles")
        );

        let log = log.lock().expect("thinking log lock");
        let answers: Vec<&str> = log
            .writes
            .iter()
            .filter(|(_, _, stream_chunk)| !stream_chunk)
            .map(|(_, content, _)| content.as_str())
            .collect();
        assert_eq!(answers, vec!["I'll check", "Here's the result"]);
        assert_eq!(
            log.thinking,
            vec![(session, "reasoning".to_string())],
            "thinking stays out of answer output"
        );
        assert!(ui.streamed_answers.is_empty() && ui.rendered_answers.is_empty());
    }

    #[tokio::test]
    async fn stream_dedup_is_scoped_to_the_calling_agent_and_turn() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        ui.apply_config().expect("initial config applies");

        assert!(
            ui.handle_event(BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                session_id: session.clone(),
                agent_id: AgentId::new("agent-0"),
                turn_id: TurnId::new("turn-1"),
                delta: "streamed".to_string(),
            })))
            .await
            .expect("chunk handles")
        );
        // A different call identity in the same session must not inherit the stream marker.
        assert!(
            ui.handle_event(completed_response(
                &session,
                "agent-1",
                "turn-2",
                "other",
                FinishReason::Stop,
                Vec::new(),
                2,
            ))
            .await
            .expect("other call handles")
        );
        // The streamed call's own completion stays deduplicated. The sibling call above
        // already closed this session's shared answer stream, so this completion writes
        // nothing and reports no transcript output.
        assert!(
            !ui.handle_event(completed_response(
                &session,
                "agent-0",
                "turn-1",
                "streamed",
                FinishReason::Stop,
                Vec::new(),
                3,
            ))
            .await
            .expect("streamed completion handles")
        );
        assert!(
            ui.handle_event(completion(&session, "agent-0", "turn-1", "streamed"))
                .await
                .expect("turn completion handles")
        );

        let log = log.lock().expect("thinking log lock");
        let writes: Vec<&str> = log
            .writes
            .iter()
            .map(|(_, content, _)| content.as_str())
            .collect();
        assert_eq!(writes, vec!["streamed", "other"]);
    }

    #[tokio::test]
    async fn registry_help_advertises_local_thinking_only_in_tui() {
        for tui in [true, false] {
            let scope = scope_with(false);
            scope
                .register_service::<CommandRegistry>(Arc::new(CommandRegistry::new()))
                .expect("command registry registers");
            let state = Arc::new(Mutex::new(CliState::default()));
            let log = Arc::new(Mutex::new(ThinkingLog::default()));
            let mut ui = ui(&scope, state, Arc::clone(&log), tui);
            ui.apply_config().expect("initial config applies");
            ui.handle_line("/help").await.expect("help executes");

            let log = log.lock().expect("thinking log lock");
            let help = log
                .writes
                .iter()
                .find(|(_, content, _)| content.contains("commands:"))
                .map(|(_, content, _)| content.as_str())
                .expect("delegated help output");
            assert!(help.contains("/help"), "{help}");
            assert_eq!(
                help.matches("/thinking").count(),
                if tui { 1 } else { 0 },
                "local /thinking appears exactly once only on the TUI surface: {help}"
            );
        }
    }
}
