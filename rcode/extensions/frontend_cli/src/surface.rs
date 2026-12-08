//! Frontend surface abstraction shared by the plain terminal and optional TUI renderers.

use crate::config::CliConfig;
use async_trait::async_trait;
use rcode_core::CoreResult;
use rcode_protocol::{CommandSpec, SessionId, SessionMeta, TurnId};
use std::collections::{HashMap, HashSet};
#[cfg(feature = "tui")]
use std::collections::BTreeMap;

/// Visual classification of one output write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutputKind {
    Content,
    Notice,
    Error,
}

/// User intent produced by the active surface (`CLI-ACC-01`).
#[cfg_attr(not(feature = "tui"), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InputEvent {
    /// A submitted input line; commands start with `/`.
    Line(String),
    /// Cooperative `Ctrl+C` equivalent, routed through `HOOK_SIGNAL_INTERRUPT`.
    Interrupt,
    /// `/exit` equivalent (TUI quit binding).
    Quit,
    /// Cycle focus to the next known session (TUI session-tab shortcut).
    NextSession,
}

/// Immutable, lock-guarded view of frontend state for surface synchronization.
#[cfg_attr(not(feature = "tui"), allow(dead_code))]
pub(crate) struct UiView<'a> {
    pub(crate) config: &'a CliConfig,
    pub(crate) command_specs: &'a [CommandSpec],
    pub(crate) sessions: &'a [SessionMeta],
    pub(crate) history: &'a [String],
    pub(crate) focused: Option<&'a SessionId>,
    #[cfg(feature = "tui")]
    pub(crate) show_thinking: bool,
    #[cfg(feature = "tui")]
    pub(crate) prompt_explicit: bool,
    #[cfg(feature = "tui")]
    pub(crate) status_items: &'a BTreeMap<String, String>,
    pub(crate) active_turns: &'a HashMap<SessionId, TurnId>,
    pub(crate) busy: &'a HashSet<SessionId>,
}

/// Renders output and produces user input without assuming a real terminal.
#[async_trait]
pub(crate) trait Surface: Send {
    /// Whether key bindings remain live while the focused session is running a turn.
    fn accepts_input_while_busy(&self) -> bool;
    /// Whether output and stream state are isolated into per-session transcripts.
    fn isolates_session_transcripts(&self) -> bool {
        false
    }
    /// Whether the active surface presents a status bar (`feature = "tui"`).
    #[cfg(feature = "tui")]
    fn supports_status_bar(&self) -> bool {
        false
    }



    /// Writes user-visible content for the focused session; `stream_chunk` content is appended without a newline.
    async fn write(&mut self, kind: OutputKind, content: &str, stream_chunk: bool) -> CoreResult<()>;

    /// Writes output scoped to a specific session (isolating into that session's transcript on TUI).
    async fn write_session(
        &mut self,
        _session_id: Option<&SessionId>,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
    ) -> CoreResult<()> {
        self.write(kind, content, stream_chunk).await
    }

    /// Writes answer output with the originating turn for transcript isolation.
    async fn write_session_turn(
        &mut self,
        session_id: Option<&SessionId>,
        _turn_id: &TurnId,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
    ) -> CoreResult<()> {
        self.write_session(session_id, kind, content, stream_chunk).await
    }

    /// Writes tool output with its call identity so concurrent tool streams remain isolated.
    async fn write_session_tool(
        &mut self,
        session_id: Option<&SessionId>,
        turn_id: &TurnId,
        _call_id: &str,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
    ) -> CoreResult<()> {
        self.write_session_turn(session_id, turn_id, kind, content, stream_chunk).await
    }

    /// Discards parser state for one completed tool call.
    async fn finish_tool_stream(
        &mut self,
        _session_id: Option<&SessionId>,
        _turn_id: &TurnId,
        _call_id: &str,
    ) -> CoreResult<()> {
        Ok(())
    }

    /// Appends one provider-supplied thinking fragment to the TUI transcript.
    ///
    /// Thinking is displayed separately from answer output and never enters the generic
    /// output hook, relay, or transcript bookkeeping (`CLI-API-07`, `CLI-ACC-16`).
    #[cfg(feature = "tui")]
    async fn write_thinking(
        &mut self,
        _event: &rcode_protocol::LlmThinkingChunkEvent,
    ) -> CoreResult<()> {
        Ok(())
    }

    /// Seeds a session's transcript with historical dialog messages if not already seeded.
    async fn seed_session_history(
        &mut self,
        _session_id: &SessionId,
        _messages: &[rcode_protocol::DialogMessage],
    ) -> CoreResult<()> {
        Ok(())
    }

    /// Switches surface focus to the given session (updating active transcript on TUI).
    async fn focus_session(&mut self, _session_id: Option<&SessionId>) -> CoreResult<()> {
        Ok(())
    }

    /// Discards a transcript after its session has been successfully deleted.
    async fn forget_session(&mut self, _session_id: &SessionId) -> CoreResult<()> {
        Ok(())
    }

    /// Terminates an open streaming line.
    async fn finish_stream(&mut self) -> CoreResult<()>;

    /// Terminates an open streaming line for a specific session.
    async fn finish_session_stream(&mut self, _session_id: Option<&SessionId>) -> CoreResult<()> {
        self.finish_stream().await
    }

    /// Closes the thinking and answer blocks belonging to one completed provider call.
    async fn finish_turn_stream(
        &mut self,
        _session_id: Option<&SessionId>,
        _turn_id: &TurnId,
    ) -> CoreResult<()> {
        Ok(())
    }
    /// Finishes a completed turn block in the session transcript, when the surface uses blocks.
    async fn finish_session_block(&mut self, _session_id: Option<&SessionId>) -> CoreResult<()> {
        Ok(())
    }

    /// Displays the interactive prompt so the next input is visibly expected.
    async fn show_prompt(&mut self, prompt: &str) -> CoreResult<()>;

    /// Awaits the next user intent; `None` means end of input (EOF).
    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>>;

    /// Synchronizes session tabs, focus, and live configuration (TUI only; plain is a no-op).
    fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()>;
}
