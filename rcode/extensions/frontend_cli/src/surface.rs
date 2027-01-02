//! Frontend surface abstraction shared by the plain terminal and optional TUI renderers.

use crate::config::ResolvedFrontendConfig;
use async_trait::async_trait;
use rcode_core::{CoreResult, ScopeId};
use rcode_protocol::{CommandSpec, InjectionRole, InjectionTarget, PendingInjection, SessionId, SessionMeta, TurnId};
#[cfg(feature = "tui")]
use rcode_protocol::{CommandInputs, SubagentSummary, SubagentView};
use rcode_protocol::{ActivityStatus, AgentId, ToolPresentation, ToolPresentationDetail};
#[cfg(feature = "tui")]
use rcode_protocol::{SessionReplay, TurnDisplayAnchor, TurnMetricsView};
use std::collections::{HashMap, HashSet};
#[cfg(feature = "tui")]
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::sync::Arc;

 
/// Identity of the provider response that produced visible answer output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AnswerOrigin {
    pub(crate) session_id: SessionId,
    pub(crate) agent_id: rcode_protocol::AgentId,
    pub(crate) turn_id: TurnId,
    pub(crate) turn_scope: ScopeId,
    pub(crate) llm_call_id: Option<u64>,
}

/// Full target plus committed injection identity used to reconcile live injection blocks with
/// durable replay rows (without relying on rendered text).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommittedInjectionIdentity {
    pub(crate) target: InjectionTarget,
    pub(crate) injection_id: String,
}

impl Hash for CommittedInjectionIdentity {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.target.session_id.hash(state);
        self.target.agent_id.hash(state);
        self.target.execution_id.hash(state);
        self.injection_id.hash(state);
    }
}

/// Opaque identity of an answer block owned by one session transcript.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AnswerOutputHandle {
    pub(crate) session_id: SessionId,
    pub(crate) transcript_id: u64,
    pub(crate) block_id: u64,
}
 

/// Visual classification of one output write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutputKind {
    Content,
    Notice,
    Error,
}

/// One accepted `operation.message` routed to the surface (`CLI-ACC-28`).
#[derive(Debug, Clone)]
pub(crate) struct OperationNoticeDelivery {
    pub(crate) root_scope_id: ScopeId,
    pub(crate) origin_scope_id: ScopeId,
    pub(crate) event_id: u64,
    pub(crate) kind: OutputKind,
    pub(crate) content: String,
    pub(crate) prefix_len: usize,
    pub(crate) notification_kind: &'static str,
    pub(crate) status: ActivityStatus,
}

/// Source category for a transient session error or turn notice (`CLI-API-06`).
#[cfg(feature = "tui")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionNoticeSource {
    Llm,
    Turn,
}

/// Typed origin of a transient session error or turn notice (`CLI-API-06`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionNoticeOrigin {
    Llm,
    TurnFailed,
    TurnCancelled,
    TurnMaxIterations,
    TurnShortCircuited,
}

impl SessionNoticeOrigin {
    #[cfg(feature = "tui")]
    pub(crate) fn source(self) -> SessionNoticeSource {
        match self {
            Self::Llm => SessionNoticeSource::Llm,
            Self::TurnFailed
            | Self::TurnCancelled
            | Self::TurnMaxIterations
            | Self::TurnShortCircuited => SessionNoticeSource::Turn,
        }
    }

    pub(crate) fn output_kind(self) -> OutputKind {
        match self {
            Self::Llm | Self::TurnFailed => OutputKind::Error,
            Self::TurnCancelled | Self::TurnMaxIterations | Self::TurnShortCircuited => {
                OutputKind::Notice
            }
        }
    }

    /// Whether unmodified content carries this origin's default prefix label.
    pub(crate) fn has_standard_prefix(self, content: &str) -> bool {
        match self {
            Self::Llm => content.starts_with(crate::display::LLM_ERROR_PREFIX),
            Self::TurnFailed => content.starts_with(crate::display::TURN_FAILED_PREFIX),
            Self::TurnCancelled | Self::TurnMaxIterations | Self::TurnShortCircuited => true,
        }
    }

    #[cfg(feature = "tui")]
    pub(crate) fn activity_status(self) -> ActivityStatus {
        match self {
            Self::Llm | Self::TurnFailed => ActivityStatus::Failed,
            Self::TurnCancelled => ActivityStatus::Cancelled,
            Self::TurnMaxIterations => ActivityStatus::Partial,
            Self::TurnShortCircuited => ActivityStatus::NoOp,
        }
    }
}

/// Category for local private feedback routed to a result overlay when supported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrivateNoticeKind {
    HistoryFailure,
}

/// User intent produced by the active surface (`CLI-ACC-01`).
#[cfg_attr(not(feature = "tui"), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InputEvent {
    /// A model-generated or legacy submitted line without a receipt generation.
    Line(String),
    /// A submitted ordinary line captured while the focused session was busy.
    ///
    /// `target` is the exact focused root execution target sampled with the UI intent, or `None`
    /// when the snapshot did not contain one; runtime must never resolve a replacement target.
    InjectLine {
        target: Option<InjectionTarget>,
        content: String,
    },
    /// A submitted line stamped with the preview generation active at receipt.
    SubmittedLine {
        line: String,
        preview_generation: Option<u64>,
    },
    /// A decision bound to the exact privately displayed approval request.
    Approval {
        request_id: String,
        allow: bool,
        advice: Option<String>,
    },
    /// The TUI's current edit buffer and UTF-8 byte cursor changed.
    InputChanged { input: String, cursor: usize },
    /// Cooperative `Ctrl+C` equivalent, routed through `HOOK_SIGNAL_INTERRUPT`.
    Interrupt,
    /// Withdraw the latest pending focused root user injection into an empty draft (`CLI-API-03`).
    ///
    /// The target is pinned at UI intent and may be absent when no matching focused snapshot
    /// existed; runtime must not resolve a replacement target or redirect after focus changes.
    PopInjection(Option<InjectionTarget>),
    /// `/exit` equivalent (TUI quit binding).
    Quit,
    /// Cycle focus to the next known session (TUI session-tab shortcut).
    NextSession,
    /// Cycles the locally selected child conversation in the TUI inspector
    /// (`CLI-API-06`, `DIR-INV-07`).
    SubagentCycle { backwards: bool },
    /// Dismisses the local child inspector without submitting input
    /// (`CLI-API-06`, `DIR-INV-07`).
    SubagentClose,
    /// Opens one local `/tools` detail overlay without submitting input (`CLI-API-10`).
    ToolDetail { execution_id: String },
    /// Opens the private child inspector for one tool reference without submitting input
    /// (`CLI-API-10`).
    ToolFollowChild { child_agent_id: AgentId },
}

/// Shared ordinary-versus-command classification for submitted UI lines.
///
/// Blank lines and command syntax (including expressions classified as commands) are not
/// ordinary injection candidates; both runtime routing and the TUI use this rule.
#[cfg_attr(not(feature = "tui"), allow(dead_code))]
pub(crate) fn submitted_line_is_ordinary(line: &str) -> bool {
    !line.trim().is_empty() && rcode_protocol::classify_command_name(line).is_none()
}

/// Immutable, lock-guarded view of frontend state for surface synchronization.
#[cfg_attr(not(feature = "tui"), allow(dead_code))]
pub(crate) struct UiView<'a> {
    pub(crate) config: &'a ResolvedFrontendConfig,
    pub(crate) command_specs: &'a [CommandSpec],
    #[cfg(feature = "tui")]
    pub(crate) registered_caller_spellings: &'a HashSet<String>,
    #[cfg(feature = "tui")]
    pub(crate) provider_registry: Option<Arc<rcode_protocol::ProviderRegistry>>,
    #[cfg(feature = "tui")]
    pub(crate) command_inputs: Arc<CommandInputs>,
    #[cfg(feature = "tui")]
    pub(crate) command_inputs_key: Option<(String, usize)>,
    pub(crate) sessions: &'a [SessionMeta],
    pub(crate) preferred_session_directory: Option<&'a Path>,
    pub(crate) history: &'a [Arc<str>],
    pub(crate) focused: Option<&'a SessionId>,
    #[cfg(feature = "tui")]
    pub(crate) show_thinking: bool,
    #[cfg(feature = "tui")]
    pub(crate) tool_result_mode: crate::config::ToolResultMode,
    #[cfg(feature = "tui")]
    pub(crate) prompt_explicit: bool,
    #[cfg(feature = "tui")]
    pub(crate) status_items: &'a BTreeMap<String, String>,
    #[cfg(feature = "tui")]
    pub(crate) status_kinds: BTreeMap<String, rcode_protocol::StatusValueKind>,
    pub(crate) active_turns: &'a HashMap<SessionId, TurnId>,
    pub(crate) busy: &'a HashSet<SessionId>,
    #[cfg(feature = "tui")]
    pub(crate) model_catalog: Arc<rcode_protocol::ModelCatalogCompletionCandidates>,
    #[cfg(feature = "tui")]
    pub(crate) main_roles: &'a [rcode_protocol::AgentRoleInfo],
    #[cfg(feature = "tui")]
    pub(crate) tool_summaries: &'a [ToolPresentation],

}

/// Renders output and produces user input without assuming a real terminal.
#[async_trait]
pub(crate) trait Surface: Send {
    /// Whether key bindings remain live while the focused session is running a turn.
    fn accepts_input_while_busy(&self) -> bool;
    /// Whether this surface can receive explicit interactive approval gestures.
    fn interactive_approvals(&self) -> bool {
        false
    }
    /// Replaces the private approval view with pending shell and file requests in arrival order.
    async fn set_approvals(
        &mut self,
        _requests: &[rcode_protocol::ApprovalRequest],
    ) -> CoreResult<()> {
        Ok(())
    }
    /// Request identity currently presented as actionable by this surface.
    fn active_approval_id(&self) -> Option<&str> {
        None
    }
    /// Whether output and stream state are isolated into per-session transcripts.
    fn isolates_session_transcripts(&self) -> bool {
        false
    }
    /// Whether the active surface presents a status bar (`feature = "tui"`).
    #[cfg(feature = "tui")]
    fn supports_status_bar(&self) -> bool {
        false
    }
    /// Whether a visible live tool execution marker should animate (`CLI-API-10`).
    #[cfg(feature = "tui")]
    fn tool_animation_active(&self) -> bool {
        false
    }
    /// Advances local tool animation paint by one frame without transcript or runtime changes (`CLI-API-10`).
    #[cfg(feature = "tui")]
    fn tick_tool_animation(&mut self) -> CoreResult<()> {
        Ok(())
    }

    /// Writes user-visible content for the focused session; `stream_chunk` content is appended without a newline.
    async fn write(&mut self, kind: OutputKind, content: &str, stream_chunk: bool) -> CoreResult<()>;
    /// Writes a typed global operation notification; Plain retains ordinary write behavior.
    async fn write_operation(
        &mut self,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
        _notification_kind: &'static str,
        _status: ActivityStatus,
        _prefix_len: usize,
    ) -> CoreResult<()> {
        self.write(kind, content, stream_chunk).await
    }

    /// Records an accepted operation notice (TUI stores in Global/Workspace histories; Plain writes live).
    async fn record_operation_notice(
        &mut self,
        notice: OperationNoticeDelivery,
    ) -> CoreResult<()> {
        self.write_operation(
            notice.kind,
            &notice.content,
            false,
            notice.notification_kind,
            notice.status,
            notice.prefix_len,
        )
        .await
    }

    /// Updates live associated Workspace Scopes and the focused session's associated Workspace (`CLI-ACC-28`).
    async fn sync_workspace_notices(
        &mut self,
        _live_workspaces: &[ScopeId],
        _focused_workspace: Option<ScopeId>,
    ) -> CoreResult<()> {
        Ok(())
    }

    /// Writes an observable notice whose generated command syntax may be styled by TUI.
    ///
    /// Plain surfaces keep the ordinary unstyled write route.
    async fn write_syntax_notice(
        &mut self,
        kind: OutputKind,
        content: &str,
        _syntax: Option<&rcode_protocol::CommandSyntax>,
    ) -> CoreResult<()> {
        self.write_session(None, kind, content, false).await
    }


    /// Writes local feedback; surfaces without a private display route fall back to a notice.
    async fn write_private(&mut self, text: &str) -> CoreResult<()> {
        self.write(OutputKind::Notice, text, false).await
    }

    /// Writes typed private feedback; surfaces without an overlay keep the existing route.
    async fn write_private_notice(
        &mut self,
        _kind: PrivateNoticeKind,
        text: &str,
    ) -> CoreResult<()> {
        self.write_private(text).await
    }

    /// Writes an explicit command presentation to its local or session-targeted destination.
    async fn write_presentation(
        &mut self,
        _session_id: Option<&SessionId>,
        output: &rcode_protocol::CommandOutput,
    ) -> CoreResult<()> {
        self.write_private(&output.content).await
    }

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

    /// Writes a transient session error or turn notice with its typed origin.
    ///
    /// Plain surfaces keep the existing ordinary output unchanged (`CLI-API-06`).
    async fn write_session_notice(
        &mut self,
        session_id: Option<&SessionId>,
        kind: OutputKind,
        content: &str,
        _origin: SessionNoticeOrigin,
        _standard: bool,
        stream_chunk: bool,
    ) -> CoreResult<()> {
        self.write_session(session_id, kind, content, stream_chunk).await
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

    /// Writes visible provider answer output and returns its originating transcript block, if any.
    async fn write_answer(
        &mut self,
        origin: &AnswerOrigin,
        destination: Option<&SessionId>,
        content: &str,
        stream_chunk: bool,
    ) -> CoreResult<Option<AnswerOutputHandle>> {
        self.write_session_turn(
            destination,
            &origin.turn_id,
            OutputKind::Content,
            content,
            stream_chunk,
        )
        .await?;
        Ok(None)
    }
    /// Reconciles accepted text with its already-retained streamed answer (`CLI-API-03`).
    #[cfg(feature = "tui")]
    async fn reconcile_answer_stream(
        &mut self,
        _origin: &AnswerOrigin,
        _handle: &AnswerOutputHandle,
        _content: &str,
    ) -> CoreResult<bool> {
        Ok(false)
    }


    /// Marks the answer block with its validated durable final-reply identity.
    #[cfg(feature = "tui")]
    async fn mark_final_reply(
        &mut self,
        _handle: &AnswerOutputHandle,
        _anchor: TurnDisplayAnchor,
        _accepted_content: &str,
    ) -> CoreResult<bool> {
        Ok(false)
    }

    /// Closes answer streaming state for exactly one provider response.
    async fn finish_answer_stream(
        &mut self,
        _origin: &AnswerOrigin,
        _destination: Option<&SessionId>,
    ) -> CoreResult<()> {
        Ok(())
    }
    /// Writes one accepted tool presentation snapshot for live rendering (`CLI-API-10`).
    async fn write_tool_presentation(
        &mut self,
        session_id: Option<&SessionId>,
        presentation: &ToolPresentation,
        show_tool_output: bool,
    ) -> CoreResult<()> {
        if let Some((kind, text)) =
            crate::display::plain_tool_presentation(presentation, show_tool_output)
        {
            self.write_session(session_id, kind, &text, false).await?;
        }
        Ok(())
    }

    /// Shows the focused session's body-free tool presentation list (`CLI-API-10`).
    async fn show_tool_list(&mut self, rows: &[ToolPresentation]) -> CoreResult<()> {
        self.write_private(&crate::display::plain_tool_list(rows))
            .await
    }

    /// Shows one explicit tool presentation detail (`CLI-API-10`).
    async fn show_tool_detail(&mut self, detail: &ToolPresentationDetail) -> CoreResult<()> {
        self.write_private(&crate::display::plain_tool_detail(detail))
            .await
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

    /// Seeds root history and eligible child replies from a typed durable replay.
    ///
    /// The returned record IDs identify only anchors retained by this surface.
    #[cfg(feature = "tui")]
    async fn seed_session_replay(
        &mut self,
        session_id: &SessionId,
        replay: SessionReplay,
    ) -> CoreResult<Vec<String>> {
        self.seed_session_history(session_id, &replay.root_messages)
            .await?;
        Ok(Vec::new())
    }

    /// Hydrates metrics only for retained transcript anchors in this session.
    #[cfg(feature = "tui")]
    async fn hydrate_turn_footer_metrics(
        &mut self,
        _session_id: &SessionId,
        _metrics: Vec<TurnMetricsView>,
    ) -> CoreResult<()> {
        Ok(())
    }

    /// Hydrates one exact trusted selected active interval for a bound indexed live answer.
    #[cfg(feature = "tui")]
    async fn hydrate_turn_footer_status(
        &mut self,
        session_id: &SessionId,
        _anchor: &TurnDisplayAnchor,
        status: TurnMetricsView,
    ) -> CoreResult<()> {
        self.hydrate_turn_footer_metrics(session_id, vec![status])
            .await
    }

    /// Hydrates exact live-only tool intervals only for already retained tool blocks.
    #[cfg(feature = "tui")]
    async fn hydrate_tool_interval_presentations(
        &mut self,
        _session_id: &SessionId,
        _presentations: &[ToolPresentation],
    ) -> CoreResult<()> {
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

    /// Supplies the focused session's live injection snapshot for display and completion.
    fn set_injection_view(
        &mut self,
        _session_id: &SessionId,
        _targets: &[InjectionTarget],
        _pending_users: &[PendingInjection],
    ) {
    }

    /// Supplies zero-I/O workspace trust granted IDs for `/trust` permission completion.
    fn set_trust_completion_granted(
        &mut self,
        _granted: &std::collections::BTreeSet<String>,
    ) {
    }

    /// Restores a withdrawn or rejected user input into the editor draft.
    fn restore_injection_draft(&mut self, _content: String) {}

    /// Returns the current completion draft and UTF-8 byte cursor, if this surface has one.
    fn completion_draft(&self) -> Option<(String, usize)> {
        None
    }

    /// Shows one committed root ordinary user or system injection exactly once in its session
    /// transcript, preserving its original role (`CLI-API-03`).
    fn committed_injection(
        &mut self,
        _session_id: &SessionId,
        _identity: &CommittedInjectionIdentity,
        _role: InjectionRole,
        _content: &str,
    ) {
    }

    /// Removes live committed injection blocks now represented by their durable replay rows so
    /// replay keeps the persisted commit position (`CLI-API-03`).
    fn forget_committed_injections(
        &mut self,
        _session_id: &SessionId,
        _identities: &[CommittedInjectionIdentity],
    ) {
    }
    /// Echoes a submission the runtime has already allowed through input policy.
    #[cfg(feature = "tui")]
    fn echo_submitted(&mut self, _input: &str) -> std::io::Result<()> {
        Ok(())
    }


    /// Arms future input receipts after a preview is fully presented; old buffered input stays unstamped.
    fn set_input_preview_generation(&mut self, _generation: Option<u64>) {}

    /// Awaits the next user intent; `None` means end of input (EOF).
    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>>;

    /// Prepares prompt rendering before history seeding without displaying an incomplete view.
    ///
    /// Surfaces whose normal synchronization renders immediately should override this method.
    fn prepare_prompt(&mut self, view: &UiView<'_>) -> CoreResult<()> {
        self.sync(view)
    }
    /// Synchronizes session tabs, focus, and live configuration (TUI only; plain is a no-op).
    fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()>;
    #[cfg(feature = "tui")]
    /// Supplies current-session child summaries for local dynamic completion (`CLI-API-06`).
    fn set_subagents(&mut self, _children: &[SubagentSummary]) {}
    #[cfg(feature = "tui")]
    /// Mounts or retargets the private child inspector in its pending state (`CLI-API-06`).
    fn begin_subagent(&mut self, _child_agent_id: &AgentId) {}
    #[cfg(feature = "tui")]
    /// Displays or refreshes the private child inspector (`CLI-API-06`, `DIR-INV-07`).
    fn show_subagent(&mut self, _view: &SubagentView) {}
    #[cfg(feature = "tui")]
    /// Refreshes child summaries and the selected child view as one visible update (`CLI-API-06`).
    fn refresh_subagent(&mut self, children: &[SubagentSummary], view: Option<&SubagentView>) {
        self.set_subagents(children);
        if let Some(view) = view {
            self.show_subagent(view);
        }
    }
    #[cfg(feature = "tui")]
    /// Removes the private child inspector and its retained child content (`CLI-API-06`).
    fn close_subagent(&mut self) {}
}
