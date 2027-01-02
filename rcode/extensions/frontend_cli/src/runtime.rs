//! Interactive frontend state machine: command handling, scoped event rendering, and
//! prompt/turn synchronization.
//!
//! Spec: CLI-API-03..04, CLI-API-09, CLI-ACC-01..03, CLI-ACC-05..12

use crate::bus::{session_generation_fence, BusEvent, EventStreams, SequencedBusEvent};
use crate::drain::DrainControl;
use crate::bindings::CliBindings;
use crate::commands::{parse, Command};
use crate::display::{llm_error_notice, turn_error_notice};
#[cfg(all(test, feature = "tui"))]
use crate::config::CliConfig;
#[cfg(feature = "tui")]
use crate::config::ToolResultMode;
use crate::config::{canonical_data_root, read_section_with_root, CONFIG_NAMESPACE};
use crate::history::History;
#[cfg(feature = "tui")]
use crate::local_state::LocalState;
use crate::state::{lock, new_turn_id, CliState, RetryHandoff};
#[cfg(feature = "tui")]
use crate::status::{
    build_status_input, project_registered_status, safe_status_title_value,
    select_registered_status, selected_status_demand, StatusInputFacts,
};
use crate::surface::{
    AnswerOrigin, AnswerOutputHandle, CommittedInjectionIdentity, InputEvent, OperationNoticeDelivery,
    OutputKind, PrivateNoticeKind, SessionNoticeOrigin, Surface, UiView,
};
use crate::FRONTEND_SOURCE;
use rcode_core::{
    ConfigResolutionContext, ConfigSnapshot, CoreError, CoreResult, EventOwner, EventReceiver,
    HookOutcome, InterruptSignalPayload, Scope, ScopeFilter, ScopeId, HOOK_SIGNAL_INTERRUPT,
};
use rcode_protocol::hooks;
#[cfg(feature = "tui")]
use rcode_protocol::{TurnDisplayAnchor, TurnDisplayAnchorKind};
use rcode_protocol::TurnMetricsView;
#[cfg(feature = "tui")]
use rcode_protocol::{LiveSessionStatus, StatusBarRegistry, StatusSelection};
use rcode_protocol::topics;
use rcode_protocol::{
    classify_command_name, is_root_tool_presentation, session_directory_label,
    session_metadata_keys, ActivityStatus, AgentEventOwner, AgentId, CallerCommandResult,
    CommandCaller, CommandConfirmation, CommandContext, CommandHistory, CommandInputs,
    CommandInvocation, CommandKind, CommandOutput, CommandRegistry, CommandSyntax,
    CommandTerminal, FrontendOutputDisplayEvent, FrontendOutputHookPayload, ModelFieldPatch,
    ModelSpec, OperationContext, OperationId, OperationIdIssuer, OperationReloader,
    PreparedCommand, Presentation, PresentationTarget, ReloadTerminalEvent, ReloadTerminalObserver,
    SessionController, SessionId, SessionMeta,
    SessionModelPatch, SessionStore, StatusBarUpdatedEvent, ToolPresentation,
    ToolPresentationDetail, ToolPresentationStatus,
    TurnCompletionStatus, TurnId, TurnStartedEvent, TurnSubmittedEvent,
    InjectionRequest, InjectionRole, InjectionTarget, PendingInjection,
    SubagentSummary, SubagentView, TOOL_PRESENTATION_DETAIL_MAX_LIMIT,
    TOOL_PRESENTATION_PAGE_MAX_LIMIT,
};
use rcode_protocol::{ImageInput, TurnAdmissionObserver, WorkspaceScopes};
use rcode_protocol::{CommandFeedback, OperationSource};
use rcode_protocol::ApprovalOwner;
use rcode_protocol::operation_message_kinds;
#[cfg(feature = "tui")]
use rcode_protocol::TurnMetricsSummary;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::future::Future;
use std::sync::{Arc, Mutex};
use tokio::io::AsyncReadExt;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{oneshot, watch};
#[cfg(feature = "tui")]
use tokio::task::JoinSet;
#[cfg(feature = "tui")]
const TOOL_ANIMATION_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);

/// Legacy answer identity retained for error-notice counterpart matching.
type AnswerKey = (SessionId, AgentId, TurnId);
/// Exact provider response identity, including the scope which executed the turn.
type ScopedAnswerKey = (
    SessionId,
    AgentId,
    TurnId,
    ScopeId,
    Option<ScopeId>,
    Option<ScopeId>,
    Option<u64>,
);
#[cfg(feature = "tui")]
type ScopedAnswerTurnKey = (SessionId, AgentId, TurnId, ScopeId, Option<ScopeId>, Option<ScopeId>);
type ChildTerminalKey = (SessionId, ScopeId);

type StagedImages = Arc<Mutex<HashMap<SessionId, Vec<(u64, ImageInput)>>>>;
const MAX_STAGED_IMAGES: usize = 32;
const MAX_STAGED_IMAGE_BYTES: u64 = 32 * 1024 * 1024;

fn has_attachment_capacity(staged: &StagedImages, session: &SessionId) -> bool {
    lock(staged).get(session).map_or(true, |images| images.len() < MAX_STAGED_IMAGES)
}

async fn read_staged_image(path: &str) -> CoreResult<Arc<[u8]>> {
    #[cfg(windows)]
    const HOME_VAR: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const HOME_VAR: &str = "HOME";
    let home = std::env::var_os(HOME_VAR)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    let expanded = rcode_protocol::expand_tilde_str(path, home.as_deref())?;
    let file = tokio::fs::File::open(&expanded).await?;
    let mut bytes = Vec::new();
    file.take(MAX_STAGED_IMAGE_BYTES + 1).read_to_end(&mut bytes).await?;
    if bytes.len() as u64 > MAX_STAGED_IMAGE_BYTES {
        return Err(CoreError::LimitExceeded {
            resource: "attachment bytes".to_string(),
            limit: MAX_STAGED_IMAGE_BYTES as usize,
        });
    }
    Ok(bytes.into())
}

struct ImageAdmission {
    staged: StagedImages,
    session_id: SessionId,
    turn_id: TurnId,
    ids: HashSet<u64>,
}

impl TurnAdmissionObserver for ImageAdmission {
    fn accepted(&self, session_id: &SessionId, turn_id: &TurnId) {
        if session_id != &self.session_id || turn_id != &self.turn_id {
            return;
        }
        let mut staged = lock(&self.staged);
        if let Some(images) = staged.get_mut(session_id) {
            images.retain(|(id, _)| !self.ids.contains(id));
            if images.is_empty() {
                staged.remove(session_id);
            }
        }
    }
}

#[cfg(test)]
#[test]
fn image_admission_consumes_only_the_matching_batch() {
    let session = SessionId::new("one");
    let other = SessionId::new("two");
    let turn = TurnId::new("turn");
    let image = || ImageInput::Bytes { mime_type: None, bytes: vec![1].into() };
    let staged = Arc::new(Mutex::new(HashMap::from([
        (session.clone(), vec![(1, image()), (2, image()), (3, image())]),
        (other.clone(), vec![(4, image())]),
    ])));
    let observer = ImageAdmission {
        staged: Arc::clone(&staged),
        session_id: session.clone(),
        turn_id: turn.clone(),
        ids: HashSet::from([1, 2]),
    };
    observer.accepted(&other, &turn);
    observer.accepted(&session, &TurnId::new("other"));
    assert_eq!(lock(&staged)[&session].len(), 3);
    observer.accepted(&session, &turn);
    assert_eq!(lock(&staged)[&session][0].0, 3);
    assert_eq!(lock(&staged)[&other].len(), 1);
}

#[cfg(test)]
#[tokio::test]
async fn staged_image_read_rejects_oversize_files() {
    let file = tempfile::NamedTempFile::new().unwrap();
    file.as_file().set_len(MAX_STAGED_IMAGE_BYTES + 1).unwrap();
    let error = read_staged_image(file.path().to_str().unwrap()).await.unwrap_err();
    assert!(matches!(error, CoreError::LimitExceeded { .. }));
}

#[cfg(test)]
#[test]
fn attachment_capacity_is_session_scoped() {
    let session = SessionId::new("full");
    let other = SessionId::new("other");
    let image = ImageInput::Bytes { mime_type: None, bytes: vec![1].into() };
    let staged = Arc::new(Mutex::new(HashMap::from([(
        session.clone(),
        (0..MAX_STAGED_IMAGES as u64).map(|id| (id, image.clone())).collect(),
    )])));
    assert!(!has_attachment_capacity(&staged, &session));
    assert!(has_attachment_capacity(&staged, &other));
    lock(&staged).get_mut(&session).unwrap().pop();
    assert!(has_attachment_capacity(&staged, &session));
}

// Spec: CLI-API-03, PROTO-API-05
fn resolve_cli_selection(session: &SessionMeta, selection: &str) -> CoreResult<Vec<ModelSpec>> {
    if !selection.starts_with('@') {
        return ModelSpec::parse(selection).map(|model| vec![model]);
    }
    let value = session.extra.get(session_metadata_keys::SESSION_SETTINGS)
        .and_then(|settings| settings.get("agent_runtime.model_presets"))
        .cloned()
        .ok_or_else(|| CoreError::Config("session model presets are unavailable".to_string()))?;
    let presets = serde_json::from_value(value)
        .map_err(|_| CoreError::Config("invalid session model presets".to_string()))?;
    rcode_protocol::ModelPresets::new(presets)?.resolve(selection)
}

fn resolve_cli_list(session: &SessionMeta, raw: &str) -> CoreResult<Vec<ModelSpec>> {
    if !raw.split(',').any(|value| value.trim().starts_with('@')) {
        return ModelSpec::parse_list(raw);
    }
    let mut result = Vec::new();
    for selection in raw.split(',') {
        for model in resolve_cli_selection(session, selection.trim())? {
            if !result.contains(&model) {
                result.push(model);
            }
        }
    }
    if let Some(primary) = session.metadata.get(session_metadata_keys::MODEL)
        .and_then(|raw| ModelSpec::parse(raw).ok())
    {
        result.retain(|model| model != &primary);
    }
    Ok(result)
}

#[cfg(test)]
#[test]
fn cli_model_presets_use_frozen_session_settings() {
    let mut extra = serde_json::Map::new();
    extra.insert(session_metadata_keys::SESSION_SETTINGS.to_string(), serde_json::json!({
        "agent_runtime.model_presets": {
            "fast": ["p/a:default", "p/b:high"],
            "backup": ["p/b:high", "p/c:none"]
        }
    }));
    let session = SessionMeta {
        session_id: SessionId::new("session"),
        title: None,
        directory: None,
        created_at_ms: 0,
        tags: Vec::new(),
        metadata: BTreeMap::from([(session_metadata_keys::MODEL.to_string(), "p/b:high".to_string())]),
        extra,
    };
    let models = resolve_cli_list(&session, "@fast,@backup").unwrap();
    assert_eq!(models.iter().map(ToString::to_string).collect::<Vec<_>>(),
        vec!["p/a:default", "p/c:none"]);
    assert!(resolve_cli_selection(&session, "@missing").is_err());
}


#[derive(Clone, Copy)]
struct AnswerScopeContext {
    session_scope: ScopeId,
    #[cfg(feature = "tui")]
    parent_scope: Option<ScopeId>,
    #[cfg(feature = "tui")]
    event_id: u64,
}
const RECENT_ERROR_NOTICE_CAPACITY: usize = 64;
const RECENT_ERROR_NOTICE_MAX_BYTES: usize = 128 * 1024;
const LIVE_CLOSE_WATERMARK_CAPACITY: usize = 64;
const RECENT_COMMITTED_INJECTION_CAPACITY: usize = 256;

/// Deterministic root agent identity derived from a session ID (`PROTO-API-01`).
fn root_agent_id(session_id: &SessionId) -> AgentId {
    AgentId::new(format!("{}.agent-0", session_id.0))
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct CommittedInjectionKey {
    session_id: SessionId,
    agent_id: AgentId,
    execution_id: String,
    injection_id: String,
}

#[derive(Default)]
struct InjectionIdCache {
    ids: HashSet<String>,
    order: VecDeque<String>,
}

impl InjectionIdCache {
    fn contains(&self, injection_id: &str) -> bool {
        self.ids.contains(injection_id)
    }

    fn insert_bounded(&mut self, injection_id: String) {
        if !self.ids.insert(injection_id.clone()) {
            return;
        }
        self.order.push_back(injection_id);
        while self.order.len() > RECENT_COMMITTED_INJECTION_CAPACITY {
            if let Some(expired) = self.order.pop_front() {
                self.ids.remove(&expired);
            }
        }
    }
}

enum OrdinaryPromptRoute {
    LiveRoot(InjectionTarget),
    Idle,
    Unavailable,
}

#[derive(Clone, Copy)]
enum RejectedPromptRecovery {
    DraftRestored,
    ProcessRecall,
}

impl RejectedPromptRecovery {
    fn feedback(self) -> &'static str {
        match self {
            Self::DraftRestored => "draft restored",
            Self::ProcessRecall => "input retained for process recall",
        }
    }
}

/// Returns the durable committed ID of an ordinary user or system injection message.
///
/// Mandatory background report rows also carry a `turn_injection` marker but retain their own
/// tool projection, so they are excluded from ordinary-injection reconciliation.
fn durable_ordinary_injection_id(message: &rcode_protocol::DialogMessage) -> Option<&str> {
    let ordinary = match message.role {
        rcode_protocol::Role::User => true,
        rcode_protocol::Role::System => {
            !message
                .extra
                .contains_key(rcode_protocol::BGTASK_REPORT_KEY)
                && !message
                    .extra
                    .contains_key(rcode_protocol::TOOL_PRESENTATION_KEY)
        }
        rcode_protocol::Role::Assistant | rcode_protocol::Role::Tool => false,
    };
    if !ordinary {
        return None;
    }
    let id = message
        .extra
        .get("turn_injection")
        .and_then(|value| value.as_object())
        .and_then(|marker| marker.get("id"))
        .and_then(|id| id.as_str())?;
    (!id.is_empty()).then_some(id)
}

#[cfg(feature = "tui")]
const MAX_OUTSTANDING_ANSWER_OUTPUTS: usize = 256;
#[cfg(feature = "tui")]
const MAX_PENDING_TURN_FOOTER_RECORDS: usize = 2_000;
#[cfg(feature = "tui")]
const MAX_SCOPED_ANSWER_STATES: usize = 512;
#[cfg(feature = "tui")]
const MAX_SETTLED_TURN_FOOTER_RECORDS: usize = 2_000;
#[cfg(feature = "tui")]
const SESSION_REPLAY_CHILD_REPLY_LIMIT: usize = 2_000;

#[cfg(feature = "tui")]
type FooterRecordKey = (SessionId, ScopeId, String);

#[cfg(feature = "tui")]
struct PendingTurnFooterAnchor {
    anchor: TurnDisplayAnchor,
    turn_scope: ScopeId,
    turn_parent_scope: Option<ScopeId>,
}

#[cfg(feature = "tui")]
struct PendingTurnFooterRecord {
    session_scope: ScopeId,
    anchors: Vec<PendingTurnFooterAnchor>,
    metric_scope: Option<ScopeId>,
    metrics: Option<TurnMetricsView>,
    metric_parent_agent_id: Option<AgentId>,
}

#[cfg(feature = "tui")]
fn trusted_selected_status_matches(
    anchor: &TurnDisplayAnchor,
    interval_index: u32,
    status: &TurnMetricsView,
) -> bool {
    let shape_matches = match (
        anchor.parent_record_id.as_ref(),
        anchor.parent_agent_id.as_ref(),
    ) {
        (None, None) => {
            anchor.record_id == anchor.root_record_id && anchor.root_reply_ordinal.is_none()
        }
        (Some(_), Some(_)) => {
            anchor.record_id != anchor.root_record_id
                && anchor.root_reply_ordinal.is_some_and(|ordinal| ordinal > 0)
        }
        _ => false,
    };
    shape_matches
        && anchor.kind == TurnDisplayAnchorKind::FinalReply
        && anchor.interval_index == Some(interval_index)
        && status.record.record_id == anchor.record_id
        && status.record.parent_record_id == anchor.parent_record_id
        && status.record.agent_id == anchor.agent_id
        && status.record.turn_id == anchor.turn_id
        && status.record.status == TurnCompletionStatus::Completed
        && status.record.response_ledger
        && status.record.intervals.is_empty()
        && status.record.totals.completed_responses == 1
}

const MAX_CHILD_TERMINAL_CURSORS: usize = 256;

enum ChildTerminalRecord {
    Duplicate,
    Recorded(Option<ChildTerminalKey>),
}

struct LiveSessionScope {
    scope_id: ScopeId,
    generation_fence: u64,
}

impl LiveSessionScope {
    fn new(scope_id: ScopeId, generation_fence: u64) -> Self {
        Self { scope_id, generation_fence }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ErrorNoticeSource {
    LlmError,
    TurnCompleted,
}

#[derive(Clone, Copy)]
struct ErrorNoticeCandidate<'a> {
    session_id: &'a SessionId,
    agent_id: &'a AgentId,
    turn_id: &'a TurnId,
    event_id: u64,
    raw_error: &'a str,
    source: ErrorNoticeSource,
}

impl ErrorNoticeCandidate<'_> {
    fn is_default_text(self, content: &str) -> bool {
        default_error_notice_text(self.source, self.raw_error, content)
    }
}

struct RecentErrorNotice {
    identity: AnswerKey,
    raw_error: String,
    source: ErrorNoticeSource,
    destination: Option<SessionId>,
    write_session_id: Option<SessionId>,
    stream_chunk: bool,
    default_text: bool,
    rewritten_text: Option<String>,
}

impl RecentErrorNotice {
    fn matches_counterpart(
        &self,
        candidate: ErrorNoticeCandidate<'_>,
        destination: Option<&SessionId>,
        content: &str,
        candidate_default_text: bool,
    ) -> bool {
        if self.source == candidate.source
            || &self.identity.0 != candidate.session_id
            || &self.identity.1 != candidate.agent_id
            || &self.identity.2 != candidate.turn_id
            || self.raw_error != candidate.raw_error
            || self.destination.as_ref() != destination
        {
            return false;
        }
        if self.default_text && candidate_default_text {
            return true;
        }
        if self.default_text {
            default_error_notice_text(self.source, &self.raw_error, content)
        } else {
            self.rewritten_text.as_deref() == Some(content)
        }
    }
}

fn default_error_notice_text(
    source: ErrorNoticeSource,
    raw_error: &str,
    content: &str,
) -> bool {
    let prefix = match source {
        ErrorNoticeSource::LlmError => crate::display::LLM_ERROR_PREFIX,
        ErrorNoticeSource::TurnCompleted => crate::display::TURN_FAILED_PREFIX,
    };
    content.strip_prefix(prefix) == Some(raw_error)
}

fn answer_key(session_id: &SessionId, agent_id: &AgentId, turn_id: &TurnId) -> AnswerKey {

    (session_id.clone(), agent_id.clone(), turn_id.clone())
}

fn scoped_answer_key(
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    turn_scope: ScopeId,
    parent_scope: Option<ScopeId>,
    session_scope: Option<ScopeId>,
    llm_call_id: Option<u64>,
) -> ScopedAnswerKey {
    (
        session_id.clone(),
        agent_id.clone(),
        turn_id.clone(),
        turn_scope,
        parent_scope,
        session_scope,
        llm_call_id,
    )
}

fn scoped_answer_key_matches_turn(
    key: &ScopedAnswerKey,
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    turn_scope: ScopeId,
    parent_scope: Option<ScopeId>,
) -> bool {
    &key.0 == session_id
        && &key.1 == agent_id
        && &key.2 == turn_id
        && key.3 == turn_scope
        && key.4 == parent_scope
}

#[cfg(feature = "tui")]
fn footer_record_key(
    session_id: &SessionId,
    session_scope: ScopeId,
    record_id: &str,
) -> FooterRecordKey {
    (session_id.clone(), session_scope, record_id.to_string())
}

enum LineOutcome {
    Continue,
    Exit,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OwnerPromptReadiness {
    Ready,
    Busy,
}

struct RetryOutcome {
    session_id: SessionId,
    turn_id: TurnId,
    operation_id: OperationId,
    live_scope: Option<ScopeId>,
    event_floor: Option<u64>,
    result: CoreResult<()>,
    is_retry: bool,
    creation_trust_summary: Option<String>,
}

/// Transient undelivered creation trust summary bound to one live session incarnation.
struct PendingCreationTrust {
    scope_id: Option<ScopeId>,
    text: String,
}

const WORKSPACE_TRUST_TEXT_PREFIX: &str = "[workspace] Trust: ";

fn workspace_trust_notice_text(summary: &str) -> String {
    format!("{WORKSPACE_TRUST_TEXT_PREFIX}{summary} · Manage with /trust")
}

fn take_new_trust_presentation(output: &mut CommandOutput) -> Option<String> {
    let is_trust_message = output.presentation.as_ref().is_some_and(|presentation| {
        presentation.target == PresentationTarget::Message
            && presentation
                .plain_text()
                .starts_with(WORKSPACE_TRUST_TEXT_PREFIX)
    });
    if is_trust_message {
        output
            .presentation
            .take()
            .map(|presentation| presentation.plain_text())
    } else {
        None
    }
}

/// Attempts to cancel the exact CLI-issued retry turn through the controller.
async fn cancel_retry_turn(
    controller: &dyn SessionController,
    issuer: &OperationIdIssuer,
    source: OperationSource,
    session_id: &SessionId,
    turn_id: &TurnId,
) -> bool {
    let Ok(operation_id) = issuer.issue() else {
        return false;
    };
    let operation = OperationContext::new(operation_id).with_source(source);
    matches!(
        controller
            .cancel_turn(operation, session_id, Some(turn_id))
            .await,
        Ok(result) if result.outcome.accepted
    )
}

/// Resolves once the interrupt hook (or pre-handoff check) requested cancellation.
async fn wait_for_retry_cancel_requested(
    state: &Arc<Mutex<CliState>>,
    turn_id: &TurnId,
    cancel_notify: &tokio::sync::Notify,
) {
    loop {
        let notified = cancel_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let requested = {
            let state = lock(state);
            match state.retry_handoffs.get(turn_id) {
                Some(handoff) => Some(handoff.cancel_requested),
                None => None,
            }
        };
        match requested {
            Some(false) => {}
            Some(true) | None => return,
        }
        notified.await;
    }
}

type RetryStartedReceiver = EventReceiver<TurnStartedEvent>;
type RetryStatusReceiver = EventReceiver<StatusBarUpdatedEvent>;

async fn next_started_retry_signal(
    receiver: &mut Option<RetryStartedReceiver>,
    session_id: &SessionId,
    turn_id: &TurnId,
) -> bool {
    let Some(inner) = receiver.as_mut() else {
        return std::future::pending::<bool>().await;
    };
    let closed = loop {
        match inner.recv().await {
            Some(envelope)
                if &envelope.payload.session_id == session_id
                    && &envelope.payload.turn_id == turn_id =>
            {
                break false;
            }
            Some(_) => continue,
            None => break true,
        }
    };
    if closed {
        *receiver = None;
        return false;
    }
    true
}

async fn next_status_retry_signal(
    receiver: &mut Option<RetryStatusReceiver>,
    session_id: &SessionId,
) -> bool {
    let Some(inner) = receiver.as_mut() else {
        return std::future::pending::<bool>().await;
    };
    let closed = loop {
        match inner.recv().await {
            Some(envelope)
                if envelope.payload.session_id.as_ref() == Some(session_id)
                    && envelope.payload.key.as_deref() == Some("session_state") =>
            {
                break false;
            }
            Some(_) => continue,
            None => break true,
        }
    };
    if closed {
        *receiver = None;
        return false;
    }
    true
}

async fn wait_for_retry_handoff_signal(
    started: &mut Option<RetryStartedReceiver>,
    status: &mut Option<RetryStatusReceiver>,
    session_id: &SessionId,
    turn_id: &TurnId,
) -> bool {
    loop {
        if started.is_none() && status.is_none() {
            return false;
        }
        tokio::select! {
            biased;
            matched = next_started_retry_signal(started, session_id, turn_id) => {
                if matched {
                    return true;
                }
            }
            matched = next_status_retry_signal(status, session_id) => {
                if matched {
                    return true;
                }
            }
        }
    }
}

/// Runs one CLI-originated retry handoff, carrying any pending cancellation across the
/// controller reservation boundary and releasing the retained producer permit on settlement.
async fn run_retry_worker(
    scope: Scope,
    controller: Arc<dyn SessionController>,
    issuer: Arc<OperationIdIssuer>,
    source: OperationSource,
    state: Arc<Mutex<CliState>>,
    operation: OperationContext,
    session_id: SessionId,
    turn_id: TurnId,
    cancel_notify: Arc<tokio::sync::Notify>,
) -> CoreResult<()> {
    let bus = scope.event_bus();
    let mut started = bus
        .subscribe(&topics::SESSION_TURN_STARTED, ScopeFilter::All)
        .ok();
    let mut status = bus
        .subscribe(&topics::STATUS_BAR_UPDATED, ScopeFilter::All)
        .ok();
    let future = controller.retry_turn(
        operation,
        &session_id,
        turn_id.clone(),
        FRONTEND_SOURCE.to_string(),
    );
    tokio::pin!(future);
    let mut cancel_requested = false;
    let mut cancel_accepted = false;
    let result = loop {
        if !cancel_requested {
            tokio::select! {
                biased;
                result = &mut future => break result.map(|_| ()),
                _ = wait_for_retry_cancel_requested(&state, &turn_id, &cancel_notify) => {
                    cancel_requested = true;
                }
            }
            continue;
        }
        if !cancel_accepted {
            if cancel_retry_turn(
                controller.as_ref(),
                &issuer,
                source,
                &session_id,
                &turn_id,
            )
            .await
            {
                cancel_accepted = true;
                continue;
            }
            tokio::select! {
                biased;
                result = &mut future => break result.map(|_| ()),
                matched = wait_for_retry_handoff_signal(
                    &mut started,
                    &mut status,
                    &session_id,
                    &turn_id,
                ) => {
                    if !matched {
                        break future.await.map(|_| ());
                    }
                }
            }
        } else {
            break future.await.map(|_| ());
        }
    };
    let handoff = {
        let mut state = lock(&state);
        state.retry_handoffs.remove(&turn_id)
    };
    drop(handoff);
    result
}

enum Step {
    Cancelled,
    IngressClosed,
    ConfigChanged(bool),
    Event(CoreResult<Option<SequencedBusEvent>>),
    RetryCompleted(Option<RetryOutcome>),
    ApprovalChanged(Option<u64>),
    Input(CoreResult<Option<InputEvent>>),
    ModelCatalogChanged,
    ToolAnimationTick,
    InjectionRefreshTick,
    #[cfg(feature = "tui")]
    SummaryHydration(Option<SummaryHydrationResult>),
    #[cfg(feature = "tui")]
    ContextHydration(Option<ContextHydrationResult>),
    #[cfg(feature = "tui")]
    LiveStatusHydration(Option<LiveStatusHydrationResult>),
    #[cfg(feature = "tui")]
    LiveSessionCountHydration(Option<LiveSessionCountHydrationResult>),
    SubagentHydration(bool),
    SubagentRecheck,
}
#[derive(Clone, Debug, PartialEq, Eq)]
struct SubagentFocusKey {
    session_id: SessionId,
    scope_id: ScopeId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SubagentHydrationRequest {
    focus: SubagentFocusKey,
    #[cfg(feature = "tui")]
    focus_generation: u64,
    #[cfg(feature = "tui")]
    selection_generation: u64,
    #[cfg(feature = "tui")]
    revision: u64,
    selected_child: Option<AgentId>,
}

#[cfg(feature = "tui")]
impl SubagentHydrationRequest {
    fn same_target(&self, other: &Self) -> bool {
        self.focus == other.focus
            && self.focus_generation == other.focus_generation
            && self.selection_generation == other.selection_generation
            && self.selected_child == other.selected_child
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SubagentReadStatus {
    Available,
    Unsupported,
    Missing,
    Failed,
    Stale,
}

#[cfg(feature = "tui")]
fn next_subagent_recheck() -> tokio::time::Instant {
    tokio::time::Instant::now() + std::time::Duration::from_millis(500)
}

#[derive(Clone)]
struct SubagentHydrationResult {
    #[cfg(feature = "tui")]
    request: SubagentHydrationRequest,
    list_status: SubagentReadStatus,
    children: Vec<SubagentSummary>,
    view_status: Option<SubagentReadStatus>,
    view: Option<SubagentView>,
}
#[cfg(feature = "tui")]
#[derive(Clone)]
enum SubagentHydrationCommand {
    Idle,
    Stop,
    Refresh(SubagentHydrationRequest),
}

fn sort_subagent_summaries(children: &mut [SubagentSummary]) {
    children.sort_by(|left, right| {
        right
            .resumed_at
            .or(right.created_at)
            .cmp(&left.resumed_at.or(left.created_at))
    });
}

#[cfg(feature = "tui")]
fn next_running_subagent(
    summaries: &[SubagentSummary],
    selected: Option<&AgentId>,
    backwards: bool,
) -> Option<AgentId> {
    let len = summaries.len();
    if len == 0 {
        return None;
    }
    let current = selected.and_then(|selected| {
        summaries
            .iter()
            .position(|child| &child.child_agent_id == selected)
    });
    let target = |index: usize| {
        let child = &summaries[index];
        child.running && selected != Some(&child.child_agent_id)
    };
    let index = match (current, backwards) {
        (Some(index), false) => (1..=len)
            .map(|step| (index + step) % len)
            .find(|&index| target(index)),
        (Some(index), true) => (1..=len)
            .map(|step| (index + len - step) % len)
            .find(|&index| target(index)),
        (None, false) => (0..len).find(|&index| target(index)),
        (None, true) => (0..len).rev().find(|&index| target(index)),
    }?;
    Some(summaries[index].child_agent_id.clone())
}

async fn load_subagent_hydration(
    controller: Option<Arc<dyn SessionController>>,
    request: SubagentHydrationRequest,
) -> SubagentHydrationResult {
    let empty_result = |list_status, view_status| SubagentHydrationResult {
        #[cfg(feature = "tui")]
        request: request.clone(),
        list_status,
        children: Vec::new(),
        view_status,
        view: None,
    };
    let Some(controller) = controller else {
        return empty_result(
            SubagentReadStatus::Failed,
            request
                .selected_child
                .as_ref()
                .map(|_| SubagentReadStatus::Failed),
        );
    };

    match controller
        .read_live_session_status(&request.focus.session_id, false)
        .await
    {
        Ok(Some(status)) if status.scope_id == request.focus.scope_id => {}
        Ok(Some(_)) | Ok(None) => {
            return empty_result(
                SubagentReadStatus::Stale,
                request
                    .selected_child
                    .as_ref()
                    .map(|_| SubagentReadStatus::Stale),
            );
        }
        Err(_) => {
            return empty_result(
                SubagentReadStatus::Failed,
                request
                    .selected_child
                    .as_ref()
                    .map(|_| SubagentReadStatus::Failed),
            );
        }
    }

    let (list_status, mut children) = match controller
        .list_subagents(&request.focus.session_id)
        .await
    {
        Ok(Some(children)) => (SubagentReadStatus::Available, children),
        Ok(None) => (SubagentReadStatus::Unsupported, Vec::new()),
        Err(_) => (SubagentReadStatus::Failed, Vec::new()),
    };
    let (view_status, view) = match request.selected_child.as_ref() {
        None => (None, None),
        Some(child_id)
            if list_status == SubagentReadStatus::Available
                && !children
                    .iter()
                    .any(|child| &child.child_agent_id == child_id) =>
        {
            (Some(SubagentReadStatus::Missing), None)
        }
        Some(child_id) => match controller
            .inspect_subagent(&request.focus.session_id, child_id)
            .await
        {
            Ok(Some(view)) if &view.summary.child_agent_id == child_id => {
                (Some(SubagentReadStatus::Available), Some(view))
            }
            Ok(Some(_)) | Ok(None) => (Some(SubagentReadStatus::Missing), None),
            Err(_) => (Some(SubagentReadStatus::Failed), None),
        },
    };
    match controller
        .read_live_session_status(&request.focus.session_id, false)
        .await
    {
        Ok(Some(status)) if status.scope_id == request.focus.scope_id => {}
        Ok(Some(_)) | Ok(None) => {
            return empty_result(
                SubagentReadStatus::Stale,
                request
                    .selected_child
                    .as_ref()
                    .map(|_| SubagentReadStatus::Stale),
            );
        }
        Err(_) => {
            return empty_result(
                SubagentReadStatus::Failed,
                request
                    .selected_child
                    .as_ref()
                    .map(|_| SubagentReadStatus::Failed),
            );
        }
    }

    if let Some(view) = view.as_ref() {
        if let Some(child) = children
            .iter_mut()
            .find(|child| child.child_agent_id == view.summary.child_agent_id)
        {
            *child = view.summary.clone();
        }
    }
    sort_subagent_summaries(&mut children);
    SubagentHydrationResult {
        #[cfg(feature = "tui")]
        request,
        list_status,
        children,
        view_status,
        view,
    }
}

#[cfg(feature = "tui")]
async fn run_subagent_hydration_worker(
    controller: Option<Arc<dyn SessionController>>,
    mut requests: watch::Receiver<SubagentHydrationCommand>,
    results: watch::Sender<Option<SubagentHydrationResult>>,
) {
    let mut command = requests.borrow_and_update().clone();
    loop {
        match command {
            SubagentHydrationCommand::Idle => {
                if requests.changed().await.is_err() {
                    return;
                }
                command = requests.borrow_and_update().clone();
            }
            SubagentHydrationCommand::Stop => return,
            SubagentHydrationCommand::Refresh(current) => {
                let query = load_subagent_hydration(controller.clone(), current.clone());
                tokio::pin!(query);
                loop {
                    tokio::select! {
                        biased;
                        changed = requests.changed() => {
                            if changed.is_err() {
                                return;
                            }
                            let next = requests.borrow_and_update().clone();
                            match next {
                                SubagentHydrationCommand::Refresh(next)
                                    if next.same_target(&current) => {}
                                next => {
                                    command = next;
                                    break;
                                }
                            }
                        }
                        result = &mut query => {
                            command = match requests.borrow().clone() {
                                SubagentHydrationCommand::Refresh(latest)
                                    if latest.same_target(&current) =>
                                {
                                    results.send_replace(Some(result));
                                    if latest.revision > current.revision {
                                        SubagentHydrationCommand::Refresh(latest)
                                    } else {
                                        SubagentHydrationCommand::Idle
                                    }
                                }
                                next => next,
                            };
                            break;
                        }
                    }
                }
            }
        }
    }
}


#[cfg(feature = "tui")]
#[derive(Clone, PartialEq, Eq)]
struct SummaryHydrationKey {
    session_id: SessionId,
    scope_id: Option<ScopeId>,
    top_template: Vec<String>,
    bottom_template: Vec<String>,
}

#[cfg(feature = "tui")]
struct SummaryHydrationResult {
    generation: u64,
    key: SummaryHydrationKey,
    summary: Option<TurnMetricsSummary>,
}

#[cfg(feature = "tui")]
struct SummaryHydrationCache {
    generation: u64,
    key: SummaryHydrationKey,
    summary: Option<TurnMetricsSummary>,
}

#[cfg(feature = "tui")]
#[derive(Clone, PartialEq, Eq)]
struct ContextHydrationKey {
    session_id: SessionId,
    scope_id: Option<ScopeId>,
    top_template: Vec<String>,
    bottom_template: Vec<String>,
}

#[cfg(feature = "tui")]
struct ContextHydrationResult {
    generation: u64,
    key: ContextHydrationKey,
    context: Option<rcode_protocol::ContextStatus>,
}

#[cfg(feature = "tui")]
struct ContextHydrationCache {
    generation: u64,
    key: ContextHydrationKey,
    context: Option<rcode_protocol::ContextStatus>,
}

#[cfg(feature = "tui")]
#[derive(Clone, PartialEq, Eq)]
struct LiveStatusHydrationKey {
    session_id: SessionId,
    include_background_busy: bool,
    scope_id: Option<ScopeId>,
}

#[cfg(feature = "tui")]
struct LiveStatusHydrationResult {
    generation: u64,
    key: LiveStatusHydrationKey,
    status: Option<LiveSessionStatus>,
}

#[cfg(feature = "tui")]
struct LiveStatusHydrationCache {
    generation: u64,
    key: LiveStatusHydrationKey,
    status: Option<LiveSessionStatus>,
}

#[cfg(feature = "tui")]
struct LiveSessionCountHydrationResult {
    generation: u64,
    count: Option<usize>,
}

#[cfg(feature = "tui")]
struct LiveSessionCountHydrationCache {
    generation: u64,
    count: Option<usize>,
}

#[cfg(feature = "tui")]
type SummaryHydrationFuture = tokio::task::JoinHandle<SummaryHydrationResult>;

#[cfg(feature = "tui")]
type ContextHydrationFuture = tokio::task::JoinHandle<ContextHydrationResult>;

#[cfg(feature = "tui")]
type LiveStatusHydrationFuture = tokio::task::JoinHandle<LiveStatusHydrationResult>;

#[cfg(feature = "tui")]
type LiveSessionCountHydrationFuture =
    tokio::task::JoinHandle<LiveSessionCountHydrationResult>;

/// Deferred history failure so the admission permit releases before any awaited notice.
enum HistoryFailure {
    Save,
    Load,
}

enum LocalMessage<'a> {
    ObservableNotice {
        kind: OutputKind,
        session_id: Option<SessionId>,
        text: &'a str,
        syntax: Option<&'a CommandSyntax>,
    },
    PrivateCommand(CommandOutput),
    PrivateNotice {
        kind: PrivateNoticeKind,
        text: &'a str,
    },
}
struct ArmedCommandConfirmation {
    command_name: String,
    generation: u64,
}

/// Drives one interactive frontend instance over an injected or process terminal.
struct ReloadTerminalSlot(Mutex<Option<oneshot::Sender<ReloadTerminalEvent>>>);

impl ReloadTerminalObserver for ReloadTerminalSlot {
    fn deliver_reserved(&self, event: ReloadTerminalEvent) {
        if let Some(sender) = lock(&self.0).take() {
            let _ = sender.send(event);
        }
    }
}

struct ReloadTerminalReservation(Arc<AtomicBool>);

impl Drop for ReloadTerminalReservation {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

pub(crate) struct Ui {
    scope: Scope,
    operation_issuer: Arc<OperationIdIssuer>,
    operation_source: OperationSource,
    reload_terminal_reservation: Arc<AtomicBool>,
    state: Arc<Mutex<CliState>>,
    control: Arc<DrainControl>,
    startup_directory: Option<PathBuf>,
    resolution: Arc<ConfigResolutionContext>,
    command_registry: Arc<CommandRegistry>,
    surface: Box<dyn Surface>,
    approval_owner: Option<Arc<ApprovalOwner>>,
    approval_revision: u64,
    events: EventStreams,
    config_rx: watch::Receiver<Arc<ConfigSnapshot>>,
    config_watch_open: bool,
    config_version: u64,
    history_failure_generation: u64,
    #[cfg(feature = "tui")]
    parsed_config_snapshot: Arc<ConfigSnapshot>,
    command_inputs: Arc<CommandInputs>,
    command_inputs_key: Option<(String, usize)>,
    #[cfg(feature = "tui")]
    model_catalog: Arc<rcode_protocol::ModelCatalogCompletionCandidates>,
    #[cfg(feature = "tui")]
    _model_catalog_watch: Arc<dyn Fn() + Send + Sync>,
    #[cfg(feature = "tui")]
    model_catalog_wake_rx: tokio::sync::mpsc::Receiver<()>,
    #[cfg(feature = "tui")]
    subagent_focus: Option<SubagentFocusKey>,
    #[cfg(feature = "tui")]
    subagent_focus_generation: u64,
    #[cfg(feature = "tui")]
    subagent_selection_generation: u64,
    #[cfg(feature = "tui")]
    subagent_revision: u64,
    #[cfg(feature = "tui")]
    subagent_applied_revision: u64,
    #[cfg(feature = "tui")]
    subagent_recheck_at: Option<tokio::time::Instant>,
    #[cfg(feature = "tui")]
    tool_animation_deadline: Option<tokio::time::Instant>,
    #[cfg(feature = "tui")]
    subagent_inspector_open: bool,
    #[cfg(feature = "tui")]
    subagent_selected: Option<AgentId>,
    #[cfg(feature = "tui")]
    subagent_summaries: Vec<SubagentSummary>,
    #[cfg(feature = "tui")]
    subagent_request: watch::Sender<SubagentHydrationCommand>,
    #[cfg(feature = "tui")]
    subagent_request_rx: Option<watch::Receiver<SubagentHydrationCommand>>,
    #[cfg(feature = "tui")]
    subagent_result_tx: watch::Sender<Option<SubagentHydrationResult>>,
    #[cfg(feature = "tui")]
    subagent_results: watch::Receiver<Option<SubagentHydrationResult>>,
    #[cfg(feature = "tui")]
    subagent_worker: JoinSet<()>,
    #[cfg(feature = "tui")]
    subagent_results_open: bool,

    retry_completion_tx: tokio::sync::mpsc::UnboundedSender<RetryOutcome>,
    retry_completions: tokio::sync::mpsc::UnboundedReceiver<RetryOutcome>,
    retry_in_flight: usize,
    /// Focused sessions whose terminal event arrived before the owner confirmed worker idle.
    awaiting_owner_idle: HashSet<SessionId>,
    command_caller: CommandCaller,
    pending_confirmation: Option<ArmedCommandConfirmation>,
    next_confirmation_generation: Option<u64>,
    command_view: crate::commands::CommandView,
    open_streams: HashSet<Option<SessionId>>,
    stored_only_sessions: HashSet<SessionId>,
    seeded_history: HashSet<SessionId>,
    /// Deleted IDs reject queued output until a later event generation or fresh discovery.
    active_operations: HashSet<OperationId>,
    pending_focus_operation: Option<OperationId>,
    pending_creation_trust: HashMap<SessionId, PendingCreationTrust>,
    accepted_create_sessions: HashMap<OperationId, SessionId>,
    unpaired_new_trust: HashMap<OperationId, String>,
    deleted_sessions: HashMap<SessionId, u64>,
    session_event_floor: HashMap<SessionId, u64>,
    /// Submission envelope fence for output without a live scope binding.
    session_turn_submission_fences: HashMap<SessionId, u64>,
    staged_images: StagedImages,
    next_image_id: u64,
    /// Parent agent observed for an unbound active turn, anchoring subagent notices.
    unbound_turn_agents: HashMap<SessionId, AgentId>,
    child_agents: HashMap<SessionId, HashSet<AgentId>>,
    tool_presentations: HashMap<(SessionId, String), ToolPresentation>,
    #[cfg(feature = "tui")]
    tool_summaries: Vec<ToolPresentation>,
    #[cfg(feature = "tui")]
    local_state_dir: Option<PathBuf>,
    #[cfg(feature = "tui")]
    local_state: Option<LocalState>,
    #[cfg(feature = "tui")]
    observed_focus: Option<SessionId>,
    #[cfg(feature = "tui")]
    summary_hydration_generation: u64,
    #[cfg(feature = "tui")]
    summary_hydration_key: Option<SummaryHydrationKey>,
    #[cfg(feature = "tui")]
    summary_hydration_future: Option<SummaryHydrationFuture>,
    #[cfg(feature = "tui")]
    summary_hydration_cache: Option<SummaryHydrationCache>,
    #[cfg(feature = "tui")]
    context_hydration_generation: u64,
    #[cfg(feature = "tui")]
    context_hydration_key: Option<ContextHydrationKey>,
    #[cfg(feature = "tui")]
    context_hydration_future: Option<ContextHydrationFuture>,
    #[cfg(feature = "tui")]
    context_hydration_cache: Option<ContextHydrationCache>,
    #[cfg(feature = "tui")]
    live_status_hydration_generation: u64,
    #[cfg(feature = "tui")]
    live_status_hydration_key: Option<LiveStatusHydrationKey>,
    #[cfg(feature = "tui")]
    live_status_hydration_future: Option<LiveStatusHydrationFuture>,
    #[cfg(feature = "tui")]
    live_status_hydration_cache: Option<LiveStatusHydrationCache>,
    #[cfg(feature = "tui")]
    live_session_count_generation: u64,
    #[cfg(feature = "tui")]
    live_session_count_demanded: bool,
    #[cfg(feature = "tui")]
    live_session_count_future: Option<LiveSessionCountHydrationFuture>,
    #[cfg(feature = "tui")]
    live_session_count_cache: Option<LiveSessionCountHydrationCache>,
    /// Calls whose answer text was already rendered as stream chunks; cleared when that call's
    /// completion is handled so only the same call is deduplicated.
    streamed_answers: HashSet<ScopedAnswerKey>,
    /// Exact turn scopes whose latest provider response was rendered for root fallback dedup.
    rendered_answers: HashSet<ScopedAnswerKey>,
    /// Latest accepted answer visibility signal for turn fallback, separate from per-call repair state.
    #[cfg(feature = "tui")]
    latest_completed_answer_rendered: HashMap<ScopedAnswerTurnKey, (u64, bool)>,
    /// Recently written counterpart notices; bounded so eviction can only leave duplicates visible.
    recent_error_notices: VecDeque<RecentErrorNotice>,
    /// Live closes fence only diagnostic receipt matching; event handling remains unaffected.
    live_close_watermarks: VecDeque<(SessionId, u64)>,
    evicted_live_close_floor: Option<u64>,
    /// Display destinations changed by output hooks, so each projected block can be closed.
    turn_redirects: HashMap<(SessionId, TurnId), HashSet<Option<SessionId>>>,
    answer_output_handles: HashMap<ScopedAnswerKey, AnswerOutputHandle>,
    child_terminal_cursors: HashMap<ChildTerminalKey, u64>,
    child_terminal_cursor_order: VecDeque<ChildTerminalKey>,
    #[cfg(feature = "tui")]
    answer_output_handle_order: VecDeque<ScopedAnswerKey>,
    #[cfg(feature = "tui")]
    answer_state_event_ids: HashMap<ScopedAnswerKey, u64>,
    #[cfg(feature = "tui")]
    pending_turn_footer_records: HashMap<FooterRecordKey, PendingTurnFooterRecord>,
    #[cfg(feature = "tui")]
    pending_turn_footer_record_order: VecDeque<FooterRecordKey>,
    #[cfg(feature = "tui")]
    settled_turn_footer_records: HashSet<FooterRecordKey>,
    #[cfg(feature = "tui")]
    settled_turn_footer_record_order: VecDeque<FooterRecordKey>,
    live_session_scopes: HashMap<SessionId, LiveSessionScope>,
    session_workspaces: HashMap<SessionId, Scope>,
    last_workspace_view: Option<(Vec<ScopeId>, Option<ScopeId>)>,
    /// Last focused session for which an injection snapshot was supplied to the surface.
    injection_view_session: Option<SessionId>,
    injection_view_dirty: bool,
    injection_view_has_targets: bool,
    injection_updated_lag_seen: u64,
    recent_committed_injections: HashSet<CommittedInjectionKey>,
    recent_committed_injection_order: VecDeque<CommittedInjectionKey>,
    reconciled_injection_ids: HashMap<SessionId, InjectionIdCache>,
    deferred_history_replay: HashSet<SessionId>,
    /// Temporary TUI-local `/thinking` choice; `None` follows the effective configuration.
    #[cfg(feature = "tui")]
    thinking_override: Option<bool>,
    /// Temporary TUI-local `/toolresult` choice; `None` follows the effective configuration.
    #[cfg(feature = "tui")]
    tool_result_mode_override: Option<ToolResultMode>,
    interrupt_count: u64,
}

impl Ui {
    #[cfg(feature = "tui")]
    fn tool_animation_deadline(&mut self) -> Option<tokio::time::Instant> {
        if !self.surface.tool_animation_active() {
            self.tool_animation_deadline = None;
            return None;
        }
        Some(
            *self
                .tool_animation_deadline
                .get_or_insert_with(|| {
                    tokio::time::Instant::now() + TOOL_ANIMATION_INTERVAL
                }),
        )
    }

    #[cfg(feature = "tui")]
    fn tick_tool_animation(&mut self) -> CoreResult<()> {
        let now = tokio::time::Instant::now();
        let next = self
            .tool_animation_deadline
            .and_then(|deadline| {
                let next = deadline + TOOL_ANIMATION_INTERVAL;
                (next > now).then_some(next)
            })
            .unwrap_or(now + TOOL_ANIMATION_INTERVAL);
        self.tool_animation_deadline = Some(next);
        self.surface.tick_tool_animation()
    }

    fn active_surface_is_tui(surface: &dyn Surface) -> bool {
        #[cfg(feature = "tui")]
        {
            surface.supports_status_bar()
        }
        #[cfg(not(feature = "tui"))]
        {
            let _ = surface;
            false
        }
    }
    #[cfg(feature = "tui")]
    fn subscribe_model_catalog(
        scope: &Scope,
    ) -> (
        Arc<rcode_protocol::ModelCatalogCompletionCandidates>,
        Arc<dyn Fn() + Send + Sync>,
        tokio::sync::mpsc::Receiver<()>,
    ) {
        let (wake_tx, wake_rx) = tokio::sync::mpsc::channel(1);
        let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            let _ = wake_tx.try_send(());
        });
        let mut candidates = scope
            .service::<rcode_protocol::ProviderRegistry>()
            .map(|registry| {
                registry.watch_model_catalog(&wake);
                rcode_protocol::model_catalog_completion_candidates(
                    &registry.model_catalog_snapshot(),
                )
            })
            .unwrap_or_default();
        if let Some(controller) = scope.service::<dyn SessionController>() {
            let presets = controller.available_model_presets();
            rcode_protocol::append_model_preset_candidates(&mut candidates, &presets);
        }
        (Arc::new(candidates), wake, wake_rx)
    }

    fn refresh_model_catalog_projection(&mut self, changed_provider: Option<&str>) {
        #[cfg(feature = "tui")]
        {
            while self.model_catalog_wake_rx.try_recv().is_ok() {}
            let snapshot = self
                .scope
                .service::<rcode_protocol::ProviderRegistry>()
                .map(|registry| registry.model_catalog_snapshot());
            if let Some(provider_id) = changed_provider {
                let was_visible = self
                    .model_catalog
                    .providers
                    .iter()
                    .any(|provider| provider.value == provider_id);
                let is_visible = snapshot.as_ref().is_some_and(|snapshot| {
                    snapshot
                        .providers
                        .iter()
                        .any(|provider| provider.provider_id == provider_id)
                });
                if !was_visible && !is_visible {
                    return;
                }
            }
            let mut candidates = snapshot
                .as_ref()
                .map(rcode_protocol::model_catalog_completion_candidates)
                .unwrap_or_default();
            if let Some(controller) = self.scope.service::<dyn SessionController>() {
                let presets = controller.available_model_presets();
                rcode_protocol::append_model_preset_candidates(&mut candidates, &presets);
            }
            self.model_catalog = Arc::new(candidates);
        }
        #[cfg(not(feature = "tui"))]
        let _ = changed_provider;
    }


    pub(crate) fn new(
        scope: Scope,
        state: Arc<Mutex<CliState>>,
        control: Arc<DrainControl>,
        surface: Box<dyn Surface>,
        events: EventStreams,
        resolution: Arc<ConfigResolutionContext>,
    ) -> Self {
        let operation_issuer =
            scope.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
        let config_rx = scope.config_store().subscribe();
        let config_snapshot = scope.config();
        let startup_directory = std::env::current_dir().ok().map(|directory| {
            directory.canonicalize().unwrap_or(directory)
        });
        {
            let mut state = lock(&state);
            if state.preferred_session_directory.is_none() {
                state.preferred_session_directory = startup_directory.clone();
            }
        }
        let config_version = config_snapshot.version();
        let tui = Self::active_surface_is_tui(surface.as_ref());
        let operation_source = OperationSource::cli(tui);
        let command_registry = scope
            .service::<CommandRegistry>()
            .unwrap_or_else(|| Arc::new(CommandRegistry::new()));
        let (retry_completion_tx, retry_completions) = tokio::sync::mpsc::unbounded_channel();
        let command_view =
            crate::commands::command_view(Some(command_registry.as_ref()), tui);
        #[cfg(feature = "tui")]
        let (model_catalog, model_catalog_watch, model_catalog_wake_rx) =
            Self::subscribe_model_catalog(&scope);

        #[cfg(feature = "tui")]
        let (subagent_request, subagent_request_rx) =
            watch::channel(SubagentHydrationCommand::Idle);
        #[cfg(feature = "tui")]
        let (subagent_result_tx, subagent_results) = watch::channel(None);
        Self {
            scope,
            approval_owner: None,
            approval_revision: 0,
            state,
            startup_directory,
            operation_issuer,
            operation_source,
            reload_terminal_reservation: Arc::new(AtomicBool::new(false)),
            control,
            resolution,
            surface,
            events,
            config_rx,
            config_watch_open: true,
            config_version,
            history_failure_generation: 0,
            #[cfg(feature = "tui")]
            parsed_config_snapshot: config_snapshot,
            command_inputs: Arc::new(CommandInputs::default()),
            command_inputs_key: None,
            #[cfg(feature = "tui")]
            model_catalog,
            #[cfg(feature = "tui")]
            _model_catalog_watch: model_catalog_watch,
            #[cfg(feature = "tui")]
            model_catalog_wake_rx,

            command_registry,
            retry_completion_tx,
            retry_completions,
            retry_in_flight: 0,
            awaiting_owner_idle: HashSet::new(),
            command_caller: CommandCaller::with_source(operation_source),
            pending_confirmation: None,
            next_confirmation_generation: Some(1),
            command_view,
            open_streams: HashSet::new(),
            stored_only_sessions: HashSet::new(),
            active_operations: HashSet::new(),
            pending_focus_operation: None,
            pending_creation_trust: HashMap::new(),
            accepted_create_sessions: HashMap::new(),
            unpaired_new_trust: HashMap::new(),
            seeded_history: HashSet::new(),
            deleted_sessions: HashMap::new(),
            #[cfg(feature = "tui")]
            local_state_dir: None,
            #[cfg(feature = "tui")]
            local_state: None,
            #[cfg(feature = "tui")]
            observed_focus: None,
            #[cfg(feature = "tui")]
            summary_hydration_generation: 0,
            #[cfg(feature = "tui")]
            summary_hydration_key: None,
            #[cfg(feature = "tui")]
            summary_hydration_future: None,
            #[cfg(feature = "tui")]
            summary_hydration_cache: None,
            #[cfg(feature = "tui")]
            context_hydration_generation: 0,
            #[cfg(feature = "tui")]
            context_hydration_key: None,
            #[cfg(feature = "tui")]
            context_hydration_future: None,
            #[cfg(feature = "tui")]
            context_hydration_cache: None,
            #[cfg(feature = "tui")]
            live_status_hydration_generation: 0,
            #[cfg(feature = "tui")]
            live_status_hydration_key: None,
            #[cfg(feature = "tui")]
            live_status_hydration_future: None,
            #[cfg(feature = "tui")]
            live_status_hydration_cache: None,
            #[cfg(feature = "tui")]
            subagent_focus: None,
            #[cfg(feature = "tui")]
            subagent_focus_generation: 0,
            #[cfg(feature = "tui")]
            subagent_selection_generation: 0,
            #[cfg(feature = "tui")]
            subagent_revision: 0,
            #[cfg(feature = "tui")]
            subagent_applied_revision: 0,
            #[cfg(feature = "tui")]
            subagent_recheck_at: None,
            #[cfg(feature = "tui")]
            tool_animation_deadline: None,
            #[cfg(feature = "tui")]
            subagent_inspector_open: false,
            #[cfg(feature = "tui")]
            subagent_selected: None,
            #[cfg(feature = "tui")]
            subagent_summaries: Vec::new(),
            #[cfg(feature = "tui")]
            subagent_request,
            #[cfg(feature = "tui")]
            subagent_request_rx: Some(subagent_request_rx),
            #[cfg(feature = "tui")]
            subagent_result_tx,
            #[cfg(feature = "tui")]
            subagent_results,
            #[cfg(feature = "tui")]
            subagent_worker: JoinSet::new(),
            #[cfg(feature = "tui")]
            subagent_results_open: true,
            #[cfg(feature = "tui")]
            live_session_count_generation: 0,
            #[cfg(feature = "tui")]
            live_session_count_demanded: false,
            #[cfg(feature = "tui")]
            live_session_count_future: None,
            #[cfg(feature = "tui")]
            live_session_count_cache: None,
            streamed_answers: HashSet::new(),
            rendered_answers: HashSet::new(),
            #[cfg(feature = "tui")]
            latest_completed_answer_rendered: HashMap::new(),
            recent_error_notices: VecDeque::new(),
            live_close_watermarks: VecDeque::new(),
            evicted_live_close_floor: None,
            turn_redirects: HashMap::new(),
            answer_output_handles: HashMap::new(),
            child_terminal_cursors: HashMap::new(),
            child_terminal_cursor_order: VecDeque::new(),
            #[cfg(feature = "tui")]
            answer_output_handle_order: VecDeque::new(),
            #[cfg(feature = "tui")]
            answer_state_event_ids: HashMap::new(),
            #[cfg(feature = "tui")]
            pending_turn_footer_records: HashMap::new(),
            #[cfg(feature = "tui")]
            pending_turn_footer_record_order: VecDeque::new(),
            #[cfg(feature = "tui")]
            settled_turn_footer_records: HashSet::new(),
            #[cfg(feature = "tui")]
            settled_turn_footer_record_order: VecDeque::new(),
            live_session_scopes: HashMap::new(),
            session_workspaces: HashMap::new(),
            last_workspace_view: None,
            session_event_floor: HashMap::new(),
            injection_view_session: None,
            injection_view_dirty: false,
            injection_view_has_targets: false,
            injection_updated_lag_seen: 0,
            recent_committed_injections: HashSet::new(),
            recent_committed_injection_order: VecDeque::new(),
            reconciled_injection_ids: HashMap::new(),
            deferred_history_replay: HashSet::new(),
            session_turn_submission_fences: HashMap::new(),
            staged_images: Arc::new(Mutex::new(HashMap::new())),
            next_image_id: 0,
            unbound_turn_agents: HashMap::new(),
            child_agents: HashMap::new(),
            tool_presentations: HashMap::new(),
            #[cfg(feature = "tui")]
            tool_summaries: Vec::new(),
            #[cfg(feature = "tui")]
            thinking_override: None,
            #[cfg(feature = "tui")]
            tool_result_mode_override: None,
            interrupt_count: 0,
        }
    }

    pub(crate) fn set_approval_owner(&mut self, owner: Option<Arc<ApprovalOwner>>) {
        if self.surface.interactive_approvals() {
            self.approval_owner = owner;
        } else {
            drop(owner);
        }
    }

    async fn wait_approval_change(owner: Option<Arc<ApprovalOwner>>, revision: u64) -> Option<u64> {
        match owner {
            Some(owner) => owner.wait_for_change(revision).await,
            None => std::future::pending().await,
        }
    }

    async fn refresh_approvals(&mut self) -> CoreResult<()> {
        let current = self
            .approval_owner
            .as_ref()
            .map(|owner| (owner.revision(), owner.snapshot()));
        let requests = match current {
            Some((revision, requests)) => {
                self.approval_revision = revision;
                requests
            }
            None => Vec::new(),
        };
        if let Err(error) = self.surface.set_approvals(&requests).await {
            if let Some(owner) = self.approval_owner.as_ref() {
                for request in &requests {
                    let _ = owner.delivery_failed(&request.request_id);
                }
            }
            return Err(error);
        }
        Ok(())
    }

    async fn approval_changed(&mut self, revision: Option<u64>) -> CoreResult<()> {
        if revision.is_none() {
            self.approval_owner = None;
        }
        self.refresh_approvals().await
    }

    async fn disconnect_approvals(&mut self) -> CoreResult<()> {
        self.approval_owner = None;
        self.refresh_approvals().await
    }

    async fn respond_approval(
        &mut self,
        request_id: String,
        allow: bool,
        advice: Option<String>,
    ) -> CoreResult<()> {
        let active = self.surface.active_approval_id() == Some(request_id.as_str());
        if active {
            if let Some(owner) = self.approval_owner.as_ref() {
                let _ = owner.respond(&request_id, allow, advice);
            }
        }
        self.refresh_approvals().await
    }

    async fn handle_approval_wait_input(&mut self, input: CoreResult<Option<InputEvent>>) -> CoreResult<()> {
        match input? {
            Some(InputEvent::Approval { request_id, allow, advice }) => {
                self.respond_approval(request_id, allow, advice).await?;
            }
            Some(InputEvent::Interrupt) => {
                if let Some(request_id) = self
                    .surface
                    .active_approval_id()
                    .map(str::to_owned)
                {
                    self.respond_approval(request_id, false, None).await?;
                }
            }
            Some(InputEvent::Quit) | None => {
                self.disconnect_approvals().await?;
                self.scope.request_shutdown();
            }
            _ => {}
        }
        Ok(())
    }

    /// Runs the renderer and input loop until `/exit`, EOF, or root cancellation
    /// (`CLI-API-01`, `CLI-ACC-01`).
    pub(crate) async fn run(mut self) -> CoreResult<()> {
        #[cfg(feature = "tui")]
        if Self::active_surface_is_tui(self.surface.as_ref()) {
            let request_rx = self
                .subagent_request_rx
                .take()
                .expect("subagent worker starts once");
            self.subagent_worker.spawn(run_subagent_hydration_worker(
                self.scope.service::<dyn SessionController>(),
                request_rx,
                self.subagent_result_tx.clone(),
            ));
        }

        let result = self.run_loop().await;
        self.approval_owner = None;
        #[cfg(feature = "tui")]
        {
            if let Some(task) = self.summary_hydration_future.take() {
                task.abort();
            }
            if let Some(task) = self.context_hydration_future.take() {
                task.abort();
            }
            if let Some(task) = self.live_status_hydration_future.take() {
                task.abort();
            }
            if let Some(task) = self.live_session_count_future.take() {
                task.abort();
            }
            self.subagent_request
                .send_replace(SubagentHydrationCommand::Stop);
            while let Some(result) = self.subagent_worker.join_next().await {
                if let Err(error) = result {
                    tracing::debug!(%error, "subagent hydration worker stopped unexpectedly");
                }
            }
        }
        result
    }

    async fn run_loop(&mut self) -> CoreResult<()> {
        self.apply_config()?;
        self.refresh_command_view()?;
        self.initialize_history().await?;
        #[cfg(feature = "tui")]
        let saved_focus = self.configure_local_state().await?;
        #[cfg(not(feature = "tui"))]
        let saved_focus = None;
        self.prepare_prompt()?;
        self.seed_sessions(saved_focus).await?;
        #[cfg(feature = "tui")]
        self.record_focus_change().await?;
        self.sync()?;
        self.refresh_injection_view_if_needed().await?;
        self.show_prompt().await?;
        self.refresh_approvals().await?;
        let mut ingress_open = !self.control.is_latched();

        loop {
            let accepts_input = ingress_open
                && (self.focused_is_idle() || self.surface.accepts_input_while_busy());
            let injection_refresh_active = !self.focused_is_idle()
                || self.injection_view_has_targets
                || !self.deferred_history_replay.is_empty();
            let injection_refresh_tick = async move {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            };
            #[cfg(feature = "tui")]
            let tool_animation_tick = {
                let deadline = self.tool_animation_deadline();
                async move {
                    if let Some(deadline) = deadline {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }
            };
            #[cfg(not(feature = "tui"))]
            let tool_animation_tick = std::future::pending::<()>();
            #[cfg(feature = "tui")]
            let summary_hydration_enabled = self.summary_hydration_future.is_some();
            #[cfg(feature = "tui")]
            let context_hydration_enabled = self.context_hydration_future.is_some();
            #[cfg(feature = "tui")]
            let live_status_hydration_enabled = self.live_status_hydration_future.is_some();
            #[cfg(feature = "tui")]
            let live_session_count_hydration_enabled =
                self.live_session_count_future.is_some();
            #[cfg(feature = "tui")]
            let summary_hydration = {
                let future = &mut self.summary_hydration_future;
                async move {
                    match future
                        .as_mut()
                        .expect("summary hydration branch requires a pending request")
                        .await
                    {
                        Ok(result) => Step::SummaryHydration(Some(result)),
                        Err(error) => {
                            tracing::debug!(error = %error, "summary hydration task stopped");
                            Step::SummaryHydration(None)
                        }
                    }
                }
            };
            #[cfg(feature = "tui")]
            let context_hydration = {
                let future = &mut self.context_hydration_future;
                async move {
                    match future
                        .as_mut()
                        .expect("context hydration branch requires a pending request")
                        .await
                    {
                        Ok(result) => Step::ContextHydration(Some(result)),
                        Err(error) => {
                            tracing::debug!(error = %error, "context hydration task stopped");
                            Step::ContextHydration(None)
                        }
                    }
                }
            };
            #[cfg(feature = "tui")]
            let live_status_hydration = {
                let future = &mut self.live_status_hydration_future;
                async move {
                    match future
                        .as_mut()
                        .expect("live status hydration branch requires a pending request")
                        .await
                    {
                        Ok(result) => Step::LiveStatusHydration(Some(result)),
                        Err(error) => {
                            tracing::debug!(error = %error, "live status hydration task stopped");
                            Step::LiveStatusHydration(None)
                        }
                    }
                }
            };
            #[cfg(feature = "tui")]
            let live_session_count_hydration = {
                let future = &mut self.live_session_count_future;
                async move {
                    match future
                        .as_mut()
                        .expect("live count hydration branch requires a pending request")
                        .await
                    {
                        Ok(result) => Step::LiveSessionCountHydration(Some(result)),
                        Err(error) => {
                            tracing::debug!(error = %error, "live count hydration task stopped");
                            Step::LiveSessionCountHydration(None)
                        }
                    }
                }
            };
            #[cfg(not(feature = "tui"))]
            let summary_hydration_enabled = false;
            #[cfg(not(feature = "tui"))]
            let context_hydration_enabled = false;
            #[cfg(not(feature = "tui"))]
            let live_status_hydration_enabled = false;
            #[cfg(not(feature = "tui"))]
            let live_session_count_hydration_enabled = false;
            #[cfg(not(feature = "tui"))]
            let summary_hydration = std::future::pending::<Step>();
            #[cfg(not(feature = "tui"))]
            let context_hydration = std::future::pending::<Step>();
            #[cfg(not(feature = "tui"))]
            let live_status_hydration = std::future::pending::<Step>();
            #[cfg(not(feature = "tui"))]
            let live_session_count_hydration = std::future::pending::<Step>();
            #[cfg(feature = "tui")]
            let model_catalog_wake = self.model_catalog_wake_rx.recv();
            #[cfg(not(feature = "tui"))]
            let model_catalog_wake = std::future::pending::<Option<()>>();
            #[cfg(feature = "tui")]
            let subagent_hydration_enabled = self.subagent_results_open;
            #[cfg(not(feature = "tui"))]
            let subagent_hydration_enabled = false;
            #[cfg(feature = "tui")]
            let subagent_results = &mut self.subagent_results;
            #[cfg(feature = "tui")]
            let subagent_hydration =
                async move { subagent_results.changed().await.is_ok() };
            #[cfg(not(feature = "tui"))]
            let subagent_hydration = std::future::pending::<bool>();
            #[cfg(feature = "tui")]
            let subagent_recheck = {
                let deadline = self.subagent_recheck_at;
                async move {
                    if let Some(deadline) = deadline {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }
            };
            #[cfg(not(feature = "tui"))]
            let subagent_recheck = std::future::pending::<()>();
            let retry_worker_active = self.retry_in_flight > 0;
            let approval_owner = self.approval_owner.clone();
            let approval_revision = self.approval_revision;
            let step = tokio::select! {
                biased;
                _ = self.scope.cancellation().cancelled() => Step::Cancelled,
                changed = Self::wait_approval_change(approval_owner, approval_revision) => Step::ApprovalChanged(changed),
                _ = self.control.wait_latched(), if ingress_open => Step::IngressClosed,
                changed = self.config_rx.changed(), if self.config_watch_open => {
                    Step::ConfigChanged(changed.is_ok())
                },
                changed = subagent_hydration, if subagent_hydration_enabled => {
                    Step::SubagentHydration(changed)
                },
                _ = subagent_recheck => Step::SubagentRecheck,
                _ = tool_animation_tick => Step::ToolAnimationTick,
                _ = injection_refresh_tick, if injection_refresh_active => {
                    Step::InjectionRefreshTick
                }
                event = self.events.next() => Step::Event(event),
                outcome = self.retry_completions.recv(), if retry_worker_active => {
                    Step::RetryCompleted(outcome)
                },
                catalog_wake = model_catalog_wake => {
                    if catalog_wake.is_some() {
                        Step::ModelCatalogChanged
                    } else {
                        Step::Cancelled
                    }
                },
                input = self.surface.next_input(), if accepts_input => Step::Input(input),
                summary = summary_hydration, if summary_hydration_enabled => summary,
                context = context_hydration, if context_hydration_enabled => context,
                live_status = live_status_hydration, if live_status_hydration_enabled => live_status,
                live_count = live_session_count_hydration, if live_session_count_hydration_enabled => live_count,
            };
            match step {
                Step::Cancelled => break,
                Step::IngressClosed => {
                    // StopIngress sealed external input; the loop keeps rendering admitted
                    // events until the root cancellation arrives (`CLI-API-05`).
                    ingress_open = false;
                    self.disconnect_approvals().await?;
                }
                Step::ConfigChanged(true) => {
                    self.apply_config()?;
                    self.refresh_completion_after_reload().await?;
                    self.apply_history_change().await?;
                    #[cfg(feature = "tui")]
                    self.configure_local_state().await?;
                    self.sync()?;
                }
                Step::ConfigChanged(false) => self.config_watch_open = false,
                Step::ApprovalChanged(revision) => self.approval_changed(revision).await?,
                Step::Event(result) => {
                    let Some(sequenced) = result? else { break };
                    self.handle_event_from_loop(sequenced).await?;
                }
                Step::RetryCompleted(Some(outcome)) => {
                    self.retry_in_flight = self.retry_in_flight.saturating_sub(1);
                    self.handle_retry_outcome(outcome).await?;
                }
                Step::RetryCompleted(None) => {
                    self.retry_in_flight = 0;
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
                Step::ModelCatalogChanged => {
                    self.refresh_model_catalog_projection(None);
                    self.sync()?;
                }
                #[cfg(feature = "tui")]
                Step::SummaryHydration(result) => {
                    self.summary_hydration_future = None;
                    if let Some(result) = result {
                        self.accept_summary_hydration(result);
                        self.sync()?;
                    }
                }
                #[cfg(feature = "tui")]
                Step::ContextHydration(result) => {
                    self.context_hydration_future = None;
                    if let Some(result) = result {
                        self.accept_context_hydration(result);
                        self.sync()?;
                    }
                }
                #[cfg(feature = "tui")]
                Step::LiveStatusHydration(result) => {
                    self.live_status_hydration_future = None;
                    if let Some(result) = result {
                        self.accept_live_status_hydration(result);
                        self.sync()?;
                    }
                }
                #[cfg(feature = "tui")]
                Step::LiveSessionCountHydration(result) => {
                    self.live_session_count_future = None;
                    if let Some(result) = result {
                        self.accept_live_session_count_hydration(result);
                        self.sync()?;
                    }
                }
                Step::SubagentHydration(changed) => {
                    #[cfg(feature = "tui")]
                    {
                        if changed {
                            let result = {
                                self.subagent_results.borrow_and_update().clone()
                            };
                            if let Some(result) = result {
                                self.accept_subagent_hydration(result).await?;
                                self.sync()?;
                            }
                        } else {
                            self.subagent_results_open = false;
                        }
                    }
                    #[cfg(not(feature = "tui"))]
                    let _ = changed;
                }
                Step::SubagentRecheck => {
                    #[cfg(feature = "tui")]
                    self.recheck_running_subagents();
                    self.sync()?;
                }
                Step::ToolAnimationTick => {
                    #[cfg(feature = "tui")]
                    self.tick_tool_animation()?;
                }
                Step::InjectionRefreshTick => {
                    if self.refresh_injection_view_if_needed().await? {
                        self.sync()?;
                    }
                    self.retry_deferred_history_replays().await?;
                }
            }
        }
        self.finish_stream().await?;
        Ok(())
    }

    /// Adopts active and persisted sessions that existed before this frontend subscribed (`CLI-API-03`).
    async fn seed_sessions(&mut self, saved_focus: Option<SessionId>) -> CoreResult<()> {
        if let Err(error) = self.refresh_sessions(true, false).await {
            tracing::debug!(error = %error.diagnostic(), "unable to seed sessions at CLI startup");
        }
        let first_active = {
            let state = lock(&self.state);
            state
                .sessions
                .iter()
                .find(|meta| !self.stored_only_sessions.contains(&meta.session_id))
                .map(|meta| meta.session_id.clone())
        };
        let mut restored_saved_focus = false;
        let mut saved_focus_failed = false;
        if let Some(session_id) = saved_focus {
            if self.is_known_session(&session_id) {
                match self.try_focus_session_target(&session_id).await {
                    Ok(()) => restored_saved_focus = true,
                    Err(_) => saved_focus_failed = true,
                }
            }
        }
        if !restored_saved_focus && lock(&self.state).focused.is_none() {
            if let Some(session_id) = first_active {
                if let Err(error) = self.seed_and_commit_focus(&session_id).await {
                    tracing::debug!(error = %error.diagnostic(), "unable to seed sessions at CLI startup");
                }
            }
        }
        if saved_focus_failed {
            self.notice("frontend local focus could not be restored").await?;
        }
        Ok(())
    }

    async fn accept_discovered_session(&mut self, session_id: &SessionId) -> CoreResult<()> {
        if self.deleted_sessions.contains_key(session_id) {
            let fence = session_generation_fence(&self.scope).await?;
            self.deleted_sessions.remove(session_id);
            self.session_event_floor.insert(session_id.clone(), fence);
        }
        Ok(())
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
        let mut first_active = None;
        let mut list_error = None;
        let controller = self.scope.service::<dyn SessionController>();
        if let Some(controller) = controller.as_ref() {
            match controller.list_active_sessions().await {
                Ok(sessions) => {
                    for meta in sessions {
                        let session_id = meta.session_id.clone();
                        first_active.get_or_insert_with(|| session_id.clone());
                        self.accept_discovered_session(&session_id).await?;
                        self.refresh_live_session_scope_from_status(&session_id).await?;
                        let mut state = lock(&self.state);
                        state.upsert_session_with_focus(meta, false);
                        self.stored_only_sessions.remove(&session_id);
                    }
                }
                Err(error) => {
                    tracing::debug!(error = %error.diagnostic(), "unable to list active sessions");
                    list_error = Some(error);
                }
            }
        }
        if include_stored {
            let stored_sessions = if let Some(store) = self.scope.service::<dyn SessionStore>() {
                Some(store.list_sessions().await)
            } else if let Some(controller) = controller.as_ref() {
                Some(controller.list_stored_sessions().await)
            } else {
                None
            };
            if let Some(result) = stored_sessions {
                match result {
                    Ok(sessions) => {
                        for meta in sessions {
                            let session_id = meta.session_id.clone();
                            self.accept_discovered_session(&session_id).await?;
                            let mut state = lock(&self.state);
                            if !state.sessions.iter().any(|known| known.session_id == session_id) {
                                state.upsert_session_with_focus(meta, false);
                                self.stored_only_sessions.insert(session_id);
                            }
                        }
                    }
                    Err(error) => {
                        tracing::debug!(error = %error.diagnostic(), "unable to list stored sessions");
                        if list_error.is_none() {
                            list_error = Some(error);
                        }
                    }
                }
            }
        }
        let should_auto_focus =
            auto_focus_active && previous_focus.is_none() && lock(&self.state).focused.is_none();
        if should_auto_focus {
            if let Some(session_id) = first_active {
                self.seed_and_commit_focus(&session_id).await?;
            }
        }
        if let Some(error) = list_error {
            return Err(error);
        }
        Ok(())
    }

    async fn history_replay_should_defer(&mut self, session_id: &SessionId) -> bool {
        if !self.surface.isolates_session_transcripts()
            || self.seeded_history.contains(session_id)
        {
            return false;
        }
        let local_busy = {
            let state = lock(&self.state);
            state.busy.contains(session_id) || state.active_turns.contains_key(session_id)
        };
        let local_active_turn = lock(&self.state).active_turns.contains_key(session_id);
        if let Some(controller) = self.scope.service::<dyn SessionController>() {
            match controller.read_live_session_status(session_id, false).await {
                Ok(Some(status)) => {
                    let owner_busy = status.busy || status.turn_active;
                    let mut state = lock(&self.state);
                    if owner_busy {
                        state.busy.insert(session_id.clone());
                    } else if !state.active_turns.contains_key(session_id) {
                        state.busy.remove(session_id);
                    }
                    return owner_busy || local_active_turn;
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::debug!(
                        error = %error.diagnostic(),
                        session = %session_id.0,
                        "live session status unavailable while deciding replay deferral"
                    );
                }
            }
        }
        local_busy
    }

    async fn seed_session_history(&mut self, session_id: &SessionId) -> CoreResult<()> {
        if self.surface.isolates_session_transcripts()
            && !self.seeded_history.contains(session_id)
        {
            let controller = self.scope.service::<dyn SessionController>();
            #[cfg(feature = "tui")]
            if self.surface.supports_status_bar() {
                let replay = match controller.as_ref() {
                    Some(controller) => {
                        controller
                            .load_session_replay(session_id, SESSION_REPLAY_CHILD_REPLY_LIMIT)
                            .await?
                    }
                    None => None,
                };
                if let Some(mut replay) = replay {
                    self.reconcile_session_replay(session_id, &mut replay);
                    self.forget_replayed_live_injections(session_id, &replay.root_messages);
                    let record_ids = self.surface.seed_session_replay(session_id, replay).await?;
                    if !record_ids.is_empty() {
                        if let Some(controller) = controller.as_ref() {
                            match controller
                                .load_turn_metrics_by_record_ids(session_id, &record_ids)
                                .await
                            {
                                Ok(Some(mut metrics)) => {
                                    let requested: HashSet<&str> =
                                        record_ids.iter().map(String::as_str).collect();
                                    metrics.retain(|metric| {
                                        requested.contains(metric.record.record_id.as_str())
                                    });
                                    if !metrics.is_empty() {
                                        if let Err(error) = self
                                            .surface
                                            .hydrate_turn_footer_metrics(session_id, metrics)
                                            .await
                                        {
                                            tracing::debug!(
                                                error = %error.diagnostic(),
                                                "unable to hydrate replayed turn footers"
                                            );
                                        }
                                    }
                                }
                                Ok(None) => {}
                                Err(error) => {
                                    tracing::debug!(
                                        error = %error.diagnostic(),
                                        "unable to load exact replay turn metrics"
                                    );
                                }
                            }
                        }
                    }
                } else {
                    let mut messages = match controller.as_ref() {
                        Some(controller) => controller.load_session_messages(session_id).await?,
                        None => Vec::new(),
                    };
                    self.reconcile_replay_messages(session_id, &mut messages);
                    self.forget_replayed_live_injections(session_id, &messages);
                    self.surface.seed_session_history(session_id, &messages).await?;
                }
                self.hydrate_active_replayed_tool_intervals(session_id)
                    .await;
                self.seeded_history.insert(session_id.clone());
                return Ok(());
            }
            let mut messages = match controller {
                Some(controller) => controller.load_session_messages(session_id).await?,
                None => Vec::new(),
            };
            self.reconcile_replay_messages(session_id, &mut messages);
            self.forget_replayed_live_injections(session_id, &messages);
            self.surface.seed_session_history(session_id, &messages).await?;
            self.seeded_history.insert(session_id.clone());
        }
        Ok(())
    }

    async fn retry_deferred_history_replays(&mut self) -> CoreResult<()> {
        if self.deferred_history_replay.is_empty() {
            return Ok(());
        }
        let deferred = self
            .deferred_history_replay
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        let mut changed = false;
        for session_id in deferred {
            if self.seeded_history.contains(&session_id) {
                self.deferred_history_replay.remove(&session_id);
                continue;
            }
            if self.history_replay_should_defer(&session_id).await {
                continue;
            }
            self.deferred_history_replay.remove(&session_id);
            match self.seed_session_history(&session_id).await {
                Ok(()) => {
                    #[cfg(feature = "tui")]
                    {
                        let _ = self.refresh_tool_summaries(&session_id).await;
                        let _ = self.set_preferred_session_directory(&session_id, true);
                    }
                    changed = true;
                }
                Err(error) => {
                    tracing::debug!(
                        error = %error.diagnostic(),
                        session = %session_id.0,
                        "unable to seed deferred session history"
                    );
                    self.deferred_history_replay.insert(session_id);
                }
            }
        }
        if changed {
            self.sync()?;
        }
        Ok(())
    }

    async fn seed_and_commit_focus(&mut self, session_id: &SessionId) -> CoreResult<()> {
        if self.history_replay_should_defer(session_id).await {
            self.deferred_history_replay.insert(session_id.clone());
            let preference_changed = self.set_preferred_session_directory(session_id, true);
            let focus_changed = self.commit_focus(Some(session_id.clone()))?;
            if preference_changed && !focus_changed {
                self.sync()?;
            }
            self.sync_workspace_associations().await?;
            self.try_deliver_focused_creation_trust_summary().await?;
            return Ok(());
        }
        self.deferred_history_replay.remove(session_id);
        self.seed_session_history(session_id).await?;
        #[cfg(feature = "tui")]
        let tool_summaries_changed = self.refresh_tool_summaries(session_id).await;
        #[cfg(not(feature = "tui"))]
        let tool_summaries_changed = false;
        let preference_changed = self.set_preferred_session_directory(session_id, true);
        let focus_changed = self.commit_focus(Some(session_id.clone()))?;
        if (preference_changed || tool_summaries_changed) && !focus_changed {
            self.sync()?;
        }
        self.sync_workspace_associations().await?;
        self.try_deliver_focused_creation_trust_summary().await?;
        Ok(())
    }

    fn record_creation_trust_summary(&mut self, session_id: SessionId, text: String) {
        if self.deleted_sessions.contains_key(&session_id)
            || self.stored_only_sessions.contains(&session_id)
        {
            return;
        }
        let scope_id = self
            .live_session_scopes
            .get(&session_id)
            .map(|live| live.scope_id);
        self.pending_creation_trust.insert(
            session_id,
            PendingCreationTrust { scope_id, text },
        );
    }

    fn correlate_new_trust_summary(
        &mut self,
        operation_id: Option<&OperationId>,
        extra: &serde_json::Map<String, serde_json::Value>,
        text: String,
    ) {
        let extra_session = extra
            .get("created_session_id")
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
            .map(SessionId::new);
        let session_id = extra_session.or_else(|| {
            operation_id
                .and_then(|operation_id| self.accepted_create_sessions.get(operation_id))
                .cloned()
        });
        if let Some(session_id) = session_id {
            self.record_creation_trust_summary(session_id, text);
        } else if let Some(operation_id) = operation_id {
            self.unpaired_new_trust.insert(operation_id.clone(), text);
        }
    }

    async fn try_deliver_focused_creation_trust_summary(&mut self) -> CoreResult<()> {
        let Some(session_id) = lock(&self.state).focused.clone() else {
            return Ok(());
        };
        let ready = self
            .pending_creation_trust
            .get(&session_id)
            .is_some_and(|entry| {
                !self.deleted_sessions.contains_key(&session_id)
                    && !self.stored_only_sessions.contains(&session_id)
                    && self.is_known_session(&session_id)
                    && self.is_focused(&session_id)
                    && self.live_session_scopes.get(&session_id).is_some_and(|live| {
                        entry.scope_id.map_or(true, |scope_id| scope_id == live.scope_id)
                    })
            });
        if !ready {
            return Ok(());
        }
        let Some(entry) = self.pending_creation_trust.remove(&session_id) else {
            return Ok(());
        };
        self.finish_stream_for(Some(&session_id)).await?;
        self.surface
            .write_presentation(
                Some(&session_id),
                &CommandOutput::presented(Presentation::message(entry.text), false),
            )
            .await
    }

    fn trust_granted_permissions(&self) -> BTreeSet<String> {
        let Some(gate) = self
            .scope
            .service::<dyn rcode_workspace_trust_contract::WorkspaceTrustGate>()
        else {
            return BTreeSet::new();
        };
        let (focused, fallback_dir) = {
            let state = lock(&self.state);
            let focused = state.focused.clone();
            let fallback_dir = focused.as_ref().and_then(|session_id| {
                state
                    .sessions
                    .iter()
                    .find(|meta| &meta.session_id == session_id)
                    .and_then(|meta| meta.directory.clone())
            });
            (focused, fallback_dir)
        };
        let directory = match (&focused, self.scope.service::<dyn SessionController>()) {
            (Some(session_id), Some(controller)) => controller
                .live_status_paths(session_id)
                .and_then(|paths| paths.directory)
                .or(fallback_dir),
            _ => fallback_dir,
        };
        match directory {
            Some(directory) => gate.snapshot(&directory).permissions,
            None => BTreeSet::new(),
        }
    }

    /// Hydrates retained replayed tool blocks with exact live-only intervals provided by the
    /// controller's projected tool snapshots.
    #[cfg(feature = "tui")]
    async fn hydrate_active_replayed_tool_intervals(&mut self, session_id: &SessionId) {
        if !self.live_session_scopes.contains_key(session_id) {
            return;
        }
        match self.load_tool_presentations(session_id).await {
            Ok(Some(presentations)) => {
                let active = presentations
                    .into_iter()
                    .filter(|presentation| presentation.turn_interval.is_some())
                    .collect::<Vec<_>>();
                if active.is_empty() {
                    return;
                }
                if let Err(error) = self
                    .surface
                    .hydrate_tool_interval_presentations(session_id, &active)
                    .await
                {
                    tracing::debug!(
                        error = %error.diagnostic(),
                        "unable to hydrate active replayed tool intervals"
                    );
                }
            }
            Ok(None) => {}
            Err(error) => {
                tracing::debug!(
                    error = %error.diagnostic(),
                    "unable to load active replayed tool presentations"
                );
            }
        }
    }

    /// Loads every body-free root tool presentation summary page for one session.
    async fn load_tool_presentations(
        &mut self,
        session_id: &SessionId,
    ) -> CoreResult<Option<Vec<ToolPresentation>>> {
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            return Ok(None);
        };
        let mut rows = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen_cursors = HashSet::new();
        loop {
            let page = controller
                .list_tool_presentations(
                    session_id,
                    cursor.as_deref(),
                    TOOL_PRESENTATION_PAGE_MAX_LIMIT,
                )
                .await?;
            let Some(page) = page else {
                return Ok(None);
            };
            rows.extend(page.items);
            let Some(next) = page.next_cursor else {
                break;
            };
            if !seen_cursors.insert(next.clone()) {
                return Err(CoreError::External {
                    extension: "frontend_cli".to_string(),
                    message: "tool presentation page cursor repeated".to_string(),
                });
            }
            cursor = Some(next);
        }
        Ok(Some(rows))
    }

    /// Loads and assembles one explicit tool presentation detail through bounded pages.
    async fn load_tool_detail(
        &mut self,
        session_id: &SessionId,
        execution_id: &str,
    ) -> CoreResult<Option<ToolPresentationDetail>> {
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            return Ok(None);
        };
        let Some(mut detail) = controller
            .view_tool_presentation(
                session_id,
                execution_id,
                0,
                TOOL_PRESENTATION_DETAIL_MAX_LIMIT,
            )
            .await?
        else {
            return Ok(None);
        };
        if !crate::display::tool_detail_reveals_content(&detail.presentation) {
            detail.presentation.content = None;
            detail.next_offset_chars = None;
            return Ok(Some(detail));
        }
        let mut content = detail.presentation.content.take().unwrap_or_default();
        let mut next = detail.next_offset_chars.take();
        let mut page_count = 0usize;
        while let Some(offset) = next {
            page_count = page_count.saturating_add(1);
            if page_count > 100_000 {
                return Err(CoreError::External {
                    extension: "frontend_cli".to_string(),
                    message: "tool presentation detail paging did not terminate".to_string(),
                });
            }
            let Some(mut page) = controller
                .view_tool_presentation(
                    session_id,
                    execution_id,
                    offset,
                    TOOL_PRESENTATION_DETAIL_MAX_LIMIT,
                )
                .await?
            else {
                return Ok(None);
            };
            if let Some(chunk) = page.presentation.content.take() {
                content.push_str(&chunk);
            }
            let next_offset = page.next_offset_chars.take();
            if let Some(next_offset) = next_offset {
                if next_offset <= offset {
                    return Err(CoreError::External {
                        extension: "frontend_cli".to_string(),
                        message: "tool presentation detail offset did not advance".to_string(),
                    });
                }
            }
            detail.presentation = page.presentation;
            next = next_offset;
        }
        detail.presentation.content = Some(content);
        detail.next_offset_chars = None;
        Ok(Some(detail))
    }

    #[cfg(feature = "tui")]
    async fn refresh_tool_summaries(&mut self, session_id: &SessionId) -> bool {
        if !self.surface.supports_status_bar() {
            return false;
        }
        let rows = match self.load_tool_presentations(session_id).await {
            Ok(Some(rows)) => rows,
            Ok(None) => Vec::new(),
            Err(error) => {
                tracing::debug!(error = %error.diagnostic(), "unable to load tool presentation summaries");
                Vec::new()
            }
        };
        if self.tool_summaries == rows {
            return false;
        }
        self.tool_summaries = rows;
        true
    }

    #[cfg(feature = "tui")]
    fn remember_tool_summary(&mut self, presentation: &ToolPresentation) {
        if !self.surface.supports_status_bar() || !presentation.is_root {
            return;
        }
        let mut summary = presentation.clone();
        summary.content = None;
        summary.preview = None;
        summary.result_segments.clear();
        summary.result_header_suffix = None;
        if let Some(existing) = self
            .tool_summaries
            .iter_mut()
            .find(|row| row.execution_id == summary.execution_id)
        {
            if existing.accepts(&summary) {
                *existing = summary;
            }
            return;
        }
        self.tool_summaries.push(summary);
    }

    fn set_preferred_session_directory(
        &self,
        session_id: &SessionId,
        only_if_uninitialized: bool,
    ) -> bool {
        let fallback = self.startup_directory.clone();
        let mut state = lock(&self.state);
        if only_if_uninitialized && state.session_directory_preference_initialized {
            return false;
        }
        let directory = state
            .sessions
            .iter()
            .find(|meta| &meta.session_id == session_id)
            .and_then(|meta| meta.directory.clone())
            .or(fallback);
        let changed = state.preferred_session_directory != directory
            || !state.session_directory_preference_initialized;
        state.preferred_session_directory = directory;
        state.session_directory_preference_initialized = true;
        changed
    }

    fn commit_focus(&mut self, focused: Option<SessionId>) -> CoreResult<bool> {
        let changed = {
            let mut state = lock(&self.state);
            if state.focused == focused {
                false
            } else {
                state.focused = focused;
                true
            }
        };
        if changed {
            self.sync()?;
        }
        Ok(changed)
    }
    fn current_subagent_focus(&self) -> Option<SubagentFocusKey> {
        let session_id = lock(&self.state).focused.clone()?;
        let scope_id = self.live_session_scopes.get(&session_id)?.scope_id;
        Some(SubagentFocusKey {
            session_id,
            scope_id,
        })
    }

    /// Rebinds child completion and inspection to the focused live session incarnation
    /// (`CLI-API-06`, `PROTO-API-06`).
    #[cfg(feature = "tui")]
    fn sync_subagent_focus(&mut self) {
        let next = self.current_subagent_focus();
        if self.subagent_focus == next || !self.surface.supports_status_bar() {
            return;
        }
        self.subagent_focus_generation = self.subagent_focus_generation.saturating_add(1);
        self.dismiss_subagent_inspector();
        self.subagent_recheck_at = None;
        self.subagent_summaries.clear();
        self.surface.set_subagents(&[]);
        self.subagent_focus = next;
        if self.subagent_focus.is_some() {
            self.request_subagent_refresh();
        }
    }

    #[cfg(feature = "tui")]
    fn request_subagent_refresh(&mut self) {
        let Some(focus) = self.subagent_focus.clone() else {
            self.subagent_request
                .send_replace(SubagentHydrationCommand::Idle);
            self.subagent_result_tx.send_replace(None);
            return;
        };
        self.subagent_revision = self.subagent_revision.saturating_add(1);
        // Keep an already-published same-selection snapshot available until it is consumed.
        self.subagent_request
            .send_replace(SubagentHydrationCommand::Refresh(
                SubagentHydrationRequest {
                    focus,
                    focus_generation: self.subagent_focus_generation,
                    selection_generation: self.subagent_selection_generation,
                    revision: self.subagent_revision,
                    selected_child: self
                        .subagent_inspector_open
                        .then(|| self.subagent_selected.clone())
                        .flatten(),
                },
            ));
    }
    #[cfg(feature = "tui")]
    fn recheck_running_subagents(&mut self) {
        if self.subagent_recheck_at.is_some() {
            self.subagent_recheck_at = Some(next_subagent_recheck());
            self.request_subagent_refresh();
        }
    }

    #[cfg(feature = "tui")]
    fn dismiss_subagent_inspector(&mut self) {
        self.subagent_inspector_open = false;
        self.subagent_selected = None;
        self.subagent_selection_generation =
            self.subagent_selection_generation.saturating_add(1);
        self.subagent_revision = self.subagent_revision.saturating_add(1);
        self.subagent_request
            .send_replace(SubagentHydrationCommand::Idle);
        self.subagent_result_tx.send_replace(None);
        self.surface.close_subagent();
    }

    #[cfg(feature = "tui")]
    fn open_subagent_inspector(&mut self, child_agent_id: AgentId) -> bool {
        self.sync_subagent_focus();
        if self.subagent_focus.is_none() || !self.surface.supports_status_bar() {
            return false;
        }
        self.subagent_selection_generation =
            self.subagent_selection_generation.saturating_add(1);
        self.subagent_inspector_open = true;
        self.subagent_selected = Some(child_agent_id.clone());
        self.surface.begin_subagent(&child_agent_id);
        self.request_subagent_refresh();
        true
    }

    #[cfg(feature = "tui")]
    fn refresh_subagent_completions(&mut self) {
        self.sync_subagent_focus();
        if self.subagent_focus.is_some() {
            self.request_subagent_refresh();
        }
    }

    #[cfg(feature = "tui")]
    fn cycle_subagent_inspector(&mut self, backwards: bool) {
        if !self.subagent_inspector_open {
            return;
        }
        let Some(child_agent_id) = next_running_subagent(
            &self.subagent_summaries,
            self.subagent_selected.as_ref(),
            backwards,
        ) else {
            return;
        };
        if self.subagent_selected.as_ref() == Some(&child_agent_id) {
            return;
        }
        self.subagent_selection_generation =
            self.subagent_selection_generation.saturating_add(1);
        self.subagent_selected = Some(child_agent_id.clone());
        self.surface.begin_subagent(&child_agent_id);
        self.request_subagent_refresh();
    }

    #[cfg(feature = "tui")]
    async fn accept_subagent_hydration(
        &mut self,
        result: SubagentHydrationResult,
    ) -> CoreResult<()> {
        let request = result.request.clone();
        let selected_child = self
            .subagent_inspector_open
            .then(|| self.subagent_selected.clone())
            .flatten();
        if request.focus_generation != self.subagent_focus_generation
            || request.selection_generation != self.subagent_selection_generation
            || request.revision <= self.subagent_applied_revision
            || request.revision > self.subagent_revision
            || self.subagent_focus.as_ref() != Some(&request.focus)
            || self.current_subagent_focus().as_ref() != Some(&request.focus)
            || request.selected_child != selected_child
        {
            return Ok(());
        }
        self.subagent_applied_revision = request.revision;
        if result.list_status == SubagentReadStatus::Stale {
            self.subagent_summaries.clear();
            self.subagent_recheck_at = None;
            self.surface.set_subagents(&[]);
            self.dismiss_subagent_inspector();
            return Ok(());
        }
        let previously_running = self.subagent_summaries.iter().any(|child| child.running);
        let running_reported = result.children.iter().any(|child| child.running)
            || result
                .view
                .as_ref()
                .is_some_and(|view| view.summary.running);
        match result.list_status {
            SubagentReadStatus::Available => self.subagent_summaries = result.children,
            SubagentReadStatus::Failed if previously_running => {}
            _ => self.subagent_summaries.clear(),
        }
        self.subagent_recheck_at = if running_reported
            || (result.list_status == SubagentReadStatus::Failed && previously_running)
        {
            Some(next_subagent_recheck())
        } else {
            None
        };
        let selected_view = request
            .selected_child
            .as_ref()
            .and_then(|child_agent_id| {
                matches!(result.view_status, Some(SubagentReadStatus::Available))
                    .then_some(result.view.as_ref())
                    .flatten()
                    .filter(|view| &view.summary.child_agent_id == child_agent_id)
            });
        self.surface
            .refresh_subagent(&self.subagent_summaries, selected_view);
        if selected_view.is_some() {
            return Ok(());
        }
        let Some(child_agent_id) = request.selected_child.as_ref() else {
            return Ok(());
        };
        let error = match result.view_status {
            Some(SubagentReadStatus::Unsupported) => "child inspection is not supported",
            Some(SubagentReadStatus::Missing) => "subagent not found in the focused session",
            Some(SubagentReadStatus::Stale) => "focused session changed while loading subagent",
            _ => "unable to inspect subagent",
        };
        tracing::debug!(child_agent_id = %child_agent_id.0, %error, "child inspector query failed");
        self.dismiss_subagent_inspector();
        self.surface.write_private(error).await
    }

    /// Refreshes the current inspector after accepted child lifecycle or activity events
    /// (`CLI-API-06`, `PROTO-API-06`).
    #[cfg(feature = "tui")]
    fn refresh_subagent_from_event(&mut self, event: &BusEvent) {
        let Some(focus) = self.subagent_focus.as_ref() else {
            return;
        };
        if self.current_subagent_focus().as_ref() != Some(focus) {
            return;
        }
        let lifecycle_session = match event {
            BusEvent::SubagentSpawned(payload) => Some(&payload.session_id),
            BusEvent::SubagentCompleted(payload) => Some(&payload.session_id),
            _ => None,
        };
        if lifecycle_session.is_some_and(|session_id| session_id == &focus.session_id) {
            self.request_subagent_refresh();
            return;
        }
        if !self.subagent_inspector_open {
            return;
        }
        let activity = match event {
            BusEvent::TurnStarted(payload) => Some((&payload.session_id, &payload.agent_id)),
            BusEvent::TurnCompleted(payload) => Some((&payload.session_id, &payload.agent_id)),
            BusEvent::LlmChunk(payload) => Some((&payload.session_id, &payload.agent_id)),
            BusEvent::LlmThinking(payload) => Some((&payload.session_id, &payload.agent_id)),
            BusEvent::LlmCompleted(payload) => Some((&payload.session_id, &payload.agent_id)),
            BusEvent::LlmError(payload) => Some((&payload.session_id, &payload.agent_id)),
            BusEvent::ToolPresentation(payload) => Some((&payload.session_id, &payload.agent_id)),
            BusEvent::UserInjectionCommitted(payload) => {
                Some((&payload.target.session_id, &payload.target.agent_id))
            }
            BusEvent::SystemInjectionCommitted(payload) => {
                Some((&payload.target.session_id, &payload.target.agent_id))
            }
            _ => None,
        };
        if activity.is_some_and(|(session_id, agent_id)| {
            session_id == &focus.session_id
                && self.subagent_selected.as_ref() == Some(agent_id)
        }) {
            self.request_subagent_refresh();
        }
    }

    /// Opens the effective TUI state directory without changing the current focus.
    #[cfg(feature = "tui")]
    async fn configure_local_state(&mut self) -> CoreResult<Option<SessionId>> {
        if !self.surface.supports_status_bar() {
            return Ok(None);
        }
        let directory = {
            let state = lock(&self.state);
            if self.local_state_dir.as_deref() == Some(state.config.cli.local_state_dir.as_path()) {
                return Ok(None);
            }
            state.config.cli.local_state_dir.clone()
        };
        let loaded = LocalState::load(&directory);
        self.local_state_dir = Some(directory);
        match loaded {
            Ok(state) => {
                let saved_focus = state.saved_focus().cloned();
                self.local_state = Some(state);
                Ok(saved_focus)
            }
            Err(_) => {
                self.local_state = None;
                self.notice("frontend local state could not be read").await?;
                Ok(None)
            }
        }
    }

    /// Writes only an actual focus change, never a directory-switch migration.
    #[cfg(feature = "tui")]
    async fn record_focus_change(&mut self) -> CoreResult<()> {
        let Some(directory) = self.local_state_dir.as_ref() else {
            return Ok(());
        };
        let focused = {
            let state = lock(&self.state);
            if self.observed_focus.as_ref() == state.focused.as_ref() {
                return Ok(());
            }
            state.focused.clone()
        };
        self.observed_focus = focused;
        let focused = self.observed_focus.as_ref();
        let saved = match self.local_state.as_mut() {
            Some(state) => state.save(focused),
            None => match LocalState::load(directory) {
                Ok(mut state) => {
                    let saved = state.save(focused);
                    self.local_state = Some(state);
                    saved
                }
                Err(error) => Err(error),
            },
        };
        if saved.is_err() {
            self.notice("frontend local state could not be saved").await?;
        }
        Ok(())
    }

    /// Applies the latest committed `"frontend.cli"` snapshot without restarting (`CLI-ACC-03`).
    fn apply_config(&mut self) -> CoreResult<()> {
        let snapshot = self.scope.config();
        #[cfg(feature = "tui")]
        let previous_version = self.config_version;
        let parsed = match read_section_with_root(
            snapshot.raw_section(CONFIG_NAMESPACE),
            &self.resolution,
            canonical_data_root(&self.scope, &self.resolution).as_deref(),
        ) {
            Ok(config) => config,
            Err(error) => {
                tracing::warn!(
                    %error,
                    "invalid 'frontend.cli' configuration; keeping previous values"
                );
                return Ok(());
            }
        };
        let config = match self.scope.service::<CliBindings>() {
            Some(bindings) => match bindings.resolve(Arc::clone(&snapshot)) {
                Ok(config) if config == parsed => config,
                Ok(_) => {
                    tracing::warn!(
                        "frontend configuration facts do not match parsed values; keeping previous values"
                    );
                    return Ok(());
                }
                Err(_) => {
                    tracing::warn!(
                        "frontend configuration bindings could not be evaluated; keeping previous values"
                    );
                    return Ok(());
                }
            },
            None => parsed,
        };
        self.config_version = snapshot.version();
        #[cfg(feature = "tui")]
        {
            self.parsed_config_snapshot = Arc::clone(&snapshot);
            if self.config_version != previous_version {
                // Each newer effective version, including an effective `Partial`, replaces the
                // temporary `/thinking` and `/toolresult` choices; repeated observations of the
                // same version, rejected reloads, `Unchanged`, and pending-only `Partial` do not
                // (`CLI-API-02`, `CLI-ACC-16`).
                self.thinking_override = None;
                self.tool_result_mode_override = None;
            }
        }
        lock(&self.state).config = config;
        Ok(())
    }

    fn refresh_command_view(&mut self) -> CoreResult<()> {
        let tui = Self::active_surface_is_tui(self.surface.as_ref());
        let root_registry = self.scope.service::<CommandRegistry>();
        self.command_registry = Arc::new(
            root_registry
                .as_ref()
                .map_or_else(CommandRegistry::new, |registry| registry.snapshot()),
        );
        let visible_registry = root_registry
            .as_ref()
            .map(|_| self.command_registry.as_ref());
        self.command_view = crate::commands::command_view(visible_registry, tui);
        self.command_inputs = Arc::new(CommandInputs::default());
        self.command_inputs_key = None;
        Ok(())
    }

    async fn update_completion_inputs(&mut self, input: &str, cursor: usize) -> CoreResult<()> {
        self.refresh_command_view()?;
        if self
            .command_view
            .registered_command_for_input(input)
            .is_some()
        {
            let completion_scope = self.scope.fork();
            completion_scope.register_service::<CommandContext>(Arc::new(CommandContext {
                session_id: lock(&self.state).focused.clone(),
                ..CommandContext::default()
            }))?;
            let inputs = self
                .command_registry
                .command_inputs_at(&completion_scope, input, cursor)
                .await;
            drop(completion_scope);
            self.command_inputs = Arc::new(inputs);
        }
        self.command_inputs_key = Some((input.to_string(), cursor));
        Ok(())
    }

    async fn refresh_completion_after_reload(&mut self) -> CoreResult<()> {
        self.refresh_model_catalog_projection(None);
        if let Some((input, cursor)) = self.surface.completion_draft() {
            self.update_completion_inputs(&input, cursor).await
        } else {
            self.refresh_command_view()
        }
    }

    async fn initialize_history(&mut self) -> CoreResult<()> {
        let configured = {
            let mut state = lock(&self.state);
            let configured = state.config.cli.history_file.clone();
            state.history_last_configured = configured.clone();
            configured
        };
        match configured {
            Some(path) => match History::load_with_registry(
                &path,
                &self.command_view,
                &self.command_registry,
                &self.scope,
            )
            .await
            {
                Ok(history) => {
                    let mut state = lock(&self.state);
                    state.history = history;
                    state.history_path = Some(path);
                }
                Err(_) => {
                    lock(&self.state).history_path = None;
                    self.history_load_failure().await?;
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
        let (configured, last_configured) = {
            let state = lock(&self.state);
            (
                state.config.cli.history_file.clone(),
                state.history_last_configured.clone(),
            )
        };
        if configured == last_configured {
            return Ok(());
        }
        // StopIngress suspends new config-driven switches; an already-admitted switch is joined
        // by `DrainProducers` (`CLI-API-05`).
        let Some(permit) = self.control.try_admit() else {
            return Ok(());
        };
        let failure = self.apply_history_change_admitted().await;
        drop(permit);
        self.report_history_failure(failure).await
    }

    /// Applies the history switch while the caller holds its producer permit.
    async fn apply_history_change_admitted(&mut self) -> Option<HistoryFailure> {
        let (configured, last_configured) = {
            let state = lock(&self.state);
            (
                state.config.cli.history_file.clone(),
                state.history_last_configured.clone(),
            )
        };
        if configured == last_configured {
            return None;
        }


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
            if saved.is_err() {
                lock(&self.state).history_path = None;
                failure = Some(HistoryFailure::Save);
            }
        }

        if failure.is_none() {
            match configured {
                Some(new_path) => match History::load_with_registry(
                    &new_path,
                    &self.command_view,
                    &self.command_registry,
                    &self.scope,
                )
                .await
                {
                    Ok(history) => {
                        let mut state = lock(&self.state);
                        state.history = history;
                        state.history_path = Some(new_path);
                    }
                    Err(_) => {
                        // The outgoing save has completed; keep its contents in memory, leave
                        // the incoming destination untouched, and disable persistence.
                        lock(&self.state).history_path = None;
                        failure = Some(HistoryFailure::Load);
                    }
                },
                None => {
                    lock(&self.state).history_path = None;
                }
            }
        }
        failure
    }

    /// Retries the active configured sink as part of an admitted explicit `/config reload`.
    async fn retry_history_after_reload_admitted(&mut self) -> Option<HistoryFailure> {
        let configured = lock(&self.state).config.cli.history_file.clone();
        let path = configured?;
        if lock(&self.state).history_path.is_some() {
            return None;
        }
        match History::load_with_registry(
            &path,
            &self.command_view,
            &self.command_registry,
            &self.scope,
        )
        .await
        {
            Ok(history) => {
                let mut state = lock(&self.state);
                state.history = history;
                state.history_path = Some(path);
                None
            }
            Err(_) => Some(HistoryFailure::Load),
        }
    }
    async fn report_history_failure(
        &mut self,
        failure: Option<HistoryFailure>,
    ) -> CoreResult<()> {
        match failure {
            Some(HistoryFailure::Save) => self.history_save_failure().await?,
            Some(HistoryFailure::Load) => self.history_load_failure().await?,
            None => {}
        }
        Ok(())
    }

    async fn history_load_failure(&mut self) -> CoreResult<()> {
        self.history_failure_generation = self.history_failure_generation.wrapping_add(1);
        self.write_local_message(LocalMessage::PrivateNotice {
            kind: PrivateNoticeKind::HistoryFailure,
            text: "history file could not be loaded; history persistence disabled",
        })
        .await
    }

    async fn history_save_failure(&mut self) -> CoreResult<()> {
        self.history_failure_generation = self.history_failure_generation.wrapping_add(1);
        self.write_local_message(LocalMessage::PrivateNotice {
            kind: PrivateNoticeKind::HistoryFailure,
            text: "history file could not be saved; history persistence disabled",
        })
        .await
    }

    #[cfg(feature = "tui")]
    fn update_status_hydration(
        &mut self,
        focused: Option<&SessionId>,
        selection: Option<&StatusSelection>,
        top_template: &[String],
        bottom_template: &[String],
    ) {
        if !self.surface.supports_status_bar() {
            self.invalidate_live_status_hydration();
            self.invalidate_summary_hydration();
            self.invalidate_context_hydration();
            self.invalidate_live_session_count();
            return;
        }

        let demand = selected_status_demand(selection);

        let live_status_demanded = demand.session_metadata
            || demand.session_activity
            || demand.background_busy_count
            || demand.primary_model;
        if !live_status_demanded || focused.is_none() {
            self.invalidate_live_status_hydration();
        } else {
            let session_id = focused.expect("live status demand requires focus").clone();
            let key = LiveStatusHydrationKey {
                scope_id: self
                    .live_session_scopes
                    .get(&session_id)
                    .map(|live| live.scope_id),
                session_id,
                include_background_busy: demand.background_busy_count,
            };
            if self.live_status_hydration_key.as_ref() != Some(&key) {
                self.invalidate_live_status_hydration();
                self.start_live_status_hydration(key);
            } else if self.live_status_hydration_future.is_none()
                && self.live_status_hydration_cache.is_none()
            {
                self.start_live_status_hydration(key);
            }
        }

        let summary_demanded = focused.is_some() && demand.turn_metrics_summary;
        if summary_demanded {
            let session_id = focused.expect("summary demand requires focus").clone();
            let key = SummaryHydrationKey {
                scope_id: self
                    .live_session_scopes
                    .get(&session_id)
                    .map(|live| live.scope_id),
                session_id,
                top_template: top_template.to_vec(),
                bottom_template: bottom_template.to_vec(),
            };
            if self.summary_hydration_key.as_ref() != Some(&key) {
                self.invalidate_summary_hydration();
                self.start_summary_hydration(key);
            } else if self.summary_hydration_future.is_none()
                && self.summary_hydration_cache.is_none()
            {
                self.start_summary_hydration(key);
            }
        } else {
            self.invalidate_summary_hydration();
        }

        let context_demanded = focused.is_some() && demand.context;
        if context_demanded {
            let session_id = focused.expect("context demand requires focus").clone();
            let key = ContextHydrationKey {
                scope_id: self
                    .live_session_scopes
                    .get(&session_id)
                    .map(|live| live.scope_id),
                session_id,
                top_template: top_template.to_vec(),
                bottom_template: bottom_template.to_vec(),
            };
            if self.context_hydration_key.as_ref() != Some(&key) {
                self.invalidate_context_hydration();
                self.start_context_hydration(key);
            } else if self.context_hydration_future.is_none()
                && self.context_hydration_cache.is_none()
            {
                self.start_context_hydration(key);
            }
        } else {
            self.invalidate_context_hydration();
        }

        let live_session_count = demand.live_session_count;
        if !live_session_count {
            self.invalidate_live_session_count();
        } else if !self.live_session_count_demanded {
            self.live_session_count_demanded = true;
            self.start_live_session_count_hydration();
        } else if self.live_session_count_future.is_none()
            && self.live_session_count_cache.is_none()
        {
            self.start_live_session_count_hydration();
        }
    }

    #[cfg(feature = "tui")]
    fn start_live_status_hydration(&mut self, key: LiveStatusHydrationKey) {
        self.live_status_hydration_generation =
            self.live_status_hydration_generation.wrapping_add(1);
        let generation = self.live_status_hydration_generation;
        let controller = self.scope.service::<dyn SessionController>();
        let session_id = key.session_id.clone();
        let include_background_busy = key.include_background_busy;
        self.live_status_hydration_key = Some(key.clone());
        self.live_status_hydration_cache = None;
        self.live_status_hydration_future = Some(tokio::spawn(async move {
            let status = match controller {
                Some(controller) => match controller
                    .read_live_session_status(&session_id, include_background_busy)
                    .await
                {
                    Ok(status) => status,
                    Err(error) => {
                        tracing::debug!(
                            error = %error.diagnostic(),
                            "unable to read live TUI session status"
                        );
                        None
                    }
                },
                None => None,
            };
            LiveStatusHydrationResult {
                generation,
                key,
                status,
            }
        }));
    }

    #[cfg(feature = "tui")]
    fn start_summary_hydration(&mut self, key: SummaryHydrationKey) {
        self.summary_hydration_generation =
            self.summary_hydration_generation.wrapping_add(1);
        let generation = self.summary_hydration_generation;
        let controller = self.scope.service::<dyn SessionController>();
        let session_id = key.session_id.clone();
        self.summary_hydration_key = Some(key.clone());
        self.summary_hydration_cache = None;
        self.summary_hydration_future = Some(tokio::spawn(async move {
            let summary = match controller {
                Some(controller) => match controller
                    .load_turn_metrics_summary(&session_id)
                    .await
                {
                    Ok(summary) => summary,
                    Err(error) => {
                        tracing::debug!(
                            error = %error.diagnostic(),
                            "unable to load TUI turn metrics summary"
                        );
                        None
                    }
                },
                None => None,
            };
            SummaryHydrationResult {
                generation,
                key,
                summary,
            }
        }));
    }

    #[cfg(feature = "tui")]
    fn start_context_hydration(&mut self, key: ContextHydrationKey) {
        self.context_hydration_generation =
            self.context_hydration_generation.wrapping_add(1);
        let generation = self.context_hydration_generation;
        let scope = self.scope.clone();
        let runtime = self.scope.service::<dyn rcode_protocol::ContextRuntime>();
        let session_id = key.session_id.clone();
        self.context_hydration_key = Some(key.clone());
        self.context_hydration_cache = None;
        self.context_hydration_future = Some(tokio::spawn(async move {
            let context = match runtime {
                Some(runtime) => runtime
                    .status(&scope, &session_id, &root_agent_id(&session_id))
                    .await
                    .ok(),
                None => None,
            };
            ContextHydrationResult {
                generation,
                key,
                context,
            }
        }));
    }

    #[cfg(feature = "tui")]
    fn start_live_session_count_hydration(&mut self) {
        self.live_session_count_generation =
            self.live_session_count_generation.wrapping_add(1);
        let generation = self.live_session_count_generation;
        let controller = self.scope.service::<dyn SessionController>();
        self.live_session_count_cache = None;
        self.live_session_count_future = Some(tokio::spawn(async move {
            let count = match controller {
                Some(controller) => match controller.list_active_sessions().await {
                    Ok(sessions) => Some(sessions.len()),
                    Err(error) => {
                        tracing::debug!(error = %error.diagnostic(), "unable to count live TUI sessions");
                        None
                    }
                },
                None => None,
            };
            LiveSessionCountHydrationResult { generation, count }
        }));
    }

    #[cfg(feature = "tui")]
    fn invalidate_live_status_hydration(&mut self) {
        let had_hydration = self.live_status_hydration_key.is_some()
            || self.live_status_hydration_future.is_some()
            || self.live_status_hydration_cache.is_some();
        self.live_status_hydration_key = None;
        if let Some(task) = self.live_status_hydration_future.take() {
            task.abort();
        }
        self.live_status_hydration_cache = None;
        if had_hydration {
            self.live_status_hydration_generation =
                self.live_status_hydration_generation.wrapping_add(1);
        }
    }

    #[cfg(feature = "tui")]
    fn invalidate_summary_hydration(&mut self) {
        let had_hydration = self.summary_hydration_key.is_some()
            || self.summary_hydration_future.is_some()
            || self.summary_hydration_cache.is_some();
        self.summary_hydration_key = None;
        if let Some(task) = self.summary_hydration_future.take() {
            task.abort();
        }
        self.summary_hydration_cache = None;
        if had_hydration {
            self.summary_hydration_generation =
                self.summary_hydration_generation.wrapping_add(1);
        }
    }

    #[cfg(feature = "tui")]
    fn invalidate_context_hydration(&mut self) {
        let had_hydration = self.context_hydration_key.is_some()
            || self.context_hydration_future.is_some()
            || self.context_hydration_cache.is_some();
        self.context_hydration_key = None;
        if let Some(task) = self.context_hydration_future.take() {
            task.abort();
        }
        self.context_hydration_cache = None;
        if had_hydration {
            self.context_hydration_generation =
                self.context_hydration_generation.wrapping_add(1);
        }
    }

    #[cfg(feature = "tui")]
    fn invalidate_live_session_count(&mut self) {
        let had_hydration = self.live_session_count_demanded
            || self.live_session_count_future.is_some()
            || self.live_session_count_cache.is_some();
        self.live_session_count_demanded = false;
        if let Some(task) = self.live_session_count_future.take() {
            task.abort();
        }
        self.live_session_count_cache = None;
        if had_hydration {
            self.live_session_count_generation =
                self.live_session_count_generation.wrapping_add(1);
        }
    }

    #[cfg(feature = "tui")]
    fn refresh_live_status_hydration(&mut self) {
        if self.live_status_hydration_key.is_some() {
            self.invalidate_live_status_hydration();
        }
    }

    #[cfg(feature = "tui")]
    fn refresh_background_busy_status_if_selected(&mut self) {
        if self
            .live_status_hydration_key
            .as_ref()
            .is_some_and(|key| key.include_background_busy)
        {
            self.invalidate_live_status_hydration();
        }
    }

    #[cfg(feature = "tui")]
    fn clear_hydration_for_scope_change(&mut self, session_id: &SessionId) {
        if self
            .summary_hydration_key
            .as_ref()
            .is_some_and(|key| &key.session_id == session_id)
        {
            self.invalidate_summary_hydration();
        }
        if self
            .context_hydration_key
            .as_ref()
            .is_some_and(|key| &key.session_id == session_id)
        {
            self.invalidate_context_hydration();
        }
    }

    #[cfg(feature = "tui")]
    fn refresh_summary_hydration(&mut self) {
        if self.summary_hydration_key.is_some() {
            self.invalidate_summary_hydration();
        }
    }

    #[cfg(feature = "tui")]
    fn refresh_context_hydration(&mut self) {
        if self.context_hydration_key.is_some() {
            self.invalidate_context_hydration();
        }
    }

    #[cfg(feature = "tui")]
    fn refresh_live_session_count(&mut self) {
        if self.live_session_count_demanded {
            self.live_session_count_generation =
                self.live_session_count_generation.wrapping_add(1);
            if let Some(task) = self.live_session_count_future.take() {
                task.abort();
            }
            self.live_session_count_cache = None;
        }
    }

    #[cfg(feature = "tui")]
    fn accept_live_status_hydration(&mut self, result: LiveStatusHydrationResult) {
        let focused = lock(&self.state).focused.clone();
        if result.generation != self.live_status_hydration_generation
            || self.live_status_hydration_key.as_ref() != Some(&result.key)
            || focused.as_ref() != Some(&result.key.session_id)
        {
            return;
        }
        let current_scope = self
            .live_session_scopes
            .get(&result.key.session_id)
            .map(|live| live.scope_id);
        if let Some(captured) = result.key.scope_id {
            if current_scope != Some(captured) {
                return;
            }
        }
        let status = result.status.filter(|status| {
            current_scope.is_some_and(|scope_id| status.scope_id == scope_id)
        });
        self.live_status_hydration_cache = Some(LiveStatusHydrationCache {
            generation: result.generation,
            key: result.key,
            status,
        });
    }

    #[cfg(feature = "tui")]
    fn accept_summary_hydration(&mut self, result: SummaryHydrationResult) {
        let focused = lock(&self.state).focused.clone();
        let current_scope = self
            .live_session_scopes
            .get(&result.key.session_id)
            .map(|live| live.scope_id);
        if result.generation != self.summary_hydration_generation
            || self.summary_hydration_key.as_ref() != Some(&result.key)
            || focused.as_ref() != Some(&result.key.session_id)
            || result.key.scope_id != current_scope
        {
            return;
        }
        self.summary_hydration_cache = Some(SummaryHydrationCache {
            generation: result.generation,
            key: result.key,
            summary: result.summary,
        });
    }

    #[cfg(feature = "tui")]
    fn accept_context_hydration(&mut self, result: ContextHydrationResult) {
        let focused = lock(&self.state).focused.clone();
        let current_scope = self
            .live_session_scopes
            .get(&result.key.session_id)
            .map(|live| live.scope_id);
        if result.generation != self.context_hydration_generation
            || self.context_hydration_key.as_ref() != Some(&result.key)
            || focused.as_ref() != Some(&result.key.session_id)
            || result.key.scope_id != current_scope
        {
            return;
        }
        self.context_hydration_cache = Some(ContextHydrationCache {
            generation: result.generation,
            key: result.key,
            context: result.context,
        });
    }

    #[cfg(feature = "tui")]
    fn accept_live_session_count_hydration(
        &mut self,
        result: LiveSessionCountHydrationResult,
    ) {
        if result.generation != self.live_session_count_generation
            || !self.live_session_count_demanded
        {
            return;
        }
        self.live_session_count_cache = Some(LiveSessionCountHydrationCache {
            generation: result.generation,
            count: result.count,
        });
    }

    fn prepare_prompt(&mut self) -> CoreResult<()> {
        let state_handle = Arc::clone(&self.state);
        let state = lock(&state_handle);
        let empty_active_turns: HashMap<SessionId, TurnId> = HashMap::new();
        let empty_busy: HashSet<SessionId> = HashSet::new();
        #[cfg(feature = "tui")]
        let empty_status_items = BTreeMap::new();
        let view = UiView {
            #[cfg(feature = "tui")]
            provider_registry: self.scope.service::<rcode_protocol::ProviderRegistry>(),
            config: &state.config,
            command_specs: self.command_view.specs(),
            #[cfg(feature = "tui")]
            registered_caller_spellings: self.command_view.completion_refresh_spellings(),
            #[cfg(feature = "tui")]
            model_catalog: Arc::clone(&self.model_catalog),
            #[cfg(feature = "tui")]
            command_inputs: Arc::clone(&self.command_inputs),
            #[cfg(feature = "tui")]
            command_inputs_key: self.command_inputs_key.clone(),
            #[cfg(feature = "tui")]
            main_roles: &[],

            sessions: &[],
            preferred_session_directory: state.preferred_session_directory.as_deref(),
            history: &[],
            focused: None,
            #[cfg(feature = "tui")]
            show_thinking: self.thinking_override.unwrap_or(state.config.cli.show_thinking),
            #[cfg(feature = "tui")]
            tool_result_mode: self
                .tool_result_mode_override
                .unwrap_or(state.config.cli.tool_result_mode),
            #[cfg(feature = "tui")]
            prompt_explicit: self
                .parsed_config_snapshot
                .raw_section(CONFIG_NAMESPACE)
                .and_then(|section| section.as_object())
                .and_then(|section| section.get("cli"))
                .and_then(|section| section.as_object())
                .is_some_and(|section| section.contains_key("prompt")),
            #[cfg(feature = "tui")]
            status_items: &empty_status_items,
            #[cfg(feature = "tui")]
            status_kinds: BTreeMap::new(),
            #[cfg(feature = "tui")]
            tool_summaries: &[],
            active_turns: &empty_active_turns,
            busy: &empty_busy,
        };
        self.surface.prepare_prompt(&view)
    }
    fn sync(&mut self) -> CoreResult<()> {
        #[cfg(feature = "tui")]
        let status_selection = if self.surface.supports_status_bar() {
            let (top_template, bottom_template, focused) = {
                let state = lock(&self.state);
                (
                    state.config.shared.top_status_bar.clone(),
                    state.config.shared.status_bar.clone(),
                    state.focused.clone(),
                )
            };
            let registry = self.scope.service::<StatusBarRegistry>();
            let mut templates =
                Vec::with_capacity(top_template.len() + bottom_template.len());
            templates.extend(top_template.iter().cloned());
            templates.extend(bottom_template.iter().cloned());
            let selection = select_registered_status(registry.as_deref(), &templates);
            self.update_status_hydration(
                focused.as_ref(),
                selection.as_ref(),
                &top_template,
                &bottom_template,
            );
            Some((selection, focused))
        } else {
            self.update_status_hydration(None, None, &[], &[]);
            None
        };
        #[cfg(feature = "tui")]
        if self.surface.supports_status_bar() {
            self.sync_subagent_focus();
            self.surface.set_subagents(&self.subagent_summaries);
        }
        #[cfg(feature = "tui")]
        let (status_items, status_kinds) = if let Some((selection, focused)) =
            status_selection.as_ref()
        {
            let selection = selection.as_ref();
            let demand = selected_status_demand(selection);
            let focused_id = focused.as_ref().cloned();
            let known_ids = {
                let state = lock(&self.state);
                state
                    .sessions
                    .iter()
                    .map(|meta| meta.session_id.clone())
                    .collect::<Vec<_>>()
            };
            let paths = if demand.paths {
                focused_id
                    .as_ref()
                    .and_then(|session_id| self.live_status_paths_for(session_id))
            } else {
                None
            };
            let live_status = self
                .live_status_hydration_cache
                .as_ref()
                .filter(|cache| {
                    cache.generation == self.live_status_hydration_generation
                        && self.live_status_hydration_key.as_ref() == Some(&cache.key)
                        && focused_id.as_ref() == Some(&cache.key.session_id)
                })
                .and_then(|cache| cache.status.as_ref());
            let summary = self
                .summary_hydration_cache
                .as_ref()
                .filter(|cache| {
                    cache.generation == self.summary_hydration_generation
                        && self.summary_hydration_key.as_ref() == Some(&cache.key)
                        && focused_id.as_ref() == Some(&cache.key.session_id)
                })
                .and_then(|cache| cache.summary.as_ref());
            let context = self
                .context_hydration_cache
                .as_ref()
                .filter(|cache| {
                    cache.generation == self.context_hydration_generation
                        && self.context_hydration_key.as_ref() == Some(&cache.key)
                        && focused_id.as_ref() == Some(&cache.key.session_id)
                })
                .and_then(|cache| cache.context.as_ref());
            let live_session_count = self
                .live_session_count_cache
                .as_ref()
                .filter(|cache| {
                    cache.generation == self.live_session_count_generation
                        && self.live_session_count_demanded
                })
                .and_then(|cache| cache.count);
            let safe_title = live_status.and_then(|status| {
                safe_status_title_value(
                    status.title.as_deref(),
                    focused_id.iter().chain(known_ids.iter()),
                )
            });
            let input = build_status_input(StatusInputFacts {
                session_id: focused_id.as_ref(),
                title: safe_title.as_deref(),
                live_status,
                config_version: self.config_version,
                summary,
                live_session_count,
                context,
                paths: paths.as_ref(),
                demand,
            });
            let projection = project_registered_status(selection, &input);
            (projection.values, projection.kinds)
        } else {
            (BTreeMap::new(), BTreeMap::new())
        };

        #[cfg(feature = "tui")]
        let main_roles = self
            .scope
            .service::<dyn SessionController>()
            .map(|controller| controller.available_main_roles())
            .unwrap_or_default();
        let trust_granted = self.trust_granted_permissions();
        let state = lock(&self.state);
        let view = UiView {
            #[cfg(feature = "tui")]
            provider_registry: self.scope.service::<rcode_protocol::ProviderRegistry>(),
            config: &state.config,
            command_specs: self.command_view.specs(),
            #[cfg(feature = "tui")]
            registered_caller_spellings: self.command_view.completion_refresh_spellings(),
            #[cfg(feature = "tui")]
            model_catalog: Arc::clone(&self.model_catalog),
            #[cfg(feature = "tui")]
            command_inputs: Arc::clone(&self.command_inputs),
            #[cfg(feature = "tui")]
            command_inputs_key: self.command_inputs_key.clone(),
            #[cfg(feature = "tui")]
            main_roles: &main_roles,

            sessions: &state.sessions,
            preferred_session_directory: state.preferred_session_directory.as_deref(),
            history: state.history.entries(),
            focused: state.focused.as_ref(),
            #[cfg(feature = "tui")]
            show_thinking: self.thinking_override.unwrap_or(state.config.cli.show_thinking),
            #[cfg(feature = "tui")]
            tool_result_mode: self
                .tool_result_mode_override
                .unwrap_or(state.config.cli.tool_result_mode),
            #[cfg(feature = "tui")]
            prompt_explicit: self
                .parsed_config_snapshot
                .raw_section(CONFIG_NAMESPACE)
                .and_then(|section| section.as_object())
                .and_then(|section| section.get("cli"))
                .and_then(|section| section.as_object())
                .is_some_and(|section| section.contains_key("prompt")),
            #[cfg(feature = "tui")]
            status_items: &status_items,
            #[cfg(feature = "tui")]
            status_kinds,
            #[cfg(feature = "tui")]
            tool_summaries: &self.tool_summaries,
            active_turns: &state.active_turns,
            busy: &state.busy,
        };
        self.surface.set_trust_completion_granted(&trust_granted);
        self.surface.sync(&view)
    }

    #[cfg(feature = "tui")]
    fn live_status_paths_for(&self, session_id: &SessionId) -> Option<rcode_protocol::StatusPaths> {
        let controller = self.scope.service::<dyn SessionController>()?;
        let paths = controller.live_status_paths(session_id)?;
        let live = self.live_session_scopes.get(session_id)?;
        (live.scope_id == paths.scope_id).then_some(paths)
    }

    fn note_injection_update_lag(&mut self) {
        let lag = self.events.turn_injection_updated_lagged();
        if lag != self.injection_updated_lag_seen {
            self.injection_updated_lag_seen = lag;
            self.injection_view_dirty = true;
        }
    }

    /// Refreshes the surface's focused injection view from the authoritative live target and
    /// pending list after focus changes, lifecycle invalidations, or broadcast lag.
    async fn refresh_injection_view_if_needed(&mut self) -> CoreResult<bool> {
        self.note_injection_update_lag();
        let focused = lock(&self.state).focused.clone();
        if !self.injection_view_dirty && self.injection_view_session == focused {
            return Ok(false);
        }
        let Some(session_id) = focused else {
            if let Some(previous) = self.injection_view_session.take() {
                self.surface.set_injection_view(&previous, &[], &[]);
            }
            self.injection_view_dirty = false;
            self.injection_view_has_targets = false;
            return Ok(true);
        };
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            self.surface.set_injection_view(&session_id, &[], &[]);
            self.injection_view_session = Some(session_id);
            self.injection_view_dirty = false;
            self.injection_view_has_targets = false;
            return Ok(true);
        };
        let targets = match controller.list_injection_targets(&session_id).await {
            Ok(targets) => targets,
            Err(error) => {
                tracing::debug!(
                    error = %error.diagnostic(),
                    session_id = %session_id.0,
                    "unable to list live injection targets"
                );
                Vec::new()
            }
        };
        let root_agent = root_agent_id(&session_id);
        let root_target = targets
            .iter()
            .find(|target| target.session_id == session_id && target.agent_id == root_agent);
        let pending_users: Vec<PendingInjection> = match root_target {
            Some(target) => match controller.list_injections(target).await {
                Ok(entries) => entries,
                Err(error) => {
                    tracing::debug!(
                        error = %error.diagnostic(),
                        session_id = %session_id.0,
                        "unable to list pending injections"
                    );
                    Vec::new()
                }
            },
            None => Vec::new(),
        };
        if lock(&self.state).focused.as_ref() != Some(&session_id) {
            self.injection_view_dirty = true;
            return Ok(false);
        }
        self.injection_view_has_targets = !targets.is_empty() || !pending_users.is_empty();
        self.surface
            .set_injection_view(&session_id, &targets, &pending_users);
        self.injection_view_session = Some(session_id);
        self.injection_view_dirty = false;
        Ok(true)
    }

    fn accept_root_injection_target(
        &self,
        event_id: u64,
        scope_id: ScopeId,
        scope_lineage: &[ScopeId],
        target: &InjectionTarget,
    ) -> bool {
        if target.agent_id != root_agent_id(&target.session_id) {
            return false;
        }
        let session_id = &target.session_id;
        let known = self.is_known_session(session_id)
            || self.live_session_scopes.contains_key(session_id)
            || lock(&self.state).focused.as_ref() == Some(session_id);
        if !known
            || self.stored_only_sessions.contains(session_id)
            || self.deleted_sessions.contains_key(session_id)
            || self
                .session_event_floor
                .get(session_id)
                .is_some_and(|floor| event_id <= *floor)
        {
            return false;
        }
        let root_scope_id = self.scope.lineage().first().copied();
        if scope_lineage.first().copied() != root_scope_id
            || scope_lineage.last().copied() != Some(scope_id)
        {
            return false;
        }
        if let Some(live) = self.live_session_scopes.get(session_id) {
            if !scope_lineage.contains(&live.scope_id) {
                return false;
            }
        }
        true
    }

    async fn handle_committed_injection(
        &mut self,
        event_id: u64,
        scope_id: ScopeId,
        scope_lineage: &[ScopeId],
        target: &InjectionTarget,
        role: InjectionRole,
        injection_id: &str,
        content: &str,
    ) -> CoreResult<()> {
        if !self.accept_root_injection_target(event_id, scope_id, scope_lineage, target) {
            return Ok(());
        }
        let session_id = target.session_id.clone();
        let focused = self.is_focused(&session_id);
        let visible = focused || self.surface.isolates_session_transcripts();
        if visible {
            let key = CommittedInjectionKey {
                session_id: session_id.clone(),
                agent_id: target.agent_id.clone(),
                execution_id: target.execution_id.clone(),
                injection_id: injection_id.to_string(),
            };
            if !self.remember_committed_injection(key) {
                return Ok(());
            }
            if !self.reconciled_injection_seen(&session_id, injection_id) {
                self.remember_reconciled_injection_id(&session_id, injection_id.to_string());
                let identity = CommittedInjectionIdentity {
                    target: target.clone(),
                    injection_id: injection_id.to_string(),
                };
                self.display_committed_injection(role, &session_id, &identity, content)
                    .await?;
            }
        }
        if focused {
            self.injection_view_dirty = true;
            self.refresh_injection_view_if_needed().await?;
        }
        Ok(())
    }

    fn remember_committed_injection(&mut self, key: CommittedInjectionKey) -> bool {
        if !self.recent_committed_injections.insert(key.clone()) {
            return false;
        }
        self.recent_committed_injection_order.push_back(key);
        while self.recent_committed_injection_order.len() > RECENT_COMMITTED_INJECTION_CAPACITY {
            if let Some(expired) = self.recent_committed_injection_order.pop_front() {
                self.recent_committed_injections.remove(&expired);
            }
        }
        true
    }

    fn remember_reconciled_injection_id(&mut self, session_id: &SessionId, injection_id: String) {
        self.reconciled_injection_ids
            .entry(session_id.clone())
            .or_default()
            .insert_bounded(injection_id);
    }

    fn reconciled_injection_seen(&self, session_id: &SessionId, injection_id: &str) -> bool {
        self.reconciled_injection_ids
            .get(session_id)
            .is_some_and(|cache| cache.contains(injection_id))
    }

    fn reconcile_replay_messages(
        &mut self,
        session_id: &SessionId,
        messages: &mut Vec<rcode_protocol::DialogMessage>,
    ) -> HashMap<usize, usize> {
        let mut kept = Vec::with_capacity(messages.len());
        let mut old_to_new = HashMap::with_capacity(messages.len());
        for (old_index, message) in std::mem::take(messages).into_iter().enumerate() {
            if let Some(injection_id) =
                durable_ordinary_injection_id(&message).map(str::to_string)
            {
                self.remember_reconciled_injection_id(session_id, injection_id);
            }
            old_to_new.insert(old_index, kept.len());
            kept.push(message);
        }
        *messages = kept;
        old_to_new
    }

    /// Returns the full live targets of durable ordinary replay injections so the surface can
    /// replace their live blocks with the persisted replay rows in commit order.
    fn replayed_live_injection_identities(
        &self,
        session_id: &SessionId,
        messages: &[rcode_protocol::DialogMessage],
    ) -> Vec<CommittedInjectionIdentity> {
        let mut seen = HashSet::new();
        let mut identities = Vec::new();
        for message in messages {
            let Some(injection_id) = durable_ordinary_injection_id(message) else {
                continue;
            };
            if !seen.insert(injection_id) {
                continue;
            }
            let Some(key) = self
                .recent_committed_injection_order
                .iter()
                .rev()
                .find(|key| {
                    &key.session_id == session_id && key.injection_id.as_str() == injection_id
                })
            else {
                continue;
            };
            identities.push(CommittedInjectionIdentity {
                target: InjectionTarget {
                    session_id: key.session_id.clone(),
                    agent_id: key.agent_id.clone(),
                    execution_id: key.execution_id.clone(),
                },
                injection_id: key.injection_id.clone(),
            });
        }
        identities
    }

    fn forget_replayed_live_injections(
        &mut self,
        session_id: &SessionId,
        messages: &[rcode_protocol::DialogMessage],
    ) {
        let identities = self.replayed_live_injection_identities(session_id, messages);
        if !identities.is_empty() {
            self.surface
                .forget_committed_injections(session_id, &identities);
        }
    }

    #[cfg(feature = "tui")]
    fn reconcile_session_replay(
        &mut self,
        session_id: &SessionId,
        replay: &mut rcode_protocol::SessionReplay,
    ) {
        let index_map = self.reconcile_replay_messages(session_id, &mut replay.root_messages);
        if !replay.tool_results.is_empty() {
            let previous = std::mem::take(&mut replay.tool_results);
            replay.tool_results = previous
                .into_iter()
                .filter_map(|(old_index, display)| {
                    index_map
                        .get(&old_index)
                        .map(|new_index| (*new_index, display))
                })
                .collect();
        }
    }

    async fn display_committed_injection(
        &mut self,
        role: InjectionRole,
        session_id: &SessionId,
        identity: &CommittedInjectionIdentity,
        content: &str,
    ) -> CoreResult<()> {
        if self.surface.isolates_session_transcripts() {
            let mut payload = FrontendOutputHookPayload {
                session_id: Some(session_id.clone()),
                content: content.to_string(),
                is_stream_chunk: false,
            };
            if let Err(error) = self
                .scope
                .hooks()
                .trigger(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, &self.scope, &mut payload)
                .await
            {
                tracing::warn!(error = %error.diagnostic(), "frontend.on_output_display hook failed");
            }
            if payload.content.is_empty() {
                return Ok(());
            }
            let destination = payload.session_id.unwrap_or_else(|| session_id.clone());
            self.surface
                .committed_injection(&destination, identity, role, &payload.content);
            return Ok(());
        }
        if !self.is_focused(session_id) {
            return Ok(());
        }
        if content.is_empty() {
            return Ok(());
        }
        self.finish_stream_for(Some(session_id)).await?;
        let mut payload = FrontendOutputHookPayload {
            session_id: Some(session_id.clone()),
            content: content.to_string(),
            is_stream_chunk: false,
        };
        if let Err(error) = self
            .scope
            .hooks()
            .trigger(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, &self.scope, &mut payload)
            .await
        {
            tracing::warn!(error = %error.diagnostic(), "frontend.on_output_display hook failed");
        }
        if payload.content.is_empty() {
            return Ok(());
        }
        let text = crate::display::committed_injection_text(role, &payload.content);
        let kind = match role {
            InjectionRole::User => OutputKind::Content,
            InjectionRole::System => OutputKind::Notice,
        };
        self.surface
            .write_session(payload.session_id.as_ref(), kind, &text, false)
            .await?;
        Ok(())
    }

    fn focused_is_idle(&self) -> bool {
        let state = lock(&self.state);
        match state.focused.as_ref() {
            Some(session_id) => {
                !state.active_turns.contains_key(session_id)
                    && !state.busy.contains(session_id)
                    && !self.awaiting_owner_idle.contains(session_id)
            }
            None => true,
        }
    }

    /// Queries the live owner for prompt readiness. A controller that cannot report live
    /// status keeps the existing event-derived behavior instead of blocking prompt display.
    async fn owner_prompt_readiness(&mut self, session_id: &SessionId) -> OwnerPromptReadiness {
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            return OwnerPromptReadiness::Ready;
        };
        match controller.read_live_session_status(session_id, false).await {
            Ok(Some(status)) if status.busy || status.turn_active => OwnerPromptReadiness::Busy,
            Ok(Some(_)) | Ok(None) => OwnerPromptReadiness::Ready,
            Err(error) => {
                tracing::debug!(
                    error = %error.diagnostic(),
                    session = %session_id.0,
                    "live session status unavailable for prompt readiness"
                );
                OwnerPromptReadiness::Ready
            }
        }
    }

    /// Reopens the prompt only after the session owner confirms it can admit new work.
    async fn show_prompt_when_owner_ready(&mut self) -> CoreResult<()> {
        let Some(session_id) = lock(&self.state).focused.clone() else {
            self.show_prompt().await?;
            return Ok(());
        };
        match self.owner_prompt_readiness(&session_id).await {
            OwnerPromptReadiness::Ready => {
                self.awaiting_owner_idle.remove(&session_id);
                self.show_prompt().await?;
            }
            OwnerPromptReadiness::Busy => {
                self.awaiting_owner_idle.insert(session_id);
            }
        }
        Ok(())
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
        lock(&self.state).config.cli.show_tool_output
    }

    /// Whether the surface renders every live tool snapshot rather than concise Plain summaries.
    fn surface_writes_live_tool_updates(&self) -> bool {
        #[cfg(feature = "tui")]
        {
            self.surface.supports_status_bar()
        }
        #[cfg(not(feature = "tui"))]
        {
            false
        }
    }

    /// Whether a turn or LLM transcript event belongs to a child execution rather than the root
    /// transcript (`CLI-API-10`). Captured ownership and known child identity distinguish child
    /// publishers; scope nesting depth does not.
    fn child_execution_event(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
        owner: Option<&EventOwner>,
    ) -> bool {
        if self
            .child_agents
            .get(session_id)
            .is_some_and(|children| children.contains(agent_id))
        {
            return true;
        }
        let Some(owner) = owner else {
            return false;
        };
        let Some(owner) = owner.downcast_ref::<AgentEventOwner>() else {
            return true;
        };
        !owner.is_root
            || owner.session_id != *session_id
            || owner.agent_id != *agent_id
    }

    async fn show_prompt(&mut self) -> CoreResult<()> {
        self.finish_stream().await?;
        let prompt = lock(&self.state).config.cli.prompt.clone();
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

    /// Drops session-scoped transient state for a retired live generation.
    fn forget_session_answers(&mut self, session_id: &SessionId) {
        self.session_turn_submission_fences.remove(session_id);
        lock(&self.staged_images).remove(session_id);
        self.unbound_turn_agents.remove(session_id);
        self.streamed_answers.retain(|key| &key.0 != session_id);
        self.rendered_answers.retain(|key| &key.0 != session_id);
        self.answer_output_handles.retain(|key, _| &key.0 != session_id);
        self.clear_child_terminal_cursors(session_id);
        self.turn_redirects.retain(|(origin, _), destinations| {
            destinations.retain(|destination| destination.as_ref() != Some(session_id));
            origin != session_id && !destinations.is_empty()
        });
        self.child_agents.remove(session_id);
        self.tool_presentations
            .retain(|(origin, _), _| origin != session_id);
        #[cfg(feature = "tui")]
        self.tool_summaries
            .retain(|presentation| &presentation.session_id != session_id);
        self.recent_error_notices.retain(|notice| {
            &notice.identity.0 != session_id && notice.destination.as_ref() != Some(session_id)
        });
        self.recent_committed_injections
            .retain(|key| &key.session_id != session_id);
        self.recent_committed_injection_order
            .retain(|key| &key.session_id != session_id);
        self.reconciled_injection_ids.remove(session_id);
        self.deferred_history_replay.remove(session_id);
        if self.injection_view_session.as_ref() == Some(session_id) {
            self.injection_view_dirty = true;
        }
        #[cfg(feature = "tui")]
        {
            self.answer_output_handle_order
                .retain(|key| &key.0 != session_id);
            self.answer_state_event_ids
                .retain(|key, _| &key.0 != session_id);
            self.latest_completed_answer_rendered
                .retain(|key, _| &key.0 != session_id);
            self.pending_turn_footer_records
                .retain(|key, _| &key.0 != session_id);
            self.pending_turn_footer_record_order
                .retain(|key| &key.0 != session_id);
            self.settled_turn_footer_records
                .retain(|key| &key.0 != session_id);
            self.settled_turn_footer_record_order
                .retain(|key| &key.0 != session_id);
        }
    }

    fn clear_child_terminal_cursors(&mut self, session_id: &SessionId) {
        self.child_terminal_cursors
            .retain(|(session, _), _| session != session_id);
        self.child_terminal_cursor_order
            .retain(|(session, _)| session != session_id);
    }

    #[cfg(feature = "tui")]
    fn current_session_scope_for_event(
        &self,
        session_id: &SessionId,
        event_scope: ScopeId,
        scope_lineage: &[ScopeId],
    ) -> Option<ScopeId> {
        let live = self.live_session_scopes.get(session_id)?;
        if event_scope == live.scope_id
            || scope_lineage.last().copied() != Some(event_scope)
            || !scope_lineage.contains(&live.scope_id)
        {
            return None;
        }
        Some(live.scope_id)
    }

    #[cfg(feature = "tui")]
    fn status_event_may_bind_scope(&self, event: &BusEvent) -> bool {
        matches!(event, BusEvent::StatusBarUpdated { .. }) && self.surface.supports_status_bar()
    }

    #[cfg(not(feature = "tui"))]
    fn status_event_may_bind_scope(&self, _event: &BusEvent) -> bool {
        false
    }

    #[cfg(feature = "tui")]
    fn footer_scope_probe_session(event: &BusEvent) -> Option<&SessionId> {
        match event {
            BusEvent::TurnStarted(payload) => Some(&payload.session_id),
            BusEvent::TurnCompleted(payload) => Some(&payload.session_id),
            BusEvent::LlmChunk(payload) => Some(&payload.session_id),
            BusEvent::LlmCompleted(payload) => Some(&payload.session_id),
            BusEvent::ToolPresentation(payload) => Some(&payload.session_id),
            BusEvent::SubagentCompleted(payload) => Some(&payload.session_id),
            _ => None,
        }
    }

    fn unbound_turn_event_identity(
        event: &BusEvent,
    ) -> Option<(&SessionId, &TurnId, &AgentId)> {
        match event {
            BusEvent::TurnStarted(payload) => {
                Some((&payload.session_id, &payload.turn_id, &payload.agent_id))
            }
            BusEvent::TurnCompleted(payload) => {
                Some((&payload.session_id, &payload.turn_id, &payload.agent_id))
            }
            BusEvent::LlmChunk(payload) => {
                Some((&payload.session_id, &payload.turn_id, &payload.agent_id))
            }
            #[cfg(feature = "tui")]
            BusEvent::LlmThinking(payload) => {
                Some((&payload.session_id, &payload.turn_id, &payload.agent_id))
            }
            BusEvent::LlmCompleted(payload) => {
                Some((&payload.session_id, &payload.turn_id, &payload.agent_id))
            }
            BusEvent::LlmError(payload) => {
                Some((&payload.session_id, &payload.turn_id, &payload.agent_id))
            }
            BusEvent::ToolPresentation(payload) => {
                Some((&payload.session_id, &payload.turn_id, &payload.agent_id))
            }
            _ => None,
        }
    }

    fn unbound_subagent_parent(event: &BusEvent) -> Option<(&SessionId, &AgentId)> {
        match event {
            BusEvent::SubagentSpawned(payload) => {
                Some((&payload.session_id, &payload.parent_agent_id))
            }
            BusEvent::SubagentCompleted(payload) => {
                Some((&payload.session_id, &payload.parent_agent_id))
            }
            _ => None,
        }
    }

    #[cfg(feature = "tui")]
    fn answer_scope_context(
        &self,
        session_id: &SessionId,
        event_scope: ScopeId,
        scope_lineage: &[ScopeId],
        event_id: u64,
    ) -> Option<AnswerScopeContext> {
        let session_scope =
            self.current_session_scope_for_event(session_id, event_scope, scope_lineage)?;
        let parent_scope = scope_lineage.iter().rev().nth(1).copied();
        Some(AnswerScopeContext {
            session_scope,
            parent_scope,
            event_id,
        })
    }

    fn child_answer_is_closed(
        &self,
        session_id: &SessionId,
        event_id: u64,
        scope_lineage: &[ScopeId],
    ) -> bool {
        let Some(child_scope) = scope_lineage.iter().rev().nth(1).copied() else {
            return false;
        };
        self.child_terminal_cursors
            .get(&(session_id.clone(), child_scope))
            .is_some_and(|terminal_id| event_id >= *terminal_id)
    }

    fn answer_state_keys(&self) -> Vec<ScopedAnswerKey> {
        let mut keys = Vec::new();
        #[cfg(feature = "tui")]
        {
            let mut observed = self.answer_state_event_ids.iter().collect::<Vec<_>>();
            observed.sort_by_key(|(_, event_id)| **event_id);
            keys.extend(observed.into_iter().map(|(key, _)| key.clone()));
            for key in &self.answer_output_handle_order {
                if !keys.contains(key) {
                    keys.push(key.clone());
                }
            }
        }
        for key in self
            .streamed_answers
            .iter()
            .chain(self.rendered_answers.iter())
            .chain(self.answer_output_handles.keys())
        {
            if !keys.contains(key) {
                keys.push(key.clone());
            }
        }
        keys
    }

    fn answer_state_keys_for_turn(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        turn_scope: ScopeId,
        parent_scope: Option<ScopeId>,
        session_scope: Option<ScopeId>,
    ) -> Vec<ScopedAnswerKey> {
        self.answer_state_keys()
            .into_iter()
            .filter(|key| {
                scoped_answer_key_matches_turn(
                    key,
                    session_id,
                    agent_id,
                    turn_id,
                    turn_scope,
                    parent_scope,
                ) && (key.5 == session_scope || key.5.is_none())
            })
            .collect()
    }
    #[cfg(feature = "tui")]
    fn remember_latest_completed_answer_rendered(
        &mut self,
        key: &ScopedAnswerKey,
        event_id: u64,
        rendered: bool,
    ) {
        let turn_key = (
            key.0.clone(),
            key.1.clone(),
            key.2.clone(),
            key.3,
            key.4,
            key.5,
        );
        if self
            .latest_completed_answer_rendered
            .get(&turn_key)
            .is_some_and(|(latest_event_id, _)| event_id < *latest_event_id)
        {
            return;
        }
        if !self.latest_completed_answer_rendered.contains_key(&turn_key)
            && self.latest_completed_answer_rendered.len() >= MAX_SCOPED_ANSWER_STATES
        {
            let oldest = self
                .latest_completed_answer_rendered
                .iter()
                .min_by_key(|(_, (event_id, _))| *event_id)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                self.latest_completed_answer_rendered.remove(&oldest);
            }
        }
        self.latest_completed_answer_rendered
            .insert(turn_key, (event_id, rendered));
    }

    #[cfg(feature = "tui")]
    fn take_latest_completed_answer_rendered_for_turn(
        &mut self,
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        turn_scope: ScopeId,
        parent_scope: Option<ScopeId>,
        session_scope: Option<ScopeId>,
    ) -> Option<bool> {
        let matches_turn = |key: &ScopedAnswerTurnKey| {
            &key.0 == session_id
                && &key.1 == agent_id
                && &key.2 == turn_id
                && key.3 == turn_scope
                && key.4 == parent_scope
                && (key.5 == session_scope || key.5.is_none())
        };
        let latest = self
            .latest_completed_answer_rendered
            .iter()
            .filter(|(key, _)| matches_turn(key))
            .map(|(_, (event_id, rendered))| (*event_id, *rendered))
            .max_by_key(|(event_id, _)| *event_id)
            .map(|(_, rendered)| rendered);
        self.latest_completed_answer_rendered
            .retain(|key, _| !matches_turn(key));
        latest
    }

    #[cfg(feature = "tui")]
    fn clear_latest_completed_answer_rendered_for_child(
        &mut self,
        session_id: &SessionId,
        child_scope: ScopeId,
        session_scope: Option<ScopeId>,
    ) {
        self.latest_completed_answer_rendered
            .retain(|key, _| {
                &key.0 != session_id
                    || key.4 != Some(child_scope)
                    || session_scope.is_some_and(|scope| key.5 != Some(scope))
            });
    }

    #[cfg(feature = "tui")]
    fn clear_latest_completed_answer_rendered_for_session_scope(
        &mut self,
        session_id: &SessionId,
        session_scope: ScopeId,
    ) {
        self.latest_completed_answer_rendered
            .retain(|key, _| &key.0 != session_id || key.5 != Some(session_scope));
    }


    #[cfg(feature = "tui")]
    fn answer_call_state_is_unambiguous(&self, key: &ScopedAnswerKey) -> bool {
        let Some(call_id) = key.6 else {
            return false;
        };
        let mut found_exact = false;
        for candidate in self.answer_state_keys() {
            if !scoped_answer_key_matches_turn(
                &candidate,
                &key.0,
                &key.1,
                &key.2,
                key.3,
                key.4,
            ) || (candidate.6 != Some(call_id) && candidate.6.is_some())
            {
                continue;
            }
            if candidate == *key {
                found_exact = true;
            } else {
                return false;
            }
        }
        found_exact
    }

    #[cfg(feature = "tui")]
    fn answer_call_state_is_unambiguous_for_footer(&self, key: &ScopedAnswerKey) -> bool {
        let Some(call_id) = key.6 else {
            return false;
        };
        let mut found_exact = false;
        for candidate in self.answer_state_keys() {
            if !scoped_answer_key_matches_turn(
                &candidate,
                &key.0,
                &key.1,
                &key.2,
                key.3,
                key.4,
            ) || candidate.6 != Some(call_id)
            {
                continue;
            }
            if candidate == *key {
                found_exact = true;
            } else {
                return false;
            }
        }
        found_exact
    }

    async fn bind_live_session_scope(
        &mut self,
        session_id: &SessionId,
        scope_id: ScopeId,
        generation_fence: u64,
    ) -> CoreResult<()> {
        if let Some(current) = self.live_session_scopes.get_mut(session_id) {
            if current.scope_id == scope_id {
                current.generation_fence = current.generation_fence.max(generation_fence);
                return Ok(());
            }
            if generation_fence <= current.generation_fence {
                return Ok(());
            }
            self.pending_creation_trust.remove(session_id);
            #[cfg(feature = "tui")]
            let old_scope = current.scope_id;
            #[cfg(feature = "tui")]
            self.retire_live_session_scope(session_id, old_scope).await?;
            #[cfg(not(feature = "tui"))]
            {
                self.live_session_scopes.remove(session_id);
                self.forget_session_answers(session_id);
            }
        }
        #[cfg(feature = "tui")]
        self.clear_hydration_for_scope_change(session_id);
        self.live_session_scopes.insert(
            session_id.clone(),
            LiveSessionScope::new(scope_id, generation_fence),
        );
        self.sync_workspace_associations().await?;
        Ok(())
    }

    /// Resolves live session-to-Workspace-Scope associations via Protocol `WorkspaceScopes` only (`CLI-ACC-28`).
    async fn sync_workspace_associations(&mut self) -> CoreResult<()> {
        let service = self.scope.service::<dyn WorkspaceScopes>();
        let mut next: HashMap<SessionId, Scope> = HashMap::new();
        if let Some(service) = service.as_ref() {
            for (session_id, live) in &self.live_session_scopes {
                if self.deleted_sessions.contains_key(session_id) {
                    continue;
                }
                if let Some(ws) = service.workspace_for_session(session_id, live.scope_id) {
                    next.insert(session_id.clone(), ws);
                }
            }
        }
        let mut distinct: HashMap<ScopeId, Scope> = HashMap::new();
        for ws in next.values() {
            distinct.entry(ws.id()).or_insert_with(|| ws.clone());
        }
        let workspaces: Vec<Scope> = distinct.into_values().collect();
        let mut live_workspaces: Vec<ScopeId> = workspaces.iter().map(Scope::id).collect();
        live_workspaces.sort_by_key(|id| id.raw());
        live_workspaces.dedup();
        let focused_workspace = lock(&self.state)
            .focused
            .as_ref()
            .and_then(|session_id| next.get(session_id))
            .map(Scope::id);
        self.events.sync_workspace_subscriptions(&workspaces)?;
        self.session_workspaces = next;
        let view = (live_workspaces, focused_workspace);
        if self.last_workspace_view.as_ref() != Some(&view) {
            self.surface
                .sync_workspace_notices(&view.0, view.1)
                .await?;
            self.last_workspace_view = Some(view);
        }
        Ok(())
    }

    /// Whether the currently focused live session is associated with `workspace_scope_id` right now.
    fn focused_workspace_matches(&self, workspace_scope_id: ScopeId) -> bool {
        let Some(focused) = lock(&self.state).focused.clone() else {
            return false;
        };
        let Some(live) = self.live_session_scopes.get(&focused) else {
            return false;
        };
        let Some(service) = self.scope.service::<dyn WorkspaceScopes>() else {
            return false;
        };
        service
            .workspace_for_session(&focused, live.scope_id)
            .is_some_and(|ws| ws.id() == workspace_scope_id)
    }

    async fn refresh_live_session_scope_from_status(
        &mut self,
        session_id: &SessionId,
    ) -> CoreResult<()> {
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            return Ok(());
        };
        let generation_fence = match session_generation_fence(&self.scope).await {
            Ok(fence) => fence,
            Err(error) => {
                tracing::debug!(error = %error.diagnostic(), "unable to fence live session scope lookup");
                return Ok(());
            }
        };
        match controller.read_live_session_status(session_id, false).await {
            Ok(Some(status)) => {
                if status.busy || status.turn_active {
                    lock(&self.state)
                        .busy
                        .insert(session_id.clone());
                }
                self.bind_live_session_scope(session_id, status.scope_id, generation_fence)
                    .await?;
            }
            Ok(None) => {}
            Err(error) => {
                tracing::debug!(error = %error.diagnostic(), session_id = %session_id.0, "unable to read live session scope");
            }
        }
        Ok(())
    }

    #[cfg(feature = "tui")]
    async fn bind_live_session_scope_from_event(
        &mut self,
        session_id: &SessionId,
        event_scope: ScopeId,
        scope_lineage: &[ScopeId],
        event_id: u64,
    ) -> CoreResult<()> {
        if self.deleted_sessions.contains_key(session_id)
            || self
                .session_event_floor
                .get(session_id)
                .is_some_and(|floor| event_id <= *floor)
            || scope_lineage.last().copied() != Some(event_scope)
            || self
                .live_session_scopes
                .get(session_id)
                .is_some_and(|live| scope_lineage.contains(&live.scope_id))
        {
            return Ok(());
        }
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            return Ok(());
        };
        match controller.read_live_session_status(session_id, false).await {
            Ok(Some(status)) if scope_lineage.contains(&status.scope_id) => {
                let generation_fence = match session_generation_fence(&self.scope).await {
                    Ok(fence) => fence,
                    Err(error) => {
                        tracing::debug!(error = %error.diagnostic(), "unable to fence live session scope lookup");
                        return Ok(());
                    }
                };
                self.bind_live_session_scope(session_id, status.scope_id, generation_fence)
                    .await?;
            }
            Ok(Some(_)) | Ok(None) => {}
            Err(error) => {
                tracing::debug!(error = %error.diagnostic(), session_id = %session_id.0, "unable to read live session scope");
            }
        }
        Ok(())
    }

    fn answer_origin_for_key(key: &ScopedAnswerKey) -> AnswerOrigin {
        AnswerOrigin {
            session_id: key.0.clone(),
            agent_id: key.1.clone(),
            turn_id: key.2.clone(),
            turn_scope: key.3,
            llm_call_id: key.6,
        }
    }

    fn take_answer_output_handle(
        &mut self,
        key: &ScopedAnswerKey,
    ) -> Option<AnswerOutputHandle> {
        #[cfg(feature = "tui")]
        self.answer_output_handle_order
            .retain(|queued| queued != key);
        self.answer_output_handles.remove(key)
    }


    #[cfg(feature = "tui")]
    async fn remember_answer_state(
        &mut self,
        key: &ScopedAnswerKey,
        event_id: u64,
    ) -> CoreResult<()> {
        if self.answer_state_event_ids.contains_key(key) {
            return Ok(());
        }
        if self.answer_state_event_ids.len() >= MAX_SCOPED_ANSWER_STATES {
            let oldest = self
                .answer_state_event_ids
                .iter()
                .min_by_key(|(_, event_id)| *event_id)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                if self.take_answer_output_handle(&oldest).is_some() {
                    let origin = Self::answer_origin_for_key(&oldest);
                    self.surface
                        .finish_answer_stream(&origin, Some(&origin.session_id))
                        .await?;
                }
                self.streamed_answers.remove(&oldest);
                self.rendered_answers.remove(&oldest);
                self.answer_state_event_ids.remove(&oldest);
            }
        }
        self.answer_state_event_ids.insert(key.clone(), event_id);
        Ok(())
    }

    #[cfg(feature = "tui")]
    async fn remember_answer_output_handle(
        &mut self,
        key: &ScopedAnswerKey,
        origin: &AnswerOrigin,
        handle: AnswerOutputHandle,
    ) -> CoreResult<()> {
        if handle.session_id != origin.session_id {
            return Ok(());
        }
        if !self.answer_output_handles.contains_key(key)
            && self.answer_output_handles.len() >= MAX_OUTSTANDING_ANSWER_OUTPUTS
        {
            let oldest = self
                .answer_output_handles
                .keys()
                .min_by_key(|key| {
                    self.answer_state_event_ids.get(*key).copied().unwrap_or(0)
                })
                .cloned();
            if let Some(oldest) = oldest {
                self.take_answer_output_handle(&oldest);
                let old_origin = Self::answer_origin_for_key(&oldest);
                self.surface
                    .finish_answer_stream(&old_origin, Some(&old_origin.session_id))
                    .await?;
            }
        } else if self.answer_output_handles.contains_key(key) {
            self.answer_output_handles.insert(key.clone(), handle);
            return Ok(());
        }
        self.answer_output_handles.insert(key.clone(), handle);
        self.answer_output_handle_order.push_back(key.clone());
        Ok(())
    }

    #[cfg(feature = "tui")]
    async fn retire_live_session_scope(
        &mut self,
        session_id: &SessionId,
        session_scope: ScopeId,
    ) -> CoreResult<()> {
        if self
            .live_session_scopes
            .get(session_id)
            .is_some_and(|live| live.scope_id == session_scope)
        {
            self.live_session_scopes.remove(session_id);
            self.clear_child_terminal_cursors(session_id);
            #[cfg(feature = "tui")]
            self.clear_hydration_for_scope_change(session_id);
        }
        self.clear_latest_completed_answer_rendered_for_session_scope(
            session_id,
            session_scope,
        );
        let answer_keys = self
            .answer_state_event_ids
            .keys()
            .filter(|key| &key.0 == session_id && key.5 == Some(session_scope))
            .cloned()
            .collect::<Vec<_>>();
        for key in answer_keys {
            if self.take_answer_output_handle(&key).is_some() {
                let origin = Self::answer_origin_for_key(&key);
                self.surface
                    .finish_answer_stream(&origin, Some(&origin.session_id))
                    .await?;
            }
            self.streamed_answers.remove(&key);
            self.rendered_answers.remove(&key);
            self.answer_state_event_ids.remove(&key);
        }
        self.pending_turn_footer_records
            .retain(|key, _| &key.0 != session_id || key.1 != session_scope);
        self.pending_turn_footer_record_order
            .retain(|key| &key.0 != session_id || key.1 != session_scope);
        self.settled_turn_footer_records
            .retain(|key| &key.0 != session_id || key.1 != session_scope);
        self.settled_turn_footer_record_order
            .retain(|key| &key.0 != session_id || key.1 != session_scope);
        Ok(())
    }

    fn record_child_terminal(
        &mut self,
        session_id: &SessionId,
        child_scope: ScopeId,
        event_id: u64,
    ) -> ChildTerminalRecord {
        let key = (session_id.clone(), child_scope);
        if self.child_terminal_cursors.contains_key(&key) {
            return ChildTerminalRecord::Duplicate;
        }
        let evicted = if self.child_terminal_cursors.len() >= MAX_CHILD_TERMINAL_CURSORS {
            let evicted = self.child_terminal_cursor_order.pop_front();
            if let Some(key) = evicted.as_ref() {
                self.child_terminal_cursors.remove(key);
            }
            evicted
        } else {
            None
        };
        self.child_terminal_cursors.insert(key.clone(), event_id);
        self.child_terminal_cursor_order.push_back(key);
        ChildTerminalRecord::Recorded(evicted)
    }

    async fn retire_child_answer_state(
        &mut self,
        session_id: &SessionId,
        child_scope: ScopeId,
        session_scope: Option<ScopeId>,
    ) -> CoreResult<()> {
        let matches_scope = |key: &&ScopedAnswerKey| {
            &key.0 == session_id
                && key.4 == Some(child_scope)
                && session_scope.map_or(true, |scope| key.5 == Some(scope))
        };
        #[cfg(feature = "tui")]
        let mut keys = self
            .answer_output_handle_order
            .iter()
            .filter(|key| {
                &key.0 == session_id
                    && key.4 == Some(child_scope)
                    && session_scope.map_or(true, |scope| key.5 == Some(scope))
            })
            .cloned()
            .collect::<Vec<_>>();
        #[cfg(not(feature = "tui"))]
        let mut keys = Vec::new();
        for key in self
            .streamed_answers
            .iter()
            .chain(self.rendered_answers.iter())
            .chain(self.answer_output_handles.keys())
            .filter(matches_scope)
        {
            if !keys.contains(key) {
                keys.push(key.clone());
            }
        }
        #[cfg(feature = "tui")]
        for key in self.answer_state_event_ids.keys().filter(matches_scope) {
            if !keys.contains(key) {
                keys.push(key.clone());
            }
        }
        for key in keys {
            let had_handle = self.take_answer_output_handle(&key).is_some();
            self.streamed_answers.remove(&key);
            self.rendered_answers.remove(&key);
            #[cfg(feature = "tui")]
            self.answer_state_event_ids.remove(&key);
            if had_handle {
                let origin = Self::answer_origin_for_key(&key);
                self.surface
                    .finish_answer_stream(&origin, Some(&origin.session_id))
                    .await?;
            }
        }
        #[cfg(feature = "tui")]
        self.clear_latest_completed_answer_rendered_for_child(
            session_id,
            child_scope,
            session_scope,
        );
        #[cfg(feature = "tui")]
        {
            self.pending_turn_footer_records.retain(|key, pending| {
                if &key.0 != session_id {
                    return true;
                }
                let belongs_to_child = pending.metric_scope == Some(child_scope)
                    || pending
                        .anchors
                        .iter()
                        .any(|recorded| recorded.turn_parent_scope == Some(child_scope));
                match session_scope {
                    Some(scope) => pending.session_scope != scope || !belongs_to_child,
                    None => !belongs_to_child,
                }
            });
            self.pending_turn_footer_record_order
                .retain(|key| self.pending_turn_footer_records.contains_key(key));
        }
        Ok(())
    }

    async fn process_child_terminal(
        &mut self,
        session_id: &SessionId,
        child_scope: ScopeId,
        event_id: u64,
        session_scope: Option<ScopeId>,
        child_agent_id: &AgentId,
        parent_agent_id: &AgentId,
        metrics: Option<&TurnMetricsView>,
        transcript_snapshot_lagged: bool,
    ) -> CoreResult<()> {
        let _ = (
            child_agent_id,
            parent_agent_id,
            metrics,
            transcript_snapshot_lagged,
        );
        let ChildTerminalRecord::Recorded(evicted) =
            self.record_child_terminal(session_id, child_scope, event_id)
        else {
            return Ok(());
        };
        if let Some((evicted_session, evicted_scope)) = evicted {
            #[cfg(feature = "tui")]
            let evicted_session_scope = self
                .live_session_scopes
                .get(&evicted_session)
                .map(|live| live.scope_id);
            #[cfg(not(feature = "tui"))]
            let evicted_session_scope = None;
            self.retire_child_answer_state(
                &evicted_session,
                evicted_scope,
                evicted_session_scope,
            )
            .await?;
        }
        self.retire_child_answer_state(session_id, child_scope, session_scope)
            .await
    }
    #[cfg(feature = "tui")]
    fn ensure_pending_turn_footer_record(&mut self, key: &FooterRecordKey) {
        if self.pending_turn_footer_records.contains_key(key) {
            return;
        }
        while self.pending_turn_footer_records.len() >= MAX_PENDING_TURN_FOOTER_RECORDS {
            let Some(oldest) = self.pending_turn_footer_record_order.pop_front() else {
                break;
            };
            self.pending_turn_footer_records.remove(&oldest);
        }
        self.pending_turn_footer_records.insert(
            key.clone(),
            PendingTurnFooterRecord {
                session_scope: key.1,
                anchors: Vec::new(),
                metric_scope: None,
                metrics: None,
                metric_parent_agent_id: None,
            },
        );
        self.pending_turn_footer_record_order.push_back(key.clone());
    }

    #[cfg(feature = "tui")]
    fn remember_settled_turn_footer_record(&mut self, key: FooterRecordKey) {
        if !self.settled_turn_footer_records.insert(key.clone()) {
            return;
        }
        self.settled_turn_footer_record_order.push_back(key);
        while self.settled_turn_footer_record_order.len() > MAX_SETTLED_TURN_FOOTER_RECORDS {
            if let Some(oldest) = self.settled_turn_footer_record_order.pop_front() {
                self.settled_turn_footer_records.remove(&oldest);
            }
        }
    }

    #[cfg(feature = "tui")]
    async fn observe_terminal_turn_metrics(
        &mut self,
        session_id: &SessionId,
        session_scope: ScopeId,
        metric_scope: ScopeId,
        metrics: TurnMetricsView,
        parent_agent_id: Option<AgentId>,
    ) -> CoreResult<()> {
        if !self.surface.supports_status_bar()
            || metrics.record.parent_record_id.is_some() != parent_agent_id.is_some()
            || !self
                .live_session_scopes
                .get(session_id)
                .is_some_and(|live| live.scope_id == session_scope)
        {
            return Ok(());
        }
        let key = footer_record_key(session_id, session_scope, &metrics.record.record_id);
        if self.settled_turn_footer_records.contains(&key) {
            return Ok(());
        }
        self.ensure_pending_turn_footer_record(&key);
        {
            let pending = self
                .pending_turn_footer_records
                .get_mut(&key)
                .expect("pending footer record was inserted");
            if pending.metrics.is_none() {
                pending.metrics = Some(metrics);
                pending.metric_parent_agent_id = parent_agent_id;
                pending.metric_scope = Some(metric_scope);
            }
        }
        self.hydrate_matching_turn_footer_record(&key).await
    }

    #[cfg(feature = "tui")]
    async fn mark_final_reply(
        &mut self,
        origin: &AnswerOrigin,
        context: AnswerScopeContext,
        handle: &AnswerOutputHandle,
        anchor: TurnDisplayAnchor,
        accepted_content: &str,
    ) -> CoreResult<()> {
        if !self.surface.supports_status_bar()
            || handle.session_id != origin.session_id
            || anchor.kind != TurnDisplayAnchorKind::FinalReply
            || anchor.session_id != origin.session_id
            || anchor.agent_id != origin.agent_id
            || anchor.turn_id != origin.turn_id
            || !self
                .live_session_scopes
                .get(&origin.session_id)
                .is_some_and(|live| live.scope_id == context.session_scope)
        {
            return Ok(());
        }
        let key = footer_record_key(
            &origin.session_id,
            context.session_scope,
            &anchor.record_id,
        );
        if self
            .pending_turn_footer_records
            .get(&key)
            .is_some_and(|pending| {
                pending
                    .anchors
                    .iter()
                    .any(|recorded| recorded.anchor == anchor)
            })
        {
            return Ok(());
        }
        if !self
            .surface
            .mark_final_reply(handle, anchor.clone(), accepted_content)
            .await?
        {
            let remove_empty = self
                .pending_turn_footer_records
                .get(&key)
                .is_some_and(|pending| pending.anchors.is_empty() && pending.metrics.is_none());
            if remove_empty {
                self.pending_turn_footer_records.remove(&key);
                self.pending_turn_footer_record_order
                    .retain(|pending_key| pending_key != &key);
            }
            return Ok(());
        }
        self.ensure_pending_turn_footer_record(&key);
        let read_active_status = anchor.interval_index.is_some()
            && self
                .pending_turn_footer_records
                .get(&key)
                .is_some_and(|pending| pending.metrics.is_none())
            && !self.settled_turn_footer_records.contains(&key);
        if read_active_status {
            if let Some(interval_index) = anchor.interval_index {
                if let Some(controller) = self.scope.service::<dyn SessionController>() {
                    if let Ok(Some(status)) = controller
                        .load_turn_status(
                            &origin.session_id,
                            &anchor.record_id,
                            Some(interval_index),
                        )
                        .await
                    {
                        if trusted_selected_status_matches(&anchor, interval_index, &status) {
                            if let Err(error) = self
                                .surface
                                .hydrate_turn_footer_status(&origin.session_id, &anchor, status)
                                .await
                            {
                                tracing::debug!(
                                    error = %error.diagnostic(),
                                    "unable to hydrate live indexed footer status"
                                );
                            }
                        }
                    }
                }
            }
        }
        {
            let pending = self
                .pending_turn_footer_records
                .get_mut(&key)
                .expect("pending footer record was inserted");
            if !pending
                .anchors
                .iter()
                .any(|recorded| recorded.anchor == anchor)
            {
                pending.anchors.push(PendingTurnFooterAnchor {
                    anchor,
                    turn_scope: origin.turn_scope,
                    turn_parent_scope: context.parent_scope,
                });
            }
        }
        self.hydrate_matching_turn_footer_record(&key).await
    }

    #[cfg(feature = "tui")]
    async fn hydrate_matching_turn_footer_record(
        &mut self,
        key: &FooterRecordKey,
    ) -> CoreResult<()> {
        let live_scope_matches = self
            .live_session_scopes
            .get(&key.0)
            .is_some_and(|live| live.scope_id == key.1);
        let metrics = {
            let Some(pending) = self.pending_turn_footer_records.get_mut(key) else {
                return Ok(());
            };
            let Some(metrics) = pending.metrics.clone() else {
                return Ok(());
            };
            if pending.anchors.is_empty() {
                return Ok(());
            }
            let pending_session_scope = pending.session_scope;
            let metric_scope = pending.metric_scope;
            let metric_parent_agent_id = pending.metric_parent_agent_id.clone();
            pending.anchors.retain(|recorded| {
                let anchor = &recorded.anchor;
                let root_scope_matches = metrics.record.parent_record_id.is_none()
                    && metric_scope == Some(recorded.turn_scope);
                let child_scope_matches = metrics.record.parent_record_id.is_some()
                    && metric_scope == recorded.turn_parent_scope;
                let parent_matches = match (
                    anchor.parent_record_id.as_ref(),
                    anchor.parent_agent_id.as_ref(),
                    metric_parent_agent_id.as_ref(),
                ) {
                    (None, None, None) => true,
                    (Some(_), Some(anchor_agent), Some(metric_agent)) => {
                        anchor_agent == metric_agent
                    }
                    _ => false,
                };
                live_scope_matches
                    && (root_scope_matches || child_scope_matches)
                    && anchor.kind == TurnDisplayAnchorKind::FinalReply
                    && anchor.session_id == key.0
                    && pending_session_scope == key.1
                    && anchor.record_id == key.2
                    && anchor.agent_id == metrics.record.agent_id
                    && anchor.turn_id == metrics.record.turn_id
                    && anchor.parent_record_id == metrics.record.parent_record_id
                    && parent_matches
            });
            if pending.anchors.is_empty() {
                return Ok(());
            }
            metrics
        };
        if let Err(error) = self
            .surface
            .hydrate_turn_footer_metrics(&key.0, vec![metrics])
            .await
        {
            tracing::debug!(error = %error.diagnostic(), "unable to hydrate live turn footer metrics");
        }
        self.remember_settled_turn_footer_record(key.clone());
        Ok(())
    }

    fn resolved_error_notice_destination(
        &self,
        destination: Option<&SessionId>,
    ) -> Option<SessionId> {
        if self.surface.isolates_session_transcripts() {
            destination
                .cloned()
                .or_else(|| lock(&self.state).focused.clone())
        } else {
            destination.cloned()
        }
    }

    fn record_live_close_watermark(&mut self, session_id: &SessionId, event_id: u64) {
        let floor = if let Some(index) = self
            .live_close_watermarks
            .iter()
            .position(|(closed, _)| closed == session_id)
        {
            let (_, previous_floor) = self
                .live_close_watermarks
                .remove(index)
                .expect("watermark index exists");
            event_id.max(previous_floor)
        } else {
            if self.live_close_watermarks.len() == LIVE_CLOSE_WATERMARK_CAPACITY {
                if let Some((_, evicted_floor)) = self.live_close_watermarks.pop_front() {
                    self.evicted_live_close_floor = Some(
                        self.evicted_live_close_floor
                            .map_or(evicted_floor, |floor| floor.max(evicted_floor)),
                    );
                }
            }
            event_id
        };
        self.live_close_watermarks
            .push_back((session_id.clone(), floor));
    }

    fn error_notice_is_current(
        &self,
        candidate: ErrorNoticeCandidate<'_>,
        destination: Option<&SessionId>,
    ) -> bool {
        if self
            .evicted_live_close_floor
            .is_some_and(|floor| candidate.event_id <= floor)
        {
            return false;
        }
        let floor_for = |session_id: &SessionId| {
            self.live_close_watermarks
                .iter()
                .find(|(closed, _)| closed == session_id)
                .map(|(_, floor)| *floor)
        };
        if floor_for(candidate.session_id)
            .is_some_and(|floor| candidate.event_id <= floor)
        {
            return false;
        }
        if let Some(destination) = destination {
            if floor_for(destination).is_some_and(|floor| candidate.event_id <= floor) {
                return false;
            }
        }
        true
    }

    fn suppress_recent_error_notice(
        &mut self,
        candidate: ErrorNoticeCandidate<'_>,
        destination: Option<&SessionId>,
        content: &str,
        candidate_default_text: bool,
    ) -> Option<RecentErrorNotice> {
        if !self.error_notice_is_current(candidate, destination) {
            return None;
        }
        let matching = self
            .recent_error_notices
            .iter()
            .rposition(|recent| {
                recent.matches_counterpart(
                    candidate,
                    destination,
                    content,
                    candidate_default_text,
                )
            });
        matching.and_then(|index| self.recent_error_notices.remove(index))
    }

    fn remember_error_notice(
        &mut self,
        candidate: ErrorNoticeCandidate<'_>,
        destination: Option<&SessionId>,
        write_session_id: Option<&SessionId>,
        content: &str,
        default_text: bool,
        stream_chunk: bool,
    ) {
        if !self.error_notice_is_current(candidate, destination) {
            return;
        }
        let bytes = candidate
            .session_id
            .0
            .len()
            .saturating_add(candidate.agent_id.0.len())
            .saturating_add(candidate.turn_id.0.len())
            .saturating_add(candidate.raw_error.len())
            .saturating_add(destination.map_or(0, |id| id.0.len()))
            .saturating_add(write_session_id.map_or(0, |id| id.0.len()))
            .saturating_add(if default_text { 0 } else { content.len() });
        if bytes > RECENT_ERROR_NOTICE_MAX_BYTES {
            return;
        }
        if self.recent_error_notices.len() == RECENT_ERROR_NOTICE_CAPACITY {
            self.recent_error_notices.pop_front();
        }
        self.recent_error_notices.push_back(RecentErrorNotice {
            identity: answer_key(candidate.session_id, candidate.agent_id, candidate.turn_id),
            raw_error: candidate.raw_error.to_owned(),
            source: candidate.source,
            destination: destination.cloned(),
            write_session_id: write_session_id.cloned(),
            stream_chunk,
            default_text,
            rewritten_text: (!default_text).then(|| content.to_owned()),
        });
    }

    async fn finish_suppressed_error_stream(
        &mut self,
        notice: &RecentErrorNotice,
        current_stream_chunk: bool,
    ) -> CoreResult<bool> {
        if current_stream_chunk || !notice.stream_chunk || !self.surface.isolates_session_transcripts() {
            return Ok(false);
        }
        self.surface
            .finish_session_stream(notice.destination.as_ref())
            .await?;
        self.open_streams.remove(&notice.write_session_id);
        if let Some(destination) = notice.destination.as_ref() {
            self.open_streams.remove(&Some(destination.clone()));
        }
        Ok(true)
    }

    async fn finish_turn_output(&mut self, session_id: &SessionId, turn_id: &TurnId) -> CoreResult<()> {
        self.surface.finish_turn_stream(Some(session_id), turn_id).await?;
        if !self.turn_redirects.is_empty() {
            if let Some(destinations) = self.turn_redirects.remove(&(session_id.clone(), turn_id.clone())) {
                for destination in destinations {
                    self.surface.finish_turn_stream(destination.as_ref(), turn_id).await?;
                }
            }
        }
        Ok(())
    }

    async fn write_local_message(&mut self, message: LocalMessage<'_>) -> CoreResult<()> {
        match message {
            LocalMessage::ObservableNotice {
                kind,
                session_id,
                text,
                syntax,
            } => {
                self.render_event_content_with_syntax(
                    kind,
                    session_id,
                    text.to_string(),
                    false,
                    syntax,
                )
                .await?;
            }
            LocalMessage::PrivateCommand(output) => {
                if output.content.is_empty() && output.presentation.is_none() {
                    return Ok(());
                }
                self.finish_stream().await?;
                self.surface.write_presentation(None, &output).await?;
            }
            LocalMessage::PrivateNotice { kind, text } => {
                if text.is_empty() {
                    return Ok(());
                }
                self.finish_stream().await?;
                self.surface.write_private_notice(kind, text).await?;
            }
        }
        Ok(())
    }

    async fn notice(&mut self, text: &str) -> CoreResult<bool> {
        self.write_local_message(LocalMessage::ObservableNotice {
            kind: OutputKind::Notice,
            session_id: None,
            text,
            syntax: None,
        })
        .await?;
        Ok(true)
    }

    async fn notice_with_syntax(&mut self, syntax: &CommandSyntax) -> CoreResult<bool> {
        self.write_local_message(LocalMessage::ObservableNotice {
            kind: OutputKind::Notice,
            session_id: None,
            text: &syntax.text,
            syntax: Some(syntax),
        })
        .await?;
        Ok(true)
    }

    /// Invokes `frontend.on_output_display` before user-visible event output (`CLI-API-03`).
    async fn render_event_content_with_syntax(
        &mut self,
        kind: OutputKind,
        session_id: Option<SessionId>,
        content: String,
        is_stream_chunk: bool,
        syntax: Option<&CommandSyntax>,
    ) -> CoreResult<bool> {
        self.render_content_with_syntax(
            kind,
            session_id,
            content,
            is_stream_chunk,
            true,
            syntax,
        )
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
        self.render_content_with_syntax(kind, session_id, content, is_stream_chunk, publish, None)
            .await
    }

    async fn render_content_with_syntax(
        &mut self,
        kind: OutputKind,
        session_id: Option<SessionId>,
        content: String,
        is_stream_chunk: bool,
        publish: bool,
        syntax: Option<&CommandSyntax>,
    ) -> CoreResult<bool> {
        self.render_content_with_identity(
            kind,
            session_id,
            content,
            is_stream_chunk,
            publish,
            None,
            None,
            None,
            None,
            None,
            syntax,
        )
        .await
    }

    async fn render_content_with_turn(
        &mut self,
        kind: OutputKind,
        session_id: Option<SessionId>,
        content: String,
        is_stream_chunk: bool,
        publish: bool,
        turn: Option<(&SessionId, &TurnId)>,
    ) -> CoreResult<bool> {
        self.render_content_with_identity(
            kind,
            session_id,
            content,
            is_stream_chunk,
            publish,
            turn,
            None,
            None,
            None,
            None,
            None,
        )
        .await
    }

    async fn render_session_notice(
        &mut self,
        origin: SessionNoticeOrigin,
        session_id: Option<SessionId>,
        content: String,
        publish: bool,
    ) -> CoreResult<bool> {
        self.render_content_with_identity(
            origin.output_kind(),
            session_id,
            content,
            false,
            publish,
            None,
            None,
            Some(origin),
            None,
            None,
            None,
        )
        .await
    }

    async fn render_answer_content(
        &mut self,
        content: String,
        is_stream_chunk: bool,
        publish: bool,
        origin: Option<&AnswerOrigin>,
        answer_scope_context: Option<AnswerScopeContext>,
    ) -> CoreResult<bool> {
        let session_id = origin.map(|origin| origin.session_id.clone());
        let turn = origin.map(|origin| (&origin.session_id, &origin.turn_id));
        self.render_content_with_identity(
            OutputKind::Content,
            session_id,
            content,
            is_stream_chunk,
            publish,
            turn,
            None,
            None,
            origin,
            answer_scope_context,
            None,
        )
        .await
    }

    async fn render_error_notice(
        &mut self,
        content: String,
        publish: bool,
        candidate: ErrorNoticeCandidate<'_>,
    ) -> CoreResult<bool> {
        let origin = match candidate.source {
            ErrorNoticeSource::LlmError => SessionNoticeOrigin::Llm,
            ErrorNoticeSource::TurnCompleted => SessionNoticeOrigin::TurnFailed,
        };
        self.render_content_with_identity(
            OutputKind::Error,
            Some(candidate.session_id.clone()),
            content,
            false,
            publish,
            None,
            Some(candidate),
            Some(origin),
            None,
            None,
            None,
        )
        .await
    }

    async fn render_content_with_identity(
        &mut self,
        kind: OutputKind,
        session_id: Option<SessionId>,
        content: String,
        is_stream_chunk: bool,
        publish: bool,
        turn: Option<(&SessionId, &TurnId)>,
        error_notice: Option<ErrorNoticeCandidate<'_>>,
        session_notice: Option<SessionNoticeOrigin>,
        answer_origin: Option<&AnswerOrigin>,
        answer_scope_context: Option<AnswerScopeContext>,
        syntax: Option<&CommandSyntax>,
    ) -> CoreResult<bool> {
        if content.is_empty() {
            return Ok(false);
        }
        let standard_notice_content = session_notice.map(|_| content.clone());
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
            tracing::warn!(error = %error.diagnostic(), "frontend.on_output_display hook failed");
        }
        if payload.content.is_empty() {
            return Ok(closed_stream);
        }
        let FrontendOutputHookPayload { session_id, content, is_stream_chunk } = payload;
        let syntax = syntax.filter(|syntax| syntax.text == content);
        let session_notice = session_notice.map(|origin| {
            let standard = standard_notice_content.as_deref() == Some(content.as_str())
                && origin.has_standard_prefix(&content);
            (origin, standard)
        });
        let notice_default_text = error_notice.map(|candidate| candidate.is_default_text(&content));
        let notice_destination = error_notice
            .map(|_| self.resolved_error_notice_destination(session_id.as_ref()));
        if let (Some(candidate), Some(default_text), Some(destination)) =
            (error_notice, notice_default_text, notice_destination.as_ref())
        {
            if let Some(recent) = self.suppress_recent_error_notice(
                candidate,
                destination.as_ref(),
                &content,
                default_text,
            ) {
                let finished_stream = self
                    .finish_suppressed_error_stream(&recent, is_stream_chunk)
                    .await?;
                return Ok(closed_stream || finished_stream);
            }
        }
        let ends_with_newline = content.ends_with('\n');
        let answer_is_origin_scoped = answer_origin.is_some_and(|origin| {
            kind == OutputKind::Content && session_id.as_ref() == Some(&origin.session_id)
        });
        #[cfg(feature = "tui")]
        let answer_is_origin_scoped = answer_is_origin_scoped
            && (answer_scope_context.is_some()
                || answer_origin.is_some_and(|origin| origin.llm_call_id.is_some()));
        #[cfg(not(feature = "tui"))]
        let _ = answer_scope_context;
        if answer_is_origin_scoped {
            let origin = answer_origin.expect("origin-scoped answer has an origin");
            let handle = self
                .surface
                .write_answer(origin, session_id.as_ref(), &content, is_stream_chunk)
                .await?;
            #[cfg(feature = "tui")]
            if let Some(context) = answer_scope_context {
                let key = scoped_answer_key(
                    &origin.session_id,
                    &origin.agent_id,
                    &origin.turn_id,
                    origin.turn_scope,
                    context.parent_scope,
                    Some(context.session_scope),
                    origin.llm_call_id,
                );
                self.remember_answer_state(&key, context.event_id).await?;
                if let Some(handle) = handle {
                    self.remember_answer_output_handle(&key, origin, handle).await?;
                }
            }
            #[cfg(not(feature = "tui"))]
            let _ = handle;
        } else if let Some((origin, turn_id)) = turn {
            self.surface
                .write_session_turn(session_id.as_ref(), turn_id, kind, &content, is_stream_chunk)
                .await?;
            if session_id.as_ref() != Some(origin) {
                let destination = session_id.clone().or_else(|| lock(&self.state).focused.clone());
                if destination.as_ref() != Some(origin) {
                    self.turn_redirects
                        .entry((origin.clone(), turn_id.clone()))
                        .or_default()
                        .insert(destination);
                }
            }
        } else if let Some((origin, standard)) = session_notice {
            self.surface
                .write_session_notice(
                    session_id.as_ref(),
                    kind,
                    &content,
                    origin,
                    standard,
                    is_stream_chunk,
                )
                .await?;
        } else if let Some(syntax) =
            syntax.filter(|_| session_id.is_none() && !is_stream_chunk)
        {
            self.surface
                .write_syntax_notice(kind, &content, Some(syntax))
                .await?;
        } else {
            self.surface
                .write_session(session_id.as_ref(), kind, &content, is_stream_chunk)
                .await?;
        }
        if let (Some(candidate), Some(default_text), Some(destination)) =
            (error_notice, notice_default_text, notice_destination.as_ref())
        {
            self.remember_error_notice(
                candidate,
                destination.as_ref(),
                session_id.as_ref(),
                &content,
                default_text,
                is_stream_chunk,
            );
        }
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

    #[cfg(test)]
    async fn handle_event(&mut self, event: BusEvent) -> CoreResult<bool> {
        self.handle_sequenced_event(0, event).await
    }

    #[cfg(test)]
    async fn handle_sequenced_event(
        &mut self,
        event_id: u64,
        event: BusEvent,
    ) -> CoreResult<bool> {
        self.handle_event_in_scope(event_id, event, self.scope.id(), self.scope.lineage())
            .await
    }

    async fn handle_enveloped_event(
        &mut self,
        sequenced: SequencedBusEvent,
    ) -> CoreResult<bool> {
        self.handle_event_in_scope_with_snapshot(
            sequenced.id,
            sequenced.event,
            sequenced.scope_id,
            sequenced.scope_lineage,
            sequenced.owner,
            sequenced.transcript_snapshot_lagged,
        )
        .await
    }

    #[cfg(test)]
    async fn handle_event_in_scope(
        &mut self,
        event_id: u64,
        event: BusEvent,
        scope_id: ScopeId,
        scope_lineage: Arc<[ScopeId]>,
    ) -> CoreResult<bool> {
        self.handle_event_in_scope_with_snapshot(
            event_id,
            event,
            scope_id,
            scope_lineage,
            None,
            false,
        )
        .await
    }

    async fn handle_event_in_scope_with_snapshot(
        &mut self,
        event_id: u64,
        event: BusEvent,
        scope_id: ScopeId,
        scope_lineage: Arc<[ScopeId]>,
        owner: Option<EventOwner>,
        transcript_snapshot_lagged: bool,
    ) -> CoreResult<bool> {
        let root_scope_id = self
            .scope
            .lineage()
            .first()
            .copied()
            .expect("scope lineage contains a root");
        if let BusEvent::ActivityCompleted(payload) = &event {
            self.active_operations.remove(&payload.operation_id);
            return Ok(false);
        }
        if let BusEvent::FrontendPresentation(payload) = &event {
            let session_id = &payload.session_id;
            if scope_lineage.first().copied() != Some(root_scope_id)
                || scope_lineage.last().copied() != Some(scope_id)
                || scope_id == root_scope_id
                || self.deleted_sessions.contains_key(session_id)
                || self
                    .session_event_floor
                    .get(session_id)
                    .is_some_and(|floor| event_id <= *floor)
                || self.stored_only_sessions.contains(session_id)
                || !self.is_known_session(session_id)
                || self
                    .live_session_scopes
                    .get(session_id)
                    .is_some_and(|live| live.scope_id != scope_id)
            {
                return Ok(false);
            }
            let Some(controller) = self.scope.service::<dyn SessionController>() else {
                return Ok(false);
            };
            match controller
                .read_live_session_status(session_id, false)
                .await
            {
                Ok(Some(status)) if status.scope_id == scope_id => {}
                Ok(Some(_)) | Ok(None) => return Ok(false),
                Err(error) => {
                    tracing::debug!(
                        error = %error.diagnostic(),
                        session_id = %session_id.0,
                        "unable to revalidate frontend presentation target"
                    );
                    return Ok(false);
                }
            }
            let had_live_binding = self.live_session_scopes.contains_key(session_id);
            if !had_live_binding {
                self.refresh_live_session_scope_from_status(session_id)
                    .await?;
            }
            let Some(live) = self.live_session_scopes.get(session_id) else {
                return Ok(false);
            };
            if live.scope_id != scope_id
                || (had_live_binding && event_id <= live.generation_fence)
            {
                return Ok(false);
            }
            let focused = self.is_focused(session_id);
            if !focused && !self.surface.isolates_session_transcripts() {
                return Ok(false);
            }
            self.finish_stream_for(Some(session_id)).await?;
            let output = CommandOutput::presented(payload.presentation.clone(), false);
            self.surface
                .write_presentation(Some(session_id), &output)
                .await?;
            return Ok(focused);
        }
        let mut deletion_already_applied = false;
        if let BusEvent::SessionCreated(payload) = &event {
            let session_id = &payload.meta.session_id;
            if payload.scope_id != scope_id
                || scope_lineage.first().copied() != Some(root_scope_id)
                || scope_lineage.last().copied() != Some(scope_id)
                || self
                    .deleted_sessions
                    .get(session_id)
                    .is_some_and(|fence| event_id <= *fence)
                || self
                    .session_event_floor
                    .get(session_id)
                    .is_some_and(|floor| event_id <= *floor)
                || self
                    .live_session_scopes
                    .get(session_id)
                    .is_some_and(|live| event_id <= live.generation_fence)
            {
                return Ok(false);
            }
            let had_deleted_generation = self.deleted_sessions.contains_key(session_id);
            self.bind_live_session_scope(session_id, payload.scope_id, event_id)
                .await?;
            if had_deleted_generation {
                {
                    let mut state = lock(&self.state);
                    state.busy.remove(session_id);
                    state.active_turns.remove(session_id);
                }
                self.open_streams
                    .retain(|open| open.as_ref() != Some(session_id));
                self.forget_session_answers(session_id);
                self.surface.forget_session(session_id).await?;
            }
            self.deleted_sessions.remove(session_id);
            self.session_event_floor.insert(session_id.clone(), event_id);
        }
        if let BusEvent::SessionClosed(payload) = &event {
            let session_id = &payload.session_id;
            let live_scope = self.live_session_scopes.get(session_id);
            let matches_live_scope = live_scope.is_some_and(|live| {
                scope_lineage.first().copied() == Some(root_scope_id)
                    && scope_lineage.last().copied() == Some(scope_id)
                    && scope_id == live.scope_id
                    && scope_lineage.contains(&live.scope_id)
            });
            let matches_owner_operation = payload
                .operation_id
                .as_ref()
                .is_some_and(|operation_id| self.active_operations.contains(operation_id))
                && scope_lineage.first().copied() == Some(root_scope_id)
                && scope_lineage.last().copied() == Some(scope_id);
            if (!matches_live_scope && !matches_owner_operation)
                || live_scope.is_some_and(|live| event_id <= live.generation_fence)
                || self.deleted_sessions.contains_key(session_id)
                || self
                    .session_event_floor
                    .get(session_id)
                    .is_some_and(|floor| event_id <= *floor)
            {
                return Ok(false);
            }
            self.session_event_floor.insert(session_id.clone(), event_id);
        }
        if let BusEvent::SessionDeleted(payload) = &event {
            let session_id = &payload.session_id;
            if scope_id != root_scope_id
                || scope_lineage.len() != 1
                || scope_lineage[0] != root_scope_id
                || self
                    .deleted_sessions
                    .get(session_id)
                    .is_some_and(|fence| event_id <= *fence)
                || self
                    .session_event_floor
                    .get(session_id)
                    .is_some_and(|floor| event_id <= *floor)
                || self
                    .live_session_scopes
                    .get(session_id)
                    .is_some_and(|live| event_id <= live.generation_fence)
            {
                return Ok(false);
            }
            deletion_already_applied = self.deleted_sessions.contains_key(session_id);
            self.session_event_floor.insert(session_id.clone(), event_id);
            self.deleted_sessions.insert(session_id.clone(), event_id);
        }
        if let Some(session_id) = event.session_update_id() {
            if self.deleted_sessions.contains_key(session_id)
                || self
                    .session_event_floor
                    .get(session_id)
                    .is_some_and(|floor| event_id <= *floor)
            {
                return Ok(false);
            }
            #[cfg(feature = "tui")]
            if let Some(session_id) = Self::footer_scope_probe_session(&event) {
                self.bind_live_session_scope_from_event(
                    session_id,
                    scope_id,
                    &scope_lineage,
                    event_id,
                )
                .await?;
            }
            // Without a live binding, require this CLI's active turn and submission fence.
            // Subagent events lack turn IDs, so their parent agent is anchored to that turn
            // (`CLI-API-03`).
            if !matches!(&event, BusEvent::OutputDisplay(_, _))
                && !self.status_event_may_bind_scope(&event)
            {
                if let Some(live) = self.live_session_scopes.get(session_id) {
                    if !scope_lineage.contains(&live.scope_id) {
                        return Ok(false);
                    }
                } else {
                    if scope_lineage.first().copied() != Some(root_scope_id)
                        || scope_lineage.last().copied() != Some(scope_id)
                        || self
                            .session_turn_submission_fences
                            .get(session_id)
                            .is_some_and(|fence| event_id <= *fence)
                    {
                        return Ok(false);
                    }
                    let active_turn = lock(&self.state).active_turns.get(session_id).cloned();
                    if let Some((event_session, turn_id, agent_id)) =
                        Self::unbound_turn_event_identity(&event)
                    {
                        if event_session != session_id || active_turn.as_ref() != Some(turn_id) {
                            return Ok(false);
                        }
                        self.unbound_turn_agents
                            .entry(session_id.clone())
                            .or_insert_with(|| agent_id.clone());
                    } else if let Some((event_session, parent_agent_id)) =
                        Self::unbound_subagent_parent(&event)
                    {
                        if event_session != session_id || active_turn.is_none() {
                            return Ok(false);
                        }
                        match self.unbound_turn_agents.get(session_id) {
                            Some(agent_id) if agent_id != parent_agent_id => {
                                return Ok(false);
                            }
                            Some(_) => {}
                            None => {
                                self.unbound_turn_agents
                                    .insert(session_id.clone(), parent_agent_id.clone());
                            }
                        }
                    } else {
                        return Ok(false);
                    }
                }
            }
        }
        #[cfg(feature = "tui")]
        self.refresh_subagent_from_event(&event);
        match event {
            BusEvent::SessionCreated(payload) => {
                let meta = payload.meta.clone();
                let session_id = meta.session_id.clone();
                lock(&self.state).upsert_session_with_focus(meta, false);
                self.stored_only_sessions.remove(&session_id);
                let correlated = matches!(
                    (&payload.operation_id, &self.pending_focus_operation),
                    (Some(event_operation), Some(pending_operation))
                        if event_operation == pending_operation
                );
                if let Some(operation_id) = payload.operation_id.as_ref() {
                    if self.active_operations.contains(operation_id) || correlated {
                        self.accepted_create_sessions
                            .insert(operation_id.clone(), session_id.clone());
                    }
                    if let Some(text) = self.unpaired_new_trust.remove(operation_id) {
                        self.record_creation_trust_summary(session_id.clone(), text);
                    }
                }
                if correlated {
                    if self.surface.isolates_session_transcripts() {
                        self.finish_stream().await?;
                    }
                    self.seed_and_commit_focus(&session_id).await?;
                }
                self.try_deliver_focused_creation_trust_summary().await?;
                Ok(false)
            }
            BusEvent::SessionClosed(payload) => {
                let session_id = payload.session_id.clone();
                self.pending_creation_trust.remove(&session_id);
                self.refresh_approvals().await?;
                self.record_live_close_watermark(&session_id, event_id);
                #[cfg(feature = "tui")]
                let had_live_binding = self.live_session_scopes.contains_key(&session_id);
                #[cfg(feature = "tui")]
                if let Some(scope_id) = self
                    .live_session_scopes
                    .get(&session_id)
                    .map(|live| live.scope_id)
                {
                    self.retire_live_session_scope(&session_id, scope_id).await?;
                }
                #[cfg(not(feature = "tui"))]
                self.live_session_scopes.remove(&session_id);
                let focused_before = lock(&self.state).focused.clone();
                let focus_was_closed = focused_before.as_ref() == Some(&session_id);
                let known = {
                    let mut state = lock(&self.state);
                    let known = state.sessions.iter().any(|meta| meta.session_id == session_id);
                    state.active_turns.remove(&session_id);
                    state.busy.remove(&session_id);
                    if focus_was_closed {
                        state.focused = None;
                    }
                    known
                };
                self.awaiting_owner_idle.remove(&session_id);
                if focus_was_closed {
                    #[cfg(feature = "tui")]
                    self.tool_summaries.clear();
                    self.sync()?;
                }
                #[cfg(feature = "tui")]
                if !focus_was_closed && had_live_binding {
                    self.refresh_background_busy_status_if_selected();
                }
                if focus_was_closed || self.surface.isolates_session_transcripts() {
                    self.finish_stream_for(Some(&session_id)).await?;
                }
                if known {
                    self.stored_only_sessions.insert(session_id.clone());
                    if let Some(store) = self.scope.service::<dyn SessionStore>() {
                        match store.list_sessions().await {
                            Ok(sessions) => {
                                if let Some(meta) = sessions
                                    .into_iter()
                                    .find(|meta| meta.session_id == session_id)
                                {
                                    lock(&self.state).upsert_session_with_focus(meta, false);
                                }
                            }
                            Err(error) => {
                                tracing::debug!(error = %error.diagnostic(), "unable to confirm stored session after close");
                            }
                        }
                    }
                }
                self.open_streams
                    .retain(|open| open.as_ref() != Some(&session_id));
                self.forget_session_answers(&session_id);
                if focus_was_closed {
                    self.focus_surviving_session(&session_id).await?;
                }
                if !known {
                    return Ok(false);
                }
                Ok(false)
            }
            BusEvent::SessionDeleted(payload) => {
                let session_id = payload.session_id.clone();
                self.pending_creation_trust.remove(&session_id);
                self.refresh_approvals().await?;
                let known = self.live_session_scopes.contains_key(&session_id)
                    || self.stored_only_sessions.contains(&session_id)
                    || {
                        let state = lock(&self.state);
                        state.focused.as_ref() == Some(&session_id)
                            || state
                                .sessions
                                .iter()
                                .any(|meta| meta.session_id == session_id)
                    };
                if !known {
                    return Ok(false);
                }
                if deletion_already_applied {
                    return Ok(false);
                }
                #[cfg(feature = "tui")]
                let had_live_binding = self.live_session_scopes.contains_key(&session_id);
                #[cfg(feature = "tui")]
                if let Some(scope_id) = self
                    .live_session_scopes
                    .get(&session_id)
                    .map(|live| live.scope_id)
                {
                    self.retire_live_session_scope(&session_id, scope_id).await?;
                }
                #[cfg(not(feature = "tui"))]
                self.live_session_scopes.remove(&session_id);
                let focus_was_deleted = lock(&self.state).focused.as_ref() == Some(&session_id);
                {
                    let mut state = lock(&self.state);
                    state.remove_session(&session_id);
                    if focus_was_deleted {
                        state.focused = None;
                    }
                }
                self.awaiting_owner_idle.remove(&session_id);
                if focus_was_deleted {
                    #[cfg(feature = "tui")]
                    self.tool_summaries.clear();
                    self.sync()?;
                }
                #[cfg(feature = "tui")]
                if !focus_was_deleted && had_live_binding {
                    self.refresh_background_busy_status_if_selected();
                }
                if focus_was_deleted || self.surface.isolates_session_transcripts() {
                    self.finish_stream_for(Some(&session_id)).await?;
                }
                self.stored_only_sessions.remove(&session_id);
                self.seeded_history.remove(&session_id);
                self.open_streams
                    .retain(|open| open.as_ref() != Some(&session_id));
                self.forget_session_answers(&session_id);
                self.surface.forget_session(&session_id).await?;
                if focus_was_deleted {
                    self.focus_surviving_session(&session_id).await?;
                }
                Ok(false)
            }
            BusEvent::TurnCompleted(payload) => {
                if self.child_execution_event(
                    &payload.session_id,
                    &payload.agent_id,
                    owner.as_ref(),
                ) {
                    return Ok(false);
                }
                let session_id = payload.session_id.clone();
                let parent_scope = scope_lineage.iter().rev().nth(1).copied();
                #[cfg(feature = "tui")]
                let answer_scope_context =
                    self.answer_scope_context(&session_id, scope_id, &scope_lineage, event_id);
                #[cfg(feature = "tui")]
                let session_scope = answer_scope_context.map(|context| context.session_scope);
                #[cfg(not(feature = "tui"))]
                let session_scope = None;
                #[cfg(feature = "tui")]
                if let Some(context) = answer_scope_context {
                    if let Some(metrics) = payload.turn_metrics.as_ref().filter(|metrics| {
                        metrics.record.agent_id == payload.agent_id
                            && metrics.record.turn_id == payload.turn_id
                            && metrics.record.parent_record_id.is_none()
                    }) {
                        self.observe_terminal_turn_metrics(
                            &session_id,
                            context.session_scope,
                            scope_id,
                            metrics.clone(),
                            None,
                        )
                        .await?;
                    }
                }
                let (focused, matching_active_turn) = {
                    let mut state = lock(&self.state);
                    state.busy.remove(&session_id);
                    let matching_active_turn =
                        state.active_turns.get(&session_id) == Some(&payload.turn_id);
                    if matching_active_turn {
                        state.active_turns.remove(&session_id);
                    }
                    (state.focused.as_ref() == Some(&session_id), matching_active_turn)
                };
                if matching_active_turn {
                    self.unbound_turn_agents.remove(&session_id);
                    self.session_turn_submission_fences.remove(&session_id);
                }
                #[cfg(feature = "tui")]
                if focused {
                    self.refresh_live_status_hydration();
                    self.refresh_summary_hydration();
                    self.refresh_context_hydration();
                } else {
                    self.refresh_background_busy_status_if_selected();
                }
                let answer_keys = self.answer_state_keys_for_turn(
                    &session_id,
                    &payload.agent_id,
                    &payload.turn_id,
                    scope_id,
                    parent_scope,
                    session_scope,
                );
                let mut had_final_text = false;
                for key in &answer_keys {
                    let rendered = self.rendered_answers.remove(key);
                    let streamed = self.streamed_answers.remove(key);
                    had_final_text |= rendered || streamed;
                    #[cfg(feature = "tui")]
                    self.answer_state_event_ids.remove(key);
                }
                #[cfg(feature = "tui")]
                let latest_accepted_answer_rendered =
                    self.take_latest_completed_answer_rendered_for_turn(
                        &payload.session_id,
                        &payload.agent_id,
                        &payload.turn_id,
                        scope_id,
                        parent_scope,
                        session_scope,
                    );
                #[cfg(feature = "tui")]
                let had_final_text = if self.surface.supports_status_bar() {
                    latest_accepted_answer_rendered.unwrap_or(had_final_text)
                } else {
                    had_final_text
                };
                if !focused && !self.surface.isolates_session_transcripts() {
                    return Ok(false);
                }
                #[cfg(feature = "tui")]
                for key in answer_keys {
                    self.take_answer_output_handle(&key);
                    let origin = Self::answer_origin_for_key(&key);
                    self.surface
                        .finish_answer_stream(&origin, Some(&session_id))
                        .await?;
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
                                self.render_content_with_turn(
                                    OutputKind::Content,
                                    Some(session_id.clone()),
                                    content.clone(),
                                    false,
                                    focused,
                                    Some((&session_id, &payload.turn_id)),
                                )
                                .await?;
                            }
                        }
                    }
                    TurnCompletionStatus::Failed => {
                        let content = turn_error_notice(payload.error.as_deref());
                        if let Some(raw_error) = payload.error.as_deref() {
                            self.render_error_notice(
                                content,
                                focused,
                                ErrorNoticeCandidate {
                                    session_id: &payload.session_id,
                                    agent_id: &payload.agent_id,
                                    turn_id: &payload.turn_id,
                                    event_id,
                                    raw_error,
                                    source: ErrorNoticeSource::TurnCompleted,
                                },
                            )
                            .await?;
                        } else {
                            self.render_session_notice(
                                SessionNoticeOrigin::TurnFailed,
                                Some(session_id.clone()),
                                content,
                                focused,
                            )
                            .await?;
                        }
                    }
                    TurnCompletionStatus::Cancelled => {
                        self.render_session_notice(
                            SessionNoticeOrigin::TurnCancelled,
                            Some(session_id.clone()),
                            "turn cancelled.".to_string(),
                            focused,
                        )
                        .await?;
                    }
                    TurnCompletionStatus::MaxIterationsReached => {
                        self.render_session_notice(
                            SessionNoticeOrigin::TurnMaxIterations,
                            Some(session_id.clone()),
                            "turn stopped after reaching the iteration limit.".to_string(),
                            focused,
                        )
                        .await?;
                    }
                    TurnCompletionStatus::ShortCircuited => {
                        self.render_session_notice(
                            SessionNoticeOrigin::TurnShortCircuited,
                            Some(session_id.clone()),
                            "turn short-circuited.".to_string(),
                            focused,
                        )
                        .await?;
                    }
                }
                self.finish_turn_output(&session_id, &payload.turn_id).await?;
                self.surface
                    .finish_session_block(Some(&session_id))
                    .await?;
                // Signal the run loop to restore the prompt once the focused session is idle
                // (CLI-ACC-02).
                if focused {
                    self.injection_view_dirty = true;
                }
                Ok(focused)
            }
            BusEvent::TurnInjectionUpdated(payload) => {
                let session_id = &payload.target.session_id;
                if !self.is_focused(session_id) {
                    return Ok(false);
                }
                let root_scope_id = self.scope.lineage().first().copied();
                if scope_lineage.first().copied() != root_scope_id
                    || scope_lineage.last().copied() != Some(scope_id)
                {
                    return Ok(false);
                }
                if self.deleted_sessions.contains_key(session_id)
                    || self
                        .session_event_floor
                        .get(session_id)
                        .is_some_and(|floor| event_id <= *floor)
                {
                    return Ok(false);
                }
                if let Some(live) = self.live_session_scopes.get(session_id) {
                    if !scope_lineage.contains(&live.scope_id) {
                        return Ok(false);
                    }
                }
                self.injection_view_dirty = true;
                self.refresh_injection_view_if_needed().await?;
                Ok(false)
            }
            BusEvent::UserInjectionCommitted(payload) => {
                self.handle_committed_injection(
                    event_id,
                    scope_id,
                    &scope_lineage,
                    &payload.target,
                    InjectionRole::User,
                    &payload.id,
                    &payload.content,
                )
                .await?;
                Ok(false)
            }
            BusEvent::SystemInjectionCommitted(payload) => {
                self.handle_committed_injection(
                    event_id,
                    scope_id,
                    &scope_lineage,
                    &payload.target,
                    InjectionRole::System,
                    &payload.id,
                    &payload.content,
                )
                .await?;
                Ok(false)
            }
            BusEvent::SessionMetadataUpdated(meta) => {
                let session_id = meta.session_id.clone();
                lock(&self.state).upsert_session_with_focus(meta, false);
                self.stored_only_sessions.remove(&session_id);
                #[cfg(feature = "tui")]
                if self.is_focused(&session_id) {
                    self.refresh_live_status_hydration();
                }
                Ok(false)
            }
            BusEvent::TurnStarted(payload) => {
                if self.child_execution_event(
                    &payload.session_id,
                    &payload.agent_id,
                    owner.as_ref(),
                ) {
                    return Ok(false);
                }
                let parent_scope = scope_lineage.iter().rev().nth(1).copied();
                #[cfg(feature = "tui")]
                let session_scope = self.current_session_scope_for_event(
                    &payload.session_id,
                    scope_id,
                    &scope_lineage,
                );
                #[cfg(not(feature = "tui"))]
                let session_scope = None;
                let answer_keys = self.answer_state_keys_for_turn(
                    &payload.session_id,
                    &payload.agent_id,
                    &payload.turn_id,
                    scope_id,
                    parent_scope,
                    session_scope,
                );
                for key in answer_keys {
                    self.rendered_answers.remove(&key);
                    self.streamed_answers.remove(&key);
                    #[cfg(feature = "tui")]
                    {
                        self.take_answer_output_handle(&key);
                        self.answer_state_event_ids.remove(&key);
                        let origin = Self::answer_origin_for_key(&key);
                        self.surface
                            .finish_answer_stream(&origin, Some(&payload.session_id))
                            .await?;
                    }
                }
                #[cfg(feature = "tui")]
                self.take_latest_completed_answer_rendered_for_turn(
                    &payload.session_id,
                    &payload.agent_id,
                    &payload.turn_id,
                    scope_id,
                    parent_scope,
                    session_scope,
                );
                self.awaiting_owner_idle.remove(&payload.session_id);
                let released_permit = {
                    let mut state = lock(&self.state);
                    state.busy.insert(payload.session_id.clone());
                    state
                        .retry_handoffs
                        .get_mut(&payload.turn_id)
                        .and_then(|handoff| handoff.permit.take())
                };
                drop(released_permit);
                if self.is_focused(&payload.session_id) {
                    self.injection_view_dirty = true;
                    #[cfg(feature = "tui")]
                    self.refresh_live_status_hydration();
                } else {
                    #[cfg(feature = "tui")]
                    self.refresh_background_busy_status_if_selected();
                }
                Ok(false)
            }
            BusEvent::StatusBarUpdated { payload, scope_id: status_scope_id } => {
                #[cfg(feature = "tui")]
                if self.surface.supports_status_bar() && status_scope_id == scope_id {
                    if let Some(session_id) = payload.session_id.as_ref() {
                        self.bind_live_session_scope_from_event(
                            session_id,
                            scope_id,
                            &scope_lineage,
                            event_id,
                        )
                        .await?;
                    }
                }
                #[cfg(feature = "tui")]
                if payload.session_id.as_ref().is_some_and(|id| self.is_focused(id))
                {
                    self.refresh_live_status_hydration();
                    self.refresh_context_hydration();
                    if payload.key.is_none() {
                        self.refresh_summary_hydration();
                    }
                }
                #[cfg(not(feature = "tui"))]
                let _ = status_scope_id;
                if payload.key.as_deref() == Some("session_state") {
                    if let Some(session_id) = payload.session_id.as_ref() {
                        if self.awaiting_owner_idle.contains(session_id)
                            && self.owner_prompt_readiness(session_id).await
                                == OwnerPromptReadiness::Ready
                        {
                            self.awaiting_owner_idle.remove(session_id);
                            return Ok(self.is_focused(session_id));
                        }
                    }
                }
                Ok(false)
            }
            BusEvent::LlmChunk(payload) => {
                if self.child_execution_event(
                    &payload.session_id,
                    &payload.agent_id,
                    owner.as_ref(),
                ) {
                    return Ok(false);
                }
                if self.child_answer_is_closed(&payload.session_id, event_id, &scope_lineage) {
                    return Ok(false);
                }
                let focused = self.is_focused(&payload.session_id);
                if !focused && !self.surface.isolates_session_transcripts() {
                    return Ok(false);
                }
                let parent_scope = scope_lineage.iter().rev().nth(1).copied();
                #[cfg(feature = "tui")]
                let answer_scope_context =
                    self.answer_scope_context(&payload.session_id, scope_id, &scope_lineage, event_id);
                #[cfg(not(feature = "tui"))]
                let answer_scope_context: Option<AnswerScopeContext> = None;
                #[cfg(feature = "tui")]
                let llm_call_id = if self.surface.supports_status_bar() {
                    payload.llm_call_id
                } else {
                    None
                };
                #[cfg(not(feature = "tui"))]
                let llm_call_id = None;
                let origin = AnswerOrigin {
                    session_id: payload.session_id.clone(),
                    agent_id: payload.agent_id.clone(),
                    turn_id: payload.turn_id.clone(),
                    turn_scope: scope_id,
                    llm_call_id,
                };
                let key = scoped_answer_key(
                    &payload.session_id,
                    &payload.agent_id,
                    &payload.turn_id,
                    scope_id,
                    parent_scope,
                    answer_scope_context.map(|context| context.session_scope),
                    llm_call_id,
                );
                let wrote = self
                    .render_answer_content(
                        payload.delta.clone(),
                        true,
                        focused,
                        Some(&origin),
                        answer_scope_context,
                    )
                    .await?;
                if wrote {
                    self.streamed_answers.insert(key.clone());
                    #[cfg(feature = "tui")]
                    {
                        self.remember_answer_state(&key, event_id).await?;
                        if self.surface.supports_status_bar() {
                            self.remember_latest_completed_answer_rendered(&key, event_id, true);
                        }
                    }
                }
                Ok(focused && wrote)
            }
            #[cfg(feature = "tui")]
            BusEvent::LlmThinking(payload) => {
                if self.child_execution_event(
                    &payload.session_id,
                    &payload.agent_id,
                    owner.as_ref(),
                ) {
                    return Ok(false);
                }
                if self.child_answer_is_closed(&payload.session_id, event_id, &scope_lineage) {
                    return Ok(false);
                }
                // Thinking never enters generic output, answer fallback bookkeeping, or the
                // output relay; the TUI surface retains it in its session transcript
                // (`CLI-API-07`, `CLI-ACC-16`).
                if self.surface.supports_status_bar() {
                    self.surface.write_thinking(&payload).await?;
                }
                Ok(false)
            }
            BusEvent::LlmCompleted(payload) => {
                if self.child_execution_event(
                    &payload.session_id,
                    &payload.agent_id,
                    owner.as_ref(),
                ) {
                    return Ok(false);
                }
                if self.child_answer_is_closed(&payload.session_id, event_id, &scope_lineage) {
                    return Ok(false);
                }
                let focused = self.is_focused(&payload.session_id);
                let parent_scope = scope_lineage.iter().rev().nth(1).copied();
                #[cfg(feature = "tui")]
                let answer_scope_context =
                    self.answer_scope_context(&payload.session_id, scope_id, &scope_lineage, event_id);
                #[cfg(not(feature = "tui"))]
                let answer_scope_context: Option<AnswerScopeContext> = None;
                #[cfg(feature = "tui")]
                let llm_call_id = if self.surface.supports_status_bar() {
                    payload.llm_call_id
                } else {
                    None
                };
                #[cfg(not(feature = "tui"))]
                let llm_call_id = None;
                let origin = AnswerOrigin {
                    session_id: payload.session_id.clone(),
                    agent_id: payload.agent_id.clone(),
                    turn_id: payload.turn_id.clone(),
                    turn_scope: scope_id,
                    llm_call_id,
                };
                let key = scoped_answer_key(
                    &payload.session_id,
                    &payload.agent_id,
                    &payload.turn_id,
                    scope_id,
                    parent_scope,
                    answer_scope_context.map(|context| context.session_scope),
                    llm_call_id,
                );
                if !focused && !self.surface.isolates_session_transcripts() {
                    #[cfg(feature = "tui")]
                    self.take_answer_output_handle(&key);
                    #[cfg(not(feature = "tui"))]
                    self.answer_output_handles.remove(&key);
                    return Ok(false);
                }
                // Only this call's own stream chunks suppress its completion text; a later
                // call in the same turn (for example after a tool result) still renders.
                let streamed = self.streamed_answers.remove(&key);
                #[cfg(feature = "tui")]
                let had_unbound_same_call_state =
                    if answer_scope_context.is_some() {
                        let unbound_key = scoped_answer_key(
                            &payload.session_id,
                            &payload.agent_id,
                            &payload.turn_id,
                            scope_id,
                            parent_scope,
                            None,
                            llm_call_id,
                        );
                        self.streamed_answers.contains(&unbound_key)
                    } else {
                        false
                    };
                #[cfg(feature = "tui")]
                let streamed = streamed || had_unbound_same_call_state;
                let mut rendered = streamed;
                let mut wrote = self
                    .finish_stream_for(Some(&payload.session_id))
                    .await?;
                if !streamed && !payload.message.content.is_empty() {
                    let content_wrote = self
                        .render_answer_content(
                            payload.message.content.clone(),
                            false,
                            focused,
                            Some(&origin),
                            answer_scope_context,
                        )
                        .await?;
                    rendered = content_wrote;
                    wrote |= content_wrote;
                }
                #[cfg(feature = "tui")]
                {
                    let handle = self.take_answer_output_handle(&key);
                    let had_handle = handle.is_some();
                    if let (Some(handle), Some(context)) = (handle.as_ref(), answer_scope_context) {
                        if streamed
                            && llm_call_id.is_some()
                            && !had_unbound_same_call_state
                            && self.answer_call_state_is_unambiguous(&key)
                            && !payload.message.content.is_empty()
                            && self.surface.supports_status_bar()
                            && handle.session_id == origin.session_id
                            && key.0 == origin.session_id
                            && key.1 == origin.agent_id
                            && key.2 == origin.turn_id
                            && key.3 == origin.turn_scope
                            && key.4 == context.parent_scope
                            && key.5 == Some(context.session_scope)
                            && key.6 == origin.llm_call_id
                            && self
                                .live_session_scopes
                                .get(&origin.session_id)
                                .is_some_and(|live| live.scope_id == context.session_scope)
                        {
                            if !self
                                .scope
                                .hooks()
                                .has_handlers(&hooks::FRONTEND_ON_OUTPUT_DISPLAY)
                            {
                                self.surface
                                    .reconcile_answer_stream(
                                        &origin,
                                        handle,
                                        &payload.message.content,
                                    )
                                    .await?;
                            }
                        }

                        if key.5 == Some(context.session_scope)
                            && !had_unbound_same_call_state
                            && (llm_call_id.is_none()
                                || self.answer_call_state_is_unambiguous_for_footer(&key))
                        {
                            if let Some(anchor) =
                                payload.message.turn_display_anchor().filter(|anchor| {
                                    payload.message.tool_calls.is_empty()
                                        && !payload.message.content.is_empty()
                                        && anchor.kind == TurnDisplayAnchorKind::FinalReply
                                        && anchor.session_id == origin.session_id
                                        && anchor.agent_id == origin.agent_id
                                        && anchor.turn_id == origin.turn_id
                                })
                            {
                                self.mark_final_reply(
                                    &origin,
                                    context,
                                    handle,
                                    anchor,
                                    &payload.message.content,
                                )
                                .await?;
                            }
                        }
                    }
                    if had_handle || streamed || rendered {
                        self.surface
                            .finish_answer_stream(&origin, Some(&payload.session_id))
                            .await?;
                    }
                }
                #[cfg(not(feature = "tui"))]
                self.answer_output_handles.remove(&key);
                self.finish_turn_output(&payload.session_id, &payload.turn_id).await?;
                // The latest completed call decides whether the turn-level `final_content`
                // fallback would duplicate already-rendered response text.
                if rendered {
                    self.rendered_answers.insert(key.clone());
                    #[cfg(feature = "tui")]
                    self.remember_answer_state(&key, event_id).await?;
                } else {
                    self.rendered_answers.remove(&key);
                    #[cfg(feature = "tui")]
                    self.answer_state_event_ids.remove(&key);
                }
                #[cfg(feature = "tui")]
                if self.surface.supports_status_bar() {
                    self.remember_latest_completed_answer_rendered(&key, event_id, rendered);
                }
                Ok(focused && wrote)
            }
            BusEvent::LlmError(payload) => {
                if self.child_execution_event(
                    &payload.session_id,
                    &payload.agent_id,
                    owner.as_ref(),
                ) {
                    return Ok(false);
                }
                let focused = self.is_focused(&payload.session_id);
                if !focused && !self.surface.isolates_session_transcripts() {
                    return Ok(false);
                }
                let text = llm_error_notice(&payload.message, payload.retryable);
                let wrote = if payload.retryable {
                    self.render_session_notice(
                        SessionNoticeOrigin::Llm,
                        Some(payload.session_id.clone()),
                        text,
                        focused,
                    )
                    .await?
                } else {
                    self.render_error_notice(
                        text,
                        focused,
                        ErrorNoticeCandidate {
                            session_id: &payload.session_id,
                            agent_id: &payload.agent_id,
                            turn_id: &payload.turn_id,
                            event_id,
                            raw_error: &payload.message,
                            source: ErrorNoticeSource::LlmError,
                        },
                    )
                    .await?
                };
                self.finish_turn_output(&payload.session_id, &payload.turn_id).await?;
                Ok(focused && wrote)
            }
            BusEvent::ToolPresentation(payload) => {
                if !is_root_tool_presentation(owner.as_ref(), payload.as_ref()) {
                    return Ok(false);
                }
                let key = (payload.session_id.clone(), payload.execution_id.clone());
                let running_update = if let Some(existing) = self.tool_presentations.get(&key) {
                    if !existing.accepts(&payload) {
                        return Ok(false);
                    }
                    existing.status == ToolPresentationStatus::Running
                        && payload.status == ToolPresentationStatus::Running
                } else {
                    false
                };
                self.tool_presentations
                    .insert(key, payload.as_ref().clone());
                let focused = self.is_focused(&payload.session_id);
                if !focused && !self.surface.isolates_session_transcripts() {
                    return Ok(false);
                }
                #[cfg(feature = "tui")]
                if focused {
                    self.remember_tool_summary(payload.as_ref());
                }
                if self.surface_writes_live_tool_updates() || !running_update {
                    let show_tool_output = self.show_tool_output();
                    self.finish_stream_for(Some(&payload.session_id)).await?;
                    self.surface
                        .write_tool_presentation(
                            Some(&payload.session_id),
                            payload.as_ref(),
                            show_tool_output,
                        )
                        .await?;
                }
                Ok(focused)
            }
            BusEvent::SubagentSpawned(payload) => {
                self.child_agents
                    .entry(payload.session_id.clone())
                    .or_default()
                    .insert(payload.child_agent_id.clone());
                Ok(false)
            }
            BusEvent::SubagentCompleted(payload) => {
                #[cfg(feature = "tui")]
                let terminal_session_scope = self
                    .answer_scope_context(&payload.session_id, scope_id, &scope_lineage, event_id)
                    .map(|context| Some(context.session_scope));
                #[cfg(not(feature = "tui"))]
                let terminal_session_scope: Option<Option<ScopeId>> =
                    (scope_lineage.last().copied() == Some(scope_id)
                        && scope_lineage.iter().rev().nth(1).is_some())
                    .then_some(None);
                if let Some(session_scope) = terminal_session_scope {
                    self.process_child_terminal(
                        &payload.session_id,
                        scope_id,
                        event_id,
                        session_scope,
                        &payload.child_agent_id,
                        &payload.parent_agent_id,
                        payload.turn_metrics.as_ref(),
                        transcript_snapshot_lagged,
                    )
                    .await?;
                }
                Ok(false)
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
            BusEvent::FrontendPresentation(_) => Ok(false),
            BusEvent::ActivityCompleted(_) => Ok(false),
            BusEvent::OperationMessage(payload) => {
                self.handle_operation_message(payload.as_ref(), scope_id, event_id)
                    .await
            }
            BusEvent::ModelsUpdated(event) => {
                self.refresh_model_catalog_projection(Some(&event.provider_id));
                Ok(false)
            }
            BusEvent::ConfigReloaded => {
                self.apply_config()?;
                self.refresh_completion_after_reload().await?;
                self.apply_history_change().await?;
                self.refresh_model_catalog_projection(None);
                Ok(false)
            }


        }
    }
    async fn handle_event_from_loop(
        &mut self,
        sequenced: SequencedBusEvent,
    ) -> CoreResult<()> {
        let activity_completed = matches!(&sequenced.event, BusEvent::ActivityCompleted(_));
        let workspace_live_may_change = matches!(
            sequenced.event,
            BusEvent::SessionCreated(_)
                | BusEvent::SessionClosed(_)
                | BusEvent::SessionDeleted(_)
                | BusEvent::SessionMetadataUpdated(_)
        );
        #[cfg(feature = "tui")]
        let event = &sequenced.event;
        #[cfg(feature = "tui")]
        let focus_may_change = matches!(
            event,
            BusEvent::SessionCreated(_)
                | BusEvent::SessionClosed(_)
                | BusEvent::SessionDeleted(_)
                | BusEvent::SessionMetadataUpdated(_)
        );
        #[cfg(feature = "tui")]
        let config_may_change = matches!(event, BusEvent::ConfigReloaded);
        #[cfg(feature = "tui")]
        let root_scope_id = self
            .scope
            .lineage()
            .first()
            .cloned()
            .expect("scope lineage contains a root");
        #[cfg(feature = "tui")]
        let refresh_live_session_count = matches!(
            event,
            BusEvent::StatusBarUpdated { payload, scope_id }
                if scope_id == &root_scope_id
                    && payload.session_id.is_none()
                    && payload.key.as_deref() == Some("live_session_count")
        );
        let wrote = self.handle_enveloped_event(sequenced).await?;
        if workspace_live_may_change {
            self.sync_workspace_associations().await?;
        }
        #[cfg(feature = "tui")]
        {
            if config_may_change {
                self.configure_local_state().await?;
            }
            if focus_may_change {
                self.record_focus_change().await?;
            }
            if refresh_live_session_count {
                self.refresh_live_session_count();
            }
        }
        if wrote
            && !self.focused_stream_open()
            && self.focused_is_idle()
            && self.pending_focus_operation.is_none()
        {
            self.show_prompt_when_owner_ready().await?;
        }
        if !activity_completed {
            self.try_deliver_focused_creation_trust_summary().await?;
            self.refresh_injection_view_if_needed().await?;
            self.sync()?;
        }
        Ok(())
    }


    async fn drain_operation_messages(&mut self) -> CoreResult<()> {
        for event in self.events.drain_operation_messages().await? {
            self.handle_event_from_loop(event).await?;
        }
        Ok(())
    }


    async fn handle_operation_message(
        &mut self,
        message: &rcode_protocol::OperationMessage,
        scope_id: ScopeId,
        event_id: u64,
    ) -> CoreResult<bool> {
        let root_scope_id = self
            .scope
            .lineage()
            .first()
            .copied()
            .expect("scope lineage contains a root");
        if scope_id == root_scope_id {
            return self
                .render_operation_message_at(message, root_scope_id, scope_id, event_id)
                .await;
        }
        // Workspace origin: accepted only for a Workspace Scope currently associated with at
        // least one verified live session incarnation; never downgraded to Global (`CLI-ACC-28`).
        if !self.session_workspaces.values().any(|ws| ws.id() == scope_id) {
            return Ok(false);
        }
        if !self.surface.isolates_session_transcripts()
            && !self.focused_workspace_matches(scope_id)
        {
            return Ok(false);
        }
        self.render_operation_message_at(message, root_scope_id, scope_id, event_id)
            .await
    }

    #[cfg(test)]
    async fn render_operation_message(
        &mut self,
        message: &rcode_protocol::OperationMessage,
    ) -> CoreResult<bool> {
        let root_scope_id = self
            .scope
            .lineage()
            .first()
            .copied()
            .expect("scope lineage contains a root");
        self.render_operation_message_at(message, root_scope_id, root_scope_id, 0)
            .await
    }

    async fn render_operation_message_at(
        &mut self,
        message: &rcode_protocol::OperationMessage,
        root_scope_id: ScopeId,
        origin_scope_id: ScopeId,
        event_id: u64,
    ) -> CoreResult<bool> {
        let label = self.operation_message_source_label(message.source);
        let prefix_len = label.len();
        let content = format!("{label} {}", message.content);
        let kind = match message.status {
            ActivityStatus::Failed | ActivityStatus::Cancelled => OutputKind::Error,
            ActivityStatus::Succeeded | ActivityStatus::NoOp | ActivityStatus::Partial => {
                OutputKind::Notice
            }
        };
        self.finish_stream().await?;
        self.surface
            .record_operation_notice(OperationNoticeDelivery {
                root_scope_id,
                origin_scope_id,
                event_id,
                kind,
                content,
                prefix_len,
                notification_kind: message.kind,
                status: message.status,
            })
            .await?;

        Ok(true)
    }

    fn operation_message_source_label(
        &self,
        source: rcode_protocol::OperationSource,
    ) -> String {
        if source == self.operation_source {
            return match source.kind() {
                "tui" => "[you · tui]".to_string(),
                _ => "[you · cli]".to_string(),
            };
        }
        let source_id = source.to_string();
        let identity = source_id.split_once(':').map(|(_, id)| id).unwrap_or("");
        match source.kind() {
            "tui" => format!("[tui #{identity}]"),
            "plain" => format!("[cli #{identity}]"),
            "rpc" => format!("[rpc #{identity}]"),
            "watcher" => "[file watcher]".to_string(),
            "signal" => "[signal]".to_string(),
            _ => "[internal]".to_string(),
        }
    }

    async fn handle_input(&mut self, input: InputEvent) -> CoreResult<LineOutcome> {
        let outcome = match input {
            InputEvent::Approval { request_id, allow, advice } => {
                self.respond_approval(request_id, allow, advice).await?;
                return Ok(LineOutcome::Continue);
            }
            InputEvent::InputChanged { input, cursor } => {
                self.update_completion_inputs(&input, cursor).await?;
                return Ok(LineOutcome::Continue);
            }
            InputEvent::Line(line) => self.handle_line(&line).await,
            InputEvent::SubmittedLine {
                line,
                preview_generation,
            } => self.handle_submitted_line(&line, preview_generation).await,
            InputEvent::Quit => {
                self.scope.request_shutdown();
                Ok(LineOutcome::Exit)
            }
            InputEvent::NextSession => {
                self.apply_config()?;
                self.focus_next_session().await?;
                Ok(LineOutcome::Continue)
            }
            InputEvent::SubagentCycle { backwards } => {
                #[cfg(feature = "tui")]
                if self.surface.supports_status_bar() {
                    self.cycle_subagent_inspector(backwards);
                }
                #[cfg(not(feature = "tui"))]
                let _ = backwards;
                Ok(LineOutcome::Continue)
            }
            InputEvent::SubagentClose => {
                #[cfg(feature = "tui")]
                if self.surface.supports_status_bar() {
                    self.dismiss_subagent_inspector();
                }
                Ok(LineOutcome::Continue)
            }
            InputEvent::ToolDetail { execution_id } => {
                #[cfg(feature = "tui")]
                if self.surface.supports_status_bar() {
                    self.open_tool_detail_overlay(&execution_id).await?;
                }
                #[cfg(not(feature = "tui"))]
                let _ = execution_id;
                Ok(LineOutcome::Continue)
            }
            InputEvent::ToolFollowChild { child_agent_id } => {
                #[cfg(feature = "tui")]
                if self.surface.supports_status_bar()
                    && !self.open_subagent_inspector(child_agent_id)
                {
                    self.surface
                        .write_private("child inspection is not available")
                        .await?;
                }
                #[cfg(not(feature = "tui"))]
                let _ = child_agent_id;
                Ok(LineOutcome::Continue)
            }
            InputEvent::Interrupt => self.handle_interrupt().await,
            InputEvent::InjectLine { target, content } => {
                self.handle_injected_line(target, &content).await
            }
            InputEvent::PopInjection(target) => self.handle_pop_injection(target).await,
        }?;
        #[cfg(feature = "tui")]
        {
            self.configure_local_state().await?;
            self.record_focus_change().await?;
        }
        self.refresh_injection_view_if_needed().await?;
        Ok(outcome)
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

    /// Attaches and activates a session through the normal focus path (`CLI-API-03`, `CLI-ACC-01`).
    async fn try_focus_session_target(&mut self, target: &SessionId) -> CoreResult<()> {
        if self.stored_only_sessions.contains(target) || !self.is_known_session(target) {
            let controller = self.scope.service::<dyn SessionController>().ok_or_else(|| {
                CoreError::External {
                    extension: "frontend_cli".to_string(),
                    message: "session controller unavailable".to_string(),
                }
            })?;
            let operation_id = self.issue_operation_id()?;
            let Some(permit) = self.control.try_admit() else {
                return Err(CoreError::External {
                    extension: "frontend_cli".to_string(),
                    message: "session attach admission is closed".to_string(),
                });
            };
            self.active_operations.insert(operation_id.clone());
            let operation =
                OperationContext::new(operation_id.clone()).with_source(self.operation_source);
            let future = controller.attach_session(operation, target);
            let result = self.await_with_events(future).await;
            self.active_operations.remove(&operation_id);
            drop(permit);
            let _direct_result = result?;
            self.refresh_sessions(false, false).await?;
            if self.stored_only_sessions.contains(target) {
                return Err(CoreError::External {
                    extension: "frontend_cli".to_string(),
                    message: format!("session {} is not active", target.0),
                });
            }
        }
        self.refresh_live_session_scope_from_status(target).await?;
        if !self.surface.isolates_session_transcripts() {
            self.finish_stream().await?;
        }
        self.seed_and_commit_focus(target).await?;
        Ok(())
    }

    async fn focus_session_target(&mut self, target: &SessionId) -> CoreResult<bool> {
        match self.try_focus_session_target(target).await {
            Ok(()) => {
                #[cfg(feature = "tui")]
                self.record_focus_change().await?;
                Ok(true)
            }
            Err(_) => {
                self.notice(&format!("failed to focus session {}", target.0))
                    .await?;
                Ok(false)
            }
        }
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
                if self.focus_session_target(&session_id).await? {
                    self.notice(&format!("focused session {}", session_id.0))
                        .await?;
                }
            }
            None => {
                self.notice("no active sessions.").await?;
            }
        }
        if self.focused_is_idle() {
            self.show_prompt_when_owner_ready().await?;
        }
        Ok(())
    }

    fn discard_pending_confirmation(&mut self) {
        self.command_caller.discard_confirmation();
        self.pending_confirmation = None;
        self.surface.set_input_preview_generation(None);
    }

    fn clear_consumed_ingress_confirmation(&mut self, generation: u64) {
        if self
            .pending_confirmation
            .as_ref()
            .is_some_and(|pending| pending.generation == generation)
        {
            self.pending_confirmation = None;
            self.surface.set_input_preview_generation(None);
        }
    }
    async fn write_private_command_message(&mut self, text: &str) -> CoreResult<()> {
        self.write_local_message(LocalMessage::PrivateCommand(CommandOutput::presented(
            Presentation::message(text),
            true,
        )))
        .await?;
        self.finish_command().await
    }

    async fn handle_line(&mut self, line: &str) -> CoreResult<LineOutcome> {
        self.handle_submitted_line(line, None).await
    }

    async fn handle_submitted_line(
        &mut self,
        line: &str,
        preview_generation: Option<u64>,
    ) -> CoreResult<LineOutcome> {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            if self.focused_is_idle() {
                self.show_prompt_when_owner_ready().await?;
            }
            return Ok(LineOutcome::Continue);
        }
        if crate::surface::submitted_line_is_ordinary(line) {
            return self.handle_ordinary_prompt(line, trimmed).await;
        }
        let command_name = classify_command_name(line);
        if command_name.is_some() {
            self.refresh_command_view()?;
        }
        let retry_local = command_name
            .as_ref()
            .is_some_and(|classification| classification.decoded_name == "/retry");
        let private_local = command_name.as_ref().is_some_and(|classification| {
            matches!(classification.decoded_name.as_str(), "/subagent" | "/tools" | "/retry")
        });
        let caller_prefix = command_name.as_ref().is_some_and(|classification| {
            classification.ambiguous
                && self
                    .command_view
                    .has_registered_caller_prefix(&classification.decoded_name)
        });
        if caller_prefix {
            self.discard_pending_confirmation();
            self.write_private_command_message("ambiguous command syntax")
                .await?;
            return Ok(LineOutcome::Continue);
        }
        let selected_caller_name = self.command_view.registered_caller_for_input(line);
        let confirmation = if selected_caller_name.is_some() {
            self.command_registry.confirmation(line)
        } else {
            CommandConfirmation::None
        };
        let canonical_command_name = selected_caller_name.as_ref().and_then(|name| {
            self.command_registry
                .get(name)
                .map(|command| command.spec().name.clone())
        });
        let reload_terminal = selected_caller_name.is_some()
            && self
                .command_registry
                .prepare(line)
                .ok()
                .is_some_and(|prepared| prepared.terminal() == CommandTerminal::Reload);
        let confirmation_matches = confirmation == CommandConfirmation::Confirm
            && preview_generation.is_some_and(|generation| {
                self.pending_confirmation.as_ref().is_some_and(|pending| {
                    pending.generation == generation
                        && canonical_command_name.as_deref()
                            == Some(pending.command_name.as_str())
                })
            })
            && self.command_caller.has_confirmation();
        let ingress_confirm_generation = if confirmation_matches {
            preview_generation
        } else {
            if !reload_terminal
                && (confirmation != CommandConfirmation::Confirm
                    || self.pending_confirmation.is_none()
                    || !self.command_caller.has_confirmation())
            {
                self.discard_pending_confirmation();
            }
            None
        };
        let confirmation_unarmed =
            confirmation == CommandConfirmation::Confirm && !confirmation_matches;
        if confirmation_unarmed {
            self.write_private_command_message("the command preview is no longer available")
                .await?;
            return Ok(LineOutcome::Continue);
        }
        let history_policy = crate::commands::history_policy(line, &self.command_view);
        let eligibility = if history_policy == CommandHistory::None {
            CommandHistory::None
        } else if selected_caller_name.is_some() {
            let command_inputs = self.command_registry.command_inputs(&self.scope, line).await;
            crate::commands::history_eligibility(
                line,
                &self.command_view,
                &command_inputs,
            )
        } else {
            history_policy
        };
        if eligibility != CommandHistory::None {
            if let Some(_permit) = self.control.try_admit() {
                let mut state = lock(&self.state);
                let eligibility = match eligibility {
                    CommandHistory::Persistent if state.history_path.is_none() => {
                        CommandHistory::Process
                    }
                    eligibility => eligibility,
                };
                state.history.push(line, eligibility);
            }
        }

        #[cfg(feature = "tui")]
        if rcode_protocol::command_input_policy(line, self.command_view.specs()).echo
            && (command_name.is_none()
                || crate::commands::parse(line, self.command_view.specs()).is_ok())
        {
            self.surface
                .echo_submitted(line)
                .map_err(|error| CoreError::External {
                    extension: "frontend_cli".to_string(),
                    message: error.to_string(),
                })?;
        }

        let registry = Arc::clone(&self.command_registry);
        if let Some(classification) = command_name.as_ref() {
            let is_cli_local = self
                .command_view
                .is_local_spelling(&classification.decoded_name);
            if !classification.ambiguous
                && !is_cli_local
                && self
                    .command_view
                    .is_registered_spelling(&classification.decoded_name)
            {
                if let Some(command) = registry.get(&classification.decoded_name) {
                    let canonical_name = command.spec().name.clone();
                    let prepared = match registry.prepare(line) {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            let message = crate::commands::usage_for_input(
                                line,
                                self.command_view.specs(),
                            )
                            .unwrap_or_else(|| error.to_string());
                            if selected_caller_name.is_some() {
                                self.write_private_command_message(&message).await?;
                            } else {
                                self.notice(&message).await?;
                                self.finish_command().await?;
                            }
                            return Ok(LineOutcome::Continue);
                        }
                    };
                    let help_syntax = (canonical_name == "/help").then(|| {
                        crate::commands::surface_help_syntax(self.command_view.specs())
                    });
                    return self
                        .dispatch_prepared_command(
                            prepared,
                            canonical_name,
                            registry,
                            help_syntax,
                            confirmation,
                            ingress_confirm_generation,
                        )
                        .await;
                }
            }
        }

        let command = match parse(line, self.command_view.specs()) {
            Ok(command) => command,
            Err(error) => {
                let message = crate::commands::usage_for_input(line, self.command_view.specs())
                    .unwrap_or_else(|| error.to_string());
                if retry_local {
                    let session_id = lock(&self.state).focused.clone();
                    self.write_private_retry_feedback(session_id, &message)
                        .await?;
                    return Ok(LineOutcome::Continue);
                }
                if private_local {
                    self.write_private_popup_message(&message, true).await?;
                } else {
                    self.notice(&message).await?;
                }
                self.finish_command().await?;
                return Ok(LineOutcome::Continue);
            }
        };

        if !self.focused_is_idle() && matches!(&command, Command::Prompt(_)) {
            self.notice("a turn is already running; wait for it to finish")
                .await?;
            return Ok(LineOutcome::Continue);
        }

        match command {
            Command::Invocation(invocation) => {
                let kind = Self::cli_command_kind(&invocation);
                self.dispatch_command(invocation, kind).await
            }
            Command::Prompt(input) => {
                self.submit_prompt(input).await?;
                Ok(LineOutcome::Continue)
            }
            Command::Empty => {
                if self.focused_is_idle() {
                    self.show_prompt_when_owner_ready().await?;
                }
                Ok(LineOutcome::Continue)
            }
        }
    }

    async fn handle_ordinary_prompt(
        &mut self,
        line: &str,
        trimmed: &str,
    ) -> CoreResult<LineOutcome> {
        self.discard_pending_confirmation();
        let focused = lock(&self.state).focused.clone();
        match self.resolve_ordinary_prompt_route().await {
            OrdinaryPromptRoute::LiveRoot(target) => {
                self.enqueue_ordinary_injection(line, trimmed, &target, focused.as_ref())
                    .await
            }
            OrdinaryPromptRoute::Idle => {
                self.record_prompt_history(line);
                self.echo_ordinary_prompt(line)?;
                self.submit_prompt(trimmed.to_string()).await?;
                Ok(LineOutcome::Continue)
            }
            OrdinaryPromptRoute::Unavailable => {
                let recovery = self.recover_rejected_prompt(focused.as_ref(), line);
                self.notice(&format!(
                    "a turn is already running; wait for it to finish; {}",
                    recovery.feedback()
                ))
                .await?;
                Ok(LineOutcome::Continue)
            }
        }
    }

    async fn handle_injected_line(
        &mut self,
        target: Option<InjectionTarget>,
        content: &str,
    ) -> CoreResult<LineOutcome> {
        self.discard_pending_confirmation();
        let trimmed = content.trim();
        if trimmed.is_empty() {
            return Ok(LineOutcome::Continue);
        }
        let focused = lock(&self.state).focused.clone();
        let Some(target) = target else {
            let recovery = self.recover_rejected_prompt(focused.as_ref(), content);
            self.notice(&format!(
                "a turn is already running; wait for it to finish; {}",
                recovery.feedback()
            ))
            .await?;
            return Ok(LineOutcome::Continue);
        };
        if focused.as_ref() != Some(&target.session_id)
            || target.agent_id != root_agent_id(&target.session_id)
        {
            self.retain_rejected_prompt_in_recall(content);
            self.notice(
                "input was not queued because the focused turn changed; input retained for process recall",
            )
            .await?;
            return Ok(LineOutcome::Continue);
        }
        self.enqueue_ordinary_injection(
            content,
            trimmed,
            &target,
            Some(&target.session_id),
        )
        .await
    }

    async fn enqueue_ordinary_injection(
        &mut self,
        line: &str,
        trimmed: &str,
        target: &InjectionTarget,
        expected_focus: Option<&SessionId>,
    ) -> CoreResult<LineOutcome> {
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            let recovery = self.recover_rejected_prompt(expected_focus, line);
            self.notice(&format!(
                "session controller unavailable; {}",
                recovery.feedback()
            ))
            .await?;
            return Ok(LineOutcome::Continue);
        };
        let operation_id = self.issue_operation_id()?;
        let Some(permit) = self.control.try_admit() else {
            let recovery = self.recover_rejected_prompt(expected_focus, line);
            self.notice(&format!(
                "input admission is closed; {}",
                recovery.feedback()
            ))
            .await?;
            return Ok(LineOutcome::Continue);
        };
        self.active_operations.insert(operation_id.clone());
        let operation =
            OperationContext::new(operation_id.clone()).with_source(self.operation_source);
        let request = InjectionRequest {
            role: InjectionRole::User,
            content: trimmed.to_string(),
            timeout_ms: None,
        };
        let future = controller.enqueue_injection(operation, target, request);
        let result = match self.await_with_events(future).await {
            Ok(result) => result,
            Err(error) => Err(error),
        };
        self.active_operations.remove(&operation_id);
        drop(permit);
        match result {
            Ok(_) => {
                self.record_prompt_history(line);
                self.injection_view_dirty = true;
                self.refresh_injection_view_if_needed().await?;
                self.sync()?;
                Ok(LineOutcome::Continue)
            }
            Err(error) => {
                let recovery = self.recover_rejected_prompt(expected_focus, line);
                self.notice(&format!(
                    "failed to queue input against the active turn: {error}; {}",
                    recovery.feedback()
                ))
                .await?;
                Ok(LineOutcome::Continue)
            }
        }
    }

    async fn resolve_ordinary_prompt_route(&mut self) -> OrdinaryPromptRoute {
        let focused = lock(&self.state).focused.clone();
        let Some(session_id) = focused else {
            return OrdinaryPromptRoute::Idle;
        };
        let local_idle = self.focused_is_idle();
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            return if local_idle {
                OrdinaryPromptRoute::Idle
            } else {
                OrdinaryPromptRoute::Unavailable
            };
        };
        let root_agent = root_agent_id(&session_id);
        let targets = match controller.list_injection_targets(&session_id).await {
            Ok(targets) => targets,
            Err(error) => {
                tracing::debug!(
                    error = %error.diagnostic(),
                    session_id = %session_id.0,
                    "unable to list live injection targets"
                );
                Vec::new()
            }
        };
        if let Some(target) = targets
            .into_iter()
            .find(|target| target.session_id == session_id && target.agent_id == root_agent)
        {
            return OrdinaryPromptRoute::LiveRoot(target);
        }
        if !local_idle {
            return OrdinaryPromptRoute::Unavailable;
        }
        match self.owner_prompt_readiness(&session_id).await {
            OwnerPromptReadiness::Ready => OrdinaryPromptRoute::Idle,
            OwnerPromptReadiness::Busy => OrdinaryPromptRoute::Unavailable,
        }
    }

    fn record_prompt_history(&mut self, line: &str) {
        let history_policy = crate::commands::history_policy(line, &self.command_view);
        if history_policy == CommandHistory::None {
            return;
        }
        if let Some(_permit) = self.control.try_admit() {
            let mut state = lock(&self.state);
            let eligibility = match history_policy {
                CommandHistory::Persistent if state.history_path.is_none() => {
                    CommandHistory::Process
                }
                eligibility => eligibility,
            };
            state.history.push(line, eligibility);
        }
    }

    fn echo_ordinary_prompt(&mut self, line: &str) -> CoreResult<()> {
        #[cfg(feature = "tui")]
        if rcode_protocol::command_input_policy(line, self.command_view.specs()).echo {
            self.surface
                .echo_submitted(line)
                .map_err(|error| CoreError::External {
                    extension: "frontend_cli".to_string(),
                    message: error.to_string(),
                })?;
        }
        #[cfg(not(feature = "tui"))]
        let _ = line;
        Ok(())
    }

    fn retain_rejected_prompt_in_recall(&mut self, line: &str) {
        lock(&self.state)
            .history
            .push(line, CommandHistory::Process);
    }

    fn recover_rejected_prompt(
        &mut self,
        expected_focus: Option<&SessionId>,
        line: &str,
    ) -> RejectedPromptRecovery {
        if self.surface.isolates_session_transcripts()
            && lock(&self.state).focused.as_ref() == expected_focus
        {
            self.surface.restore_injection_draft(line.to_string());
            RejectedPromptRecovery::DraftRestored
        } else {
            self.retain_rejected_prompt_in_recall(line);
            RejectedPromptRecovery::ProcessRecall
        }
    }

    async fn handle_pop_injection(
        &mut self,
        target: Option<InjectionTarget>,
    ) -> CoreResult<LineOutcome> {
        let Some(target) = target else {
            self.notice("no pending injected input to withdraw").await?;
            return Ok(LineOutcome::Continue);
        };
        let session_id = target.session_id.clone();
        let focused = lock(&self.state).focused.clone();
        if focused.as_ref() != Some(&session_id)
            || target.agent_id != root_agent_id(&session_id)
        {
            self.notice("no pending injected input to withdraw").await?;
            return Ok(LineOutcome::Continue);
        }
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            self.notice("no pending injected input to withdraw").await?;
            return Ok(LineOutcome::Continue);
        };
        let operation_id = self.issue_operation_id()?;
        let Some(permit) = self.control.try_admit() else {
            self.notice("input admission is closed").await?;
            return Ok(LineOutcome::Continue);
        };
        self.active_operations.insert(operation_id.clone());
        let operation =
            OperationContext::new(operation_id.clone()).with_source(self.operation_source);
        let future = controller.pop_injection(operation, &target, InjectionRole::User);
        let result = match self.await_with_events(future).await {
            Ok(result) => result,
            Err(error) => Err(error),
        };
        self.active_operations.remove(&operation_id);
        drop(permit);
        if lock(&self.state).focused.as_ref() != Some(&session_id) {
            self.injection_view_dirty = true;
            self.refresh_injection_view_if_needed().await?;
            match result {
                Ok(result) if result.outcome.is_some() => {
                    self.notice("withdrawn input was not restored because focus changed")
                        .await?;
                }
                Err(error) => {
                    self.notice(&format!("failed to withdraw injected input: {error}"))
                        .await?;
                }
                Ok(_) => {}
            }
            return Ok(LineOutcome::Continue);
        }
        match result {
            Ok(result) => {
                self.injection_view_dirty = true;
                self.refresh_injection_view_if_needed().await?;
                match result.outcome {
                    Some(entry) => {
                        self.surface.restore_injection_draft(entry.content);
                        self.sync()?;
                    }
                    None => {
                        self.notice("no pending injected input to withdraw").await?;
                    }
                }
            }
            Err(error) => {
                self.notice(&format!("failed to withdraw injected input: {error}"))
                    .await?;
            }
        }
        Ok(LineOutcome::Continue)
    }

    fn cli_command_kind(invocation: &CommandInvocation) -> CommandKind {
        match invocation.command_name.as_str() {
            "/help" => CommandKind::Query,
            "/session" => match command_argument(invocation, "action") {
                Some("sw") | Some("mv") => CommandKind::Action,
                Some("rm") if command_argument(invocation, "confirm").is_some() => {
                    CommandKind::Action
                }
                _ => CommandKind::Query,
            },
            "/workspace" => CommandKind::Action,
            "/model" => match command_argument(invocation, "action") {
                Some("ls") => CommandKind::Query,
                Some(_) => CommandKind::Action,
                None if invocation.arguments.is_empty() => CommandKind::Query,
                None => CommandKind::Action,
            },
            "/exit" | "/thinking" | "/toolresult" | "/new" | "/retry" | "/attach" => CommandKind::Action,

            _ => CommandKind::Query,
        }
    }

    async fn handle_private_wait_event(
        &mut self,
        sequenced: SequencedBusEvent,
    ) -> CoreResult<()> {
        let activity_completed = matches!(&sequenced.event, BusEvent::ActivityCompleted(_));
        let workspace_live_may_change_private = matches!(
            sequenced.event,
            BusEvent::SessionCreated(_)
                | BusEvent::SessionClosed(_)
                | BusEvent::SessionDeleted(_)
                | BusEvent::SessionMetadataUpdated(_)
        );
        #[cfg(feature = "tui")]
        let event = &sequenced.event;
        #[cfg(feature = "tui")]
        let focus_may_change = matches!(
            event,
            BusEvent::SessionCreated(_)
                | BusEvent::SessionClosed(_)
                | BusEvent::SessionDeleted(_)
                | BusEvent::SessionMetadataUpdated(_)
        );
        #[cfg(feature = "tui")]
        let config_may_change = matches!(
            event,
            BusEvent::ConfigReloaded
        );
        #[cfg(feature = "tui")]
        let root_scope_id = self
            .scope
            .lineage()
            .first()
            .cloned()
            .expect("scope lineage contains a root");
        #[cfg(feature = "tui")]
        let refresh_live_session_count = matches!(
            event,
            BusEvent::StatusBarUpdated { payload, scope_id }
                if scope_id == &root_scope_id
                    && payload.session_id.is_none()
                    && payload.key.as_deref() == Some("live_session_count")
        );
        let _wrote = self.handle_enveloped_event(sequenced).await?;
        if workspace_live_may_change_private {
            self.sync_workspace_associations().await?;
        }
        #[cfg(feature = "tui")]
        {
            if config_may_change {
                self.configure_local_state().await?;
            }
            if focus_may_change {
                self.record_focus_change().await?;
            }
            if refresh_live_session_count {
                self.refresh_live_session_count();
            }
        }
        if !activity_completed {
            self.refresh_injection_view_if_needed().await?;
            self.sync()?;
        }
        Ok(())
    }

    async fn await_private_caller(
        &mut self,
        registry: Arc<CommandRegistry>,
        prepared: PreparedCommand,
        operation: Option<OperationContext>,
        context: CommandContext,
        reload_terminal: Option<(oneshot::Receiver<ReloadTerminalEvent>, OperationId)>,
    ) -> (
        CoreResult<CallerCommandResult>,
        Option<CoreError>,
        Option<ReloadTerminalEvent>,
    ) {
        enum WaitStep {
            Output(CoreResult<CallerCommandResult>),
            Terminal(Result<ReloadTerminalEvent, oneshot::error::RecvError>),
            ConfigChanged(bool),
            Event(CoreResult<Option<SequencedBusEvent>>),
            ApprovalChanged(Option<u64>),
            ApprovalInput(CoreResult<Option<InputEvent>>),
            ApprovalShutdown,
            ToolAnimationTick,
            #[cfg(feature = "tui")]
            SummaryHydration(Option<SummaryHydrationResult>),
            #[cfg(feature = "tui")]
            ContextHydration(Option<ContextHydrationResult>),
            #[cfg(feature = "tui")]
            LiveStatusHydration(Option<LiveStatusHydrationResult>),
            #[cfg(feature = "tui")]
            LiveSessionCountHydration(Option<LiveSessionCountHydrationResult>),
        }

        let scope = self.scope.clone();
        let mut caller = std::mem::take(&mut self.command_caller);
        let mut service_error = None;
        let mut config_watch_open = self.config_watch_open;
        let mut event_stream_open = true;
        let terminal_operation_id = reload_terminal.as_ref().map(|(_, id)| id.clone());
        let mut terminal_rx = reload_terminal.map(|(receiver, _)| receiver);
        let mut terminal = None;
        let mut terminal_route_error = None;
        let mut wait_for_terminal = false;
        let output = {
            let execution =
                registry.execute_caller(&scope, &mut caller, operation, &context, prepared);
            tokio::pin!(execution);
            let mut output: Option<CoreResult<CallerCommandResult>> = None;
            loop {
                if output.is_some() {
                    if !wait_for_terminal
                        || terminal.is_some()
                        || terminal_rx.is_none()
                    {
                        break;
                    }
                }
                #[cfg(feature = "tui")]
                let tool_animation_tick = {
                    let deadline = self.tool_animation_deadline();
                    async move {
                        if let Some(deadline) = deadline {
                            tokio::time::sleep_until(deadline).await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    }
                };
                #[cfg(not(feature = "tui"))]
                let tool_animation_tick = std::future::pending::<()>();
                #[cfg(feature = "tui")]
                let summary_hydration_enabled = self.summary_hydration_future.is_some();
                #[cfg(feature = "tui")]
                let context_hydration_enabled = self.context_hydration_future.is_some();
                #[cfg(feature = "tui")]
                let live_status_hydration_enabled = self.live_status_hydration_future.is_some();
                #[cfg(feature = "tui")]
                let live_session_count_hydration_enabled =
                    self.live_session_count_future.is_some();
                #[cfg(feature = "tui")]
                let summary_hydration = {
                    let future = &mut self.summary_hydration_future;
                    async move {
                        match future
                            .as_mut()
                            .expect("summary hydration branch requires a pending request")
                            .await
                        {
                            Ok(result) => WaitStep::SummaryHydration(Some(result)),
                            Err(error) => {
                                tracing::debug!(error = %error, "summary hydration task stopped");
                                WaitStep::SummaryHydration(None)
                            }
                        }
                    }
                };
                #[cfg(feature = "tui")]
                let context_hydration = {
                    let future = &mut self.context_hydration_future;
                    async move {
                        match future
                            .as_mut()
                            .expect("context hydration branch requires a pending request")
                            .await
                        {
                            Ok(result) => WaitStep::ContextHydration(Some(result)),
                            Err(error) => {
                                tracing::debug!(error = %error, "context hydration task stopped");
                                WaitStep::ContextHydration(None)
                            }
                        }
                    }
                };
                #[cfg(feature = "tui")]
                let live_status_hydration = {
                    let future = &mut self.live_status_hydration_future;
                    async move {
                        match future
                            .as_mut()
                            .expect("live status hydration branch requires a pending request")
                            .await
                        {
                            Ok(result) => WaitStep::LiveStatusHydration(Some(result)),
                            Err(error) => {
                                tracing::debug!(error = %error, "live status hydration task stopped");
                                WaitStep::LiveStatusHydration(None)
                            }
                        }
                    }
                };
                #[cfg(feature = "tui")]
                let live_session_count_hydration = {
                    let future = &mut self.live_session_count_future;
                    async move {
                        match future
                            .as_mut()
                            .expect("live count hydration branch requires a pending request")
                            .await
                        {
                            Ok(result) => WaitStep::LiveSessionCountHydration(Some(result)),
                            Err(error) => {
                                tracing::debug!(error = %error, "live count hydration task stopped");
                                WaitStep::LiveSessionCountHydration(None)
                            }
                        }
                    }
                };
                #[cfg(not(feature = "tui"))]
                let summary_hydration_enabled = false;
                #[cfg(not(feature = "tui"))]
                let context_hydration_enabled = false;
                #[cfg(not(feature = "tui"))]
                let live_status_hydration_enabled = false;
                #[cfg(not(feature = "tui"))]
                let live_session_count_hydration_enabled = false;
                #[cfg(not(feature = "tui"))]
                let summary_hydration = std::future::pending::<WaitStep>();
                #[cfg(not(feature = "tui"))]
                let context_hydration = std::future::pending::<WaitStep>();
                #[cfg(not(feature = "tui"))]
                let live_status_hydration = std::future::pending::<WaitStep>();
                #[cfg(not(feature = "tui"))]
                let live_session_count_hydration = std::future::pending::<WaitStep>();
                let terminal_enabled = terminal_rx.is_some() && terminal.is_none();
                let approval_owner = self.approval_owner.clone();
                let approval_revision = self.approval_revision;
                let approval_active = self.surface.active_approval_id().is_some();
                let approval_open = approval_owner.is_some();
                let step = tokio::select! {
                    execution_result = &mut execution, if output.is_none() => {
                        WaitStep::Output(execution_result)
                    }
                    terminal_result = async {
                        match terminal_rx.as_mut() {
                            Some(receiver) => receiver.await,
                            None => std::future::pending().await,
                        }
                    }, if terminal_enabled => {
                        WaitStep::Terminal(terminal_result)
                    }
                    changed = self.config_rx.changed(), if config_watch_open => {
                        WaitStep::ConfigChanged(changed.is_ok())
                    }
                    event = self.events.next(), if event_stream_open => WaitStep::Event(event),
                    changed = Self::wait_approval_change(approval_owner, approval_revision) => WaitStep::ApprovalChanged(changed),
                    input = self.surface.next_input(), if approval_active => WaitStep::ApprovalInput(input),
                    _ = self.scope.cancellation().cancelled(), if approval_open => WaitStep::ApprovalShutdown,
                    _ = self.control.wait_latched(), if approval_open => WaitStep::ApprovalShutdown,
                    summary = summary_hydration, if summary_hydration_enabled => summary,
                    context = context_hydration, if context_hydration_enabled => context,
                    live_status = live_status_hydration, if live_status_hydration_enabled => live_status,
                    live_count = live_session_count_hydration, if live_session_count_hydration_enabled => live_count,
                    _ = tool_animation_tick => WaitStep::ToolAnimationTick,
                };
                match step {
                    WaitStep::ApprovalShutdown => {
                        if let Err(error) = self.disconnect_approvals().await {
                            service_error.get_or_insert(error);
                        }
                    }
                    WaitStep::ApprovalChanged(revision) => {
                        if let Err(error) = self.approval_changed(revision).await {
                            service_error.get_or_insert(error);
                        }
                    }
                    WaitStep::ApprovalInput(input) => {
                        if let Err(error) = self.handle_approval_wait_input(input).await {
                            service_error.get_or_insert(error);
                        }
                    }
                    WaitStep::Output(execution_result) => {
                        wait_for_terminal = match &execution_result {
                            Ok(result) => result.operation_id.is_some(),
                            Err(_) => terminal_operation_id.is_some(),
                        };
                        output = Some(execution_result);
                    }
                    WaitStep::Terminal(terminal_result) => match terminal_result {
                        Ok(event) => {
                            if let Some(operation_id) = terminal_operation_id.as_ref() {
                                if event.operation_id.as_str() != operation_id.as_str() {
                                    terminal_route_error = Some(CoreError::External {
                                        extension: "frontend_cli".to_string(),
                                        message: "reload terminal route returned a mismatched operation"
                                            .to_string(),
                                    });
                                    terminal_rx = None;
                                    continue;
                                }
                            }
                            terminal = Some(event);
                        }
                        Err(_) => {
                            terminal_route_error = Some(CoreError::External {
                                extension: "frontend_cli".to_string(),
                                message: "reload terminal route closed without a result".to_string(),
                            });
                            terminal_rx = None;
                        }
                    },
                    WaitStep::ConfigChanged(true) => {
                        let result = async {
                            self.apply_config()?;
                            self.refresh_completion_after_reload().await?;
                            self.apply_history_change().await?;
                            #[cfg(feature = "tui")]
                            self.configure_local_state().await?;
                            self.sync()
                        }
                        .await;
                        if let Err(error) = result {
                            if service_error.is_none() {
                                service_error = Some(error);
                            }
                            config_watch_open = false;
                            self.config_watch_open = false;
                        }
                    }
                    WaitStep::ConfigChanged(false) => {
                        config_watch_open = false;
                        self.config_watch_open = false;
                    }
                    WaitStep::Event(Ok(Some(event))) => {
                        if let Err(error) = self.handle_private_wait_event(event).await {
                            if service_error.is_none() {
                                service_error = Some(error);
                            }
                            event_stream_open = false;
                        }
                    }
                    WaitStep::Event(Ok(None)) => event_stream_open = false,
                    WaitStep::Event(Err(error)) => {
                        if service_error.is_none() {
                            service_error = Some(error);
                        }
                        event_stream_open = false;
                    }
                    WaitStep::ToolAnimationTick => {
                        #[cfg(feature = "tui")]
                        if let Err(error) = self.tick_tool_animation() {
                            if service_error.is_none() {
                                service_error = Some(error);
                            }
                        }
                    }
                    #[cfg(feature = "tui")]
                    WaitStep::SummaryHydration(result) => {
                        self.summary_hydration_future = None;
                        let result = result.filter(|result| {
                            result.generation == self.summary_hydration_generation
                                && self.summary_hydration_key.as_ref() == Some(&result.key)
                        });
                        if let Some(result) = result {
                            self.accept_summary_hydration(result);
                            if let Err(error) = self.sync() {
                                if service_error.is_none() {
                                    service_error = Some(error);
                                }
                            }
                        }
                    }
                    #[cfg(feature = "tui")]
                    WaitStep::ContextHydration(result) => {
                        self.context_hydration_future = None;
                        let result = result.filter(|result| {
                            result.generation == self.context_hydration_generation
                                && self.context_hydration_key.as_ref() == Some(&result.key)
                        });
                        if let Some(result) = result {
                            self.accept_context_hydration(result);
                            if let Err(error) = self.sync() {
                                if service_error.is_none() {
                                    service_error = Some(error);
                                }
                            }
                        }
                    }
                    #[cfg(feature = "tui")]
                    WaitStep::LiveStatusHydration(result) => {
                        self.live_status_hydration_future = None;
                        let result = result.filter(|result| {
                            result.generation == self.live_status_hydration_generation
                                && self.live_status_hydration_key.as_ref() == Some(&result.key)
                        });
                        if let Some(result) = result {
                            self.accept_live_status_hydration(result);
                            if let Err(error) = self.sync() {
                                if service_error.is_none() {
                                    service_error = Some(error);
                                }
                            }
                        }
                    }
                    #[cfg(feature = "tui")]
                    WaitStep::LiveSessionCountHydration(result) => {
                        self.live_session_count_future = None;
                        if let Some(result) = result {
                            self.accept_live_session_count_hydration(result);
                            if let Err(error) = self.sync() {
                                if service_error.is_none() {
                                    service_error = Some(error);
                                }
                            }
                        }
                    }
                }
            }
            output.expect("private caller operation result was observed")
        };
        self.command_caller = caller;
        if let Some(error) = terminal_route_error {
            if terminal.is_none()
                && matches!(&output, Ok(result) if result.operation_id.is_some())
                && service_error.is_none()
            {
                service_error = Some(error);
            }
        }
        (output, service_error, terminal)
    }

    async fn dispatch_caller_command(
        &mut self,
        registry: Arc<CommandRegistry>,
        prepared: PreparedCommand,
        command_name: String,
        confirmation: CommandConfirmation,
        ingress_confirm_generation: Option<u64>,
    ) -> CoreResult<LineOutcome> {
        let reload_action = prepared.terminal() == CommandTerminal::Reload;
        if self.control.is_latched() {
            if !reload_action {
                self.discard_pending_confirmation();
            }
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        }
        let mut reload_reservation = None;
        let (operation_id, operation, reload_terminal) = if reload_action {
            if self.scope.service::<dyn OperationReloader>().is_none() {
                self.write_private_command_message("configuration reload is unavailable")
                    .await?;
                return Ok(LineOutcome::Continue);
            }
            let operation_id = self.issue_operation_id()?;
            let Some((terminal_rx, reload_observer, reservation)) =
                self.reserve_reload_terminal()
            else {
                self.write_private_command_message("configuration reload is unavailable")
                    .await?;
                return Ok(LineOutcome::Continue);
            };
            reload_reservation = Some(reservation);
            let operation = OperationContext::with_reload_terminal_observer(
                operation_id.clone(),
                reload_observer,
            )
            .with_source(self.operation_source);
            (
                Some(operation_id.clone()),
                Some(operation),
                Some((terminal_rx, operation_id)),
            )
        } else {
            (None, None, None)
        };
        let Some(permit) = self.control.try_admit() else {
            if !reload_action {
                self.discard_pending_confirmation();
            }
            drop(reload_reservation);
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        };
        if let Some(operation_id) = operation_id.as_ref() {
            self.active_operations.insert(operation_id.clone());
        }
        let history_failure_generation = self.history_failure_generation;
        let context = CommandContext {
            session_id: lock(&self.state).focused.clone(),
            ..CommandContext::default()
        };
        let (result, service_error, terminal) = self
            .await_private_caller(
                registry,
                prepared,
                operation,
                context,
                reload_terminal,
            )
            .await;
        self.drain_operation_boundary().await?;
        let admitted = match &result {
            Ok(result) => result.operation_id.is_some() || (reload_action && terminal.is_some()),
            Err(_) => reload_action && terminal.is_some(),
        };
        let reload_result = if reload_action && admitted {
            self.apply_reload_terminal_history(history_failure_generation)
                .await
        } else {
            Ok(())
        };
        if let Some(operation_id) = operation_id.as_ref() {
            self.active_operations.remove(operation_id);
        }
        reload_result?;
        let (output, admitted, command_error) = match result {
            Ok(result) => (result.output, result.operation_id.is_some(), None),
            Err(error) => (
                CommandOutput::presented(Presentation::message(error.to_string()), true),
                reload_action && terminal.is_some(),
                Some(error),
            ),
        };
        let mut delivered = false;
        if !admitted && (!output.content.is_empty() || output.presentation.is_some()) {
            if let Err(error) = self
                .write_local_message(LocalMessage::PrivateCommand(output))
                .await
            {
                self.discard_pending_confirmation();
                return Err(error);
            }
            delivered = true;
        }
        let pending_preview = delivered
            && service_error.is_none()
            && command_error.is_none()
            && confirmation == CommandConfirmation::Preview
            && self.command_caller.has_confirmation();
        if pending_preview {
            if let Some(generation) = self.next_confirmation_generation {
                self.next_confirmation_generation = generation.checked_add(1);
                self.pending_confirmation = Some(ArmedCommandConfirmation {
                    command_name,
                    generation,
                });
                self.surface.set_input_preview_generation(Some(generation));
            } else {
                self.discard_pending_confirmation();
            }
        } else if let Some(generation) = ingress_confirm_generation {
            if !self.command_caller.has_confirmation() {
                self.clear_consumed_ingress_confirmation(generation);
            }
        } else if !reload_action {
            self.discard_pending_confirmation();
        }
        self.finish_command().await?;
        drop(permit);
        drop(reload_reservation);
        if let Some(error) = service_error.or(command_error.filter(|_| !admitted)) {
            return Err(error);
        }
        Ok(LineOutcome::Continue)
    }

    async fn dispatch_prepared_command(
        &mut self,
        prepared: PreparedCommand,
        name: String,
        registry: Arc<CommandRegistry>,
        help_syntax: Option<CommandSyntax>,
        confirmation: CommandConfirmation,
        ingress_confirm_generation: Option<u64>,
    ) -> CoreResult<LineOutcome> {
        let feedback = prepared.feedback();
        let kind = prepared.kind();
        if matches!(
            registry.get(&name),
            Some(rcode_protocol::RegisteredCommand::Caller(_))
        ) {
            return self
                .dispatch_caller_command(
                    registry,
                    prepared,
                    name,
                    confirmation,
                    ingress_confirm_generation,
                )
                .await;
        }
        let reload_action =
            prepared.terminal() == rcode_protocol::CommandTerminal::Reload;
        let (terminal_rx, reload_observer) = if reload_action {
            let (sender, receiver) = oneshot::channel();
            let observer: Arc<dyn ReloadTerminalObserver> =
                Arc::new(ReloadTerminalSlot(Mutex::new(Some(sender))));
            (Some(receiver), Some(observer))
        } else {
            (None, None)
        };
        let operation_id = if kind == CommandKind::Action {
            Some(self.issue_operation_id()?)
        } else {
            None
        };
        let operation = match (operation_id.as_ref(), reload_observer) {
            (Some(operation_id), Some(observer)) => Some(
                OperationContext::with_reload_terminal_observer(operation_id.clone(), observer)
                    .with_source(self.operation_source),
            ),
            (Some(operation_id), None) => Some(
                OperationContext::new(operation_id.clone()).with_source(self.operation_source),
            ),
            (None, _) => None,
        };
        let Some(permit) = self.control.try_admit() else {
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        };
        let operation_message_feedback =
            kind == CommandKind::Action && feedback == CommandFeedback::OperationMessage;
        let history_failure_generation = self.history_failure_generation;
        if let Some(operation_id) = operation_id.as_ref() {
            self.active_operations.insert(operation_id.clone());
            if name == "/new" {
                self.pending_focus_operation = Some(operation_id.clone());
            }
        }

        let context = CommandContext {
            session_id: lock(&self.state).focused.clone(),
            ..CommandContext::default()
        };
        let scope = self.scope.clone();
        let execution = registry.execute(&scope, operation, &context, prepared);
        let execution_result = if reload_action {
            let operation_id = operation_id
                .as_ref()
                .expect("reload action has an operation identity");
            match self
                .await_reload_with_events(
                    execution,
                    terminal_rx.expect("reload action reserved its terminal route"),
                    operation_id,
                )
                .await
            {
                Ok((result, _terminal)) => {
                    self.apply_reload_terminal_history(history_failure_generation)
                        .await
                        .map(|()| result)
                }
                Err(error) => Err(error),
            }
        } else {
            self.await_with_events(execution).await
        };
        if let Some(operation_id) = operation_id.as_ref() {
            self.active_operations.remove(operation_id);
            if self.pending_focus_operation.as_ref() == Some(operation_id) {
                self.pending_focus_operation = None;
            }
        }
        drop(permit);
        let mut result = execution_result?;
        let mut intercepted_new_trust = false;
        if name == "/new" {
            if let Ok(output) = result.as_mut() {
                if let Some(text) = take_new_trust_presentation(output) {
                    intercepted_new_trust = true;
                    self.correlate_new_trust_summary(operation_id.as_ref(), &output.extra, text);
                }
            }
        }
        self.try_deliver_focused_creation_trust_summary().await?;
        if !operation_message_feedback && !intercepted_new_trust {
            match result {
                Ok(mut output) => {
                    let help_syntax = if name == "/help" && !output.is_error {
                        help_syntax.map(|syntax| {
                            output.content = syntax.text.clone();
                            syntax
                        })
                    } else {
                        None
                    };
                    if output.presentation.is_some() {
                        self.finish_stream().await?;
                        self.surface.write_presentation(None, &output).await?;
                    } else if output.is_error {
                        self.write_local_message(LocalMessage::ObservableNotice {
                            kind: OutputKind::Error,
                            session_id: None,
                            text: &output.content,
                            syntax: None,
                        })
                        .await?;
                    } else if let Some(syntax) = help_syntax.as_ref() {
                        self.notice_with_syntax(syntax).await?;
                    } else {
                        self.notice(&output.content).await?;
                    }
                }
                Err(error) => {
                    self.notice(&error.to_string()).await?;
                }
            }
        }
        self.finish_command().await?;
        Ok(LineOutcome::Continue)
    }
    async fn dispatch_session_command(
        &mut self,
        invocation: CommandInvocation,
        kind: CommandKind,
    ) -> CoreResult<LineOutcome> {
        match command_argument(&invocation, "action") {
            Some("ls") => {
                let all = command_argument(&invocation, "scope") == Some("all");
                self.list_sessions(all).await?;
            }
            Some("sw") => {
                debug_assert_eq!(kind, CommandKind::Action);
                let target = SessionId::new(
                    command_argument(&invocation, "session_id")
                        .expect("/session sw requires an exact session_id"),
                );
                let Some(permit) = self.control.try_admit() else {
                    self.finish_command().await?;
                    return Ok(LineOutcome::Continue);
                };
                let operation_id = self.issue_operation_id()?;
                self.active_operations.insert(operation_id.clone());
                let result = self
                    .switch_session(
                        target,
                        OperationContext::new(operation_id.clone())
                            .with_source(self.operation_source),
                    )
                    .await;
                self.active_operations.remove(&operation_id);
                drop(permit);
                result?;
                self.refresh_command_view()?;
            }
            Some("mv") => {
                debug_assert_eq!(kind, CommandKind::Action);
                return self.dispatch_session_move(&invocation).await;
            }
            Some("rm") if command_argument(&invocation, "confirm").is_none() => {
                self.write_session_message(
                    "warning: /session rm [<session_id>] confirm deletes session data; use /session rm confirm for the focused session",
                    false,
                )
                .await?;
            }
            Some("rm") => {
                debug_assert_eq!(kind, CommandKind::Action);
                let target = command_argument(&invocation, "session_id")
                    .map(SessionId::new)
                    .or_else(|| lock(&self.state).focused.clone());
                let Some(target) = target else {
                    self.write_session_message("no focused session to delete", true)
                        .await?;
                    return Ok(LineOutcome::Continue);
                };
                self.delete_session(target).await?;
            }
            _ => unreachable!("the /session grammar restricts supported actions"),
        }
        Ok(LineOutcome::Continue)
    }

    async fn write_session_message(&mut self, text: &str, is_error: bool) -> CoreResult<()> {
        self.write_local_message(LocalMessage::PrivateCommand(CommandOutput::presented(
            Presentation::message(text),
            is_error,
        )))
        .await?;
        self.finish_command().await
    }

    async fn delete_session(&mut self, target: SessionId) -> CoreResult<()> {
        if !self.is_known_session(&target) {
            if self.refresh_sessions(true, false).await.is_err()
                && !self.is_known_session(&target)
            {
                self.write_session_message("failed to refresh the session list", true)
                    .await?;
                return Ok(());
            }
        }
        if !self.is_known_session(&target) {
            self.write_session_message("unknown session (use /session ls all)", true)
                .await?;
            return Ok(());
        }
        let operation_id = self.issue_operation_id()?;
        let Some(permit) = self.control.try_admit() else {
            self.finish_command().await?;
            return Ok(());
        };
        let operation =
            OperationContext::new(operation_id.clone()).with_source(self.operation_source);
        self.active_operations.insert(operation_id.clone());
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            let message =
                "session deletion failed: session controller unavailable".to_string();
            self.complete_cli_operation_with_message(
                operation,
                "session.delete",
                operation_message_kinds::SESSION_DELETE,
                ActivityStatus::Failed,
                Some(target.clone()),
                message,
            )
            .await?;
            drop(permit);
            return self.finish_command().await;
        };
        let future = controller.delete_session_confirmed(operation, &target);
        let result = self.await_with_events(future).await;
        self.active_operations.remove(&operation_id);
        drop(permit);
        let _result = result?;
        self.finish_command().await
    }

    fn session_listing_presentation(
        state: &CliState,
        all: bool,
    ) -> Option<Presentation> {
        let mut groups = BTreeMap::<Option<PathBuf>, Vec<&SessionMeta>>::new();
        if all {
            for meta in &state.sessions {
                groups
                    .entry(meta.directory.clone())
                    .or_default()
                    .push(meta);
            }
        } else {
            let preferred = state.preferred_session_directory.as_ref()?;
            let sessions = state
                .sessions
                .iter()
                .filter(|meta| meta.directory.as_ref() == Some(preferred))
                .collect::<Vec<_>>();
            if !sessions.is_empty() {
                groups.insert(Some(preferred.clone()), sessions);
            }
        }
        if groups.is_empty() {
            return None;
        }

        let mut presentation = Presentation::popup("Sessions");
        for (directory, mut sessions) in groups {
            sessions.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
            presentation.template.push('\n');
            presentation.push_literal(&session_directory_label(directory.as_deref()));
            presentation.template.push(':');
            for meta in sessions {
                presentation.template.push('\n');
                presentation.push_literal(if state.focused.as_ref() == Some(&meta.session_id) {
                    "* "
                } else {
                    "  "
                });
                presentation.push_literal(&meta.session_id.0);
                if let Some(title) = meta.title.as_deref().filter(|title| !title.is_empty()) {
                    presentation.push_literal(" — ");
                    presentation.push_literal(title);
                }
            }
        }
        Some(presentation)
    }

    async fn list_sessions(&mut self, all: bool) -> CoreResult<()> {
        if self.refresh_sessions(true, false).await.is_err() {
            tracing::debug!("unable to refresh sessions for local listing");
        }
        let rendered = Self::session_listing_presentation(&lock(&self.state), all);
        let (presentation, is_error) = match rendered {
            Some(presentation) => (presentation, false),
            None if all => (Presentation::popup("no known sessions"), false),
            None => (
                Presentation::popup("no sessions in the preferred directory"),
                false,
            ),
        };
        self.write_local_message(LocalMessage::PrivateCommand(CommandOutput::presented(
            presentation, is_error,
        )))
        .await?;
        self.finish_command().await
    }

    async fn write_private_popup_message(
        &mut self,
        content: &str,
        is_error: bool,
    ) -> CoreResult<()> {
        self.write_local_message(LocalMessage::PrivateCommand(CommandOutput::presented(
            Presentation::popup(content.to_string()),
            is_error,
        )))
        .await
    }

    /// Queries the focused live session without changing focus or publishing child data
    /// (`CLI-API-06`, `PROTO-API-06`).
    async fn dispatch_subagent_command(
        &mut self,
        child_agent_id: Option<&str>,
    ) -> CoreResult<LineOutcome> {
        let Some(permit) = self.control.try_admit() else {
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        };

        #[cfg(feature = "tui")]
        if self.surface.supports_status_bar() {
            if self.current_subagent_focus().is_none() {
                drop(permit);
                self.write_private_popup_message("no focused live session", true)
                    .await?;
                self.finish_command().await?;
                return Ok(LineOutcome::Continue);
            }
            match child_agent_id {
                Some(child_agent_id) => {
                    if !self.open_subagent_inspector(AgentId(child_agent_id.to_string())) {
                        drop(permit);
                        self.write_private_popup_message("no focused live session", true)
                            .await?;
                        self.finish_command().await?;
                        return Ok(LineOutcome::Continue);
                    }
                }
                None => self.refresh_subagent_completions(),
            }
            drop(permit);
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        }

        let Some(focus) = self.current_subagent_focus() else {
            drop(permit);
            self.write_private_popup_message("no focused live session", true)
                .await?;
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        };
        let selected_child = child_agent_id.map(|child_agent_id| AgentId(child_agent_id.to_string()));
        let request = SubagentHydrationRequest {
            focus: focus.clone(),
            #[cfg(feature = "tui")]
            focus_generation: 0,
            #[cfg(feature = "tui")]
            selection_generation: 0,
            #[cfg(feature = "tui")]
            revision: 0,
            selected_child: selected_child.clone(),
        };
        let result = load_subagent_hydration(
            self.scope.service::<dyn SessionController>(),
            request,
        )
        .await;
        let (content, is_error) = if self.current_subagent_focus().as_ref() != Some(&focus) {
            ("focused session changed while loading child conversations".to_string(), true)
        } else {
            match selected_child {
                None => match result.list_status {
                    SubagentReadStatus::Available if result.children.is_empty() => {
                        ("no child conversations in the focused session".to_string(), false)
                    }
                    SubagentReadStatus::Available => (
                        result
                            .children
                            .iter()
                                .map(crate::display::plain_subagent_summary)
                                .collect::<Vec<_>>()
                                .join("\n"),
                        false,
                    ),
                    SubagentReadStatus::Unsupported => {
                        ("child inspection is not supported".to_string(), true)
                    }
                    SubagentReadStatus::Stale => {
                        ("focused session changed while listing child conversations".to_string(), true)
                    }
                    _ => ("unable to list child conversations".to_string(), true),
                },
                Some(_) => match (result.view_status, result.view.as_ref()) {
                    (Some(SubagentReadStatus::Available), Some(view)) => {
                        let state = lock(&self.state);
                        (
                            crate::display::plain_subagent_view(
                                view,
                                state.config.cli.show_thinking,
                                state.config.cli.show_tool_output,
                            ),
                            false,
                        )
                    }
                    (Some(SubagentReadStatus::Missing), _) => {
                        ("subagent not found in the focused session".to_string(), true)
                    }
                    (Some(SubagentReadStatus::Unsupported), _) => {
                        ("child inspection is not supported".to_string(), true)
                    }
                    (Some(SubagentReadStatus::Stale), _) => {
                        ("focused session changed while loading subagent".to_string(), true)
                    }
                    _ => ("unable to inspect subagent".to_string(), true),
                },
            }
        };
        drop(permit);
        self.write_private_popup_message(&content, is_error).await?;
        self.finish_command().await?;
        Ok(LineOutcome::Continue)
    }

    #[cfg(feature = "tui")]
    async fn open_tool_detail_overlay(&mut self, execution_id: &str) -> CoreResult<()> {
        if !self.surface.supports_status_bar() {
            return Ok(());
        }
        let Some(session_id) = lock(&self.state).focused.clone() else {
            self.surface.write_private("no focused session").await?;
            return Ok(());
        };
        let Some(permit) = self.control.try_admit() else {
            return Ok(());
        };
        let result = self.load_tool_detail(&session_id, execution_id).await;
        let still_focused = lock(&self.state).focused.as_ref() == Some(&session_id);
        drop(permit);
        if !still_focused {
            self.surface
                .write_private("focused session changed while loading tool presentation")
                .await?;
            return Ok(());
        }
        match result {
            Ok(Some(detail)) => {
                self.finish_stream().await?;
                self.surface.show_tool_detail(&detail).await?;
            }
            Ok(None) => {
                self.surface
                    .write_private("tool presentation is not available")
                    .await?;
            }
            Err(error) => {
                tracing::debug!(error = %error.diagnostic(), "tool presentation detail query failed");
                self.surface
                    .write_private("unable to inspect tool presentation")
                    .await?;
            }
        }
        Ok(())
    }

    /// Handles CLI-local `/tools` list and detail reads (`CLI-API-10`).
    async fn dispatch_tool_command(
        &mut self,
        execution_id: Option<&str>,
    ) -> CoreResult<LineOutcome> {
        let Some(permit) = self.control.try_admit() else {
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        };
        let Some(session_id) = lock(&self.state).focused.clone() else {
            drop(permit);
            self.write_private_popup_message("no focused session", true)
                .await?;
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        };
        match execution_id {
            None => {
                let result = self.load_tool_presentations(&session_id).await;
                let still_focused = lock(&self.state).focused.as_ref() == Some(&session_id);
                drop(permit);
                if !still_focused {
                    self.write_private_popup_message(
                        "focused session changed while loading tool presentations",
                        true,
                    )
                    .await?;
                } else {
                    match result {
                        Ok(Some(rows)) if rows.is_empty() => {
                            self.write_private_popup_message(
                                "no tool presentations in the focused session",
                                false,
                            )
                            .await?;
                        }
                        Ok(Some(rows)) => {
                            #[cfg(feature = "tui")]
                            if self.surface.supports_status_bar() {
                                self.tool_summaries = rows.clone();
                            }
                            self.finish_stream().await?;
                            self.surface.show_tool_list(&rows).await?;
                        }
                        Ok(None) => {
                            self.write_private_popup_message(
                                "tool inspection is not supported",
                                true,
                            )
                            .await?;
                        }
                        Err(error) => {
                            tracing::debug!(error = %error.diagnostic(), "tool presentation list query failed");
                            self.write_private_popup_message(
                                "unable to list tool presentations",
                                true,
                            )
                            .await?;
                        }
                    }
                }
            }
            Some(execution_id) => {
                let result = self.load_tool_detail(&session_id, execution_id).await;
                let still_focused = lock(&self.state).focused.as_ref() == Some(&session_id);
                drop(permit);
                if !still_focused {
                    self.write_private_popup_message(
                        "focused session changed while loading tool presentation",
                        true,
                    )
                    .await?;
                } else {
                    match result {
                        Ok(Some(detail)) => {
                            self.finish_stream().await?;
                            self.surface.show_tool_detail(&detail).await?;
                        }
                        Ok(None) => {
                            self.write_private_popup_message(
                                "tool presentation is not available",
                                true,
                            )
                            .await?;
                        }
                        Err(error) => {
                            tracing::debug!(error = %error.diagnostic(), "tool presentation detail query failed");
                            self.write_private_popup_message(
                                "unable to inspect tool presentation",
                                true,
                            )
                            .await?;
                        }
                    }
                }
            }
        }
        self.finish_command().await?;
        Ok(LineOutcome::Continue)
    }

    async fn dispatch_command(
        &mut self,
        invocation: CommandInvocation,
        kind: CommandKind,
    ) -> CoreResult<LineOutcome> {
        if invocation.command_name == "/attach" {
            let session_id = lock(&self.state).focused.clone();
            if let Some(session_id) = session_id.filter(|id| {
                !self.stored_only_sessions.contains(id) && self.is_known_session(id)
            }) {
                if invocation.options.iter().any(|option| option.name == "clear") {
                    lock(&self.staged_images).remove(&session_id);
                    self.notice("staged images cleared").await?;
                } else if let Some(path) = command_argument(&invocation, "path") {
                    if !has_attachment_capacity(&self.staged_images, &session_id) {
                        self.notice("attachment limit reached").await?;
                    } else {
                        match read_staged_image(path).await {
                            Ok(bytes) => {
                                let id = self.next_image_id;
                                self.next_image_id = self.next_image_id.checked_add(1)
                                    .expect("attachment identity exhausted");
                                lock(&self.staged_images).entry(session_id).or_default()
                                    .push((id, ImageInput::Bytes { mime_type: None, bytes }));
                                self.notice("image staged").await?;
                            }
                            Err(error) => {
                                self.notice(&format!("failed to read attachment: {error}")).await?;
                            }
                        }
                    }
                } else {
                    self.notice("usage: /attach <path> or /attach --clear").await?;
                }
            } else {
                self.notice("no focused live session").await?;
            }
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        }
        if invocation.command_name == "/retry" {
            debug_assert_eq!(kind, CommandKind::Action);
            return self.dispatch_retry_command().await;
        }
        if invocation.command_name == "/subagent" {
            return self
                .dispatch_subagent_command(command_argument(&invocation, "child_agent_id"))
                .await;
        }
        if invocation.command_name == "/tools" {
            return self
                .dispatch_tool_command(command_argument(&invocation, "execution_id"))
                .await;
        }
        if invocation.command_name == "/model" {
            match command_argument(&invocation, "action") {
                Some("ls") => return self.list_model_catalog(&invocation).await,
                Some("refresh") => return self.refresh_model_catalog_command(&invocation).await,
                _ => {}
            }
        }

        if invocation.command_name == "/workspace" {
            return self.dispatch_workspace_move(&invocation).await;
        }
        if invocation.command_name == "/session" {
            return self.dispatch_session_command(invocation, kind).await;
        }
        let name = invocation.command_name.as_str();
        let operation_id = if kind == CommandKind::Action {
            Some(self.issue_operation_id()?)
        } else {
            None
        };
        let operation = operation_id.as_ref().map(|operation_id| {
            OperationContext::new(operation_id.clone()).with_source(self.operation_source)
        });
        let Some(permit) = self.control.try_admit() else {
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        };
        if let Some(operation_id) = operation_id.as_ref() {
            self.active_operations.insert(operation_id.clone());
        }

        if name == "/exit" {
            self.complete_cli_operation(
                operation.expect("exit is classified as an action"),
                "cli.exit",
                ActivityStatus::Succeeded,
                None,
            )
            .await?;
            self.scope.request_shutdown();
            drop(permit);
            return Ok(LineOutcome::Exit);
        }

        let result = match name {
            #[cfg(feature = "tui")]
            "/thinking" => {
                let mode = command_argument(&invocation, "mode").map(str::to_string);
                let operation = operation.expect("/thinking is classified as an action");
                self.set_thinking(mode).await?;
                let session_id = lock(&self.state).focused.clone();
                self.complete_cli_operation(
                    operation,
                    "ui.thinking",
                    ActivityStatus::Succeeded,
                    session_id,
                )
                .await?;
                Ok(())
            }
            #[cfg(feature = "tui")]
            "/toolresult" => {
                let mode = command_argument(&invocation, "mode").map(str::to_string);
                let operation = operation.expect("/toolresult is classified as an action");
                self.set_tool_result_mode(mode).await?;
                let session_id = lock(&self.state).focused.clone();
                self.complete_cli_operation(
                    operation,
                    "ui.toolresult",
                    ActivityStatus::Succeeded,
                    session_id,
                )
                .await?;
                Ok(())
            }
            "/help" => {
                let help = crate::commands::surface_help_syntax(self.command_view.specs());
                self.notice_with_syntax(&help).await?;
                self.finish_command().await
            }
            "/new" => {
                let (title, directory, role) =
                    rcode_command_contract::new_session_arguments(&invocation);
                self.create_session(
                    title,
                    directory,
                    role,
                    operation.expect("/new is classified as an action"),
                )
                .await
            }
            "/model" => self.update_model(&invocation, operation).await,
            _ => {
                self.notice(&format!("unknown command: {name} (try /help)"))
                    .await?;
                self.finish_command().await
            }
        };
        if let Some(operation_id) = operation_id.as_ref() {
            self.active_operations.remove(operation_id);
            if self.pending_focus_operation.as_ref() == Some(operation_id) {
                self.pending_focus_operation = None;
            }
        }
        drop(permit);
        result?;
        Ok(LineOutcome::Continue)
    }


    async fn handle_lifecycle_event_during_command(
        &mut self,
        event: SequencedBusEvent,
    ) -> CoreResult<()> {
        #[cfg(feature = "tui")]
        let focus_may_change = matches!(
            &event.event,
            BusEvent::SessionCreated(_)
                | BusEvent::SessionClosed(_)
                | BusEvent::SessionDeleted(_)
        );
        let activity_completed =
            matches!(&event.event, BusEvent::ActivityCompleted(_));
        let wrote = self.handle_enveloped_event(event).await?;
        #[cfg(feature = "tui")]
        if focus_may_change {
            self.record_focus_change().await?;
        }
        if activity_completed {
            return Ok(());
        }
        if wrote
            && !self.focused_stream_open()
            && self.focused_is_idle()
            && self.pending_focus_operation.is_none()
        {
            self.show_prompt_when_owner_ready().await?;
        }
        self.try_deliver_focused_creation_trust_summary().await?;
        self.refresh_injection_view_if_needed().await?;
        self.sync()
    }

    /// Retries the focused live session through the controller without creating or attaching
    /// sessions, leaving the run loop responsive to input, events, streams, and cancellation
    /// (`CLI-API-03`).
    async fn dispatch_retry_command(&mut self) -> CoreResult<LineOutcome> {
        let Some(session_id) = lock(&self.state).focused.clone() else {
            self.write_private_retry_feedback(None, "no focused session")
                .await?;
            return Ok(LineOutcome::Continue);
        };
        if self.stored_only_sessions.contains(&session_id) || !self.is_known_session(&session_id) {
            self.write_private_retry_feedback(Some(session_id), "no focused live session")
                .await?;
            return Ok(LineOutcome::Continue);
        }
        if !self.focused_is_idle() {
            self.write_private_retry_feedback(
                Some(session_id),
                "a turn is already running; wait for it to finish",
            )
            .await?;
            return Ok(LineOutcome::Continue);
        }
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            self.write_private_retry_feedback(
                Some(session_id),
                "failed to retry turn: session controller unavailable",
            )
            .await?;
            return Ok(LineOutcome::Continue);
        };
        let live_scope = self
            .live_session_scopes
            .get(&session_id)
            .map(|live| live.scope_id);
        let event_floor = self.session_event_floor.get(&session_id).copied();
        let operation_id = self.issue_operation_id()?;
        let Some(permit) = self.control.try_admit() else {
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        };
        let operation_source = self.operation_source;
        let operation =
            OperationContext::new(operation_id.clone()).with_source(operation_source);
        let turn_id = new_turn_id();
        let cancel_notify = Arc::new(tokio::sync::Notify::new());
        self.active_operations.insert(operation_id.clone());
        self.unbound_turn_agents.remove(&session_id);
        {
            let mut state = lock(&self.state);
            state
                .active_turns
                .insert(session_id.clone(), turn_id.clone());
            state.retry_handoffs.insert(
                turn_id.clone(),
                RetryHandoff {
                    cancel_requested: false,
                    cancel_notify: Arc::clone(&cancel_notify),
                    permit: Some(permit),
                },
            );
        }
        self.retry_in_flight += 1;
        let task_state = Arc::clone(&self.state);
        let task_scope = self.scope.clone();
        let task_issuer = Arc::clone(&self.operation_issuer);
        let completion_tx = self.retry_completion_tx.clone();
        let task_session_id = session_id.clone();
        let task_turn_id = turn_id.clone();
        let task_operation_id = operation_id;
        tokio::spawn(async move {
            let result = run_retry_worker(
                task_scope,
                controller,
                task_issuer,
                operation_source,
                Arc::clone(&task_state),
                operation,
                task_session_id.clone(),
                task_turn_id.clone(),
                cancel_notify,
            )
            .await;
            let _ = completion_tx.send(RetryOutcome {
                session_id: task_session_id,
                turn_id: task_turn_id,
                operation_id: task_operation_id,
                live_scope,
                event_floor,
                result,
                is_retry: true,
                creation_trust_summary: None,
            });
        });
        self.finish_command().await?;
        Ok(LineOutcome::Continue)
    }

    /// Routes a `/retry` failure through the transient session notice path (`CLI-API-03`,
    /// `CLI-API-06`). Focused-only surfaces keep background failures silent.
    async fn write_retry_feedback(
        &mut self,
        session_id: Option<SessionId>,
        text: &str,
    ) -> CoreResult<()> {
        if let Some(session_id) = session_id.as_ref() {
            if !self.is_focused(session_id) && !self.surface.isolates_session_transcripts() {
                return Ok(());
            }
        }
        self.render_session_notice(
            SessionNoticeOrigin::TurnFailed,
            session_id,
            text.to_string(),
            false,
        )
        .await?;
        Ok(())
    }

    async fn write_private_retry_feedback(
        &mut self,
        session_id: Option<SessionId>,
        text: &str,
    ) -> CoreResult<()> {
        self.write_retry_feedback(session_id, text).await?;
        self.finish_command().await
    }

    /// Binds asynchronous retry feedback to the initiating live session incarnation, dropping
    /// deleted, closed, and recreated generations (`CLI-API-03`).
    fn retry_outcome_incarnation_is_current(
        &self,
        session_id: &SessionId,
        live_scope: Option<ScopeId>,
        event_floor: Option<u64>,
    ) -> bool {
        if self.deleted_sessions.contains_key(session_id)
            || self.stored_only_sessions.contains(session_id)
            || !self.is_known_session(session_id)
        {
            return false;
        }
        if let Some(live_scope) = live_scope {
            if self
                .live_session_scopes
                .get(session_id)
                .map(|live| live.scope_id)
                != Some(live_scope)
            {
                return false;
            }
        }
        self.session_event_floor.get(session_id).copied() == event_floor
    }

    async fn handle_retry_outcome(&mut self, outcome: RetryOutcome) -> CoreResult<()> {
        self.active_operations.remove(&outcome.operation_id);
        let handoff = {
            let mut state = lock(&self.state);
            state.retry_handoffs.remove(&outcome.turn_id)
        };
        drop(handoff);
        let error = match outcome.result {
            Ok(()) => {
                // The direct result settles after the controller's `end_job`, so it confirms
                // readiness when the terminal turn event could not reopen the prompt yet.
                if self.awaiting_owner_idle.remove(&outcome.session_id) {
                    self.sync()?;
                    if self.focused_is_idle() && !self.focused_stream_open() {
                        self.show_prompt().await?;
                    }
                }
                if !outcome.is_retry {
                    if let Some(summary) = outcome.creation_trust_summary.as_ref() {
                        if self.retry_outcome_incarnation_is_current(
                            &outcome.session_id,
                            outcome.live_scope,
                            outcome.event_floor,
                        ) {
                            let session_id = outcome.session_id.clone();
                            self.record_creation_trust_summary(
                                session_id,
                                workspace_trust_notice_text(summary),
                            );
                            self.try_deliver_focused_creation_trust_summary().await?;
                        }
                    }
                }
                return Ok(());
            }
            Err(error) => error,
        };
        let cleared = {
            let mut state = lock(&self.state);
            if state.active_turns.get(&outcome.session_id) == Some(&outcome.turn_id) {
                state.active_turns.remove(&outcome.session_id);
                true
            } else {
                false
            }
        };
        if cleared {
            self.unbound_turn_agents.remove(&outcome.session_id);
        }
        let message = match error {
            CoreError::Cancelled => "turn cancelled.".to_string(),
            error if outcome.is_retry => format!("failed to retry turn: {error}"),
            error => format!("failed to submit turn: {error}"),
        };
        if self.retry_outcome_incarnation_is_current(
            &outcome.session_id,
            outcome.live_scope,
            outcome.event_floor,
        ) {
            self.write_retry_feedback(Some(outcome.session_id.clone()), &message)
                .await?;
        }
        self.finish_command().await
    }

    async fn finish_command(&mut self) -> CoreResult<()> {
        self.sync()?;
        if self.focused_is_idle() {
            self.show_prompt_when_owner_ready().await?;
        }
        Ok(())
    }
    fn issue_operation_id(&self) -> CoreResult<OperationId> {
        self.operation_issuer.issue()
    }

    fn reserve_reload_terminal(
        &self,
    ) -> Option<(
        oneshot::Receiver<ReloadTerminalEvent>,
        Arc<dyn ReloadTerminalObserver>,
        ReloadTerminalReservation,
    )> {
        if self
            .reload_terminal_reservation
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return None;
        }
        let (sender, receiver) = oneshot::channel();
        let observer: Arc<dyn ReloadTerminalObserver> =
            Arc::new(ReloadTerminalSlot(Mutex::new(Some(sender))));
        Some((
            receiver,
            observer,
            ReloadTerminalReservation(Arc::clone(&self.reload_terminal_reservation)),
        ))
    }

    async fn publish_cli_completion(
        &mut self,
        operation: OperationContext,
        kind: &str,
        status: ActivityStatus,
        session_id: Option<SessionId>,
        message: Option<(&'static str, String)>,
    ) -> CoreResult<()> {
        let Some(permit) = operation.take_completion() else {
            return Ok(());
        };
        let (event, message) = match message {
            Some((message_kind, content)) => {
                let (message, event) = permit.into_message_and_event(
                    kind.to_string(),
                    status,
                    session_id,
                    message_kind,
                    content,
                );
                (event, Some(message))
            }
            None => (
                permit.into_event(kind.to_string(), status, session_id),
                None,
            ),
        };
        let completion = self
            .scope
            .event_bus()
            .publish(
                &topics::ACTIVITY_COMPLETED,
                &self.scope,
                FRONTEND_SOURCE,
                None,
                event,
            )
            .await;
        let message_result = if let Some(message) = message {
            message.publish(&self.scope).await
        } else {
            Ok(())
        };
        completion?;
        message_result?;
        Ok(())
    }
    async fn complete_cli_operation(
        &mut self,
        operation: OperationContext,
        kind: &str,
        status: ActivityStatus,
        session_id: Option<SessionId>,
    ) -> CoreResult<()> {
        self.complete_cli_operation_inner(operation, kind, status, session_id, None)
            .await
    }

    async fn complete_cli_operation_with_message(
        &mut self,
        operation: OperationContext,
        kind: &str,
        message_kind: &'static str,
        status: ActivityStatus,
        session_id: Option<SessionId>,
        content: String,
    ) -> CoreResult<()> {
        self.complete_cli_operation_inner(
            operation,
            kind,
            status,
            session_id,
            Some((message_kind, content)),
        )
            .await
    }

    async fn complete_cli_operation_inner(
        &mut self,
        operation: OperationContext,
        kind: &str,
        status: ActivityStatus,
        session_id: Option<SessionId>,
        message: Option<(&'static str, String)>,
    ) -> CoreResult<()> {
        let operation_id = operation.operation_id().clone();
        self.active_operations.insert(operation_id.clone());
        let published = self
            .publish_cli_completion(operation, kind, status, session_id, message)
            .await;
        if published.is_ok() {
            let drained = self.drain_operation_boundary().await;
            self.active_operations.remove(&operation_id);
            drained?;
        } else {
            self.active_operations.remove(&operation_id);
        }
        published
    }

    async fn drain_operation_boundary(&mut self) -> CoreResult<()> {
        loop {
            if let Some(event) = self.events.try_next_lifecycle().await? {
                self.handle_lifecycle_event_during_command(event).await?;
                continue;
            }
            if let Some(event) = self.events.try_next_injection_committed().await {
                self.handle_lifecycle_event_during_command(event).await?;
                continue;
            }
            if let Some(event) = self.events.try_next_activity_completed().await {
                self.handle_lifecycle_event_during_command(event).await?;
                continue;
            }
            break;
        }
        self.drain_operation_messages().await
    }

    async fn await_with_events<F, T>(&mut self, future: F) -> CoreResult<CoreResult<T>>
    where
        F: Future<Output = CoreResult<T>>,
    {
        tokio::pin!(future);
        let mut event_stream_open = true;
        let result = loop {
            #[cfg(feature = "tui")]
            let tool_animation_tick = {
                let deadline = self.tool_animation_deadline();
                async move {
                    if let Some(deadline) = deadline {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }
            };
            #[cfg(not(feature = "tui"))]
            let tool_animation_tick = std::future::pending::<()>();
            let approval_owner = self.approval_owner.clone();
            let approval_revision = self.approval_revision;
            let approval_active = self.surface.active_approval_id().is_some();
            let approval_open = approval_owner.is_some();
            tokio::select! {
                biased;
                result = &mut future => break result,
                _ = self.scope.cancellation().cancelled(), if approval_open => {
                    self.disconnect_approvals().await?;
                }
                _ = self.control.wait_latched(), if approval_open => {
                    self.disconnect_approvals().await?;
                }
                changed = Self::wait_approval_change(approval_owner, approval_revision) => {
                    self.approval_changed(changed).await?;
                }
                input = self.surface.next_input(), if approval_active => {
                    self.handle_approval_wait_input(input).await?;
                }
                _ = tool_animation_tick => {
                    #[cfg(feature = "tui")]
                    self.tick_tool_animation()?;
                    continue;
                }
                event = self.events.next(), if event_stream_open => {
                    if let Some(event) = event? {
                        self.handle_lifecycle_event_during_command(event).await?;
                    } else {
                        event_stream_open = false;
                    }
                }
            }
        };
        self.drain_operation_boundary().await?;
        Ok(result)
    }
    async fn await_reload_with_events<F, T>(
        &mut self,
        future: F,
        mut terminal_rx: oneshot::Receiver<ReloadTerminalEvent>,
        operation_id: &OperationId,
    ) -> CoreResult<(CoreResult<T>, ReloadTerminalEvent)>
    where
        F: Future<Output = CoreResult<T>>,
    {
        tokio::pin!(future);
        let mut result = None;
        let mut terminal = None;
        while result.is_none() || terminal.is_none() {
            #[cfg(feature = "tui")]
            let tool_animation_tick = {
                let deadline = self.tool_animation_deadline();
                async move {
                    if let Some(deadline) = deadline {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }
            };
            #[cfg(not(feature = "tui"))]
            let tool_animation_tick = std::future::pending::<()>();
            let approval_owner = self.approval_owner.clone();
            let approval_revision = self.approval_revision;
            let approval_active = self.surface.active_approval_id().is_some();
            let approval_open = approval_owner.is_some();
            tokio::select! {
                biased;
                _ = self.scope.cancellation().cancelled(), if approval_open => {
                    self.disconnect_approvals().await?;
                }
                _ = self.control.wait_latched(), if approval_open => {
                    self.disconnect_approvals().await?;
                }
                changed = Self::wait_approval_change(approval_owner, approval_revision) => {
                    self.approval_changed(changed).await?;
                }
                input = self.surface.next_input(), if approval_active => {
                    self.handle_approval_wait_input(input).await?;
                }
                operation_result = &mut future, if result.is_none() => {
                    result = Some(operation_result);
                }
                terminal_result = &mut terminal_rx, if terminal.is_none() => {
                    let event = terminal_result.map_err(|_| CoreError::External {
                        extension: "frontend_cli".to_string(),
                        message: "reload terminal route closed without a result".to_string(),
                    })?;
                    if event.operation_id.as_str() != operation_id.as_str() {
                        return Err(CoreError::External {
                            extension: "frontend_cli".to_string(),
                            message: "reload terminal route returned a mismatched operation".to_string(),
                        });
                    }
                    terminal = Some(event);
                }
                _ = tool_animation_tick => {
                    #[cfg(feature = "tui")]
                    self.tick_tool_animation()?;
                    continue;
                }
                event = self.events.next() => {
                    if let Some(event) = event? {
                        self.handle_lifecycle_event_during_command(event).await?;
                    }
                }
            }
        }
        self.drain_operation_boundary().await?;
        Ok((result.expect("reload operation result was observed"), terminal.expect("reload terminal was observed")))
    }

    async fn apply_reload_terminal_history(
        &mut self,
        history_failure_generation: u64,
    ) -> CoreResult<()> {
        self.apply_config()?;
        self.refresh_completion_after_reload().await?;
        let history_change_failure = self.apply_history_change_admitted().await;
        self.report_history_failure(history_change_failure).await?;
        if self.history_failure_generation != history_failure_generation {
            return Ok(());
        }
        let history_recovery_failure = self.retry_history_after_reload_admitted().await;
        self.report_history_failure(history_recovery_failure).await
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
        let operation_id = self.issue_operation_id()?;
        // `StopIngress` latches new submissions; a submission admitted before the latch holds
        // this permit until the publication future settles (`CLI-API-05`).
        let Some(permit) = self.control.try_admit() else {
            self.finish_command().await?;
            return Ok(());
        };
        self.active_operations.insert(operation_id.clone());
        let turn_id = new_turn_id();
        self.unbound_turn_agents.remove(&session_id);
        lock(&self.state)
            .active_turns
            .insert(session_id.clone(), turn_id.clone());
        let staged = lock(&self.staged_images).get(&session_id).cloned().unwrap_or_default();
        if !staged.is_empty() {
            let Some(controller) = self.scope.service::<dyn SessionController>() else {
                lock(&self.state).active_turns.remove(&session_id);
                self.active_operations.remove(&operation_id);
                drop(permit);
                self.notice("failed to submit turn: session controller unavailable").await?;
                return self.finish_command().await;
            };
            let observer = ImageAdmission {
                staged: Arc::clone(&self.staged_images),
                session_id: session_id.clone(),
                turn_id: turn_id.clone(),
                ids: staged.iter().map(|(id, _)| *id).collect(),
            };
            let images = staged.into_iter().map(|(_, image)| image).collect();
            let operation = OperationContext::new(operation_id.clone()).with_source(self.operation_source);
            let live_scope = self.live_session_scopes.get(&session_id).map(|live| live.scope_id);
            let event_floor = self.session_event_floor.get(&session_id).copied();
            self.retry_in_flight += 1;
            let completion = self.retry_completion_tx.clone();
            tokio::spawn(async move {
                let submitted = controller.submit_turn_and_wait(
                    operation, &session_id, turn_id.clone(), input, images,
                    FRONTEND_SOURCE.to_string(), Some(Arc::new(observer)),
                ).await;
                let (result, creation_trust_summary) = match submitted {
                    Ok(outcome) => (Ok(()), outcome.outcome.workspace_trust_summary),
                    Err(error) => (Err(error), None),
                };
                drop(permit);
                let _ = completion.send(RetryOutcome {
                    session_id, turn_id, operation_id, live_scope, event_floor, result, is_retry: false,
                    creation_trust_summary,
                });
            });
            return self.sync();
        }
        let payload = TurnSubmittedEvent {
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            input,
            images: Vec::new(),
            source_frontend: FRONTEND_SOURCE.to_string(),
            source: self.operation_source,
            operation_id: Some(operation_id.clone()),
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
            Ok(event_id) => {
                self.session_turn_submission_fences
                    .entry(session_id.clone())
                    .and_modify(|fence| *fence = (*fence).max(event_id))
                    .or_insert(event_id);
                self.sync()
            }
            Err(error) => {
                lock(&self.state).active_turns.remove(&session_id);
                self.active_operations.remove(&operation_id);
                self.notice(&format!("failed to submit turn: {error}"))
                    .await?;
                self.finish_command().await
            }
        }
    }

    async fn ensure_focused_session(&mut self) -> CoreResult<Option<SessionId>> {
        let focused = lock(&self.state).focused.clone();
        if let Some(session_id) = focused {
            self.seed_session_history(&session_id).await?;
            return Ok(Some(session_id));
        }
        let operation_id = self.issue_operation_id()?;
        let Some(permit) = self.control.try_admit() else {
            return Ok(None);
        };
        self.active_operations.insert(operation_id.clone());
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            self.complete_cli_operation_with_message(
                OperationContext::new(operation_id.clone())
                    .with_source(self.operation_source),
                "session.create",
                operation_message_kinds::SESSION_CREATE,
                ActivityStatus::Failed,
                None,
                "session creation failed: session controller unavailable".to_string(),
            )
            .await?;
            drop(permit);
            return Ok(None);
        };
        self.pending_focus_operation = Some(operation_id.clone());
        let future = controller.create_session(
            OperationContext::new(operation_id.clone()).with_source(self.operation_source),
            None,
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        );
        let result = self.await_with_events(future).await;
        self.active_operations.remove(&operation_id);
        if self.pending_focus_operation.as_ref() == Some(&operation_id) {
            self.pending_focus_operation = None;
        }
        drop(permit);
        if let Ok(created) = result? {
            let session_id = created.outcome.meta.session_id.clone();
            self.record_creation_trust_summary(
                session_id,
                workspace_trust_notice_text(&created.outcome.workspace_trust_summary),
            );
            self.try_deliver_focused_creation_trust_summary().await?;
        }
        Ok(lock(&self.state).focused.clone())
    }


    async fn create_session(
        &mut self,
        title: Option<String>,
        directory: Option<PathBuf>,
        role: Option<String>,
        operation: OperationContext,
    ) -> CoreResult<()> {
        let operation_id = operation.operation_id().clone();
        self.active_operations.insert(operation_id.clone());
        self.pending_focus_operation = Some(operation_id.clone());
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            self.complete_cli_operation_with_message(
                operation,
                "session.create",
                operation_message_kinds::SESSION_CREATE,
                ActivityStatus::Failed,
                None,
                "session creation failed: session controller unavailable".to_string(),
            )
            .await?;
            if self.pending_focus_operation.as_ref() == Some(&operation_id) {
                self.pending_focus_operation = None;
            }
            return self.finish_command().await;
        };
        let future = controller.create_session(
            operation,
            title,
            Vec::new(),
            BTreeMap::new(),
            directory,
            role,
        );
        let result = self.await_with_events(future).await;
        self.active_operations.remove(&operation_id);
        if self.pending_focus_operation.as_ref() == Some(&operation_id) {
            self.pending_focus_operation = None;
        }
        if let Ok(created) = result? {
            let session_id = created.outcome.meta.session_id.clone();
            self.record_creation_trust_summary(
                session_id,
                workspace_trust_notice_text(&created.outcome.workspace_trust_summary),
            );
            self.try_deliver_focused_creation_trust_summary().await?;
        }
        self.finish_command().await
    }


    async fn switch_session(
        &mut self,
        target: SessionId,
        operation: OperationContext,
    ) -> CoreResult<()> {
        let session_id = target.0.clone();
        let mut operation = Some(operation);
        let mut attach_failed = false;
        if !self.is_known_session(&target) {
            if let Err(error) = self.refresh_sessions(true, false).await {
                self.notice(&format!("failed to list sessions: {error}"))
                    .await?;
            }
        }
        let attach_required =
            self.stored_only_sessions.contains(&target) || !self.is_known_session(&target);
        if attach_required {
            if let Some(controller) = self.scope.service::<dyn SessionController>() {
                let operation = operation.take().expect("switch action retains its operation");
                let operation_id = operation.operation_id().clone();
                self.active_operations.insert(operation_id.clone());
                let future = controller.attach_session(operation, &target);
                let result = self.await_with_events(future).await?;
                self.active_operations.remove(&operation_id);
                if result.is_err() {
                    attach_failed = true;
                }
                self.refresh_sessions(false, false).await?;
            } else if self.is_known_session(&target) {
                attach_failed = true;
            }
        }
        let focus_attempted = self.is_known_session(&target)
            && !self.stored_only_sessions.contains(&target);
        let focused = if focus_attempted {
            self.focus_session_target(&target).await?
        } else {
            false
        };
        if let Some(operation) = operation {
            self.complete_cli_operation(
                operation,
                "session.focus",
                if focused {
                    ActivityStatus::Succeeded
                } else {
                    ActivityStatus::NoOp
                },
                Some(target.clone()),
            )
            .await?;
        }
        if focused {
            if self.set_preferred_session_directory(&target, false) {
                self.sync()?;
            }
            self.notice(&format!("focused session {session_id}")).await?;
        } else if attach_failed {
            self.notice(&format!("failed to focus session {session_id}"))
                .await?;
        } else if !focus_attempted {
            self.notice(&format!("unknown session: {session_id} (use /session ls)"))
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

    async fn list_model_catalog(
        &mut self,
        invocation: &CommandInvocation,
    ) -> CoreResult<LineOutcome> {
        let provider = command_argument(invocation, "provider");
        let all = command_argument(invocation, "all").is_some();
        let snapshot = self
            .scope
            .service::<rcode_protocol::ProviderRegistry>()
            .map_or_else(
                rcode_protocol::ModelCatalogSnapshot::default,
                |registry| registry.model_catalog_snapshot(),
            );
        let output = rcode_command_contract::model_catalog_output(&snapshot, provider, all);
        self.write_local_message(LocalMessage::PrivateCommand(output))
            .await?;
        self.finish_command().await?;
        Ok(LineOutcome::Continue)
    }

    async fn refresh_model_catalog_command(
        &mut self,
        invocation: &CommandInvocation,
    ) -> CoreResult<LineOutcome> {
        let provider_id = command_argument(invocation, "provider").map(str::to_string);
        let Some(registry) = self.scope.service::<rcode_protocol::ProviderRegistry>() else {
            self.write_local_message(LocalMessage::PrivateCommand(CommandOutput::presented(
                Presentation::message("model catalog is unavailable"),
                true,
            )))
            .await?;
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        };
        let current_snapshot = registry.model_catalog_snapshot();
        if provider_id.as_ref().is_some_and(|provider_id| {
            !current_snapshot
                .providers
                .iter()
                .any(|provider| provider.provider_id == *provider_id)
        }) {
            let output = rcode_command_contract::model_catalog_output(
                &current_snapshot,
                provider_id.as_deref(),
                false,
            );
            self.write_local_message(LocalMessage::PrivateCommand(output))
                .await?;
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        }

        let operation_id = self.issue_operation_id()?;
        let Some(permit) = self.control.try_admit() else {
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        };
        self.active_operations.insert(operation_id.clone());
        let operation =
            OperationContext::new(operation_id).with_source(self.operation_source);
        let scope = self.scope.clone();
        let refresh = registry.refresh_model_catalog(&scope, provider_id.as_deref());
        let refresh_result = self.await_with_events(refresh).await;
        let (status, summary, event_error) = match refresh_result {
            Ok(Ok(snapshot)) => {
                let (status, summary) = snapshot.refresh_summary();
                (status, summary, None)
            }
            Ok(Err(CoreError::Cancelled)) => (
                ActivityStatus::Cancelled,
                "Model catalog refresh cancelled.".to_string(),
                None,
            ),
            Ok(Err(_)) => (
                ActivityStatus::Failed,
                "Model catalog refresh failed.".to_string(),
                None,
            ),
            Err(error) => {
                let cancelled = matches!(&error, CoreError::Cancelled);
                (
                    if cancelled {
                        ActivityStatus::Cancelled
                    } else {
                        ActivityStatus::Failed
                    },
                    if cancelled {
                        "Model catalog refresh cancelled.".to_string()
                    } else {
                        "Model catalog refresh failed.".to_string()
                    },
                    Some(error),
                )
            }
        };
        self.complete_cli_operation_with_message(
            operation,
            "model.catalog.refresh",
            operation_message_kinds::MODEL_CATALOG_REFRESH,
            status,
            None,
            summary,
        )
        .await?;
        drop(permit);
        self.finish_command().await?;
        if let Some(error) = event_error {
            return Err(error);
        }
        Ok(LineOutcome::Continue)
    }

    // Spec: CLI-API-06
    async fn update_model(
        &mut self,
        invocation: &CommandInvocation,
        mut operation: Option<OperationContext>,
    ) -> CoreResult<()> {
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
            if let Some(operation) = operation.take() {
                self.complete_cli_operation_with_message(
                    operation,
                    "session.update_model",
                    operation_message_kinds::SESSION_MODEL_UPDATE,
                    ActivityStatus::NoOp,
                    None,
                    "session model update skipped: no session is focused".to_string(),
                )
                .await?;
            } else {
                self.notice("no session is focused").await?;
            }
            self.finish_command().await?;
            return Ok(());
        };

        let arguments = invocation.arguments.as_slice();
        if arguments.is_empty() {
            let model_usage = crate::commands::usage_for_input(
                "/model",
                self.command_view.specs(),
            )
            .expect("the effective command surface advertises /model");
            let usage_line = format!("usage: {model_usage}");
            let model_label = session
                .metadata
                .get(session_metadata_keys::MODEL)
                .map_or("(unset)", String::as_str);
            let fallbacks_label = match session.metadata.get(session_metadata_keys::MODEL_FALLBACKS)
            {
                None => "(unset)",
                Some(raw) if raw.is_empty() => "(empty)",
                Some(raw) => raw.as_str(),
            };
            let text = format!(
                "session {} model: {model_label}\nsession {} model_fallbacks: {fallbacks_label}\n{usage_line}",
                session.session_id.0, session.session_id.0
            );
            self.notice(&text).await?;
            self.finish_command().await?;
            return Ok(());
        }

        let mut patch = SessionModelPatch {
            primary: ModelFieldPatch::Preserve,
            fallbacks: ModelFieldPatch::Preserve,
        };
        match (arguments[0].name.as_str(), arguments[0].value.as_str()) {
            ("action", "reset") => {
                patch.primary = ModelFieldPatch::Clear;
                patch.fallbacks = ModelFieldPatch::Clear;
            }
            ("action", "fallbacks") => {
                let raw_fallbacks = command_argument(invocation, "fallback_specs")
                    .expect("the /model fallbacks grammar requires fallback_specs");
                patch.fallbacks = match raw_fallbacks {
                    "clear" => ModelFieldPatch::Set(Vec::new()),
                    "reset" => ModelFieldPatch::Clear,
                    _ => {
                        let fallback_specs = match resolve_cli_list(&session, raw_fallbacks) {
                            Ok(specs) => specs,
                            Err(error) => {
                                if let Some(operation) = operation.take() {
                                    let message =
                                        "session model update failed: invalid model specification"
                                            .to_string();
                                    self.complete_cli_operation_with_message(
                                        operation,
                                        "session.update_model",
                                        operation_message_kinds::SESSION_MODEL_UPDATE,
                                        ActivityStatus::Failed,
                                        Some(session.session_id.clone()),
                                        message,
                                    )
                                    .await?;
                                } else {
                                    self.notice(&format!("invalid model specification: {error}"))
                                        .await?;
                                }
                                self.finish_command().await?;
                                return Ok(());
                            }
                        };
                        ModelFieldPatch::Set(fallback_specs)
                    }
                };
            }
            ("model", primary_raw) => {
                let mut primary_candidates = match resolve_cli_selection(&session, primary_raw) {
                    Ok(specs) => specs,
                    Err(error) => {
                        if let Some(operation) = operation.take() {
                            let message =
                                "session model update failed: invalid model specification"
                                    .to_string();
                            self.complete_cli_operation_with_message(
                                operation,
                                "session.update_model",
                                operation_message_kinds::SESSION_MODEL_UPDATE,
                                ActivityStatus::Failed,
                                Some(session.session_id.clone()),
                                message,
                            )
                            .await?;
                        } else {
                            self.notice(&format!("invalid model specification: {error}"))
                                .await?;
                        }
                        self.finish_command().await?;
                        return Ok(());
                    }
                };
                let primary = primary_candidates.remove(0);
                let mut fallback_specs = primary_candidates;
                for raw_fallback in arguments.iter().skip(1).map(|argument| argument.value.as_str()) {
                    match resolve_cli_selection(&session, raw_fallback) {
                        Ok(specs) => {
                            for spec in specs {
                                if !primary_raw.starts_with('@') && !raw_fallback.starts_with('@')
                                    || (spec != primary && !fallback_specs.contains(&spec))
                                {
                                    fallback_specs.push(spec);
                                }
                            }
                        }
                        Err(error) => {
                            if let Some(operation) = operation.take() {
                                let message =
                                    "session model update failed: invalid model specification"
                                        .to_string();
                                self.complete_cli_operation_with_message(
                                    operation,
                                    "session.update_model",
                                    operation_message_kinds::SESSION_MODEL_UPDATE,
                                    ActivityStatus::Failed,
                                    Some(session.session_id.clone()),
                                    message,
                                )
                                .await?;
                            } else {
                                self.notice(&format!("invalid model specification: {error}"))
                                    .await?;
                            }
                            self.finish_command().await?;
                            return Ok(());
                        }
                    }
                }
                if primary_raw.starts_with('@')
                    || arguments.iter().skip(1).any(|argument| argument.value.starts_with('@'))
                {
                    let mut unique = Vec::new();
                    for spec in fallback_specs {
                        if spec != primary && !unique.contains(&spec) {
                            unique.push(spec);
                        }
                    }
                    fallback_specs = unique;
                }
                patch.primary = ModelFieldPatch::Set(primary);
                patch.fallbacks = if primary_raw.starts_with('@') && arguments.len() == 1 {
                    ModelFieldPatch::Prepend(fallback_specs)
                } else {
                    ModelFieldPatch::Set(fallback_specs)
                };
            }
            _ => unreachable!("the local /model grammar names all accepted argument forms"),
        };

        let Some(operation) = operation.take() else {
            self.notice("session model updates require an admitted action")
                .await?;
            self.finish_command().await?;
            return Ok(());
        };
        let Some(controller) = self.scope.service::<dyn SessionController>() else {
            let message =
                "session model update failed: session controller unavailable".to_string();
            self.complete_cli_operation_with_message(
                operation,
                "session.update_model",
                operation_message_kinds::SESSION_MODEL_UPDATE,
                ActivityStatus::Failed,
                Some(session.session_id.clone()),
                message,
            )
            .await?;
            return self.finish_command().await;
        };
        let future =
            controller.patch_session_model(operation, &session.session_id, patch);
        let _result = self.await_with_events(future).await?;
        self.finish_command().await
    }

    /// TUI-local `/thinking` preference; never mutates configuration (`CLI-API-06`,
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
            .unwrap_or_else(|| lock(&self.state).config.cli.show_thinking);
        let enabled = match argument.as_deref() {
            None => !current,
            Some("on") => true,
            Some("off") => false,
            Some(_) => {
                let thinking_usage = crate::commands::usage_for_input(
                    "/thinking",
                    self.command_view.specs(),
                )
                .expect("the TUI command surface advertises /thinking");
                self.notice(&format!("usage: {thinking_usage}")).await?;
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

    /// TUI-local `/toolresult` mode; never mutates configuration (`CLI-API-06`, `CLI-API-10`).
    #[cfg(feature = "tui")]
    async fn set_tool_result_mode(&mut self, argument: Option<String>) -> CoreResult<()> {
        // Apply an already committed effective version first: the temporary choice must be
        // logically newer than that commit even if its watch notification is still pending.
        self.apply_config()?;
        if !self.surface.supports_status_bar() {
            // `/toolresult` is a TUI-only local command, never a plain-mode command.
            self.notice("unknown command: /toolresult (try /help)").await?;
            self.finish_command().await?;
            return Ok(());
        }
        let current = self
            .tool_result_mode_override
            .unwrap_or_else(|| lock(&self.state).config.cli.tool_result_mode);
        let selected = match argument.as_deref() {
            None => current.next(),
            Some("hidden") => ToolResultMode::Hidden,
            Some("brief") => ToolResultMode::Brief,
            Some("full") => ToolResultMode::Full,
            Some(_) => {
                let usage = crate::commands::usage_for_input(
                    "/toolresult",
                    self.command_view.specs(),
                )
                .expect("the TUI command surface advertises /toolresult");
                self.notice(&format!("usage: {usage}")).await?;
                self.finish_command().await?;
                return Ok(());
            }
        };
        self.tool_result_mode_override = Some(selected);
        self.notice(&format!(
            "tool result display mode: {}",
            selected.as_str()
        ))
        .await?;
        self.finish_command().await
    }



    /// Activates an available survivor through the same attach and history path as `/session sw`.
    async fn focus_surviving_session(&mut self, excluded: &SessionId) -> CoreResult<()> {
        let candidates = {
            let state = lock(&self.state);
            state.sessions.iter().rev()
                .filter(|meta| &meta.session_id != excluded)
                .map(|meta| meta.session_id.clone())
                .collect::<Vec<_>>()
        };
        for session_id in &candidates {
            if Box::pin(self.try_focus_session_target(session_id))
                .await
                .is_ok()
            {
                return Ok(());
            }
        }
        self.commit_focus(None)?;
        self.sync_workspace_associations().await?;
        if !candidates.is_empty() {
            self.notice("unable to focus a remaining session").await?;
        }
        Ok(())
    }
}

fn command_argument<'invocation>(
    invocation: &'invocation CommandInvocation,
    name: &str,
) -> Option<&'invocation str> {
    invocation
        .arguments
        .iter()
        .find(|argument| argument.name == name)
        .map(|argument| argument.value.as_str())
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
            error = %error.diagnostic(),
            "failed to publish CLI output"
        );
    }
}


#[cfg(all(test, feature = "tui"))]
mod tool_animation_tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use std::time::Duration;
    use tokio::sync::Notify;

    const WAIT: Duration = Duration::from_secs(5);

    struct AnimationState {
        active: bool,
        ticks: usize,
    }

    struct AnimationSurface {
        state: Arc<Mutex<AnimationState>>,
        done: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl Surface for AnimationSurface {
        fn accepts_input_while_busy(&self) -> bool {
            true
        }

        fn tool_animation_active(&self) -> bool {
            lock(&self.state).active
        }

        fn tick_tool_animation(&mut self) -> CoreResult<()> {
            let mut state = lock(&self.state);
            state.ticks += 1;
            if state.ticks >= 2 {
                state.active = false;
            }
            drop(state);
            self.done.notify_one();
            Ok(())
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
    async fn tool_animation_ticks_only_while_active() {
        let scope = Scope::new_root(ConfigDocument::new());
        let animation = Arc::new(Mutex::new(AnimationState {
            active: true,
            ticks: 0,
        }));
        let done = Arc::new(Notify::new());
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope.clone(),
            Arc::new(Mutex::new(CliState::default())),
            Arc::new(DrainControl::new()),
            Box::new(AnimationSurface {
                state: Arc::clone(&animation),
                done: Arc::clone(&done),
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        let mut run = Box::pin(ui.run_loop());

        let driver = async {
            let started = tokio::time::Instant::now();
            let reached = tokio::time::timeout(WAIT, async {
                loop {
                    if lock(&animation).ticks >= 2 {
                        break;
                    }
                    done.notified().await;
                }
            })
            .await;
            assert!(reached.is_ok(), "tool animation stopped before two frames");
            assert!(
                started.elapsed() >= Duration::from_millis(150),
                "animation frames must not fire faster than the 100 ms cadence"
            );
            tokio::time::sleep(Duration::from_millis(220)).await;
            assert_eq!(
                lock(&animation).ticks,
                2,
                "inactive tool animation must not repaint on an idle timer"
            );
        };
        tokio::select! {
            result = run.as_mut() => {
                result.expect("run loop completes");
                panic!("run loop ended before tool animation stopped");
            }
            _ = driver => {}
        }
        scope.cancel();
        tokio::time::timeout(WAIT, run.as_mut())
            .await
            .expect("run loop exits after cancellation")
            .expect("run loop finishes cleanly");
    }
}

#[cfg(test)]
mod drain_tests {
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

    struct RefusingReloader {
        called: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl OperationReloader for RefusingReloader {
        async fn reload_operation(
            &self,
            _operation: OperationContext,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_core::ConfigReloadOutcome>> {
            self.called.store(true, Ordering::SeqCst);
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "reloader must not be called".to_string(),
            })
        }
    }

    struct ReloadCaller {
        spec: rcode_protocol::CommandSpec,
        called: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl rcode_protocol::CallerCommand for ReloadCaller {
        fn spec(&self) -> &rcode_protocol::CommandSpec {
            &self.spec
        }

        fn terminal(
            &self,
            invocation: &rcode_protocol::CommandInvocation,
        ) -> rcode_protocol::CommandTerminal {
            if invocation
                .arguments
                .iter()
                .any(|argument| argument.name == "action" && argument.value == "reload")
            {
                CommandTerminal::Reload
            } else {
                CommandTerminal::None
            }
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _caller: &mut rcode_protocol::CommandCaller,
            _operation: Option<OperationContext>,
            _context: &rcode_protocol::CommandContext,
            _invocation: &rcode_protocol::CommandInvocation,
        ) -> CoreResult<CallerCommandResult> {
            self.called.store(true, Ordering::SeqCst);
            Ok(CallerCommandResult {
                operation_id: None,
                output: CommandOutput::presented(Presentation::message("unexpected call"), true),
            })
        }
    }

    #[tokio::test]
    async fn reload_terminal_reservation_failure_rejects_dispatch_without_admission() {
        let scope = Scope::new_root(ConfigDocument::new());
        let caller_called = Arc::new(AtomicBool::new(false));
        let reloader_called = Arc::new(AtomicBool::new(false));
        let registry = Arc::new(CommandRegistry::new());
        registry
            .register_caller(Arc::new(ReloadCaller {
                spec: rcode_command_contract::config_command_spec(),
                called: Arc::clone(&caller_called),
            }))
            .expect("caller registers");
        scope
            .register_service::<CommandRegistry>(registry)
            .expect("command registry registers");
        scope
            .register_service::<dyn OperationReloader>(Arc::new(RefusingReloader {
                called: Arc::clone(&reloader_called),
            }))
            .expect("reloader registers");
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope.clone(),
            Arc::new(Mutex::new(CliState::default())),
            Arc::new(DrainControl::new()),
            Box::new(SilentSurface),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        ui.refresh_command_view().expect("command view refreshes");
        ui.reload_terminal_reservation
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let outcome = ui
            .handle_input(InputEvent::Line("/config reload".to_string()))
            .await
            .expect("reservation failure is contained");
        assert!(matches!(outcome, LineOutcome::Continue));
        assert!(!caller_called.load(Ordering::SeqCst));
        assert!(!reloader_called.load(Ordering::SeqCst));
        assert!(ui.active_operations.is_empty());
    }
}

#[cfg(test)]
mod transcript_isolation_tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{
        keys, AgentContextState, AgentId, ContextMode, DialogMessage, LiveSessionStatus,
        LlmResponseChunkEvent, SessionClosedEvent, SessionCreatedEvent, SubagentActivity,
        SubagentMessage, SubagentSummary, SubagentView, TokenUsage, ToolPresentationMode,
        ToolPresentationStatus, TurnCompletedEvent, TurnId,
    };

    #[derive(Default)]
    struct SurfaceLog {
        writes: Vec<(Option<SessionId>, OutputKind, String, bool)>,
        finished: Vec<Option<SessionId>>,
        finished_blocks: Vec<Option<SessionId>>,
        seeded: Vec<(SessionId, Vec<DialogMessage>)>,
        prompts: Vec<String>,
        #[cfg(feature = "tui")]
        subagent_candidates: Vec<Vec<SubagentSummary>>,
        #[cfg(feature = "tui")]
        subagent_views: Vec<SubagentView>,
        #[cfg(feature = "tui")]
        subagent_closes: usize,
        #[cfg(feature = "tui")]
        subagent_begins: Vec<AgentId>,
        #[cfg(feature = "tui")]
        echoes: Vec<String>,
        #[cfg(feature = "tui")]
        private_writes: Vec<String>,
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
    #[cfg(feature = "tui")]
    struct InspectorSurface {
        log: Arc<Mutex<SurfaceLog>>,
    }

    #[cfg(feature = "tui")]
    #[async_trait::async_trait]
    impl Surface for InspectorSurface {
        fn accepts_input_while_busy(&self) -> bool {
            true
        }

        fn supports_status_bar(&self) -> bool {
            true
        }
        fn echo_submitted(&mut self, input: &str) -> std::io::Result<()> {
            self.log
                .lock()
                .expect("surface log lock")
                .echoes
                .push(input.to_string());
            Ok(())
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

        fn set_subagents(&mut self, children: &[SubagentSummary]) {
            self.log
                .lock()
                .expect("surface log lock")
                .subagent_candidates
                .push(children.to_vec());
        }
        async fn write_private(&mut self, text: &str) -> CoreResult<()> {
            self.log
                .lock()
                .expect("surface log lock")
                .private_writes
                .push(text.to_string());
            Ok(())
        }


        fn show_subagent(&mut self, view: &SubagentView) {
            self.log
                .lock()
                .expect("surface log lock")
                .subagent_views
                .push(view.clone());
        }

        fn begin_subagent(&mut self, child_agent_id: &AgentId) {
            self.log
                .lock()
                .expect("surface log lock")
                .subagent_begins
                .push(child_agent_id.clone());
        }

        fn close_subagent(&mut self) {
            self.log.lock().expect("surface log lock").subagent_closes += 1;
        }
    }

    struct HistoryController {
        messages: Vec<DialogMessage>,
        loaded: Mutex<Vec<SessionId>>,
        live_scope: Mutex<Option<ScopeId>>,
        scope_after_list: Option<ScopeId>,
        subagents: Vec<SubagentSummary>,
        subagent_views: HashMap<AgentId, SubagentView>,
        tool_presentations: Option<Vec<ToolPresentation>>,
        #[cfg(feature = "tui")]
        subagent_sequences: Option<Mutex<VecDeque<Vec<SubagentSummary>>>>,
        #[cfg(feature = "tui")]
        subagent_list_gate: Option<Arc<tokio::sync::Semaphore>>,
        #[cfg(feature = "tui")]
        subagent_list_started: Option<Arc<tokio::sync::Notify>>,
    }

    #[async_trait::async_trait]
    impl SessionController for HistoryController {
        async fn create_session(
            &self,
            _operation: OperationContext,
            _title: Option<String>,
            _tags: Vec<String>,
            _metadata: BTreeMap<String, String>,
            _directory: Option<PathBuf>,
            _role: Option<String>,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::SessionCreateResult>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "create_session is not used by this test".to_string(),
            })
        }

        async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
            Ok(Vec::new())
        }

        async fn attach_session(
            &self,
            _operation: OperationContext,
            session_id: &SessionId,
        ) -> CoreResult<rcode_protocol::OperationResult<SessionMeta>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: format!("session is not stored: {}", session_id.0),
            })
        }

        async fn close_session(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _reason: String,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::SessionCloseOutcome>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "close_session is not used by this test".to_string(),
            })
        }

        async fn delete_session_confirmed(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::SessionDeleteOutcome>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "delete_session_confirmed is not used by this test".to_string(),
            })
        }

        async fn update_session_metadata(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _metadata: BTreeMap<String, Option<String>>,
        ) -> CoreResult<rcode_protocol::OperationResult<SessionMeta>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "update_session_metadata is not used by this test".to_string(),
            })
        }

        async fn patch_session_model(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _patch: SessionModelPatch,
        ) -> CoreResult<
            rcode_protocol::OperationResult<rcode_protocol::StoreModelPatchOutcome>,
        > {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "patch_session_model is not used by this test".to_string(),
            })
        }

        async fn cancel_turn(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _turn_id: Option<&TurnId>,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::TurnCancelOutcome>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "cancel_turn is not used by this test".to_string(),
            })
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
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::TurnSubmitResult>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "submit_turn_and_wait is not used by this test".to_string(),
            })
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
        async fn read_live_session_status(
            &self,
            _session_id: &SessionId,
            _include_background_busy: bool,
        ) -> CoreResult<Option<LiveSessionStatus>> {
            Ok(self.live_scope.lock().expect("live scope lock").map(|scope_id| {
                LiveSessionStatus {
                    scope_id,
                    title: None,
                    role: None,
                    created_at_ms: 1,
                    busy: false,
                    turn_active: false,
                    primary_model: None,
                    background_busy_count: None,
                }
            }))
        }

        async fn list_subagents(
            &self,
            _session_id: &SessionId,
        ) -> CoreResult<Option<Vec<SubagentSummary>>> {
            #[cfg(feature = "tui")]
            if let Some(started) = &self.subagent_list_started {
                started.notify_one();
            }
            #[cfg(feature = "tui")]
            if let Some(gate) = &self.subagent_list_gate {
                gate.acquire()
                    .await
                    .expect("subagent list gate remains open")
                    .forget();
            }
            if let Some(scope_id) = self.scope_after_list {
                *self.live_scope.lock().expect("live scope lock") = Some(scope_id);
            }
            #[cfg(feature = "tui")]
            if let Some(sequences) = &self.subagent_sequences {
                if let Some(next) = sequences
                    .lock()
                    .expect("subagent sequence lock")
                    .pop_front()
                {
                    return Ok(Some(next));
                }
            }
            Ok(Some(self.subagents.clone()))
        }

        async fn inspect_subagent(
            &self,
            _session_id: &SessionId,
            child_agent_id: &AgentId,
        ) -> CoreResult<Option<SubagentView>> {
            Ok(self.subagent_views.get(child_agent_id).cloned())
        }

        async fn list_tool_presentations(
            &self,
            session_id: &SessionId,
            cursor: Option<&str>,
            limit: usize,
        ) -> CoreResult<Option<rcode_protocol::ToolPresentationPage>> {
            let Some(presentations) = &self.tool_presentations else {
                return Ok(None);
            };
            let rows = presentations
                .iter()
                .filter(|presentation| {
                    presentation.is_root && &presentation.session_id == session_id
                })
                .cloned()
                .map(|mut presentation| {
                    presentation.content = None;
                    presentation
                })
                .collect::<Vec<_>>();
            Ok(Some(rcode_protocol::tool_presentation_page(
                &rows, cursor, limit,
            )?))
        }

        async fn view_tool_presentation(
            &self,
            session_id: &SessionId,
            execution_id: &str,
            offset: usize,
            limit: usize,
        ) -> CoreResult<Option<rcode_protocol::ToolPresentationDetail>> {
            let Some(presentation) = self.tool_presentations.as_ref().and_then(|presentations| {
                presentations.iter().find(|presentation| {
                    &presentation.session_id == session_id
                        && presentation.execution_id == execution_id
                })
            }) else {
                return Ok(None);
            };
            Ok(Some(rcode_protocol::tool_presentation_detail(
                presentation,
                offset,
                limit,
            )?))
        }
    }

    fn session_meta(id: &str) -> SessionMeta {
        SessionMeta {
            session_id: SessionId::new(id),
            title: Some(id.to_string()),
            created_at_ms: 1,
            tags: Vec::new(),
            directory: None,
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }

    fn tool_presentation(
        session_id: &SessionId,
        turn_id: &TurnId,
        execution_id: &str,
        is_root: bool,
        mode: ToolPresentationMode,
        status: ToolPresentationStatus,
        content: &str,
    ) -> ToolPresentation {
        ToolPresentation {
            session_id: session_id.clone(),
            agent_id: root_agent_id(session_id),
            turn_id: turn_id.clone(),
            execution_id: execution_id.to_string(),
            call_id: format!("call-{execution_id}"),
            name: "shell".to_string(),
            title: "Shell".to_string(),
            summary: String::new(),
            is_root,
            truncated: false,
            revision: 0,
            mode,
            status,
            references: Vec::new(),
            parent_execution_id: None,
            content: Some(content.to_string()),
            preview: None,
            result_segments: Vec::new(),
            result_header_suffix: None,
            target: None,
            hook_rewritten: false,
            consumed_report_execution_ids: Vec::new(),
            duration_ms: Some(1),
            turn_interval: None,
        }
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

    async fn deliver<T: Send + Sync + 'static>(
        ui: &mut Ui,
        scope: &Scope,
        topic: &rcode_core::EventTopic<T>,
        payload: T,
    ) -> bool {
        scope
            .event_bus()
            .publish(topic, scope, "frontend_cli_test", None, payload)
            .await
            .expect("event publishes");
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

    #[cfg(not(feature = "tui"))]
    #[tokio::test]
    async fn plain_child_terminals_stay_out_of_root_transcript_and_bound_repeated_scopes() {
        let scope = Scope::new_root(ConfigDocument::new());
        let state = Arc::new(Mutex::new(CliState::default()));
        let session_id = SessionId::new("reused-child-session");
        lock(&state).focused = Some(session_id.clone());
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope.clone(),
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(IsolatingSurface {
                log: Arc::clone(&log),
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        // Production ancestry: root -> session -> root agent -> turn -> iteration. Children fork
        // below the root turn, so their streams cannot enter the main transcript.
        let session_scope = scope.fork();
        let root_agent_scope = session_scope.fork();
        let root_agent = root_agent_id(&session_id);
        install_agent_context(&root_agent_scope, &session_id, &root_agent, None, 0);
        let root_turn_scope = root_agent_scope.fork();
        let root_iteration_scope = root_turn_scope.fork().fork();
        ui.live_session_scopes.insert(
            session_id.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let child_agent_id = AgentId::new("shared-child-agent");
        let turn_id = TurnId::new("reused-turn");

        assert!(
            deliver(
                &mut ui,
                &root_iteration_scope,
                &topics::LLM_RESPONSE_CHUNK,
                LlmResponseChunkEvent {
                    session_id: session_id.clone(),
                    agent_id: root_agent.clone(),
                    turn_id: turn_id.clone(),
                    llm_call_id: None,
                    delta: "root only".to_string(),
                },
            )
            .await
        );
        {
            let mut log = log.lock().expect("surface log lock");
            assert!(log
                .writes
                .iter()
                .any(|(_, _, content, _)| content == "root only"));
            log.writes.clear();
        }

        for index in 0..(MAX_CHILD_TERMINAL_CURSORS + 8) {
            let child_scope = root_turn_scope.fork();
            install_agent_context(
                &child_scope,
                &session_id,
                &child_agent_id,
                Some(root_agent.clone()),
                1,
            );
            let child_turn_scope = child_scope.fork();
            let answer_key = scoped_answer_key(
                &session_id,
                &child_agent_id,
                &turn_id,
                child_turn_scope.id(),
                Some(child_scope.id()),
                None,
                None,
            );
            let event_id = 10 + (index as u64) * 2;
            assert!(
                !deliver(
                    &mut ui,
                    &child_turn_scope,
                    &topics::LLM_RESPONSE_CHUNK,
                    LlmResponseChunkEvent {
                        session_id: session_id.clone(),
                        agent_id: child_agent_id.clone(),
                        turn_id: turn_id.clone(),
                        llm_call_id: None,
                        delta: "reply".to_string(),
                    },
                )
                .await
            );
            assert!(!ui.streamed_answers.contains(&answer_key));
            assert!(!ui.rendered_answers.contains(&answer_key));
            assert!(!ui.answer_output_handles.contains_key(&answer_key));

            ui.handle_event_in_scope(
                event_id + 2,
                BusEvent::SubagentCompleted(Arc::new(rcode_protocol::SubagentCompletedEvent {
                    session_id: session_id.clone(),
                    parent_agent_id: root_agent.clone(),
                    child_agent_id: child_agent_id.clone(),
                    status: rcode_protocol::TurnCompletionStatus::Completed,
                    output: "reply".to_string(),
                    total_usage: TokenUsage::default(),
                    operation_id: None,
                    turn_metrics: None,
                })),
                child_scope.id(),
                child_scope.lineage(),
            )
            .await
            .expect("child terminal is tracked");

            assert!(!ui.streamed_answers.contains(&answer_key));
            assert!(!ui.rendered_answers.contains(&answer_key));
            assert!(!ui.answer_output_handles.contains_key(&answer_key));
            assert!(ui.child_terminal_cursors.len() <= MAX_CHILD_TERMINAL_CURSORS);
            assert_eq!(
                ui.child_terminal_cursor_order.len(),
                ui.child_terminal_cursors.len()
            );
        }
        let child_scope = root_turn_scope.fork();
        install_agent_context(
            &child_scope,
            &session_id,
            &child_agent_id,
            Some(root_agent.clone()),
            1,
        );
        let child_turn_scope = child_scope.fork();
        let mut child_tool = tool_presentation(
            &session_id,
            &turn_id,
            "exec-child-tool",
            true,
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Running,
            "child tool body",
        );
        child_tool.agent_id = root_agent.clone();
        assert!(
            !deliver(
                &mut ui,
                &child_turn_scope,
                &topics::TOOL_PRESENTATION_STARTED,
                child_tool,
            )
            .await
        );
        assert!(!ui
            .tool_presentations
            .contains_key(&(session_id.clone(), "exec-child-tool".to_string())));
        let log = log.lock().expect("surface log lock");
        assert!(
            !log.writes.iter().any(|(_, _, content, _)| content.contains("reply")
                || content.contains("child tool body")),
            "child answer chunks and tool rows never enter the Plain transcript"
        );
    }

    #[tokio::test]
    async fn delayed_failed_completion_cannot_affect_recreated_session() {
        let scope = Scope::new_root(ConfigDocument::new());
        let closed_generation_scope = scope.fork();
        let current_generation_scope = scope.fork();
        let closed_agent_scope = closed_generation_scope.fork();
        let session_id = SessionId::new("closing-session");
        let root_agent = root_agent_id(&session_id);
        install_agent_context(&closed_agent_scope, &session_id, &root_agent, None, 0);
        let closed_turn_scope = closed_agent_scope.fork();
        let delayed_turn_scope = closed_generation_scope.fork();
        let state = Arc::new(Mutex::new(CliState::default()));
        let closed_turn_id = TurnId::new("closed-generation-turn");
        let current_turn_id = TurnId::new("current-generation-turn");
        lock(&state).focused = Some(session_id.clone());
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope,
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(IsolatingSurface {
                log: Arc::clone(&log),
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );

        deliver(
            &mut ui,
            &closed_generation_scope,
            &topics::SESSION_CREATED,
            SessionCreatedEvent {
                meta: session_meta("closing-session"),
                scope_id: closed_generation_scope.id(),
                operation_id: None,
            },
        )
        .await;
        assert_eq!(
            ui.live_session_scopes
                .get(&session_id)
                .map(|live| live.scope_id),
            Some(closed_generation_scope.id())
        );

        let presentation = tool_presentation(
            &session_id,
            &closed_turn_id,
            "exec-closed",
            true,
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Running,
            "old generation tool",
        );
        deliver(
            &mut ui,
            &closed_turn_scope,
            &topics::TOOL_PRESENTATION_STARTED,
            presentation.clone(),
        )
        .await;
        assert!(ui
            .tool_presentations
            .contains_key(&(session_id.clone(), "exec-closed".to_string())));
        {
            let mut state = lock(&state);
            state.busy.insert(session_id.clone());
            state
                .active_turns
                .insert(session_id.clone(), closed_turn_id.clone());
        }
        ui.open_streams.insert(Some(session_id.clone()));

        deliver(
            &mut ui,
            &closed_generation_scope,
            &topics::SESSION_CLOSED,
            SessionClosedEvent {
                session_id: session_id.clone(),
                reason: "test close".to_string(),
                operation_id: None,
            },
        )
        .await;
        assert!(!ui
            .tool_presentations
            .contains_key(&(session_id.clone(), "exec-closed".to_string())));
        {
            let state = lock(&state);
            assert!(!state.busy.contains(&session_id));
            assert!(!state.active_turns.contains_key(&session_id));
        }
        assert!(!ui.open_streams.contains(&Some(session_id.clone())));

        deliver(
            &mut ui,
            &current_generation_scope,
            &topics::SESSION_CREATED,
            SessionCreatedEvent {
                meta: session_meta("closing-session"),
                scope_id: current_generation_scope.id(),
                operation_id: None,
            },
        )
        .await;
        assert_eq!(
            ui.live_session_scopes
                .get(&session_id)
                .map(|live| live.scope_id),
            Some(current_generation_scope.id())
        );
        {
            let mut state = lock(&state);
            state.focused = Some(session_id.clone());
            state.busy.insert(session_id.clone());
            state
                .active_turns
                .insert(session_id.clone(), current_turn_id.clone());
        }
        ui.open_streams.insert(Some(session_id.clone()));
        {
            let mut log = log.lock().expect("surface log lock");
            log.writes.clear();
            log.finished.clear();
            log.finished_blocks.clear();
        }

        let mut stale_presentation = presentation;
        stale_presentation.revision = 1;
        stale_presentation.content = Some("late old generation tool".to_string());
        deliver(
            &mut ui,
            &closed_turn_scope,
            &topics::TOOL_PRESENTATION_UPDATED,
            stale_presentation,
        )
        .await;
        assert!(ui.tool_presentations.is_empty());

        ui.handle_event_in_scope(
            1,
            BusEvent::TurnCompleted(Arc::new(TurnCompletedEvent {
                session_id: session_id.clone(),
                agent_id: root_agent,
                turn_id: closed_turn_id,
                status: TurnCompletionStatus::Failed,
                final_content: None,
                error: Some("provider failure".to_string()),
                total_usage: TokenUsage::default(),
                turn_metrics: None,
                operation_id: None,
            })),
            delayed_turn_scope.id(),
            delayed_turn_scope.lineage(),
        )
        .await
        .expect("the delayed completion from the closed generation is handled");

        let state = lock(&state);
        assert!(state.busy.contains(&session_id));
        assert_eq!(
            state.active_turns.get(&session_id),
            Some(&current_turn_id)
        );
        drop(state);
        assert!(ui.open_streams.contains(&Some(session_id)));
        let log = lock(&log);
        assert!(log.writes.is_empty());
        assert!(log.finished.is_empty());
        assert!(log.finished_blocks.is_empty());
    }

    #[tokio::test]
    async fn admitted_failed_completion_cleans_up_stream_and_routes_error() {
        let scope = Scope::new_root(ConfigDocument::new());
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        let state = Arc::new(Mutex::new(CliState::default()));
        let session_id = SessionId::new("failed-session");
        let agent_id = AgentId::new("agent-1");
        let turn_id = TurnId::new("admitted-failure");
        lock(&state).focused = Some(session_id.clone());
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope.clone(),
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(IsolatingSurface {
                log: Arc::clone(&log),
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );

        ui.handle_event_in_scope(
            10,
            BusEvent::SessionCreated(Arc::new(SessionCreatedEvent {
                meta: session_meta("failed-session"),
                scope_id: session_scope.id(),
                operation_id: None,
            })),
            session_scope.id(),
            session_scope.lineage(),
        )
        .await
        .expect("the session generation is accepted");
        assert_eq!(
            ui.live_session_scopes
                .get(&session_id)
                .map(|live| (live.scope_id, live.generation_fence)),
            Some((session_scope.id(), 10))
        );
        assert_eq!(ui.session_event_floor.get(&session_id), Some(&10));
        assert!(lock(&state)
            .sessions
            .iter()
            .any(|meta| meta.session_id == session_id));
        {
            let mut state = lock(&state);
            state.busy.insert(session_id.clone());
            state.active_turns.insert(session_id.clone(), turn_id.clone());
        }
        assert!(
            ui.handle_event_in_scope(
                11,
                BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                    session_id: session_id.clone(),
                    agent_id: agent_id.clone(),
                    turn_id: turn_id.clone(),
                    llm_call_id: None,
                    delta: "partial response".to_string(),
                })),
                turn_scope.id(),
                turn_scope.lineage(),
            )
            .await
            .expect("the current turn opens its session stream")
        );
        assert!(ui.open_streams.contains(&Some(session_id.clone())));

        assert!(
            ui.handle_event_in_scope(
                12,
                BusEvent::TurnCompleted(Arc::new(TurnCompletedEvent {
                    session_id: session_id.clone(),
                    agent_id,
                    turn_id,
                    status: TurnCompletionStatus::Failed,
                    final_content: None,
                    error: Some("provider failure".to_string()),
                    total_usage: TokenUsage::default(),
                    turn_metrics: None,
                    operation_id: None,
                })),
                turn_scope.id(),
                turn_scope.lineage(),
            )
            .await
            .expect("the admitted failed completion is handled")
        );

        {
            let state = lock(&state);
            assert!(!state.busy.contains(&session_id));
            assert!(!state.active_turns.contains_key(&session_id));
        }
        assert!(!ui.open_streams.contains(&Some(session_id.clone())));
        let log = lock(&log);
        assert!(log.writes.iter().any(|(destination, kind, content, stream_chunk)| {
            destination.as_ref() == Some(&session_id)
                && *kind == OutputKind::Error
                && content == "turn failed: provider failure"
                && !*stream_chunk
        }));
        assert_eq!(log.finished, vec![Some(session_id.clone())]);
        assert_eq!(log.finished_blocks, vec![Some(session_id)]);
    }

    #[tokio::test]
    async fn error_notice_destinations_and_redirected_streams_follow_tui_transcripts() {
        let scope = Scope::new_root(ConfigDocument::new());
        let state = Arc::new(Mutex::new(CliState::default()));
        let original_focus = SessionId::new("focused-before");
        let later_focus = SessionId::new("focused-after");
        let redirected = SessionId::new("redirected");
        let origin = SessionId::new("origin");
        let agent_id = AgentId::new("agent-1");
        lock(&state).focused = Some(original_focus.clone());
        let hook_focus = original_focus.clone();
        let hook_redirect = redirected.clone();
        scope
            .hooks()
            .register(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, 0, move |_scope, payload| {
                let hook_focus = hook_focus.clone();
                let hook_redirect = hook_redirect.clone();
                Box::pin(async move {
                    if payload.content.ends_with("same transcript") {
                        if payload.content.starts_with("llm error: ") {
                            payload.session_id = None;
                        } else {
                            payload.session_id = Some(hook_focus);
                        }
                    } else if payload.content.ends_with("different focus") {
                        if payload.content.starts_with("llm error: ") {
                            payload.session_id = None;
                        } else {
                            payload.session_id = Some(hook_focus);
                        }
                    } else if payload.content.ends_with("redirected stream") {
                        payload.session_id = Some(hook_redirect);
                        payload.is_stream_chunk = payload.content.starts_with("llm error: ");
                    }
                    Ok(HookOutcome::Continue)
                })
            })
            .expect("output hook registers");
        let mut displayed = scope
            .event_bus()
            .subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, rcode_core::ScopeFilter::All)
            .expect("display topic subscribes");
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let mut ui = Ui::new(
            scope.clone(),
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(IsolatingSurface {
                log: Arc::clone(&log),
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );

        assert!(
            ui.render_error_notice(
                "llm error: same transcript".to_string(),
                true,
                ErrorNoticeCandidate {
                    session_id: &origin,
                    agent_id: &agent_id,
                    turn_id: &TurnId::new("same-transcript"),
                    event_id: 1,
                    raw_error: "same transcript",
                    source: ErrorNoticeSource::LlmError,
                },
            )
            .await
            .expect("first notice renders")
        );
        assert!(
            !ui.render_error_notice(
                "turn failed: same transcript".to_string(),
                true,
                ErrorNoticeCandidate {
                    session_id: &origin,
                    agent_id: &agent_id,
                    turn_id: &TurnId::new("same-transcript"),
                    event_id: 2,
                    raw_error: "same transcript",
                    source: ErrorNoticeSource::TurnCompleted,
                },
            )
            .await
            .expect("matching notice is suppressed")
        );

        lock(&state).focused = Some(later_focus);
        assert!(
            ui.render_error_notice(
                "llm error: different focus".to_string(),
                true,
                ErrorNoticeCandidate {
                    session_id: &origin,
                    agent_id: &agent_id,
                    turn_id: &TurnId::new("different-focus"),
                    event_id: 3,
                    raw_error: "different focus",
                    source: ErrorNoticeSource::LlmError,
                },
            )
            .await
            .expect("first focus-specific notice renders")
        );
        assert!(
            ui.render_error_notice(
                "turn failed: different focus".to_string(),
                true,
                ErrorNoticeCandidate {
                    session_id: &origin,
                    agent_id: &agent_id,
                    turn_id: &TurnId::new("different-focus"),
                    event_id: 4,
                    raw_error: "different focus",
                    source: ErrorNoticeSource::TurnCompleted,
                },
            )
            .await
            .expect("different focused transcript notice renders")
        );

        assert!(
            ui.render_error_notice(
                "llm error: redirected stream".to_string(),
                true,
                ErrorNoticeCandidate {
                    session_id: &origin,
                    agent_id: &agent_id,
                    turn_id: &TurnId::new("redirected-stream"),
                    event_id: 5,
                    raw_error: "redirected stream",
                    source: ErrorNoticeSource::LlmError,
                },
            )
            .await
            .expect("redirected stream renders")
        );
        assert!(
            ui.render_error_notice(
                "turn failed: redirected stream".to_string(),
                true,
                ErrorNoticeCandidate {
                    session_id: &origin,
                    agent_id: &agent_id,
                    turn_id: &TurnId::new("redirected-stream"),
                    event_id: 6,
                    raw_error: "redirected stream",
                    source: ErrorNoticeSource::TurnCompleted,
                },
            )
            .await
            .expect("matching redirected notice finishes the stream")
        );

        let mut display_contents = Vec::new();
        let mut display_destinations = Vec::new();
        for _ in 0..3 {
            let event = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                displayed.recv(),
            )
            .await
            .expect("actual writes publish display events")
            .expect("display stream stays open");
            display_contents.push(event.payload.content.clone());
            display_destinations.push(event.payload.session_id.clone());
        }
        assert_eq!(
            display_contents,
            [
                "llm error: same transcript",
                "llm error: different focus",
                "turn failed: different focus",
            ]
        );
        assert_eq!(display_destinations, [None, None, Some(original_focus)]);
        let log = lock(&log);
        assert_eq!(
            log.writes
                .iter()
                .map(|(_, _, content, _)| content.as_str())
                .collect::<Vec<_>>(),
            [
                "llm error: same transcript",
                "llm error: different focus",
                "turn failed: different focus",
                "llm error: redirected stream",
            ]
        );
        assert_eq!(log.writes[3].0, Some(redirected.clone()));
        assert!(log.writes[3].3);
        assert_eq!(log.finished, [Some(redirected)]);
        assert!(ui.open_streams.is_empty());
    }


    #[tokio::test]
    async fn stale_session_created_does_not_clear_delete_tombstone() {
        let scope = Scope::new_root(ConfigDocument::new());
        let state = Arc::new(Mutex::new(CliState::default()));
        let id = SessionId::new("deleted-session");
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope.clone(),
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(IsolatingSurface { log }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );

        assert!(!ui
            .handle_event_in_scope(
                5,
                BusEvent::SessionDeleted(Arc::new(rcode_protocol::SessionDeletedEvent {
                    session_id: id.clone(),
                    operation_id: None,
                })),
                scope.id(),
                scope.lineage(),
            )
            .await
            .expect("deletion event is accepted"));
        assert!(!ui
            .handle_event_in_scope(
                4,
                BusEvent::SessionCreated(Arc::new(SessionCreatedEvent {
                    meta: session_meta("deleted-session"),
                    scope_id: scope.id(),
                    operation_id: None,
                })),
                scope.id(),
                scope.lineage(),
            )
            .await
            .expect("stale creation is ignored"));
        assert_eq!(ui.deleted_sessions.get(&id), Some(&5));
        assert!(lock(&state).sessions.is_empty());
    }

    #[tokio::test]
    async fn bound_session_rejects_metadata_from_another_lineage() {
        let scope = Scope::new_root(ConfigDocument::new());
        let bound_scope = scope.fork();
        let other_scope = scope.fork();
        let state = Arc::new(Mutex::new(CliState::default()));
        let id = SessionId::new("bound-metadata-session");
        lock(&state).upsert_session_with_focus(session_meta("bound-metadata-session"), true);
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let mut ui = Ui::new(
            scope,
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(IsolatingSurface { log }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        ui.live_session_scopes
            .insert(id.clone(), LiveSessionScope::new(bound_scope.id(), 1));
        let mut metadata = session_meta("bound-metadata-session");
        metadata.title = Some("rejected update".to_string());

        assert!(
            !ui.handle_event_in_scope(
                2,
                BusEvent::SessionMetadataUpdated(metadata),
                other_scope.id(),
                other_scope.lineage(),
            )
            .await
            .expect("mismatched metadata is rejected")
        );
        assert_eq!(
            lock(&state).sessions[0].title.as_deref(),
            Some("bound-metadata-session")
        );
    }

    #[tokio::test]
    async fn unbound_session_accepts_only_its_exact_pending_completion() {
        let scope = Scope::new_root(ConfigDocument::new());
        let state = Arc::new(Mutex::new(CliState::default()));
        let session_id = SessionId::new("unbound-pending-session");
        let turn_id = TurnId::new("pending-turn");
        {
            let mut state = lock(&state);
            state.upsert_session_with_focus(session_meta("unbound-pending-session"), true);
            state.focused = Some(session_id.clone());
            state.busy.insert(session_id.clone());
            state.active_turns.insert(session_id.clone(), turn_id.clone());
        }
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let mut ui = Ui::new(
            scope,
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(IsolatingSurface { log }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        let completion = |turn_id: TurnId| {
            BusEvent::TurnCompleted(Arc::new(TurnCompletedEvent {
                session_id: session_id.clone(),
                agent_id: AgentId::new("agent-1"),
                turn_id,
                status: rcode_protocol::TurnCompletionStatus::Completed,
                final_content: None,
                error: None,
                total_usage: TokenUsage::default(),
                turn_metrics: None,
                operation_id: None,
            }))
        };

        assert!(
            !ui.handle_sequenced_event(
                1,
                completion(TurnId::new("stale-turn")),
            )
            .await
            .expect("stale completion is rejected")
        );
        {
            let state = lock(&state);
            assert!(state.busy.contains(&session_id));
            assert_eq!(state.active_turns.get(&session_id), Some(&turn_id));
        }
        assert!(
            ui.handle_sequenced_event(2, completion(turn_id.clone()))
                .await
                .expect("the exact pending completion is accepted")
        );
        let state = lock(&state);
        assert!(!state.busy.contains(&session_id));
        assert!(!state.active_turns.contains_key(&session_id));
    }

    #[tokio::test]
    async fn reused_session_id_discards_pre_creation_events() {
        let scope = Scope::new_root(ConfigDocument::new());
        let old_session_scope = scope.fork();
        let old_agent_scope = old_session_scope.fork();
        let old_turn_scope = old_agent_scope.fork();
        let new_session_scope = scope.fork();
        let new_agent_scope = new_session_scope.fork();
        let new_turn_scope = new_agent_scope.fork();
        let state = Arc::new(Mutex::new(CliState::default()));
        let id = SessionId::new("reused-session");
        let old_turn_id = TurnId::new("old-generation-turn");
        let new_turn_id = TurnId::new("new-generation-turn");
        {
            let mut state = lock(&state);
            let mut old_meta = session_meta("reused-session");
            old_meta.title = Some("old generation".to_string());
            state.upsert_session_with_focus(old_meta, false);
            state.busy.insert(id.clone());
            state.active_turns.insert(id.clone(), old_turn_id.clone());
        }
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope.clone(),
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(IsolatingSurface { log: Arc::clone(&log) }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );

        ui.open_streams.insert(Some(id.clone()));
        let deletion = || {
            BusEvent::SessionDeleted(Arc::new(rcode_protocol::SessionDeletedEvent {
                session_id: id.clone(),
                operation_id: None,
            }))
        };
        let created = |title: &str, scope_id: ScopeId| {
            let mut meta = session_meta("reused-session");
            meta.title = Some(title.to_string());
            BusEvent::SessionCreated(Arc::new(SessionCreatedEvent {
                meta,
                scope_id,
                operation_id: None,
            }))
        };
        let chunk = |agent: &str, turn_id: &TurnId, delta: &str| {
            BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                session_id: id.clone(),
                agent_id: AgentId::new(agent),
                turn_id: turn_id.clone(),
                llm_call_id: None,
                delta: delta.to_string(),
            }))
        };
        assert!(!ui
            .handle_event_in_scope(10, deletion(), scope.id(), scope.lineage())
            .await
            .expect("deletion is accepted"));
        assert_eq!(ui.deleted_sessions.get(&id), Some(&10));
        assert_eq!(ui.session_event_floor.get(&id), Some(&10));
        assert!(ui.live_session_scopes.get(&id).is_none());
        {
            let state = lock(&state);
            assert!(state.sessions.is_empty());
            assert!(!state.busy.contains(&id));
            assert!(!state.active_turns.contains_key(&id));
        }
        assert!(!ui.open_streams.contains(&Some(id.clone())));

        assert!(!ui
            .handle_event_in_scope(
                9,
                created("stale generation", old_session_scope.id()),
                old_session_scope.id(),
                old_session_scope.lineage(),
            )
            .await
            .expect("old creation is ignored"));
        assert_eq!(ui.deleted_sessions.get(&id), Some(&10));
        assert!(ui.live_session_scopes.get(&id).is_none());
        assert!(!ui
            .handle_event_in_scope(
                11,
                chunk("agent-old", &old_turn_id, "old output"),
                old_turn_scope.id(),
                old_turn_scope.lineage(),
            )
            .await
            .expect("deleted output is ignored"));
        assert!(!ui.open_streams.contains(&Some(id.clone())));

        ui.handle_event_in_scope(
            20,
            created("current generation", new_session_scope.id()),
            new_session_scope.id(),
            new_session_scope.lineage(),
        )
        .await
        .expect("new generation is created");
        assert_eq!(
            ui.live_session_scopes
                .get(&id)
                .map(|live| (live.scope_id, live.generation_fence)),
            Some((new_session_scope.id(), 20))
        );
        assert_eq!(ui.session_event_floor.get(&id), Some(&20));
        assert!(!ui.deleted_sessions.contains_key(&id));
        {
            let state = lock(&state);
            assert_eq!(
                state.sessions.iter().map(|meta| &meta.session_id).collect::<Vec<_>>(),
                vec![&id]
            );
            assert_eq!(
                state.sessions[0].title.as_deref(),
                Some("current generation")
            );
            assert!(!state.busy.contains(&id));
            assert!(!state.active_turns.contains_key(&id));
        }
        assert!(!ui.open_streams.contains(&Some(id.clone())));
        {
            let mut state = lock(&state);
            state.busy.insert(id.clone());
            state.active_turns.insert(id.clone(), new_turn_id.clone());
        }

        assert!(!ui
            .handle_event_in_scope(
                19,
                BusEvent::SessionClosed(Arc::new(SessionClosedEvent {
                    session_id: id.clone(),
                    reason: "old incarnation closed".to_string(),
                    operation_id: None,
                })),
                old_session_scope.id(),
                old_session_scope.lineage(),
            )
            .await
            .expect("old close is ignored"));
        assert_eq!(
            ui.live_session_scopes.get(&id).map(|live| live.scope_id),
            Some(new_session_scope.id())
        );
        {
            let state = lock(&state);
            assert!(state.busy.contains(&id));
            assert_eq!(state.active_turns.get(&id), Some(&new_turn_id));
            assert_eq!(
                state.sessions[0].title.as_deref(),
                Some("current generation")
            );
        }
        assert!(!ui
            .handle_event_in_scope(
                9,
                created("stale generation", old_session_scope.id()),
                old_session_scope.id(),
                old_session_scope.lineage(),
            )
            .await
            .expect("late old creation is ignored"));
        assert_eq!(
            ui.live_session_scopes.get(&id).map(|live| live.scope_id),
            Some(new_session_scope.id())
        );
        assert_eq!(ui.session_event_floor.get(&id), Some(&20));
        assert_eq!(
            lock(&state).sessions[0].title.as_deref(),
            Some("current generation")
        );
        assert!(!ui
            .handle_event_in_scope(
                18,
                chunk("agent-old", &old_turn_id, "late old output"),
                old_turn_scope.id(),
                old_turn_scope.lineage(),
            )
            .await
            .expect("old generation output is ignored"));
        assert!(!ui.open_streams.contains(&Some(id.clone())));

        ui.handle_event_in_scope(
            21,
            chunk("agent-new", &new_turn_id, "new generation output"),
            new_turn_scope.id(),
            new_turn_scope.lineage(),
        )
        .await
        .expect("new generation output renders");
        assert!(ui.open_streams.contains(&Some(id.clone())));

        let state = lock(&state);
        assert_eq!(
            state.sessions.iter().map(|meta| &meta.session_id).collect::<Vec<_>>(),
            vec![&id]
        );
        assert!(state.busy.contains(&id));
        assert_eq!(state.active_turns.get(&id), Some(&new_turn_id));
        drop(state);
        let log = lock(&log);
        assert!(log.writes.iter().any(
            |(destination, kind, content, stream_chunk)| {
                destination.as_ref() == Some(&id)
                    && *kind == OutputKind::Content
                    && content == "new generation output"
                    && *stream_chunk
            }
        ));
        assert!(!log
            .writes
            .iter()
            .any(|(_, _, content, _)| content.contains("old output")));
    }

    #[tokio::test]
    async fn tool_presentation_updates_merge_in_place_and_reject_stale_revisions() {
        let scope = Scope::new_root(ConfigDocument::new());
        let session = SessionId::new("tool-session");
        let turn = TurnId::new("tool-turn");
        let session_scope = scope.fork();
        let root_agent_scope = session_scope.fork();
        let root_agent = root_agent_id(&session);
        install_agent_context(&root_agent_scope, &session, &root_agent, None, 0);
        let turn_scope = root_agent_scope.fork();
        let iteration_scope = turn_scope.fork();
        let child_scope = iteration_scope.fork();
        let child_agent = AgentId::new("child-agent");
        install_agent_context(
            &child_scope,
            &session,
            &child_agent,
            Some(root_agent.clone()),
            1,
        );
        let child_iteration_scope = child_scope.fork();
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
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
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let presentation = |revision: u64,
                            status: ToolPresentationStatus,
                            content: &str,
                            is_root: bool,
                            agent_id: &AgentId,
                            execution_id: &str| {
            let mut presentation = tool_presentation(
                &session,
                &turn,
                execution_id,
                is_root,
                ToolPresentationMode::Inline,
                status,
                content,
            );
            presentation.agent_id = agent_id.clone();
            presentation.revision = revision;
            presentation
        };

        deliver(
            &mut ui,
            &iteration_scope,
            &topics::TOOL_PRESENTATION_STARTED,
            presentation(
                0,
                ToolPresentationStatus::Running,
                "started",
                true,
                &root_agent,
                "exec-reused",
            ),
        )
        .await;
        deliver(
            &mut ui,
            &iteration_scope,
            &topics::TOOL_PRESENTATION_UPDATED,
            presentation(
                1,
                ToolPresentationStatus::Succeeded,
                "final",
                true,
                &root_agent,
                "exec-reused",
            ),
        )
        .await;
        deliver(
            &mut ui,
            &iteration_scope,
            &topics::TOOL_PRESENTATION_UPDATED,
            presentation(
                0,
                ToolPresentationStatus::Running,
                "stale revision",
                true,
                &root_agent,
                "exec-reused",
            ),
        )
        .await;
        deliver(
            &mut ui,
            &iteration_scope,
            &topics::TOOL_PRESENTATION_UPDATED,
            presentation(
                1,
                ToolPresentationStatus::Succeeded,
                "duplicate",
                true,
                &root_agent,
                "exec-reused",
            ),
        )
        .await;
        deliver(
            &mut ui,
            &iteration_scope,
            &topics::TOOL_PRESENTATION_UPDATED,
            presentation(
                2,
                ToolPresentationStatus::Running,
                "late",
                true,
                &root_agent,
                "exec-reused",
            ),
        )
        .await;
        deliver(
            &mut ui,
            &iteration_scope,
            &topics::TOOL_PRESENTATION_UPDATED,
            presentation(
                0,
                ToolPresentationStatus::Running,
                "child presentation",
                false,
                &root_agent,
                "exec-child",
            ),
        )
        .await;
        ui.child_agents
            .entry(session.clone())
            .or_default()
            .insert(child_agent.clone());
        deliver(
            &mut ui,
            &child_iteration_scope,
            &topics::TOOL_PRESENTATION_UPDATED,
            presentation(
                0,
                ToolPresentationStatus::Running,
                "nested presentation",
                true,
                &child_agent,
                "exec-nested",
            ),
        )
        .await;

        assert_eq!(ui.tool_presentations.len(), 1);
        let stored = ui
            .tool_presentations
            .get(&(session.clone(), "exec-reused".to_string()))
            .expect("only the current root execution is retained");
        assert_eq!(stored.revision, 1);
        assert_eq!(stored.status, ToolPresentationStatus::Succeeded);
        assert_eq!(stored.content.as_deref(), Some("final"));
        let log = lock(&log);
        assert!(log
            .writes
            .iter()
            .any(|(_, _, content, _)| content.contains("[tool] shell") && content.contains("started")));
        assert!(log
            .writes
            .iter()
            .any(|(_, _, content, _)| content.contains("[tool] shell ok (1 ms)")));
        assert_eq!(
            log.writes
                .iter()
                .filter(|(_, _, content, _)| content.contains("[tool] shell"))
                .count(),
            2,
            "stale, duplicate, terminal, child and nested presentations never render"
        );
        assert!(!log.writes.iter().any(|(_, _, content, _)| {
            ["final", "stale revision", "duplicate", "late", "child presentation", "nested presentation"]
                .iter()
                .any(|marker| content.contains(marker))
        }));
    }

    #[tokio::test]
    async fn plain_tool_presentations_print_one_start_and_hide_failed_collapsible_body() {
        let scope = Scope::new_root(ConfigDocument::new());
        let session = SessionId::new("tool-session");
        let turn = TurnId::new("tool-turn");
        let session_scope = scope.fork();
        let root_agent_scope = session_scope.fork();
        let root_agent = root_agent_id(&session);
        install_agent_context(&root_agent_scope, &session, &root_agent, None, 0);
        let turn_scope = root_agent_scope.fork();
        let iteration_scope = turn_scope.fork();
        let state = Arc::new(Mutex::new(CliState::default()));
        {
            let mut state = lock(&state);
            state.focused = Some(session.clone());
            state.config.cli.show_tool_output = true;
        }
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
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );

        for revision in 0..3u64 {
            let mut presentation = tool_presentation(
                &session,
                &turn,
                "exec-stream",
                true,
                ToolPresentationMode::Inline,
                ToolPresentationStatus::Running,
                "streaming progress",
            );
            presentation.revision = revision;
            deliver(
                &mut ui,
                &iteration_scope,
                &topics::TOOL_PRESENTATION_UPDATED,
                presentation,
            )
            .await;
        }
        let mut completed = tool_presentation(
            &session,
            &turn,
            "exec-stream",
            true,
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Succeeded,
            "stream final",
        );
        completed.revision = 3;
        completed.summary = "stream summary".to_string();
        deliver(
            &mut ui,
            &iteration_scope,
            &topics::TOOL_PRESENTATION_COMPLETED,
            completed,
        )
        .await;

        let mut failed = tool_presentation(
            &session,
            &turn,
            "exec-failed",
            true,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Failed,
            "collapsible secret body",
        );
        failed.revision = 1;
        failed.summary = "permission denied".to_string();
        deliver(
            &mut ui,
            &iteration_scope,
            &topics::TOOL_PRESENTATION_COMPLETED,
            failed,
        )
        .await;

        assert_eq!(ui.tool_presentations.len(), 2);
        let log = lock(&log);
        let tool_writes = log
            .writes
            .iter()
            .filter(|(_, _, content, _)| content.contains("[tool] shell"))
            .map(|(_, _, content, _)| content.as_str())
            .collect::<Vec<_>>();
        assert_eq!(tool_writes.len(), 3, "{tool_writes:?}");
        assert_eq!(
            tool_writes
                .iter()
                .filter(|content| content.contains("started"))
                .count(),
            1,
            "repeated Plain running revisions print one start: {tool_writes:?}"
        );
        assert!(tool_writes
            .iter()
            .any(|content| content.contains("ok (1 ms)") && content.contains("stream summary")));
        assert!(tool_writes
            .iter()
            .any(|content| content.contains("error") && content.contains("permission denied")));
        for leaked in ["streaming progress", "stream final", "collapsible secret body"] {
            assert!(
                !log.writes
                    .iter()
                    .any(|(_, _, content, _)| content.contains(leaked)),
                "{leaked} leaked into plain tool output"
            );
        }
    }
    #[tokio::test]
    async fn failed_reference_captured_owner_terminal_without_start_renders_single_plain_summary() {
        let scope = Scope::new_root(ConfigDocument::new());
        let session = SessionId::new("failed-reference-session");
        let turn = TurnId::new("failed-reference-turn");
        let session_scope = scope.fork();
        let root_agent_scope = session_scope.fork();
        let root_agent = root_agent_id(&session);
        install_agent_context(&root_agent_scope, &session, &root_agent, None, 0);
        let turn_scope = root_agent_scope.fork();
        let iteration_scope = turn_scope.fork();
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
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
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let reason = "subagent is not registered";
        let mut failed = tool_presentation(
            &session,
            &turn,
            "exec-resume-failed",
            true,
            ToolPresentationMode::Reference,
            ToolPresentationStatus::Failed,
            reason,
        );
        failed.name = "resume_subagent".to_string();
        failed.title = "Resume subagent".to_string();
        failed.summary = reason.to_string();
        failed.content = None;
        failed.revision = 1;
        failed.duration_ms = Some(34);

        deliver(
            &mut ui,
            &iteration_scope,
            &topics::TOOL_PRESENTATION_COMPLETED,
            failed.clone(),
        )
        .await;

        let tool_writes = |log: &Arc<Mutex<SurfaceLog>>| {
            log.lock()
                .expect("surface log lock")
                .writes
                .iter()
                .filter(|(_, kind, content, _)| {
                    *kind == OutputKind::Error && content.contains("[tool] Resume subagent")
                })
                .map(|(_, _, content, _)| content.clone())
                .collect::<Vec<_>>()
        };
        let writes = tool_writes(&log);
        assert_eq!(writes.len(), 1, "{writes:?}");
        assert_eq!(
            writes[0],
            format!("[tool] Resume subagent · resume_subagent error · {reason}"),
            "failed terminal summary must render once even without a start"
        );
        assert_eq!(writes[0].matches(reason).count(), 1, "{}", writes[0]);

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
        assert_eq!(tool_writes(&log).len(), 1);
        assert_eq!(
            ui.tool_presentations
                .get(&(session, "exec-resume-failed".to_string()))
                .map(|presentation| presentation.status),
            Some(ToolPresentationStatus::Failed)
        );
    }

    #[tokio::test]
    async fn background_events_stay_scoped_and_focus_paths_seed_history() {
        let scope = Scope::new_root(ConfigDocument::new());
        let first_scope = scope.fork();
        let background_scope = scope.fork();
        let background_agent_scope = background_scope.fork();
        let background_turn_scope = background_agent_scope.fork();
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
            live_scope: Mutex::new(None),
            scope_after_list: None,
            subagents: Vec::new(),
            subagent_views: HashMap::new(),
            tool_presentations: None,
            #[cfg(feature = "tui")]
            subagent_sequences: None,
            #[cfg(feature = "tui")]
            subagent_list_gate: None,
            #[cfg(feature = "tui")]
            subagent_list_started: None,
        });
        let service: Arc<dyn SessionController> = controller.clone();
        scope
            .register_service::<dyn SessionController>(service)
            .expect("controller service registers");
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let scope_id = scope.id();
        let mut ui = Ui::new(
            scope.clone(),
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(IsolatingSurface { log: Arc::clone(&log) }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        ui.handle_event_in_scope(
            10,
            BusEvent::SessionCreated(Arc::new(SessionCreatedEvent {
                meta: session_meta("s-1"),
                scope_id: first_scope.id(),
                operation_id: None,
            })),
            first_scope.id(),
            first_scope.lineage(),
        )
        .await
        .expect("first session is bound");
        assert_eq!(
            ui.live_session_scopes
                .get(&first)
                .map(|live| (live.scope_id, live.generation_fence)),
            Some((first_scope.id(), 10))
        );
        ui.handle_event_in_scope(
            20,
            BusEvent::SessionCreated(Arc::new(SessionCreatedEvent {
                meta: session_meta("s-2"),
                scope_id: background_scope.id(),
                operation_id: None,
            })),
            background_scope.id(),
            background_scope.lineage(),
        )
        .await
        .expect("background session is bound");
        assert_eq!(
            ui.live_session_scopes
                .get(&background)
                .map(|live| (live.scope_id, live.generation_fence)),
            Some((background_scope.id(), 20))
        );
        let wrote = ui
            .handle_event(BusEvent::StatusBarUpdated {
                payload: Arc::new(rcode_protocol::StatusBarUpdatedEvent {
                    session_id: None,
                    key: None,
                }),
                scope_id,
            })
            .await
            .expect("status update handles");
        assert!(!wrote);
        assert!(log.lock().expect("surface log lock").writes.is_empty());

        let background_turn_id = TurnId::new("turn-1");
        let wrote = ui
            .handle_event_in_scope(
                21,
                BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                    session_id: background.clone(),
                    agent_id: AgentId::new("agent-0"),
                    turn_id: background_turn_id.clone(),
                    llm_call_id: None,
                    delta: "background chunk".to_string(),
                })),
                background_turn_scope.id(),
                background_turn_scope.lineage(),
            )
            .await
            .expect("background chunk handles");
        assert!(!wrote);
        assert!(ui.open_streams.contains(&Some(background.clone())));
        assert!(!ui.focused_stream_open());

        let wrote = ui
            .handle_event_in_scope(
                22,
                BusEvent::TurnCompleted(Arc::new(TurnCompletedEvent {
                    session_id: background.clone(),
                    agent_id: AgentId::new("agent-0"),
                    turn_id: background_turn_id.clone(),
                    status: TurnCompletionStatus::Completed,
                    final_content: Some("background chunk".to_string()),
                    error: None,
                    total_usage: TokenUsage::default(),
                    turn_metrics: None,
                    operation_id: None,
                })),
                background_turn_scope.id(),
                background_turn_scope.lineage(),
            )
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

        let operation =
            OperationContext::new(ui.issue_operation_id().expect("operation ID is available"));
        ui.switch_session(background.clone(), operation)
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
    }


    #[tokio::test]
    async fn plain_tools_command_lists_summaries_and_inspects_explicit_details() {
        let scope = Scope::new_root(ConfigDocument::new());
        let session_id = SessionId::new("tool-session");
        let turn_id = TurnId::new("tool-turn");
        let inline = tool_presentation(
            &session_id,
            &turn_id,
            "exec-inline",
            true,
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Succeeded,
            "inline detail body",
        );
        let mut reference = tool_presentation(
            &session_id,
            &turn_id,
            "exec-reference",
            true,
            ToolPresentationMode::Reference,
            ToolPresentationStatus::Succeeded,
            "bridge body stays private",
        );
        reference.references.push(rcode_protocol::ToolReference::Subagent {
            child_agent_id: AgentId::new("child-1"),
        });
        let controller = Arc::new(HistoryController {
            messages: Vec::new(),
            loaded: Mutex::new(Vec::new()),
            live_scope: Mutex::new(Some(scope.id())),
            scope_after_list: None,
            subagents: Vec::new(),
            subagent_views: HashMap::new(),
            tool_presentations: Some(vec![inline, reference]),
            #[cfg(feature = "tui")]
            subagent_sequences: None,
            #[cfg(feature = "tui")]
            subagent_list_gate: None,
            #[cfg(feature = "tui")]
            subagent_list_started: None,
        });
        let service: Arc<dyn SessionController> = controller;
        scope
            .register_service::<dyn SessionController>(service)
            .expect("controller service registers");
        let state = Arc::new(Mutex::new(CliState::default()));
        {
            let mut state = lock(&state);
            state.sessions.push(session_meta("tool-session"));
            state.focused = Some(session_id);
            state.config.cli.show_tool_output = false;
        }
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope,
            state,
            Arc::new(DrainControl::new()),
            Box::new(IsolatingSurface {
                log: Arc::clone(&log),
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );

        ui.handle_line("/tools")
            .await
            .expect("tool list command succeeds");
        ui.handle_line("/tools exec-inline")
            .await
            .expect("explicit inline detail succeeds");
        ui.handle_line("/tools exec-reference")
            .await
            .expect("explicit reference detail succeeds");

        let log = lock(&log);
        let notices = log
            .writes
            .iter()
            .filter(|(session, _, _, _)| session.is_none())
            .map(|(_, _, content, _)| content.as_str())
            .collect::<Vec<_>>();
        let list = notices
            .iter()
            .find(|content| content.contains("exec-inline") && content.contains("exec-reference"))
            .expect("list shows both root executions");
        assert!(list.contains("shell · succeeded · inline"));
        assert!(!list.contains("inline detail body"));
        assert!(!list.contains("bridge body stays private"));
        let inline_detail = notices
            .iter()
            .find(|content| content.contains("inline detail body"))
            .expect("explicit detail shows the full inline body despite hidden previews");
        assert!(inline_detail.contains("status: succeeded"));
        let reference_detail = notices
            .iter()
            .find(|content| content.contains("inspect with /subagent child-1"))
            .expect("reference detail offers the existing child inspector");
        assert!(!reference_detail.contains("bridge body stays private"));
    }

    fn subagent_summary() -> SubagentSummary {
        SubagentSummary {
            child_agent_id: AgentId::new("child-1"),
            parent_agent_id: AgentId::new("agent-parent"),
            title: Some("Review requested files".to_string()),
            role: Some("worker".to_string()),
            context_mode: ContextMode::ForkedSnapshot,
            created_at: None,
            resumed_at: None,
            running: false,
            task_summary: Some("inspect the requested files".to_string()),
            failed: None,
            retryable: None,
        }
    }

    fn subagent_view(summary: SubagentSummary) -> SubagentView {
        SubagentView {
            summary,
            messages: vec![SubagentMessage {
                role: rcode_protocol::Role::User,
                content: "inherited parent instruction".to_string(),
                tool_call_names: Vec::new(),
                thinking: None,
                presentation: None,
                anchor: None,
            }],
            live: vec![
                SubagentActivity::Error("provider rejected the request".to_string()),
                SubagentActivity::ToolStarted {
                    call_id: "call-1".to_string(),
                    name: "search".to_string(),
                    presentation: None,
                },
                SubagentActivity::ToolCompleted {
                    call_id: "call-1".to_string(),
                    name: "search".to_string(),
                    is_error: true,
                    content: "denied".to_string(),
                    truncated: false,
                    duration_ms: 4,
                    delegated: false,
                    presentation: None,
                },
            ],
            metrics: Vec::new(),
            truncated: false,
        }
    }

    #[tokio::test]
    async fn plain_subagent_commands_are_private_and_available_while_busy() {
        let scope = Scope::new_root(ConfigDocument::new());
        let session_id = SessionId::new("s-1");
        let summary = subagent_summary();
        let child_agent_id = summary.child_agent_id.clone();
        let controller = Arc::new(HistoryController {
            messages: Vec::new(),
            loaded: Mutex::new(Vec::new()),
            live_scope: Mutex::new(Some(scope.id())),
            scope_after_list: None,
            subagents: vec![summary.clone()],
            subagent_views: HashMap::from([(
                child_agent_id,
                subagent_view(summary),
            )]),
            tool_presentations: None,
            #[cfg(feature = "tui")]
            subagent_sequences: None,
            #[cfg(feature = "tui")]
            subagent_list_gate: None,
            #[cfg(feature = "tui")]
            subagent_list_started: None,
        });
        let service: Arc<dyn SessionController> = controller;
        scope
            .register_service::<dyn SessionController>(service)
            .expect("controller service registers");
        let state = Arc::new(Mutex::new(CliState::default()));
        {
            let mut state = lock(&state);
            state.sessions.push(session_meta("s-1"));
            state.focused = Some(session_id.clone());
            state.config.cli.show_tool_output = false;
            state.busy.insert(session_id.clone());
        }
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let scope_id = scope.id();
        let mut ui = Ui::new(
            scope,
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(IsolatingSurface { log: Arc::clone(&log) }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        ui.live_session_scopes
            .insert(session_id.clone(), LiveSessionScope::new(scope_id, 0));

        ui.handle_line("/subagent")
            .await
            .expect("Plain list command succeeds");
        ui.handle_line("/subagent child-1")
            .await
            .expect("Plain inspection succeeds while busy");

        let state = lock(&state);
        assert_eq!(state.focused.as_ref(), Some(&session_id));
        assert!(state.busy.contains(&session_id));
        assert_eq!(
            state
                .history
                .entries()
                .iter()
                .map(|entry| entry.as_ref())
                .collect::<Vec<_>>(),
            vec!["/subagent", "/subagent child-1"]
        );
        drop(state);
        let log = log.lock().expect("surface log lock");
        assert!(log.writes.iter().any(|(session, _, text, _)| {
            session.is_none() && text.contains("child-1")
        }));
        assert!(log.writes.iter().any(|(session, _, text, _)| {
            session.is_none()
                && text.contains("Review requested files · worker · not running · child-1")
        }));
        assert!(log.writes.iter().any(|(session, _, text, _)| {
            session.is_none() && text.contains("inherited parent instruction")
        }));
        assert!(log.writes.iter().any(|(session, _, text, _)| {
            session.is_none() && text.contains("Status: not running")
        }));
        assert!(log.writes.iter().any(|(session, _, text, _)| {
            session.is_none() && text.contains("llm error: provider rejected the request")
        }));
        assert!(!log.writes.iter().any(|(_, _, text, _)| {
            text.contains("[tool] search started")
        }));
        assert!(log.writes.iter().any(|(session, _, text, _)| {
            session.is_none() && text.contains("[tool] search error")
        }));
    }

    #[tokio::test]
    async fn subagent_hydration_discards_results_after_session_scope_changes() {
        let scope = Scope::new_root(ConfigDocument::new());
        let changed_scope = Scope::new_root(ConfigDocument::new()).id();
        let session_id = SessionId::new("s-1");
        let summary = subagent_summary();
        let controller = Arc::new(HistoryController {
            messages: Vec::new(),
            loaded: Mutex::new(Vec::new()),
            live_scope: Mutex::new(Some(scope.id())),
            scope_after_list: Some(changed_scope),
            subagents: vec![summary],
            subagent_views: HashMap::new(),
            tool_presentations: None,
            #[cfg(feature = "tui")]
            subagent_sequences: None,
            #[cfg(feature = "tui")]
            subagent_list_gate: None,
            #[cfg(feature = "tui")]
            subagent_list_started: None,
        });
        let service: Arc<dyn SessionController> = controller;
        let result = load_subagent_hydration(
            Some(service),
            SubagentHydrationRequest {
                focus: SubagentFocusKey {
                    session_id,
                    scope_id: scope.id(),
                },
                #[cfg(feature = "tui")]
                focus_generation: 1,
                #[cfg(feature = "tui")]
                selection_generation: 0,
                #[cfg(feature = "tui")]
                revision: 1,
                selected_child: None,
            },
        )
        .await;

        assert!(result.list_status == SubagentReadStatus::Stale);
        assert!(result.children.is_empty());
        assert!(result.view.is_none());
    }

    #[tokio::test]
    async fn subagent_hydration_sorts_by_latest_timestamp_stably() {
        let scope = Scope::new_root(ConfigDocument::new());
        let scope_id = scope.id();
        let child = |id: &str, created_at: Option<u64>, resumed_at: Option<u64>| {
            let mut summary = subagent_summary();
            summary.child_agent_id = AgentId::new(id);
            summary.created_at = created_at;
            summary.resumed_at = resumed_at;
            summary
        };
        let controller = Arc::new(HistoryController {
            messages: Vec::new(),
            loaded: Mutex::new(Vec::new()),
            live_scope: Mutex::new(Some(scope_id)),
            scope_after_list: None,
            subagents: vec![
                child("resumed-first", Some(1), Some(40)),
                child("created-newest", Some(50), None),
                child("created-equal", Some(40), None),
                child("resumed-equal", Some(100), Some(40)),
                child("unknown-first", None, None),
                child("unknown-second", None, None),
            ],
            subagent_views: HashMap::new(),
            tool_presentations: None,
            #[cfg(feature = "tui")]
            subagent_sequences: None,
            #[cfg(feature = "tui")]
            subagent_list_gate: None,
            #[cfg(feature = "tui")]
            subagent_list_started: None,
        });
        let service: Arc<dyn SessionController> = controller;
        let result = load_subagent_hydration(
            Some(service),
            SubagentHydrationRequest {
                focus: SubagentFocusKey {
                    session_id: SessionId::new("s-1"),
                    scope_id,
                },
                #[cfg(feature = "tui")]
                focus_generation: 1,
                #[cfg(feature = "tui")]
                selection_generation: 0,
                #[cfg(feature = "tui")]
                revision: 1,
                selected_child: None,
            },
        )
        .await;

        assert!(result.list_status == SubagentReadStatus::Available);
        assert_eq!(
            result
                .children
                .iter()
                .map(|child| child.child_agent_id.0.as_str())
                .collect::<Vec<_>>(),
            vec![
                "created-newest",
                "resumed-first",
                "created-equal",
                "resumed-equal",
                "unknown-first",
                "unknown-second",
            ]
        );
    }


    #[cfg(feature = "tui")]
    #[tokio::test]
    async fn subagent_focus_switch_and_dismissal_reject_late_views() {
        let scope = Scope::new_root(ConfigDocument::new());
        let old_scope_id = scope.id();
        let new_scope_id = Scope::new_root(ConfigDocument::new()).id();
        let first_session = SessionId::new("s-1");
        let second_session = SessionId::new("s-2");
        let controller = Arc::new(HistoryController {
            messages: Vec::new(),
            loaded: Mutex::new(Vec::new()),
            live_scope: Mutex::new(Some(old_scope_id)),
            scope_after_list: None,
            subagents: Vec::new(),
            subagent_views: HashMap::new(),
            tool_presentations: None,
            #[cfg(feature = "tui")]
            subagent_sequences: None,
            #[cfg(feature = "tui")]
            subagent_list_gate: None,
            #[cfg(feature = "tui")]
            subagent_list_started: None,
        });
        let service: Arc<dyn SessionController> = controller;
        scope
            .register_service::<dyn SessionController>(service)
            .expect("controller service registers");
        let state = Arc::new(Mutex::new(CliState::default()));
        {
            let mut state = lock(&state);
            state.sessions = vec![session_meta("s-1"), session_meta("s-2")];
            state.focused = Some(first_session.clone());
        }
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope,
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(InspectorSurface {
                log: Arc::clone(&log),
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        ui.live_session_scopes.insert(
            first_session.clone(),
            LiveSessionScope::new(old_scope_id, 0),
        );
        ui.live_session_scopes.insert(
            second_session.clone(),
            LiveSessionScope::new(new_scope_id, 0),
        );
        let summary = subagent_summary();
        let child_agent_id = summary.child_agent_id.clone();
        let old_focus = SubagentFocusKey {
            session_id: first_session,
            scope_id: old_scope_id,
        };
        ui.subagent_focus = Some(old_focus.clone());
        ui.subagent_focus_generation = 4;
        ui.subagent_selection_generation = 3;
        ui.subagent_revision = 5;
        ui.subagent_inspector_open = true;
        ui.subagent_selected = Some(child_agent_id.clone());
        ui.subagent_summaries = vec![summary.clone()];
        let stale_result = SubagentHydrationResult {
            request: SubagentHydrationRequest {
                focus: old_focus,
                focus_generation: 4,
                selection_generation: 3,
                revision: 5,
                selected_child: Some(child_agent_id.clone()),
            },
            list_status: SubagentReadStatus::Available,
            children: vec![summary.clone()],
            view_status: Some(SubagentReadStatus::Available),
            view: Some(subagent_view(summary.clone())),
        };

        lock(&state).focused = Some(second_session.clone());
        ui.accept_subagent_hydration(stale_result)
            .await
            .expect("stale view is ignored");
        ui.sync_subagent_focus();
        assert_eq!(
            ui.subagent_focus.as_ref().map(|focus| &focus.session_id),
            Some(&second_session)
        );
        assert!(!ui.subagent_inspector_open);
        assert!(ui.subagent_selected.is_none());
        assert!(ui.subagent_summaries.is_empty());

        ui.subagent_inspector_open = true;
        ui.subagent_selected = Some(child_agent_id.clone());
        ui.subagent_selection_generation = 10;
        ui.subagent_revision = 11;
        let dismissed_result = SubagentHydrationResult {
            request: SubagentHydrationRequest {
                focus: ui.subagent_focus.clone().expect("focused session is live"),
                focus_generation: ui.subagent_focus_generation,
                selection_generation: 10,
                revision: 11,
                selected_child: Some(child_agent_id),
            },
            list_status: SubagentReadStatus::Available,
            children: vec![summary.clone()],
            view_status: Some(SubagentReadStatus::Available),
            view: Some(subagent_view(summary)),
        };
        ui.dismiss_subagent_inspector();
        ui.accept_subagent_hydration(dismissed_result)
            .await
            .expect("dismissed view is ignored");

        let log = log.lock().expect("surface log lock");
        assert!(log.subagent_views.is_empty());
        assert!(log.subagent_closes >= 2);
        assert!(log.subagent_candidates.last().is_some_and(Vec::is_empty));
    }
    #[cfg(feature = "tui")]
    #[tokio::test]
    async fn subagent_submission_is_silent_and_keeps_pending_inspector_mounted() {
        let scope = Scope::new_root(ConfigDocument::new());
        let session_id = SessionId::new("s-1");
        let mut summary = subagent_summary();
        summary.running = true;
        let child_agent_id = summary.child_agent_id.clone();
        let second = SubagentSummary {
            child_agent_id: AgentId::new("child-2"),
            ..summary.clone()
        };
        let state = Arc::new(Mutex::new(CliState::default()));
        {
            let mut state = lock(&state);
            state.sessions.push(session_meta("s-1"));
            state.focused = Some(session_id.clone());
        }
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let scope_id = scope.id();
        let mut ui = Ui::new(
            scope,
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(InspectorSurface {
                log: Arc::clone(&log),
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        let focus = SubagentFocusKey {
            session_id: session_id.clone(),
            scope_id,
        };
        ui.live_session_scopes
            .insert(session_id.clone(), LiveSessionScope::new(scope_id, 0));
        ui.subagent_focus = Some(focus);
        ui.subagent_focus_generation = 1;

        ui.handle_line("/subagent child-1")
            .await
            .expect("child selection is submitted");
        assert!(ui.subagent_inspector_open);
        assert_eq!(ui.subagent_selected.as_ref(), Some(&child_agent_id));
        ui.subagent_summaries = vec![summary, second.clone()];
        ui.cycle_subagent_inspector(false);
        assert_eq!(ui.subagent_selected.as_ref(), Some(&second.child_agent_id));
        assert_eq!(
            log.lock().expect("surface log lock").subagent_closes,
            0,
            "retargeting must keep the pending overlay mounted"
        );
        ui.dismiss_subagent_inspector();
        ui.handle_line("/subagent child extra")
            .await
            .expect("malformed child command is handled privately");

        assert_eq!(
            lock(&state)
                .history
                .entries()
                .iter()
                .map(|entry| entry.as_ref())
                .collect::<Vec<_>>(),
            vec!["/subagent child-1", "/subagent child extra"]
        );
        let log = log.lock().expect("surface log lock");
        assert!(log.echoes.is_empty());
        assert_eq!(
            log.subagent_begins,
            vec![child_agent_id, second.child_agent_id]
        );
        assert_eq!(log.subagent_closes, 1);
        assert!(log.writes.is_empty());
        assert!(log
            .private_writes
            .iter()
            .any(|message| message.contains("/subagent")));
    }

    #[cfg(feature = "tui")]
    #[tokio::test]
    async fn subagent_cycling_skips_stopped_children_and_preserves_order() {
        let scope = Scope::new_root(ConfigDocument::new());
        let session_id = SessionId::new("s-1");
        let scope_id = scope.id();
        let state = Arc::new(Mutex::new(CliState::default()));
        {
            let mut state = lock(&state);
            state.sessions.push(session_meta("s-1"));
            state.focused = Some(session_id.clone());
        }
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope,
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(InspectorSurface {
                log: Arc::clone(&log),
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        ui.live_session_scopes
            .insert(session_id.clone(), LiveSessionScope::new(scope_id, 0));
        ui.sync_subagent_focus();

        let summary = |id: &str, running: bool, created_at: u64| {
            let mut summary = subagent_summary();
            summary.child_agent_id = AgentId::new(id);
            summary.running = running;
            summary.created_at = Some(created_at);
            summary.resumed_at = None;
            summary
        };
        let summaries = vec![
            summary("running-a", true, 500),
            summary("stopped-x", false, 400),
            summary("running-b", true, 300),
            summary("stopped-y", false, 200),
            summary("running-c", true, 100),
        ];
        let ordered = summaries.clone();
        ui.subagent_summaries = summaries;
        assert!(ui.open_subagent_inspector(AgentId::new("stopped-x")));
        let selected = |ui: &Ui| {
            ui.subagent_selected
                .as_ref()
                .map(|id| id.0.clone())
                .unwrap_or_default()
        };
        assert_eq!(selected(&ui), "stopped-x");
        for expected in ["running-b", "running-c", "running-a", "running-b"] {
            ui.cycle_subagent_inspector(false);
            assert_eq!(selected(&ui), expected, "forward cycling skips stopped children");
        }
        for expected in ["running-a", "running-c", "running-b", "running-a"] {
            ui.cycle_subagent_inspector(true);
            assert_eq!(selected(&ui), expected, "backward cycling wraps past stopped children");
        }
        assert!(ui.open_subagent_inspector(AgentId::new("stopped-x")));
        ui.cycle_subagent_inspector(true);
        assert_eq!(selected(&ui), "running-a");
        assert_eq!(ui.subagent_summaries, ordered, "cycling preserves the published order");

        ui.subagent_summaries = vec![
            summary("running-only", true, 2),
            summary("stopped-only", false, 1),
        ];
        assert!(ui.open_subagent_inspector(AgentId::new("stopped-only")));
        ui.cycle_subagent_inspector(false);
        assert_eq!(selected(&ui), "running-only");
        let generation = ui.subagent_selection_generation;
        let begins = log.lock().expect("surface log lock").subagent_begins.len();
        ui.cycle_subagent_inspector(false);
        ui.cycle_subagent_inspector(true);
        assert_eq!(selected(&ui), "running-only");
        assert_eq!(ui.subagent_selection_generation, generation);
        assert_eq!(
            log.lock().expect("surface log lock").subagent_begins.len(),
            begins
        );

        ui.subagent_summaries = vec![
            summary("stopped-first", false, 2),
            summary("stopped-second", false, 1),
        ];
        assert!(ui.open_subagent_inspector(AgentId::new("stopped-first")));
        let generation = ui.subagent_selection_generation;
        let begins = log.lock().expect("surface log lock").subagent_begins.len();
        ui.cycle_subagent_inspector(false);
        ui.cycle_subagent_inspector(true);
        assert_eq!(selected(&ui), "stopped-first");
        assert_eq!(ui.subagent_selection_generation, generation);
        assert_eq!(
            log.lock().expect("surface log lock").subagent_begins.len(),
            begins
        );
    }

    #[cfg(feature = "tui")]
    #[tokio::test]
    async fn stale_inspector_result_preserves_authoritative_session_scope() {
        let scope = Scope::new_root(ConfigDocument::new());
        let session_id = SessionId::new("s-1");
        let scope_id = scope.id();
        let state = Arc::new(Mutex::new(CliState::default()));
        {
            let mut state = lock(&state);
            state.sessions.push(session_meta("s-1"));
            state.focused = Some(session_id.clone());
        }
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope,
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(InspectorSurface {
                log: Arc::clone(&log),
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        let focus = SubagentFocusKey {
            session_id: session_id.clone(),
            scope_id,
        };
        let child_agent_id = subagent_summary().child_agent_id;
        ui.live_session_scopes
            .insert(session_id.clone(), LiveSessionScope::new(scope_id, 0));
        ui.subagent_focus = Some(focus.clone());
        ui.subagent_focus_generation = 4;
        ui.subagent_selection_generation = 3;
        ui.subagent_revision = 5;
        ui.subagent_inspector_open = true;
        ui.subagent_selected = Some(child_agent_id.clone());

        ui.accept_subagent_hydration(SubagentHydrationResult {
            request: SubagentHydrationRequest {
                focus: focus.clone(),
                focus_generation: 4,
                selection_generation: 3,
                revision: 5,
                selected_child: Some(child_agent_id),
            },
            list_status: SubagentReadStatus::Stale,
            children: Vec::new(),
            view_status: Some(SubagentReadStatus::Stale),
            view: None,
        })
        .await
        .expect("stale result dismisses only the local inspector");

        assert_eq!(ui.live_session_scopes.get(&session_id).map(|scope| scope.scope_id), Some(scope_id));
        assert_eq!(ui.subagent_focus, Some(focus));
        assert!(!ui.subagent_inspector_open);
    }

    #[cfg(feature = "tui")]
    #[tokio::test]
    async fn subagent_refresh_publishes_coalesced_snapshots_through_settlement() {
        let scope = Scope::new_root(ConfigDocument::new());
        let session_id = SessionId::new("s-1");
        let scope_id = scope.id();
        let mut running = subagent_summary();
        running.running = true;
        let settled = subagent_summary();
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let started = Arc::new(tokio::sync::Notify::new());
        let controller = Arc::new(HistoryController {
            messages: Vec::new(),
            loaded: Mutex::new(Vec::new()),
            live_scope: Mutex::new(Some(scope_id)),
            scope_after_list: None,
            subagents: Vec::new(),
            subagent_views: HashMap::new(),
            tool_presentations: None,
            subagent_sequences: Some(Mutex::new(VecDeque::from([
                vec![running.clone()],
                vec![settled.clone()],
            ]))),
            subagent_list_gate: Some(Arc::clone(&gate)),
            subagent_list_started: Some(Arc::clone(&started)),
        });
        let service: Arc<dyn SessionController> = controller;
        let state = Arc::new(Mutex::new(CliState::default()));
        {
            let mut state = lock(&state);
            state.sessions.push(session_meta("s-1"));
            state.focused = Some(session_id.clone());
        }
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let mut ui = Ui::new(
            scope,
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(InspectorSurface {
                log: Arc::clone(&log),
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        let focus = SubagentFocusKey {
            session_id: session_id.clone(),
            scope_id,
        };
        ui.live_session_scopes
            .insert(session_id.clone(), LiveSessionScope::new(scope_id, 0));
        ui.subagent_focus = Some(focus);
        ui.subagent_focus_generation = 2;
        ui.subagent_selection_generation = 4;
        let request_rx = ui.subagent_request_rx.take().expect("worker request receiver");
        let result_tx = ui.subagent_result_tx.clone();
        let worker = tokio::spawn(run_subagent_hydration_worker(
            Some(service),
            request_rx,
            result_tx,
        ));

        ui.request_subagent_refresh();
        tokio::time::timeout(std::time::Duration::from_secs(2), started.notified())
            .await
            .expect("first read starts");
        ui.request_subagent_refresh();
        gate.add_permits(1);
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            ui.subagent_results.changed(),
        )
        .await
        .expect("running snapshot arrives")
        .expect("worker result channel stays open");
        let first = ui
            .subagent_results
            .borrow_and_update()
            .clone()
            .expect("first hydration result");
        assert_eq!(first.request.revision, 1);
        ui.accept_subagent_hydration(first)
            .await
            .expect("older same-selection snapshot remains useful");
        assert!(ui.subagent_summaries[0].running);
        assert!(ui.subagent_recheck_at.is_some());

        ui.recheck_running_subagents();
        assert_eq!(ui.subagent_revision, 3);
        tokio::time::timeout(std::time::Duration::from_secs(2), started.notified())
            .await
            .expect("coalesced read starts");
        gate.add_permits(1);
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            ui.subagent_results.changed(),
        )
        .await
        .expect("settled snapshot arrives")
        .expect("worker result channel stays open");
        let second = ui
            .subagent_results
            .borrow_and_update()
            .clone()
            .expect("second hydration result");
        assert_eq!(second.request.revision, 2);
        ui.accept_subagent_hydration(second)
            .await
            .expect("settled same-selection snapshot applies");
        assert!(!ui.subagent_summaries[0].running);
        assert!(ui.subagent_recheck_at.is_none());
        assert!(!log
            .lock()
            .expect("surface log lock")
            .subagent_candidates
            .last()
            .expect("settled candidates publish")[0]
            .running);

        ui.subagent_request
            .send_replace(SubagentHydrationCommand::Stop);
        tokio::time::timeout(std::time::Duration::from_secs(2), worker)
            .await
            .expect("hydration worker stops")
            .expect("hydration worker joins");
    }

}

#[cfg(all(test, feature = "tui"))]
mod thinking_tests {
    use super::*;
    use rcode_core::{ConfigDocument, ConfigSourceAuthority, ScopeFilter};
    use rcode_protocol::{
        keys, AgentContextState, AgentId, ContextMode, DialogMessage, FinishReason,
        LlmResponseChunkEvent, LlmResponseCompletedEvent, LlmThinkingChunkEvent,
        SessionClosedEvent, SessionCreatedEvent, SessionMeta, SubagentCompletedEvent,
        TokenUsage, ToolCallRequest, TurnCompletedEvent, TurnDisplayAnchor,
        TurnDisplayAnchorKind, TurnId, TurnMetricsRecord, TurnMetricsTotals, TurnMetricsView,
    };
    use std::time::Duration;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct ThinkingLog {
        thinking: Vec<(SessionId, String)>,
        writes: Vec<(Option<SessionId>, String, bool)>,
        views: Vec<bool>,
        tool_result_modes: Vec<ToolResultMode>,
        answer_writes: Vec<(AnswerOrigin, Option<SessionId>, String, bool)>,
        answer_blocks: HashMap<u64, String>,
        marked_replies: Vec<(AnswerOutputHandle, TurnDisplayAnchor)>,
        hydrated_metrics: Vec<(SessionId, Vec<TurnMetricsView>)>,
        answer_block_origins: HashMap<u64, AnswerOrigin>,
        reconciliations: Vec<(AnswerOrigin, AnswerOutputHandle, String, bool)>,
        answer_lifecycle: Vec<(&'static str, u64)>,
    }

    struct ThinkingSurface {
        log: Arc<Mutex<ThinkingLog>>,
        tui: bool,
        next_answer_block_id: u64,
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

        async fn write_answer(
            &mut self,
            origin: &AnswerOrigin,
            destination: Option<&SessionId>,
            content: &str,
            stream_chunk: bool,
        ) -> CoreResult<Option<AnswerOutputHandle>> {
            self.write_session(destination, OutputKind::Content, content, stream_chunk)
                .await?;
            self.log
                .lock()
                .expect("thinking log lock")
                .answer_writes
                .push((
                    origin.clone(),
                    destination.cloned(),
                    content.to_string(),
                    stream_chunk,
                ));
            if !self.tui {
                return Ok(None);
            }
            self.next_answer_block_id += 1;
            self.log
                .lock()
                .expect("thinking log lock")
                .answer_blocks
                .insert(self.next_answer_block_id, content.to_string());
            self.log
                .lock()
                .expect("thinking log lock")
                .answer_block_origins
                .insert(self.next_answer_block_id, origin.clone());
            Ok(Some(AnswerOutputHandle {
                session_id: origin.session_id.clone(),
                transcript_id: 1,
                block_id: self.next_answer_block_id,
            }))
        }

        async fn mark_final_reply(
            &mut self,
            handle: &AnswerOutputHandle,
            anchor: TurnDisplayAnchor,
            accepted_content: &str,
        ) -> CoreResult<bool> {
            let mut log = self.log.lock().expect("thinking log lock");
            if log.answer_blocks.get(&handle.block_id).map(String::as_str)
                != Some(accepted_content)
            {
                return Ok(false);
            }
            log.marked_replies.push((handle.clone(), anchor));
            log.answer_lifecycle.push(("anchor", handle.block_id));
            Ok(true)
        }
        async fn reconcile_answer_stream(
            &mut self,
            origin: &AnswerOrigin,
            handle: &AnswerOutputHandle,
            content: &str,
        ) -> CoreResult<bool> {
            let mut log = self.log.lock().expect("thinking log lock");
            let changed = if handle.session_id == origin.session_id
                && handle.transcript_id == 1
                && !content.is_empty()
                && log.answer_block_origins.get(&handle.block_id) == Some(origin)
            {
                log.answer_blocks.get_mut(&handle.block_id).is_some_and(|source| {
                    if source.as_str() == content {
                        false
                    } else {
                        source.clear();
                        source.push_str(content);
                        true
                    }
                })
            } else {
                false
            };
            log.reconciliations.push((
                origin.clone(),
                handle.clone(),
                content.to_string(),
                changed,
            ));
            if changed {
                log.answer_lifecycle.push(("reconcile", handle.block_id));
            }
            Ok(changed)
        }


        async fn hydrate_turn_footer_metrics(
            &mut self,
            session_id: &SessionId,
            metrics: Vec<TurnMetricsView>,
        ) -> CoreResult<()> {
            self.log
                .lock()
                .expect("thinking log lock")
                .hydrated_metrics
                .push((session_id.clone(), metrics));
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
        async fn finish_answer_stream(
            &mut self,
            origin: &AnswerOrigin,
            _destination: Option<&SessionId>,
        ) -> CoreResult<()> {
            let mut log = self.log.lock().expect("thinking log lock");
            let block_id = log
                .answer_block_origins
                .iter()
                .find(|(_, block_origin)| *block_origin == origin)
                .map(|(block_id, _)| *block_id);
            if let Some(block_id) = block_id {
                log.answer_lifecycle.push(("close", block_id));
            }
            Ok(())
        }


        async fn show_prompt(&mut self, _prompt: &str) -> CoreResult<()> {
            Ok(())
        }

        async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> {
            std::future::pending().await
        }

        fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()> {
            let mut log = self.log.lock().expect("thinking log lock");
            log.views.push(view.show_thinking);
            log.tool_result_modes.push(view.tool_result_mode);
            Ok(())
        }
    }

    fn frontend_config_value(config: &CliConfig) -> serde_json::Value {
        let mut cli = serde_json::to_value(config).expect("CLI config serializes");
        if config.local_state_dir.as_os_str().is_empty() {
            if let Some(object) = cli.as_object_mut() {
                object.remove("local_state_dir");
            }
        }
        serde_json::json!({
            "top_status_bar": rcode_protocol::DEFAULT_TOP_STATUS_TEMPLATE,
            "status_bar": rcode_protocol::DEFAULT_BOTTOM_STATUS_TEMPLATE,
            "turn_footer": rcode_protocol::DEFAULT_TURN_FOOTER_TEMPLATE,
            "cli": cli
        })
    }

    fn thinking_document(show_thinking: bool) -> ConfigDocument {
        let config = CliConfig {
            show_thinking,
            ..CliConfig::default()
        };
        let mut document = ConfigDocument::new();
        document.insert(
            "frontend".to_string(),
            frontend_config_value(&config),
        );
        document
    }

    fn register_frontend_bindings(scope: &Scope) {
        let resolution = ConfigResolutionContext::new(Some(PathBuf::from("/home/frontend-test")));
        CliBindings::register(scope, &resolution).expect("frontend bindings register");
    }

    fn scope_with(show_thinking: bool) -> Scope {
        let scope = Scope::new_root(thinking_document(show_thinking));
        register_frontend_bindings(&scope);
        scope
    }

    fn scope_with_authority(show_thinking: bool) -> (Scope, ConfigSourceAuthority) {
        let (scope, authority) =
            Scope::new_root_with_config_source(thinking_document(show_thinking));
        register_frontend_bindings(&scope);
        (scope, authority)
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
            Box::new(ThinkingSurface {
                log,
                tui,
                next_answer_block_id: 0,
            }),
            events,
            Arc::new(ConfigResolutionContext::new(Some(PathBuf::from("/home/frontend-test")))),
        )
    }

    fn display_show_thinking(ui: &Ui) -> bool {
        ui.thinking_override
            .unwrap_or_else(|| lock(&ui.state).config.cli.show_thinking)
    }

    fn display_tool_result_mode(ui: &Ui) -> ToolResultMode {
        ui.tool_result_mode_override
            .unwrap_or_else(|| lock(&ui.state).config.cli.tool_result_mode)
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

    async fn deliver_event<T: Send + Sync + 'static>(
        ui: &mut Ui,
        scope: &Scope,
        topic: &rcode_core::EventTopic<T>,
        payload: T,
    ) -> bool {
        scope
            .event_bus()
            .publish(topic, scope, "thinking-test", None, payload)
            .await
            .expect("event publishes");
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

    #[tokio::test]
    async fn override_survives_same_version_and_resets_on_the_next_effective_version() {
        let (scope, authority) = scope_with_authority(true);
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
            lock(&ui.state).config.cli.show_thinking,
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
            "frontend".to_string(),
            frontend_config_value(&reloaded),
        );
        authority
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
    async fn tool_result_override_cycles_and_resets_on_the_next_effective_version() {
        let (scope, authority) = scope_with_authority(true);
        let state = Arc::new(Mutex::new(CliState::default()));
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        ui.apply_config().expect("initial config applies");
        assert_eq!(display_tool_result_mode(&ui), ToolResultMode::Brief);

        ui.handle_line("/toolresult full")
            .await
            .expect("explicit toolresult mode applies");
        assert_eq!(
            ui.tool_result_mode_override,
            Some(ToolResultMode::Full)
        );
        assert_eq!(
            lock(&ui.state).config.cli.tool_result_mode,
            ToolResultMode::Brief,
            "a local command must never mutate configuration"
        );
        assert_eq!(display_tool_result_mode(&ui), ToolResultMode::Full);
        ui.sync().expect("sync observes the override");
        assert_eq!(
            log.lock().expect("thinking log lock").tool_result_modes.last(),
            Some(&ToolResultMode::Full)
        );

        // Repeated observations of the same version never reset the temporary choice.
        ui.apply_config().expect("same version applies");
        ui.apply_config().expect("same version applies again");
        assert_eq!(
            ui.tool_result_mode_override,
            Some(ToolResultMode::Full)
        );

        // A real committed version replaces the choice with the effective configured value,
        // even though the commit leaves `tool_result_mode` unchanged.
        scope
            .config_store()
            .freeze_startup()
            .expect("config store freezes");
        let reloaded = CliConfig {
            prompt: "reloaded> ".to_string(),
            ..CliConfig::default()
        };
        let mut document = ConfigDocument::new();
        document.insert(
            "frontend".to_string(),
            frontend_config_value(&reloaded),
        );
        authority
            .propose_reload(&scope, document)
            .await
            .expect("reload commits a new effective version");
        ui.apply_config().expect("newer version applies");
        assert_eq!(ui.tool_result_mode_override, None);
        assert_eq!(display_tool_result_mode(&ui), ToolResultMode::Brief);
        ui.sync().expect("sync observes the restored preference");
        assert_eq!(
            log.lock().expect("thinking log lock").tool_result_modes.last(),
            Some(&ToolResultMode::Brief)
        );

        // A bare `/toolresult` cycles hidden -> brief -> full -> hidden from the effective mode.
        ui.handle_line("/toolresult")
            .await
            .expect("bare toolresult cycles");
        assert_eq!(
            ui.tool_result_mode_override,
            Some(ToolResultMode::Full)
        );
        ui.handle_line("/toolresult")
            .await
            .expect("bare toolresult cycles again");
        assert_eq!(
            ui.tool_result_mode_override,
            Some(ToolResultMode::Hidden)
        );
        ui.handle_line("/toolresult")
            .await
            .expect("bare toolresult wraps around");
        assert_eq!(
            ui.tool_result_mode_override,
            Some(ToolResultMode::Brief)
        );

        // Invalid usage reports usage without changing the preference.
        ui.handle_line("/toolresult abbreviated")
            .await
            .expect("invalid usage is handled");
        assert_eq!(
            ui.tool_result_mode_override,
            Some(ToolResultMode::Brief)
        );
        assert_eq!(display_tool_result_mode(&ui), ToolResultMode::Brief);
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
        let session_scope = scope.fork();
        let session_agent_scope = session_scope.fork();
        let session_turn_scope = session_agent_scope.fork();
        let background_scope = scope.fork();
        let background_agent_scope = background_scope.fork();
        let background_turn_scope = background_agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        ui.live_session_scopes.insert(
            background.clone(),
            LiveSessionScope::new(background_scope.id(), 0),
        );
        let mut output = scope
            .event_bus()
            .subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)
            .expect("output subscription");

        for (event_id, (session_id, delta, turn_scope)) in [
            (session.clone(), "reasoning", &session_turn_scope),
            (background.clone(), "background reasoning", &background_turn_scope),
        ]
        .into_iter()
        .enumerate()
        {
            let wrote = ui
                .handle_event_in_scope(
                    event_id as u64 + 1,
                    BusEvent::LlmThinking(Arc::new(LlmThinkingChunkEvent {
                        session_id: session_id.clone(),
                        agent_id: AgentId::new("agent-0"),
                        turn_id: TurnId::new("turn-1"),
                        delta: delta.to_string(),
                    })),
                    turn_scope.id(),
                    turn_scope.lineage(),
                )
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
            .handle_event_in_scope(
                3,
                BusEvent::TurnCompleted(Arc::new(TurnCompletedEvent {
                    session_id: session.clone(),
                    agent_id: AgentId::new("agent-0"),
                    turn_id: TurnId::new("turn-1"),
                    status: TurnCompletionStatus::Completed,
                    final_content: Some("answer".to_string()),
                    error: None,
                    total_usage: TokenUsage::default(),
                    turn_metrics: None,
                    operation_id: None,
                })),
                session_turn_scope.id(),
                session_turn_scope.lineage(),
            )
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
            llm_call_id: None,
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
            turn_metrics: None,
            operation_id: None,
        }))
    }
    fn answer_chunk(
        session: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        llm_call_id: Option<u64>,
        delta: &str,
    ) -> BusEvent {
        BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
            session_id: session.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            llm_call_id,
            delta: delta.to_string(),
        }))
    }

    fn answer_response(
        session: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        llm_call_id: Option<u64>,
        content: &str,
    ) -> BusEvent {
        BusEvent::LlmCompleted(Arc::new(LlmResponseCompletedEvent {
            session_id: session.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            llm_call_id,
            message: DialogMessage::assistant(content, Vec::new(), 1),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        }))
    }

    fn final_reply_anchor(
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        record_id: &str,
        root_record_id: &str,
        parent_record_id: Option<&str>,
        parent_agent_id: Option<AgentId>,
        root_reply_ordinal: Option<u64>,
    ) -> TurnDisplayAnchor {
        TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            record_id: record_id.to_string(),
            root_record_id: root_record_id.to_string(),
            parent_record_id: parent_record_id.map(str::to_string),
            parent_agent_id,
            kind: TurnDisplayAnchorKind::FinalReply,
            root_reply_ordinal,
            interval_index: None,
        }
    }

    fn anchored_message(content: &str, anchor: TurnDisplayAnchor) -> DialogMessage {
        let mut message = DialogMessage::assistant(content, Vec::new(), 1);
        message.extra.insert(
            rcode_protocol::TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::to_value(anchor).expect("anchor serializes"),
        );
        message
    }

    fn anchored_response(
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        message: DialogMessage,
    ) -> BusEvent {
        anchored_response_with_call_id(session_id, agent_id, turn_id, None, message)
    }

    fn anchored_response_with_call_id(
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        llm_call_id: Option<u64>,
        message: DialogMessage,
    ) -> BusEvent {
        BusEvent::LlmCompleted(Arc::new(LlmResponseCompletedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            llm_call_id,
            message,
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        }))
    }

    fn turn_metrics(
        record_id: &str,
        parent_record_id: Option<&str>,
        agent_id: &AgentId,
        turn_id: &TurnId,
        status: TurnCompletionStatus,
    ) -> TurnMetricsView {
        TurnMetricsView {
            record: TurnMetricsRecord {
                record_id: record_id.to_string(),
                parent_record_id: parent_record_id.map(str::to_string),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                status,
                completed_at_ms: 42,
                duration_ms: 12,
                totals: TurnMetricsTotals::default(),
                intervals: Vec::new(),
                response_ledger: false,
            },
            total_tokens: Some(5),
        }
    }

    struct ActiveStatusController {
        active: TurnMetricsView,
        reads: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl SessionController for ActiveStatusController {
        async fn create_session(
            &self,
            _operation: OperationContext,
            _title: Option<String>,
            _tags: Vec<String>,
            _metadata: BTreeMap<String, String>,
            _directory: Option<PathBuf>,
            _role: Option<String>,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::SessionCreateResult>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "create_session is not used by this test".to_string(),
            })
        }

        async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
            Ok(Vec::new())
        }

        async fn attach_session(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
        ) -> CoreResult<rcode_protocol::OperationResult<SessionMeta>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "attach_session is not used by this test".to_string(),
            })
        }

        async fn close_session(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _reason: String,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::SessionCloseOutcome>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "close_session is not used by this test".to_string(),
            })
        }

        async fn delete_session_confirmed(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::SessionDeleteOutcome>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "delete_session_confirmed is not used by this test".to_string(),
            })
        }

        async fn update_session_metadata(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _metadata: BTreeMap<String, Option<String>>,
        ) -> CoreResult<rcode_protocol::OperationResult<SessionMeta>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "update_session_metadata is not used by this test".to_string(),
            })
        }

        async fn patch_session_model(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _patch: SessionModelPatch,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::StoreModelPatchOutcome>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "patch_session_model is not used by this test".to_string(),
            })
        }

        async fn cancel_turn(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _turn_id: Option<&TurnId>,
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::TurnCancelOutcome>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "cancel_turn is not used by this test".to_string(),
            })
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
        ) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::TurnSubmitResult>> {
            Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "submit_turn_and_wait is not used by this test".to_string(),
            })
        }

        async fn load_turn_metrics_by_record_ids(
            &self,
            _session_id: &SessionId,
            record_ids: &[String],
        ) -> CoreResult<Option<Vec<TurnMetricsView>>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(record_ids
                .iter()
                .any(|record_id| record_id == &self.active.record.record_id)
                .then(|| vec![self.active.clone()]))
        }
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
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );

        let tool_call = ToolCallRequest {
            id: "call-1".to_string(),
            name: "grep".to_string(),
            arguments: serde_json::Map::new(),
        };
        assert!(
            ui.handle_event_in_scope(
                1,
                completed_response(
                    &session,
                    "agent-0",
                    "turn-1",
                    "I'll check",
                    FinishReason::ToolCalls,
                    vec![tool_call],
                    1,
                ),
                turn_scope.id(),
                turn_scope.lineage(),
            )
            .await
            .expect("first call handles")
        );
        assert!(
            !ui.handle_event_in_scope(
                2,
                BusEvent::LlmThinking(Arc::new(LlmThinkingChunkEvent {
                    session_id: session.clone(),
                    agent_id: AgentId::new("agent-0"),
                    turn_id: TurnId::new("turn-1"),
                    delta: "reasoning".to_string(),
                })),
                turn_scope.id(),
                turn_scope.lineage(),
            )
            .await
            .expect("thinking handles")
        );
        assert!(
            ui.handle_event_in_scope(
                3,
                completed_response(
                    &session,
                    "agent-0",
                    "turn-1",
                    "Here's the result",
                    FinishReason::Stop,
                    Vec::new(),
                    2,
                ),
                turn_scope.id(),
                turn_scope.lineage(),
            )
            .await
            .expect("second call handles")
        );
        assert!(
            ui.handle_event_in_scope(
                4,
                completion(&session, "agent-0", "turn-1", "Here's the result"),
                turn_scope.id(),
                turn_scope.lineage(),
            )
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
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );

        assert!(
            ui.handle_event_in_scope(
                1,
                BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                    session_id: session.clone(),
                    agent_id: AgentId::new("agent-0"),
                    turn_id: TurnId::new("turn-1"),
                    llm_call_id: None,
                    delta: "streamed".to_string(),
                })),
                turn_scope.id(),
                turn_scope.lineage(),
            )
            .await
            .expect("chunk handles")
        );
        // A different call identity in the same session must not inherit the stream marker.
        assert!(
            ui.handle_event_in_scope(
                2,
                completed_response(
                    &session,
                    "agent-1",
                    "turn-2",
                    "other",
                    FinishReason::Stop,
                    Vec::new(),
                    2,
                ),
                turn_scope.id(),
                turn_scope.lineage(),
            )
            .await
            .expect("other call handles")
        );
        // The streamed call's own completion stays deduplicated. The sibling call above
        // already closed this session's shared answer stream, so this completion writes
        // nothing and reports no transcript output.
        assert!(
            !ui.handle_event_in_scope(
                3,
                completed_response(
                    &session,
                    "agent-0",
                    "turn-1",
                    "streamed",
                    FinishReason::Stop,
                    Vec::new(),
                    3,
                ),
                turn_scope.id(),
                turn_scope.lineage(),
            )
            .await
            .expect("streamed completion handles")
        );
        assert!(
            ui.handle_event_in_scope(
                4,
                completion(&session, "agent-0", "turn-1", "streamed"),
                turn_scope.id(),
                turn_scope.lineage(),
            )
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
    async fn retained_partial_answers_reconcile_before_anchor_and_close() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let root_agent_scope = session_scope.fork();
        let root_turn_scope = root_agent_scope.fork();
        let child_agent_scope = root_turn_scope.fork();
        let child_turn_scope = child_agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );

        let root_agent = root_agent_id(&session);
        let child_agent = AgentId::new("child-agent");
        install_agent_context(&root_agent_scope, &session, &root_agent, None, 0);
        install_agent_context(
            &child_agent_scope,
            &session,
            &child_agent,
            Some(root_agent.clone()),
            1,
        );
        let root_turn = TurnId::new("root-turn");
        let root_origin = AnswerOrigin {
            session_id: session.clone(),
            agent_id: root_agent.clone(),
            turn_id: root_turn.clone(),
            turn_scope: root_turn_scope.id(),
            llm_call_id: Some(11),
        };
        assert!(
            deliver_event(
                &mut ui,
                &root_turn_scope,
                &topics::LLM_RESPONSE_CHUNK,
                LlmResponseChunkEvent {
                    session_id: session.clone(),
                    agent_id: root_agent.clone(),
                    turn_id: root_turn.clone(),
                    llm_call_id: Some(11),
                    delta: "root partial".to_string(),
                },
            )
            .await
        );
        let root_anchor = final_reply_anchor(
            &session,
            &root_agent,
            &root_turn,
            "root-record",
            "root-record",
            None,
            None,
            None,
        );
        deliver_event(
            &mut ui,
            &root_turn_scope,
            &topics::LLM_RESPONSE_COMPLETED,
            LlmResponseCompletedEvent {
                session_id: session.clone(),
                agent_id: root_agent.clone(),
                turn_id: root_turn.clone(),
                llm_call_id: Some(11),
                message: anchored_message("root completed", root_anchor.clone()),
                finish_reason: FinishReason::Stop,
                usage: TokenUsage::default(),
            },
        )
        .await;

        let child_turn = TurnId::new("child-turn");
        assert!(
            !deliver_event(
                &mut ui,
                &child_turn_scope,
                &topics::LLM_RESPONSE_CHUNK,
                LlmResponseChunkEvent {
                    session_id: session.clone(),
                    agent_id: child_agent.clone(),
                    turn_id: child_turn.clone(),
                    llm_call_id: Some(22),
                    delta: "child partial".to_string(),
                },
            )
            .await
        );
        let child_anchor = final_reply_anchor(
            &session,
            &child_agent,
            &child_turn,
            "child-record",
            "child-record",
            None,
            None,
            None,
        );
        assert!(
            !deliver_event(
                &mut ui,
                &child_turn_scope,
                &topics::LLM_RESPONSE_COMPLETED,
                LlmResponseCompletedEvent {
                    session_id: session.clone(),
                    agent_id: child_agent.clone(),
                    turn_id: child_turn.clone(),
                    llm_call_id: Some(22),
                    message: anchored_message("child completed", child_anchor.clone()),
                    finish_reason: FinishReason::Stop,
                    usage: TokenUsage::default(),
                },
            )
            .await
        );

        let root_handle = AnswerOutputHandle {
            session_id: session.clone(),
            transcript_id: 1,
            block_id: 1,
        };
        let log = log.lock().expect("thinking log lock");
        assert_eq!(
            log.reconciliations,
            vec![(
                root_origin,
                root_handle.clone(),
                "root completed".to_string(),
                true,
            )]
        );
        assert_eq!(log.answer_blocks.len(), 1);
        assert_eq!(
            log.answer_blocks.get(&root_handle.block_id).map(String::as_str),
            Some("root completed")
        );
        assert_eq!(log.marked_replies.len(), 1);
        assert_eq!(log.marked_replies[0], (root_handle, root_anchor));
        assert!(!log
            .marked_replies
            .iter()
            .any(|(_, anchor)| anchor == &child_anchor));
        assert_eq!(
            log.answer_lifecycle,
            vec![("reconcile", 1), ("anchor", 1), ("close", 1)]
        );
        assert_eq!(
            log.answer_writes
                .iter()
                .map(|(_, _, content, _)| content.as_str())
                .collect::<Vec<_>>(),
            vec!["root partial"]
        );
        assert_eq!(log.writes.len(), 1, "completion does not redisplay the answer");
        assert!(
            !log.writes
                .iter()
                .any(|(_, content, _)| content.contains("child")),
            "child replies remain outside the root transcript"
        );
    }


    #[tokio::test]
    async fn identified_completion_reconciles_only_its_own_call_state() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        let call_a = scoped_answer_key(
            &session,
            &agent,
            &turn,
            turn_scope.id(),
            Some(agent_scope.id()),
            Some(session_scope.id()),
            Some(10),
        );
        let call_b = scoped_answer_key(
            &session,
            &agent,
            &turn,
            turn_scope.id(),
            Some(agent_scope.id()),
            Some(session_scope.id()),
            Some(11),
        );
        ui.handle_event_in_scope(
            1,
            answer_chunk(&session, &agent, &turn, Some(10), "A partial"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("call A chunk is displayed");
        ui.handle_event_in_scope(
            2,
            answer_chunk(&session, &agent, &turn, Some(11), "B partial"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("call B chunk is displayed independently");
        ui.handle_event_in_scope(
            3,
            answer_response(&session, &agent, &turn, Some(11), "B accepted"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("call B completion reconciles its own source");

        let log = log.lock().expect("thinking log lock");
        assert_eq!(
            log.reconciliations,
            vec![(
                AnswerOrigin {
                    session_id: session.clone(),
                    agent_id: agent.clone(),
                    turn_id: turn.clone(),
                    turn_scope: turn_scope.id(),
                    llm_call_id: Some(11),
                },
                AnswerOutputHandle {
                    session_id: session.clone(),
                    transcript_id: 1,
                    block_id: 2,
                },
                "B accepted".to_string(),
                true,
            )]
        );
        assert_eq!(log.answer_blocks.get(&1).map(String::as_str), Some("A partial"));
        assert_eq!(log.answer_blocks.get(&2).map(String::as_str), Some("B accepted"));
        assert_eq!(
            log.answer_lifecycle,
            vec![("reconcile", 2), ("close", 2)],
            "ordinary completion closes only its own call cursor"
        );
        drop(log);
        assert!(ui.streamed_answers.contains(&call_a));
        assert!(!ui.streamed_answers.contains(&call_b));
        assert!(ui.answer_output_handles.contains_key(&call_a));
        assert!(!ui.answer_output_handles.contains_key(&call_b));
    }

    #[tokio::test]
    async fn idless_completion_keeps_legacy_display_without_reconciliation() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        ui.handle_event_in_scope(
            1,
            answer_chunk(&session, &agent, &turn, None, "legacy partial"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("legacy chunk is displayed");
        ui.handle_event_in_scope(
            2,
            answer_response(&session, &agent, &turn, None, "legacy accepted"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("legacy completion follows the old deduplication path");

        let log = log.lock().expect("thinking log lock");
        assert!(log.reconciliations.is_empty());
        assert_eq!(log.answer_blocks.get(&1).map(String::as_str), Some("legacy partial"));
        assert!(log.answer_lifecycle.contains(&("close", 1)));
    }

    #[tokio::test]
    async fn differing_call_id_does_not_consume_another_calls_stream() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        let call_a = scoped_answer_key(
            &session,
            &agent,
            &turn,
            turn_scope.id(),
            Some(agent_scope.id()),
            Some(session_scope.id()),
            Some(20),
        );
        ui.handle_event_in_scope(
            1,
            answer_chunk(&session, &agent, &turn, Some(20), "A partial"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("call A chunk is displayed");
        ui.handle_event_in_scope(
            2,
            answer_chunk(&session, &agent, &turn, Some(21), "B partial"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("call B streams independently");
        ui.handle_event_in_scope(
            3,
            answer_response(&session, &agent, &turn, Some(21), "B accepted"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("call B reconciles its own stream");

        let log = log.lock().expect("thinking log lock");
        assert_eq!(
            log.reconciliations,
            vec![(
                AnswerOrigin {
                    session_id: session.clone(),
                    agent_id: agent.clone(),
                    turn_id: turn.clone(),
                    turn_scope: turn_scope.id(),
                    llm_call_id: Some(21),
                },
                AnswerOutputHandle {
                    session_id: session.clone(),
                    transcript_id: 1,
                    block_id: 2,
                },
                "B accepted".to_string(),
                true,
            )]
        );
        assert_eq!(log.answer_blocks.get(&1).map(String::as_str), Some("A partial"));
        assert_eq!(log.answer_blocks.get(&2).map(String::as_str), Some("B accepted"));
        drop(log);
        assert!(ui.streamed_answers.contains(&call_a));
        assert!(ui.answer_output_handles.contains_key(&call_a));

    }
    #[tokio::test]
    async fn late_bound_call_state_is_ambiguous_for_reconciliation() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        lock(&state)
            .active_turns
            .insert(session.clone(), turn.clone());
        let unbound_key = scoped_answer_key(
            &session,
            &agent,
            &turn,
            turn_scope.id(),
            Some(agent_scope.id()),
            None,
            Some(30),
        );
        ui.handle_event_in_scope(
            1,
            answer_chunk(&session, &agent, &turn, Some(30), "unbound partial"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("unbound identified chunk is displayed");

        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let bound_key = scoped_answer_key(
            &session,
            &agent,
            &turn,
            turn_scope.id(),
            Some(agent_scope.id()),
            Some(session_scope.id()),
            Some(30),
        );
        ui.handle_event_in_scope(
            2,
            answer_chunk(&session, &agent, &turn, Some(30), "bound partial"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("late-bound chunk creates a separately tracked binding");
        ui.handle_event_in_scope(
            3,
            answer_response(&session, &agent, &turn, Some(30), "accepted"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("ambiguous bindings do not authorize reconciliation");

        {
            let log = log.lock().expect("thinking log lock");
            assert!(log.reconciliations.is_empty());
        }
        assert!(ui.streamed_answers.contains(&unbound_key));
        assert!(ui.answer_state_event_ids.contains_key(&unbound_key));
        assert!(!ui.streamed_answers.contains(&bound_key));
        ui.handle_event_in_scope(
            4,
            completion(&session, "agent-0", "turn-1", "accepted"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("turn terminal retires every call binding");
        assert!(ui.streamed_answers.is_empty());
        assert!(ui.rendered_answers.is_empty());
        assert!(ui.answer_output_handles.is_empty());
        assert!(ui.answer_state_event_ids.is_empty());
    }
    #[tokio::test]
    async fn single_late_bound_call_suppresses_completion_without_repair() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        lock(&state)
            .active_turns
            .insert(session.clone(), turn.clone());
        let unbound_key = scoped_answer_key(
            &session,
            &agent,
            &turn,
            turn_scope.id(),
            Some(agent_scope.id()),
            None,
            Some(40),
        );
        ui.handle_event_in_scope(
            1,
            answer_chunk(&session, &agent, &turn, Some(40), "unbound partial"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("unbound call chunk is displayed");
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let bound_key = scoped_answer_key(
            &session,
            &agent,
            &turn,
            turn_scope.id(),
            Some(agent_scope.id()),
            Some(session_scope.id()),
            Some(40),
        );
        let anchor = final_reply_anchor(
            &session,
            &agent,
            &turn,
            "record",
            "record",
            None,
            None,
            None,
        );
        ui.handle_event_in_scope(
            2,
            anchored_response_with_call_id(
                &session,
                &agent,
                &turn,
                Some(40),
                anchored_message("accepted", anchor),
            ),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("same-call completion is deduplicated without a bound block");

        {
            let log = log.lock().expect("thinking log lock");
            assert!(log.reconciliations.is_empty());
            assert!(log.marked_replies.is_empty());
            assert_eq!(log.answer_blocks.len(), 1);
            assert_eq!(log.answer_blocks.get(&1).map(String::as_str), Some("unbound partial"));
            assert_eq!(log.answer_writes.len(), 1);
            assert_eq!(log.answer_writes[0].2.as_str(), "unbound partial");
            assert!(log.answer_writes[0].3);
        }
        assert!(ui.streamed_answers.contains(&unbound_key));
        assert!(ui.rendered_answers.contains(&bound_key));

        ui.handle_event_in_scope(
            3,
            completion(&session, "agent-0", "turn-1", "accepted"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("turn terminal retires both call bindings");
        assert!(ui.streamed_answers.is_empty());
        assert!(ui.rendered_answers.is_empty());
        assert!(ui.answer_output_handles.is_empty());
        assert!(ui.answer_state_event_ids.is_empty());
        assert!(ui.latest_completed_answer_rendered.is_empty());
    }

    #[tokio::test]
    async fn late_bound_idless_completion_deduplicates_without_footer_mark() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        lock(&state)
            .active_turns
            .insert(session.clone(), turn.clone());
        let unbound_key = scoped_answer_key(
            &session,
            &agent,
            &turn,
            turn_scope.id(),
            Some(agent_scope.id()),
            None,
            None,
        );
        ui.handle_event_in_scope(
            1,
            answer_chunk(&session, &agent, &turn, None, "legacy partial"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("unbound ID-less chunk is displayed");
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let anchor = final_reply_anchor(
            &session,
            &agent,
            &turn,
            "record",
            "record",
            None,
            None,
            None,
        );
        ui.handle_event_in_scope(
            2,
            anchored_response_with_call_id(
                &session,
                &agent,
                &turn,
                None,
                anchored_message("accepted complete", anchor),
            ),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("bound ID-less completion deduplicates legacy output");

        assert!(ui.streamed_answers.contains(&unbound_key));
        ui.handle_event_in_scope(
            3,
            completion(&session, "agent-0", "turn-1", "accepted complete"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("turn terminal retires the legacy binding");
        assert!(ui.streamed_answers.is_empty());
        assert!(ui.rendered_answers.is_empty());
        assert!(ui.answer_state_event_ids.is_empty());
        assert!(ui.latest_completed_answer_rendered.is_empty());

        let log = log.lock().expect("thinking log lock");
        assert!(log.reconciliations.is_empty());
        assert!(log.marked_replies.is_empty());
        assert_eq!(
            log.writes
                .iter()
                .filter(|(_, content, stream_chunk)| {
                    content == "legacy partial" && *stream_chunk
                })
                .count(),
            1
        );
        assert!(
            !log.writes
                .iter()
                .any(|(_, content, _)| content == "accepted complete")
        );
    }

    #[tokio::test]
    async fn bound_idless_final_renders_after_unbound_completed_marker() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        lock(&state)
            .active_turns
            .insert(session.clone(), turn.clone());
        let unbound_key = scoped_answer_key(
            &session,
            &agent,
            &turn,
            turn_scope.id(),
            Some(agent_scope.id()),
            None,
            None,
        );
        let tool_call = ToolCallRequest {
            id: "call-tool-loop".to_string(),
            name: "shell".to_string(),
            arguments: serde_json::Map::new(),
        };
        ui.handle_event_in_scope(
            1,
            completed_response(
                &session,
                "agent-0",
                "turn-1",
                "checking tools",
                FinishReason::ToolCalls,
                vec![tool_call],
                1,
            ),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("unbound ID-less tool-loop completion is displayed");
        assert!(ui.rendered_answers.contains(&unbound_key));
        assert!(!ui.streamed_answers.contains(&unbound_key));

        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        ui.handle_event_in_scope(
            2,
            answer_response(&session, &agent, &turn, None, "final accepted"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("bound ID-less final completion is displayed");
        {
            let log = log.lock().expect("thinking log lock");
            assert_eq!(
                log.answer_writes
                    .iter()
                    .filter(|(_, _, content, stream_chunk)| {
                        content == "final accepted" && !stream_chunk
                    })
                    .count(),
                1
            );
        }

        ui.handle_event_in_scope(
            3,
            completion(&session, "agent-0", "turn-1", "final accepted"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("turn terminal does not duplicate the final answer");
        assert!(ui.rendered_answers.is_empty());
        assert!(ui.answer_state_event_ids.is_empty());
        assert!(ui.latest_completed_answer_rendered.is_empty());

        let log = log.lock().expect("thinking log lock");
        assert_eq!(
            log.writes
                .iter()
                .filter(|(_, content, stream_chunk)| {
                    content == "checking tools" && !stream_chunk
                })
                .count(),
            1
        );
        assert_eq!(
            log.writes
                .iter()
                .filter(|(_, content, stream_chunk)| {
                    content == "final accepted" && !stream_chunk
                })
                .count(),
            1
        );
    }


    #[tokio::test]
    async fn idless_tool_loop_marker_does_not_block_identified_final_footer() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        let tool_call = ToolCallRequest {
            id: "call-tool-loop".to_string(),
            name: "shell".to_string(),
            arguments: serde_json::Map::new(),
        };
        ui.handle_event_in_scope(
            1,
            completed_response(
                &session,
                "agent-0",
                "turn-1",
                "checking tools",
                FinishReason::ToolCalls,
                vec![tool_call],
                1,
            ),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("synthetic ID-less tool-loop reply displays");
        ui.handle_event_in_scope(
            2,
            answer_chunk(&session, &agent, &turn, Some(51), "final accepted"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("identified final call streams");
        let anchor = final_reply_anchor(
            &session,
            &agent,
            &turn,
            "final-record",
            "final-record",
            None,
            None,
            None,
        );
        ui.handle_event_in_scope(
            3,
            anchored_response_with_call_id(
                &session,
                &agent,
                &turn,
                Some(51),
                anchored_message("final accepted", anchor.clone()),
            ),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("identified completion marks its validated final footer");

        let log = log.lock().expect("thinking log lock");
        assert!(log.reconciliations.is_empty());
        assert_eq!(
            log.marked_replies,
            vec![(
                AnswerOutputHandle {
                    session_id: session.clone(),
                    transcript_id: 1,
                    block_id: 2,
                },
                anchor,
            )]
        );
        assert_eq!(log.answer_blocks.get(&1).map(String::as_str), Some("checking tools"));
        assert_eq!(log.answer_blocks.get(&2).map(String::as_str), Some("final accepted"));
    }

    #[tokio::test]
    async fn latest_completed_call_controls_turn_fallback_after_hook_suppression() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let hook_calls = Arc::new(AtomicUsize::new(0));
        let hook_calls_for_handler = Arc::clone(&hook_calls);
        scope
            .hooks()
            .register(
                &hooks::FRONTEND_ON_OUTPUT_DISPLAY,
                0,
                move |_scope, payload| {
                    let hook_calls = Arc::clone(&hook_calls_for_handler);
                    Box::pin(async move {
                        if payload.content == "final response"
                            && hook_calls.fetch_add(1, Ordering::SeqCst) == 0
                        {
                            payload.content.clear();
                        }
                        Ok(HookOutcome::Continue)
                    })
                },
            )
            .expect("output hook registers");
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        ui.handle_event_in_scope(
            1,
            answer_chunk(&session, &agent, &turn, Some(101), "tool-loop partial"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("earlier call streams");
        ui.handle_event_in_scope(
            2,
            answer_response(&session, &agent, &turn, Some(101), "tool-loop response"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("earlier call completes");
        ui.handle_event_in_scope(
            3,
            answer_response(&session, &agent, &turn, Some(102), "final response"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("latest call is suppressed by its first display hook");
        ui.handle_event_in_scope(
            4,
            completion(&session, "agent-0", "turn-1", "final response"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("turn fallback re-enters the output hook");

        assert_eq!(hook_calls.load(Ordering::SeqCst), 2);
        let log = log.lock().expect("thinking log lock");
        assert_eq!(
            log.writes
                .iter()
                .filter(|(_, content, stream_chunk)| {
                    content == "final response" && !stream_chunk
                })
                .count(),
            1
        );
        drop(log);
        assert!(ui.latest_completed_answer_rendered.is_empty());
    }

    #[tokio::test]
    async fn later_visible_chunk_overrides_older_unrendered_completion_for_turn_fallback() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let tool_call = ToolCallRequest {
            id: "call-tool-only".to_string(),
            name: "shell".to_string(),
            arguments: serde_json::Map::new(),
        };
        ui.handle_event_in_scope(
            1,
            completed_response(
                &session,
                "agent-0",
                "turn-1",
                "",
                FinishReason::ToolCalls,
                vec![tool_call],
                1,
            ),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("tool-only completion has no rendered answer");
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        ui.handle_event_in_scope(
            2,
            answer_chunk(&session, &agent, &turn, Some(61), "later visible response"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("later call's visible chunk is accepted");
        ui.handle_event_in_scope(
            3,
            completion(&session, "agent-0", "turn-1", "later visible response"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("turn terminal does not duplicate the later visible chunk");

        let log = log.lock().expect("thinking log lock");
        assert_eq!(log.answer_writes.len(), 1);
        assert_eq!(
            log.answer_writes[0].2.as_str(),
            "later visible response"
        );
        assert!(log.answer_writes[0].3);
        assert!(!log.writes.iter().any(|(_, content, stream_chunk)| {
            content == "later visible response" && !stream_chunk
        }));
    }

    #[tokio::test]
    async fn plain_surface_in_tui_build_keeps_legacy_call_deduplication() {
        use tokio::io::AsyncReadExt;

        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let (mut output_reader, output_writer) = tokio::io::duplex(128);
        let surface = crate::plain::PlainSurface::new(
            Box::new(tokio::io::BufReader::new(tokio::io::empty())),
            Box::new(output_writer),
        );
        let mut ui = Ui::new(
            scope.clone(),
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(surface),
            EventStreams::subscribe(&scope).expect("event subscriptions"),
            Arc::new(ConfigResolutionContext::new(Some(PathBuf::from(
                "/home/frontend-test",
            )))),
        );
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        ui.handle_event_in_scope(
            1,
            answer_chunk(&session, &agent, &turn, Some(201), "A streamed"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("plain surface displays the first call's chunk");
        ui.handle_event_in_scope(
            2,
            answer_response(&session, &agent, &turn, Some(202), "B accepted"),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("plain surface keeps turn-scoped no-ID deduplication");

        assert!(ui.latest_completed_answer_rendered.is_empty());
        drop(ui);
        let mut output = Vec::new();
        output_reader
            .read_to_end(&mut output)
            .await
            .expect("plain output reaches EOF");
        assert_eq!(String::from_utf8(output).expect("output is UTF-8"), "A streamed\n");
    }

    #[tokio::test]
    async fn registered_identity_output_hook_blocks_live_reconciliation() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let root_agent_scope = session_scope.fork();
        let turn_scope = root_agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        assert!(ui
            .handle_event_in_scope(
                1,
                BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                    session_id: session.clone(),
                    agent_id: agent.clone(),
                    turn_id: turn.clone(),
                    llm_call_id: Some(51),
                    delta: "partial".to_string(),
                })),
                turn_scope.id(),
                turn_scope.lineage(),
            )
            .await
            .expect("partial answer streams"));

        let hook_calls = Arc::new(AtomicUsize::new(0));
        let hook_calls_for_handler = Arc::clone(&hook_calls);
        scope
            .hooks()
            .register(
                &hooks::FRONTEND_ON_OUTPUT_DISPLAY,
                0,
                move |_scope, _payload| {
                    hook_calls_for_handler.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(HookOutcome::Continue) })
                },
            )
            .expect("identity output hook registers before correction decision");
        let anchor = final_reply_anchor(
            &session,
            &agent,
            &turn,
            "record",
            "record",
            None,
            None,
            None,
        );
        ui.handle_event_in_scope(
            2,
            anchored_response_with_call_id(
                &session,
                &agent,
                &turn,
                Some(51),
                anchored_message("accepted completion", anchor),
            ),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("completion leaves hook-owned output untouched");

        assert_eq!(hook_calls.load(Ordering::SeqCst), 0);
        let log = log.lock().expect("thinking log lock");
        assert!(log.reconciliations.is_empty());
        assert_eq!(log.answer_blocks.get(&1).map(String::as_str), Some("partial"));
        assert!(log.marked_replies.is_empty());
        assert_eq!(
            log.answer_lifecycle,
            vec![("close", 1)],
            "the completion closes the original stream without invoking its display hook"
        );
        assert_eq!(log.answer_writes.len(), 1);
    }

    #[tokio::test]
    async fn stale_live_session_scope_does_not_reconcile_a_retained_answer() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let root_agent_scope = session_scope.fork();
        let turn_scope = root_agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        assert!(ui
            .handle_event_in_scope(
                1,
                BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                    session_id: session.clone(),
                    agent_id: agent.clone(),
                    turn_id: turn.clone(),
                    llm_call_id: Some(52),
                    delta: "partial".to_string(),
                })),
                turn_scope.id(),
                turn_scope.lineage(),
            )
            .await
            .expect("partial answer streams"));
        let replacement_session_scope = scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(replacement_session_scope.id(), 1),
        );

        let anchor = final_reply_anchor(
            &session,
            &agent,
            &turn,
            "record",
            "record",
            None,
            None,
            None,
        );
        assert!(!ui
            .handle_event_in_scope(
                2,
                    anchored_response_with_call_id(
                        &session,
                        &agent,
                        &turn,
                        Some(52),
                        anchored_message("accepted completion", anchor),
                    ),
                turn_scope.id(),
                turn_scope.lineage(),
            )
            .await
            .expect("stale completion is fenced before stream cleanup"));

        let log = log.lock().expect("thinking log lock");
        assert!(log.reconciliations.is_empty());
        assert_eq!(log.answer_blocks.get(&1).map(String::as_str), Some("partial"));
        assert!(log.marked_replies.is_empty());
        assert!(
            log.answer_lifecycle.is_empty(),
            "the stale event is rejected before anchor or stream closure"
        );
    }

    #[tokio::test]
    async fn answer_writes_follow_render_hooks_and_require_origin_transcripts() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let redirected = SessionId::new("redirected");
        let hook_redirect = redirected.clone();
        scope
            .hooks()
            .register(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, 0, move |_scope, payload| {
                let hook_redirect = hook_redirect.clone();
                Box::pin(async move {
                    if payload.content == "streamed" {
                        payload.content.push_str(" visible");
                    } else if payload.content == "redirected" {
                        payload.session_id = Some(hook_redirect);
                    } else if payload.content == "suppressed" {
                        payload.content.clear();
                    }
                    Ok(HookOutcome::Continue)
                })
            })
            .expect("output hook registers");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let root_agent_scope = session_scope.fork();
        let turn_scope = root_agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        let streamed_anchor = final_reply_anchor(
            &session,
            &agent,
            &turn,
            "stream-record",
            "stream-record",
            None,
            None,
            None,
        );

        assert!(
            ui.handle_event_in_scope(
                1,
                BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                    session_id: session.clone(),
                    agent_id: agent.clone(),
                    turn_id: turn.clone(),
                    llm_call_id: None,
                    delta: "streamed".to_string(),
                })),
                turn_scope.id(),
                turn_scope.lineage(),
            )
            .await
            .expect("streamed answer writes")
        );
        ui.handle_event_in_scope(
            2,
            anchored_response(
                &session,
                &agent,
                &turn,
                anchored_message("streamed", streamed_anchor),
            ),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("streamed completion handles");

        let clean_anchor = final_reply_anchor(
            &session,
            &agent,
            &turn,
            "clean-record",
            "clean-record",
            None,
            None,
            None,
        );
        ui.handle_event_in_scope(
            3,
            BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                session_id: session.clone(),
                agent_id: agent.clone(),
                turn_id: turn.clone(),
                llm_call_id: None,
                delta: "clean".to_string(),
            })),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("clean stream writes");
        ui.handle_event_in_scope(
            4,
            anchored_response(
                &session,
                &agent,
                &turn,
                anchored_message("clean", clean_anchor.clone()),
            ),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("clean completion marks");

        let redirected_anchor = final_reply_anchor(
            &session,
            &agent,
            &turn,
            "redirect-record",
            "redirect-record",
            None,
            None,
            None,
        );
        ui.handle_event_in_scope(
            5,
            anchored_response(
                &session,
                &agent,
                &turn,
                anchored_message("redirected", redirected_anchor),
            ),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("redirected completion handles");
        let suppressed_anchor = final_reply_anchor(
            &session,
            &agent,
            &turn,
            "suppressed-record",
            "suppressed-record",
            None,
            None,
            None,
        );
        ui.handle_event_in_scope(
            6,
            anchored_response(
                &session,
                &agent,
                &turn,
                anchored_message("suppressed", suppressed_anchor),
            ),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("suppressed completion handles");
        ui.notice("notice").await.expect("notice renders");

        let log = log.lock().expect("thinking log lock");
        assert_eq!(
            log.answer_writes,
            vec![
                (
                    AnswerOrigin {
                        session_id: session.clone(),
                        agent_id: agent.clone(),
                        turn_id: turn.clone(),
                        turn_scope: turn_scope.id(),
                        llm_call_id: None,
                    },
                    Some(session.clone()),
                    "streamed visible".to_string(),
                    true,
                ),
                (
                    AnswerOrigin {
                        session_id: session.clone(),
                        agent_id: agent,
                        turn_id: turn,
                        turn_scope: turn_scope.id(),
                        llm_call_id: None,
                    },
                    Some(session.clone()),
                    "clean".to_string(),
                    true,
                ),
            ]
        );
        assert_eq!(log.marked_replies.len(), 1);
        assert_eq!(log.marked_replies[0].1, clean_anchor);
        assert!(
            log.reconciliations.is_empty(),
            "registered output hooks prevent raw replacement"
        );
        assert!(
            log.answer_blocks
                .values()
                .any(|content| content == "streamed visible"),
            "hook-mutated streamed text remains the retained source"
        );
        assert!(log.writes.iter().any(|(destination, content, _)| {
            destination.as_ref() == Some(&redirected) && content == "redirected"
        }));
        assert!(!log.writes.iter().any(|(_, content, _)| content == "suppressed"));
        assert!(log.writes.iter().any(|(_, content, _)| content == "notice"));
        assert!(ui.answer_output_handles.is_empty());
    }

    #[tokio::test]
    async fn child_metrics_stay_out_of_root_transcript_and_do_not_cross_session_generations() {
        let scope = scope_with(false);
        let session = SessionId::new("s-1");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, Arc::clone(&state), Arc::clone(&log), true);
        let session_scope = scope.fork();
        let root_agent_scope = session_scope.fork();
        let root_turn_scope = root_agent_scope.fork();
        let child_agent_scope = root_turn_scope.fork();
        let child_turn_scope = child_agent_scope.fork();
        let sibling_agent_scope = root_turn_scope.fork();
        let sibling_turn_scope = sibling_agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let root_agent = root_agent_id(&session);
        let child_agent = AgentId::new("child-agent");
        install_agent_context(&root_agent_scope, &session, &root_agent, None, 0);
        for scope in [&child_agent_scope, &sibling_agent_scope] {
            install_agent_context(
                scope,
                &session,
                &child_agent,
                Some(root_agent.clone()),
                1,
            );
        }
        let shared_turn = TurnId::new("reused-turn");
        let root_metrics = turn_metrics(
            "root-record",
            None,
            &root_agent,
            &shared_turn,
            TurnCompletionStatus::Completed,
        );
        ui.handle_event_in_scope(
            1,
            BusEvent::TurnCompleted(Arc::new(TurnCompletedEvent {
                session_id: session.clone(),
                agent_id: root_agent.clone(),
                turn_id: shared_turn.clone(),
                status: TurnCompletionStatus::Failed,
                final_content: None,
                error: None,
                total_usage: TokenUsage::default(),
                turn_metrics: Some(root_metrics),
                operation_id: None,
            })),
            root_turn_scope.id(),
            root_turn_scope.lineage(),
        )
        .await
        .expect("root metrics arrive");

        assert!(
            !deliver_event(
                &mut ui,
                &sibling_turn_scope,
                &topics::LLM_RESPONSE_CHUNK,
                LlmResponseChunkEvent {
                    session_id: session.clone(),
                    agent_id: child_agent.clone(),
                    turn_id: shared_turn.clone(),
                    llm_call_id: None,
                    delta: "new child reply".to_string(),
                },
            )
            .await
        );

        let child_metrics = turn_metrics(
            "child-record",
            Some("root-record"),
            &child_agent,
            &shared_turn,
            TurnCompletionStatus::Completed,
        );
        let child_completion = || {
            BusEvent::SubagentCompleted(Arc::new(SubagentCompletedEvent {
                session_id: session.clone(),
                parent_agent_id: root_agent.clone(),
                child_agent_id: child_agent.clone(),
                status: TurnCompletionStatus::Failed,
                output: "child reply".to_string(),
                total_usage: TokenUsage::default(),
                turn_metrics: Some(child_metrics.clone()),
                operation_id: None,
            }))
        };
        let child_anchor = final_reply_anchor(
            &session,
            &child_agent,
            &shared_turn,
            "child-record",
            "root-record",
            Some("root-record"),
            Some(root_agent.clone()),
            Some(1),
        );
        assert!(
            !deliver_event(
                &mut ui,
                &child_turn_scope,
                &topics::LLM_RESPONSE_COMPLETED,
                LlmResponseCompletedEvent {
                    session_id: session.clone(),
                    agent_id: child_agent.clone(),
                    turn_id: shared_turn.clone(),
                    llm_call_id: None,
                    message: anchored_message("child reply", child_anchor),
                    finish_reason: FinishReason::Stop,
                    usage: TokenUsage::default(),
                },
            )
            .await
        );
        ui.handle_event_in_scope(
            20,
            child_completion(),
            child_agent_scope.id(),
            child_agent_scope.lineage(),
        )
        .await
        .expect("child terminal joins its response metrics");
        ui.handle_event_in_scope(
            22,
            child_completion(),
            child_agent_scope.id(),
            child_agent_scope.lineage(),
        )
        .await
        .expect("duplicate child metrics are ignored");

        let sibling_anchor = final_reply_anchor(
            &session,
            &child_agent,
            &shared_turn,
            "sibling-record",
            "root-record",
            Some("root-record"),
            Some(root_agent.clone()),
            Some(1),
        );
        assert!(
            !deliver_event(
                &mut ui,
                &sibling_turn_scope,
                &topics::LLM_RESPONSE_COMPLETED,
                LlmResponseCompletedEvent {
                    session_id: session.clone(),
                    agent_id: child_agent.clone(),
                    turn_id: shared_turn.clone(),
                    llm_call_id: None,
                    message: anchored_message("new child reply", sibling_anchor),
                    finish_reason: FinishReason::Stop,
                    usage: TokenUsage::default(),
                },
            )
            .await
        );

        {
            let log = log.lock().expect("thinking log lock");
            assert!(log.hydrated_metrics.is_empty());
            assert!(log.marked_replies.is_empty());
            assert!(!log
                .answer_writes
                .iter()
                .any(|(_, _, content, _)| content.contains("child reply")));
            assert!(!log
                .writes
                .iter()
                .any(|(_, content, _)| content.contains("child reply")));
        }
        assert!(ui.pending_turn_footer_records.contains_key(&footer_record_key(
            &session,
            session_scope.id(),
            "root-record",
        )));
        assert!(!ui.pending_turn_footer_records.contains_key(&footer_record_key(
            &session,
            session_scope.id(),
            "sibling-record",
        )));

        let stale_turn = TurnId::new("reattached-turn");
        let stale_child_scope = root_turn_scope.fork();
        install_agent_context(
            &stale_child_scope,
            &session,
            &child_agent,
            Some(root_agent.clone()),
            1,
        );
        let stale_child_turn_scope = stale_child_scope.fork();
        let stale_metrics = turn_metrics(
            "reattached-record",
            Some("root-record"),
            &child_agent,
            &stale_turn,
            TurnCompletionStatus::Completed,
        );
        let stale_completion = || {
            BusEvent::SubagentCompleted(Arc::new(SubagentCompletedEvent {
                session_id: session.clone(),
                parent_agent_id: root_agent.clone(),
                child_agent_id: child_agent.clone(),
                status: TurnCompletionStatus::Completed,
                output: "stale reply".to_string(),
                total_usage: TokenUsage::default(),
                turn_metrics: Some(stale_metrics.clone()),
                operation_id: None,
            }))
        };
        ui.handle_event_in_scope(
            30,
            stale_completion(),
            stale_child_scope.id(),
            stale_child_scope.lineage(),
        )
        .await
        .expect("another exact child scope metric is retained");
        ui.handle_event_in_scope(
            40,
            BusEvent::SessionClosed(Arc::new(SessionClosedEvent {
                session_id: session.clone(),
                reason: "test close".to_string(),
                    operation_id: None,
            })),
            session_scope.id(),
            session_scope.lineage(),
        )
        .await
        .expect("matching session close clears pending records");
        assert!(ui.pending_turn_footer_records.is_empty());
        assert!(!ui
            .handle_event_in_scope(
                39,
                stale_completion(),
                stale_child_scope.id(),
                stale_child_scope.lineage(),
            )
            .await
            .expect("late prior-generation terminal is ignored"));

        let new_session_scope = scope.fork();
        let meta = SessionMeta {
            session_id: session.clone(),
            title: None,
            created_at_ms: 1,
            tags: Vec::new(),
            directory: None,
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        ui.handle_event_in_scope(
            41,
            BusEvent::SessionCreated(Arc::new(SessionCreatedEvent {
                meta,
                scope_id: new_session_scope.id(),
                operation_id: None,
            })),
            new_session_scope.id(),
            new_session_scope.lineage(),
        )
        .await
        .expect("session reattaches under a distinct scope");
        let stale_anchor = final_reply_anchor(
            &session,
            &child_agent,
            &stale_turn,
            "reattached-record",
            "root-record",
            Some("root-record"),
            Some(root_agent),
            Some(1),
        );
        assert!(
            !deliver_event(
                &mut ui,
                &stale_child_turn_scope,
                &topics::LLM_RESPONSE_COMPLETED,
                LlmResponseCompletedEvent {
                    session_id: session.clone(),
                    agent_id: child_agent.clone(),
                    turn_id: stale_turn.clone(),
                    llm_call_id: None,
                    message: anchored_message("stale reply", stale_anchor),
                    finish_reason: FinishReason::Stop,
                    usage: TokenUsage::default(),
                },
            )
            .await
        );
        assert!(!ui.pending_turn_footer_records.contains_key(&footer_record_key(
            &session,
            new_session_scope.id(),
            "reattached-record",
        )));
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
            if tui {
                assert!(
                    help.contains(
                        "  /thinking — expand or collapse provider thinking\n    /thinking\n    /thinking {on|off}"
                    ),
                    "{help}"
                );
                assert_eq!(
                    help.matches("/thinking").count(),
                    3,
                    "local /thinking heading and both grammar forms appear only on the TUI surface: {help}"
                );
                assert!(
                    help.contains(
                        "  /toolresult — choose tool result detail: hidden hides, brief abbreviates, full shows all\n    /toolresult\n    /toolresult {hidden|brief|full}"
                    ),
                    "{help}"
                );
                assert_eq!(
                    help.matches("/toolresult").count(),
                    3,
                    "local /toolresult heading and both grammar forms appear only on the TUI surface: {help}"
                );
            } else {
                assert!(
                    !help.contains("/thinking"),
                    "local /thinking must not appear on the plain surface: {help}"
                );
                assert!(
                    !help.contains("/toolresult"),
                    "local /toolresult must not appear on the plain surface: {help}"
                );
            }
        }
    }

    #[tokio::test]
    async fn indexed_live_footer_reads_exact_active_interval_before_terminal_event() {
        let active_interval_totals = || TurnMetricsTotals {
            completed_responses: 1,
            ..Default::default()
        };
        let session = SessionId::new("active-footer-session");
        let agent = AgentId::new("agent-0");
        let turn = TurnId::new("turn-1");
        let active = TurnMetricsView {
            record: TurnMetricsRecord {
                record_id: "active-root-record".to_string(),
                parent_record_id: None,
                agent_id: agent.clone(),
                turn_id: turn.clone(),
                status: TurnCompletionStatus::Completed,
                completed_at_ms: 200,
                duration_ms: 100,
                totals: active_interval_totals(),
                response_ledger: true,
                intervals: vec![
                    rcode_protocol::TurnInterval {
                        record_id: "active-root-record".to_string(),
                        index: 0,
                        tool_execution_id: Some("active-tool".to_string()),
                        duration_ms: 50,
                        completed_at_ms: 150,
                        totals: active_interval_totals(),
                    },
                    rcode_protocol::TurnInterval {
                        record_id: "active-root-record".to_string(),
                        index: 1,
                        tool_execution_id: None,
                        duration_ms: 50,
                        completed_at_ms: 200,
                        totals: active_interval_totals(),
                    },
                ],
            },
            total_tokens: Some(1),
        };
        let scope = scope_with(false);
        let controller = Arc::new(ActiveStatusController {
            active,
            reads: AtomicUsize::new(0),
        });
        scope
            .register_service::<dyn SessionController>(controller.clone())
            .expect("active controller service registers");
        let state = Arc::new(Mutex::new(CliState::default()));
        lock(&state).focused = Some(session.clone());
        let log = Arc::new(Mutex::new(ThinkingLog::default()));
        let mut ui = ui(&scope, state, log.clone(), true);
        ui.apply_config().expect("initial config applies");
        let session_scope = scope.fork();
        let agent_scope = session_scope.fork();
        let turn_scope = agent_scope.fork();
        ui.live_session_scopes.insert(
            session.clone(),
            LiveSessionScope::new(session_scope.id(), 0),
        );
        let mut anchor = final_reply_anchor(
            &session,
            &agent,
            &turn,
            "active-root-record",
            "active-root-record",
            None,
            None,
            None,
        );
        anchor.interval_index = Some(1);
        ui.handle_event_in_scope(
            1,
            anchored_response(
                &session,
                &agent,
                &turn,
                anchored_message("active answer", anchor.clone()),
            ),
            turn_scope.id(),
            turn_scope.lineage(),
        )
        .await
        .expect("accepted indexed response handles");
        assert_eq!(controller.reads.load(Ordering::SeqCst), 1);
        let log = lock(&log);
        assert_eq!(log.marked_replies.len(), 1);
        assert_eq!(log.marked_replies[0].1, anchor);
        assert_eq!(log.hydrated_metrics.len(), 1);
        assert_eq!(log.hydrated_metrics[0].0, session);
        assert_eq!(log.hydrated_metrics[0].1.len(), 1);
        let selected = &log.hydrated_metrics[0].1[0];
        assert_eq!(selected.record.record_id, "active-root-record");
        assert!(selected.record.response_ledger);
        assert!(selected.record.intervals.is_empty());
        assert_eq!(selected.record.totals.completed_responses, 1);
        assert_eq!(selected.record.status, TurnCompletionStatus::Completed);
    }
}

#[cfg(test)]
mod operation_label_tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use rcode_protocol::OperationMessage;

    type RecordedWrite = (OutputKind, String, usize);

    struct RecordingSurface {
        #[cfg(feature = "tui")]
        tui: bool,
        writes: Arc<Mutex<Vec<RecordedWrite>>>,
    }

    #[async_trait::async_trait]
    impl Surface for RecordingSurface {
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

        async fn write_operation(
            &mut self,
            kind: OutputKind,
            content: &str,
            _stream_chunk: bool,
            _notification_kind: &'static str,
            _status: ActivityStatus,
            prefix_len: usize,
        ) -> CoreResult<()> {
            self.writes
                .lock()
                .expect("recorded writes lock")
                .push((kind, content.to_string(), prefix_len));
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

        #[cfg(feature = "tui")]
        fn supports_status_bar(&self) -> bool {
            self.tui
        }
    }

    fn new_ui(_tui: bool) -> (Ui, Arc<Mutex<Vec<RecordedWrite>>>) {
        let scope = Scope::new_root(ConfigDocument::new());
        let writes = Arc::new(Mutex::new(Vec::new()));
        let surface = RecordingSurface {
            #[cfg(feature = "tui")]
            tui: _tui,
            writes: Arc::clone(&writes),
        };
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let ui = Ui::new(
            scope,
            Arc::new(Mutex::new(CliState::default())),
            Arc::new(DrainControl::new()),
            Box::new(surface),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        (ui, writes)
    }

    const COMPACT_FAILURE_BODY: &str = "Failed to compact context: native compaction is unavailable for manual requests; incremental summary needs more completed conversation history";
    const SESSION_FAILURE_BODY: &str = "Failed to create session: session directory '/work/missing' cannot be accessed: No such file or directory (os error 2)";

    // Spec: CLI-API-06, CLI-ACC-22
    #[tokio::test]
    async fn self_compact_and_session_failures_render_exact_label_body_and_byte_prefix_len() {
        let (mut plain_ui, plain_writes) = new_ui(false);
        assert_eq!(plain_ui.operation_source.kind(), "plain");

        let compact = OperationMessage::background(
            plain_ui.operation_source,
            ActivityStatus::Failed,
            rcode_protocol::operation_message_kinds::CONTEXT_COMPACT,
            COMPACT_FAILURE_BODY.to_string(),
        );
        assert!(!compact.content.starts_with('['));
        assert_eq!(compact.content, COMPACT_FAILURE_BODY);
        assert!(plain_ui
            .render_operation_message(&compact)
            .await
            .expect("compact failure renders"));

        let session = OperationMessage::background(
            plain_ui.operation_source,
            ActivityStatus::Failed,
            rcode_protocol::operation_message_kinds::SESSION_CREATE,
            SESSION_FAILURE_BODY.to_string(),
        );
        assert!(!session.content.starts_with('['));
        assert!(plain_ui
            .render_operation_message(&session)
            .await
            .expect("session failure renders"));

        {
            let recorded = plain_writes.lock().expect("recorded writes lock");
            assert_eq!(recorded.len(), 2);
            assert_eq!(
                recorded[0],
                (
                    OutputKind::Error,
                    format!("[you · cli] {COMPACT_FAILURE_BODY}"),
                    "[you · cli]".len(),
                )
            );
            assert_eq!(
                recorded[1],
                (
                    OutputKind::Error,
                    format!("[you · cli] {SESSION_FAILURE_BODY}"),
                    "[you · cli]".len(),
                )
            );
        }

        #[cfg(feature = "tui")]
        {
            let (mut tui_ui, tui_writes) = new_ui(true);
            assert_eq!(tui_ui.operation_source.kind(), "tui");
            let compact_tui = OperationMessage::background(
                tui_ui.operation_source,
                ActivityStatus::Failed,
                rcode_protocol::operation_message_kinds::CONTEXT_COMPACT,
                COMPACT_FAILURE_BODY.to_string(),
            );
            let session_tui = OperationMessage::background(
                tui_ui.operation_source,
                ActivityStatus::Failed,
                rcode_protocol::operation_message_kinds::SESSION_CREATE,
                SESSION_FAILURE_BODY.to_string(),
            );
            tui_ui
                .render_operation_message(&compact_tui)
                .await
                .expect("TUI compact failure renders");
            tui_ui
                .render_operation_message(&session_tui)
                .await
                .expect("TUI session failure renders");
            let recorded = tui_writes.lock().expect("TUI recorded writes lock");
            assert_eq!(
                *recorded,
                vec![
                    (
                        OutputKind::Error,
                        format!("[you · tui] {COMPACT_FAILURE_BODY}"),
                        "[you · tui]".len(),
                    ),
                    (
                        OutputKind::Error,
                        format!("[you · tui] {SESSION_FAILURE_BODY}"),
                        "[you · tui]".len(),
                    ),
                ]
            );
        }
    }

    // Spec: CLI-API-06, CLI-ACC-22
    #[tokio::test]
    async fn operation_message_label_table_and_output_kinds_match_local_renderer_policy() {
        let (mut ui, writes) = new_ui(false);
        let other_plain = OperationSource::cli(false);
        let other_tui = OperationSource::cli(true);
        let rpc = OperationSource::rpc();
        assert_ne!(other_plain, ui.operation_source);
        let identity_of = |source: OperationSource| {
            let id = source.to_string();
            id.split_once(':').map(|(_, rest)| rest.to_string()).unwrap_or_default()
        };

        let cases = [
            (ui.operation_source, "[you · cli]".to_string()),
            (other_plain, format!("[cli #{}]", identity_of(other_plain))),
            (other_tui, format!("[tui #{}]", identity_of(other_tui))),
            (rpc, format!("[rpc #{}]", identity_of(rpc))),
            (OperationSource::Watcher, "[file watcher]".to_string()),
            (OperationSource::Signal, "[signal]".to_string()),
            (OperationSource::Internal, "[internal]".to_string()),
        ];

        for (source, expected_label) in cases {
            assert_eq!(ui.operation_message_source_label(source), expected_label);
            let message = OperationMessage::background(
                source,
                ActivityStatus::Succeeded,
                rcode_protocol::operation_message_kinds::CONFIG_RELOAD,
                "safe summary".to_string(),
            );
            ui.render_operation_message(&message)
                .await
                .expect("operation message renders");
            let last = writes
                .lock()
                .expect("recorded writes lock")
                .last()
                .cloned()
                .expect("write recorded");
            assert_eq!(last.0, OutputKind::Notice);
            assert_eq!(last.1, format!("{expected_label} safe summary"));
            assert_eq!(last.2, expected_label.len());
        }

        for (status, expected_kind) in [
            (ActivityStatus::Failed, OutputKind::Error),
            (ActivityStatus::Cancelled, OutputKind::Error),
            (ActivityStatus::Succeeded, OutputKind::Notice),
            (ActivityStatus::NoOp, OutputKind::Notice),
            (ActivityStatus::Partial, OutputKind::Notice),
        ] {
            let message = OperationMessage::background(
                OperationSource::Signal,
                status,
                rcode_protocol::operation_message_kinds::CONTEXT_COMPACT,
                "Context operation cancelled".to_string(),
            );
            ui.render_operation_message(&message)
                .await
                .expect("status message renders");
            let last = writes
                .lock()
                .expect("recorded writes lock")
                .last()
                .cloned()
                .expect("write recorded");
            assert_eq!(last.0, expected_kind);
            assert_eq!(last.1, "[signal] Context operation cancelled");
            assert_eq!(last.2, "[signal]".len());
        }
    }
}

#[cfg(test)]
mod ws_notice_tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{
        ActivityCompletedEvent, OperationMessage, WorkspaceScopes,
    };
    use std::sync::Mutex as StdMutex;
    use std::time::Duration;

    type WorkspaceBindings = HashMap<(SessionId, ScopeId), Scope>;

    struct StubWorkspaceScopes {
        bindings: Arc<StdMutex<WorkspaceBindings>>,
    }

    impl WorkspaceScopes for StubWorkspaceScopes {
        fn workspace_for_session(
            &self,
            session_id: &SessionId,
            session_scope: ScopeId,
        ) -> Option<Scope> {
            self.bindings
                .lock()
                .expect("bindings lock")
                .get(&(session_id.clone(), session_scope))
                .cloned()
        }

        fn workspace_for_directory(&self, _canonical_cwd: &str) -> Option<Scope> {
            None
        }
    }

    #[derive(Default)]
    struct NoticeCapture {
        notices: Vec<OperationNoticeDelivery>,
        syncs: Vec<(Vec<ScopeId>, Option<ScopeId>)>,
        writes: Vec<String>,
    }

    struct StubSurface {
        tui_like: bool,
        capture: Arc<StdMutex<NoticeCapture>>,
    }

    #[async_trait::async_trait]
    impl Surface for StubSurface {
        fn accepts_input_while_busy(&self) -> bool {
            true
        }

        fn isolates_session_transcripts(&self) -> bool {
            self.tui_like
        }

        async fn write(
            &mut self,
            _kind: OutputKind,
            content: &str,
            _stream_chunk: bool,
        ) -> CoreResult<()> {
            self.capture
                .lock()
                .expect("capture lock")
                .writes
                .push(content.to_string());
            Ok(())
        }

        async fn record_operation_notice(
            &mut self,
            notice: OperationNoticeDelivery,
        ) -> CoreResult<()> {
            self.capture
                .lock()
                .expect("capture lock")
                .notices
                .push(notice);
            Ok(())
        }

        async fn sync_workspace_notices(
            &mut self,
            live_workspaces: &[ScopeId],
            focused_workspace: Option<ScopeId>,
        ) -> CoreResult<()> {
            self.capture
                .lock()
                .expect("capture lock")
                .syncs
                .push((live_workspaces.to_vec(), focused_workspace));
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

    struct Harness {
        root: Scope,
        ui: Ui,
        bindings: Arc<StdMutex<WorkspaceBindings>>,
        capture: Arc<StdMutex<NoticeCapture>>,
    }

    fn harness(tui_like: bool, register_service: bool) -> Harness {
        let root = Scope::new_root(ConfigDocument::new());
        let bindings = Arc::new(StdMutex::new(WorkspaceBindings::new()));
        if register_service {
            let service: Arc<dyn WorkspaceScopes> = Arc::new(StubWorkspaceScopes {
                bindings: Arc::clone(&bindings),
            });
            root.register_service::<dyn WorkspaceScopes>(service)
                .expect("register WorkspaceScopes");
        }
        let events = EventStreams::subscribe(&root).expect("event subscriptions");
        let capture = Arc::new(StdMutex::new(NoticeCapture::default()));
        let surface = StubSurface {
            tui_like,
            capture: Arc::clone(&capture),
        };
        let ui = Ui::new(
            root.clone(),
            Arc::new(Mutex::new(CliState::default())),
            Arc::new(DrainControl::new()),
            Box::new(surface),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        Harness {
            root,
            ui,
            bindings,
            capture,
        }
    }

    impl Harness {
        fn add_live(&mut self, session: &SessionId, session_scope: ScopeId, ws: Option<&Scope>) {
            self.ui.live_session_scopes.insert(
                session.clone(),
                LiveSessionScope::new(session_scope, 1),
            );
            if let Some(ws) = ws {
                self.bindings
                    .lock()
                    .expect("bindings lock")
                    .insert((session.clone(), session_scope), ws.clone());
            }
        }

        fn remove_live(&mut self, session: &SessionId, session_scope: ScopeId) {
            self.ui.live_session_scopes.remove(session);
            self.bindings
                .lock()
                .expect("bindings lock")
                .remove(&(session.clone(), session_scope));
        }

        fn set_focus(&self, session: Option<&SessionId>) {
            lock(&self.ui.state).focused = session.cloned();
        }

        async fn next_envelope(&mut self) -> SequencedBusEvent {
            tokio::time::timeout(Duration::from_secs(2), self.ui.events.next())
                .await
                .expect("event arrives before timeout")
                .expect("stream open")
                .expect("one event")
        }

        async fn deliver(&mut self, sequenced: SequencedBusEvent) -> bool {
            self.ui
                .handle_event_in_scope(
                    sequenced.id,
                    sequenced.event,
                    sequenced.scope_id,
                    sequenced.scope_lineage,
                )
                .await
                .expect("event handled")
        }

        fn notice_count(&self) -> usize {
            self.capture.lock().expect("capture lock").notices.len()
        }

        fn subscribed_workspaces(&self) -> Vec<ScopeId> {
            let mut ids = self.ui.events.workspace_subscription_ids();
            ids.sort_by_key(|id| id.raw());
            ids
        }
    }

    async fn publish_op(scope: &Scope, source: OperationSource, body: &str) -> u64 {
        let message = OperationMessage::background(
            source,
            ActivityStatus::Succeeded,
            rcode_protocol::operation_message_kinds::CONFIG_RELOAD,
            body.to_string(),
        );
        scope
            .event_bus()
            .publish(&topics::OPERATION_MESSAGE, scope, "test", None, message)
            .await
            .expect("operation.message published")
    }

    // Spec: CLI-ACC-28(1), CLI-API-01, CLI-API-03, PROTO-API-06
    #[tokio::test]
    async fn ws_notice_shared_exact_subscription_and_root_exact_isolation() {
        let mut h = harness(true, true);
        let w_scope = h.root.fork();
        let v_scope = h.root.fork();
        let s_a1 = h.root.fork();
        let s_a2 = h.root.fork();
        let s_b = h.root.fork();
        let s_u = h.root.fork();
        let (a1, a2) = (SessionId::new("ws-a1"), SessionId::new("ws-a2"));
        let (b, u) = (SessionId::new("ws-b"), SessionId::new("ws-u"));
        h.add_live(&a1, s_a1.id(), Some(&w_scope));
        h.add_live(&a2, s_a2.id(), Some(&w_scope));
        h.add_live(&b, s_b.id(), Some(&v_scope));
        h.add_live(&u, s_u.id(), None);
        h.ui.sync_workspace_associations().await.expect("sync");

        // A1 and A2 share exactly one Exact(W) subscription; U has none.
        let mut expected = vec![w_scope.id(), v_scope.id()];
        expected.sort_by_key(|id| id.raw());
        assert_eq!(h.subscribed_workspaces(), expected);
        assert_ne!(w_scope.id(), h.root.id());

        // Session-scope publication is never matched by root Exact or Workspace Exact.
        publish_op(&s_a1, OperationSource::Internal, "session-only").await;
        assert!(tokio::time::timeout(Duration::from_millis(60), h.ui.events.next())
            .await
            .is_err());

        // Same source and identical content are two distinct envelopes: stored twice, not per session.
        let source = OperationSource::Internal;
        publish_op(&w_scope, source, "same summary").await;
        publish_op(&w_scope, source, "same summary").await;
        for _ in 0..2 {
            let ev = h.next_envelope().await;
            assert_eq!(ev.scope_id, w_scope.id());
            assert_eq!(ev.scope_lineage.as_ref(), &[h.root.id(), w_scope.id()]);
            assert!(h.deliver(ev).await);
        }
        assert_eq!(h.notice_count(), 2);
        {
            let cap = h.capture.lock().expect("capture lock");
            assert!(cap.writes.is_empty(), "notices never enter ordinary/per-session write path");
            assert!(cap
                .notices
                .iter()
                .all(|n| n.origin_scope_id == w_scope.id() && n.root_scope_id == h.root.id()));
            assert_ne!(cap.notices[0].event_id, cap.notices[1].event_id);
        }

        // Root-origin publication goes to Global route with root origin_scope_id.
        publish_op(&h.root, source, "global summary").await;
        let ev = h.next_envelope().await;
        assert!(h.deliver(ev).await);
        assert_eq!(h.notice_count(), 3);
        assert_eq!(
            h.capture.lock().expect("capture lock").notices[2].origin_scope_id,
            h.root.id()
        );

        // Unassociated origin passed directly is rejected without global fallback.
        let other = h.root.fork();
        let before = h.notice_count();
        assert!(!h
            .ui
            .handle_operation_message(
                &OperationMessage::background(
                    source,
                    ActivityStatus::Succeeded,
                    rcode_protocol::operation_message_kinds::CONFIG_RELOAD,
                    "foreign".to_string(),
                ),
                other.id(),
                999_999,
            )
            .await
            .expect("handled"));
        assert_eq!(h.notice_count(), before);
    }

    // Spec: CLI-ACC-28(6), CLI-API-03
    #[tokio::test]
    async fn ws_notice_plain_writes_live_only_when_focused_associated_and_never_replays() {
        let mut h = harness(false, true);
        let w_scope = h.root.fork();
        let v_scope = h.root.fork();
        let s_a1 = h.root.fork();
        let s_b = h.root.fork();
        let (a1, b) = (SessionId::new("plain-a1"), SessionId::new("plain-b"));
        h.add_live(&a1, s_a1.id(), Some(&w_scope));
        h.add_live(&b, s_b.id(), Some(&v_scope));
        h.ui.sync_workspace_associations().await.expect("sync");

        // Focused on A1: workspace message prints live at most once.
        h.set_focus(Some(&a1));
        h.ui.sync_workspace_associations().await.expect("focus sync");
        publish_op(&w_scope, OperationSource::Internal, "w1").await;
        let ev = h.next_envelope().await;
        assert!(h.deliver(ev).await);
        assert_eq!(h.notice_count(), 1);

        // Focused on B (other workspace): W message is dropped with no root/global fallback.
        h.set_focus(Some(&b));
        publish_op(&w_scope, OperationSource::Internal, "w2").await;
        let ev = h.next_envelope().await;
        assert!(!h.deliver(ev).await);
        assert_eq!(h.notice_count(), 1);

        // Late focus / switch back to A1 never replays the missed message.
        h.set_focus(Some(&a1));
        h.ui.sync_workspace_associations().await.expect("refocus sync");
        assert_eq!(h.notice_count(), 1);

        // Unfocused: workspace message dropped; root/global message still prints live.
        h.set_focus(None);
        publish_op(&w_scope, OperationSource::Internal, "w3").await;
        let ev = h.next_envelope().await;
        assert!(!h.deliver(ev).await);
        assert_eq!(h.notice_count(), 1);
        publish_op(&h.root, OperationSource::Internal, "root-live").await;
        let ev = h.next_envelope().await;
        assert!(h.deliver(ev).await);
        assert_eq!(h.notice_count(), 2);
        assert_eq!(
            h.capture.lock().expect("capture lock").notices[1].origin_scope_id,
            h.root.id()
        );
    }

    // Spec: CLI-ACC-28(3), PROTO-API-06
    #[tokio::test]
    async fn ws_notice_last_association_release_retires_subscription_and_rebind_is_fresh() {
        let mut h = harness(true, true);
        let w1 = h.root.fork();
        let s_a1 = h.root.fork();
        let s_a2 = h.root.fork();
        let (a1, a2) = (SessionId::new("rel-a1"), SessionId::new("rel-a2"));
        h.add_live(&a1, s_a1.id(), Some(&w1));
        h.add_live(&a2, s_a2.id(), Some(&w1));
        h.set_focus(Some(&a1));
        h.ui.sync_workspace_associations().await.expect("initial sync");
        assert_eq!(h.subscribed_workspaces(), vec![w1.id()]);

        // Removing A1 keeps W1 alive through A2's remaining association.
        h.remove_live(&a1, s_a1.id());
        // Closing the focused live session A1 also moves focus away from A1.
        h.set_focus(None);
        h.ui.sync_workspace_associations().await.expect("after A1 release");
        assert_eq!(h.subscribed_workspaces(), vec![w1.id()]);

        // Releasing A2's binding releases the last live association and drops the receiver.
        h.remove_live(&a2, s_a2.id());
        h.ui.sync_workspace_associations().await.expect("after last release");
        assert!(h.subscribed_workspaces().is_empty());
        let last_sync = h
            .capture
            .lock()
            .expect("capture lock")
            .syncs
            .last()
            .cloned()
            .expect("sync recorded");
        assert!(last_sync.0.is_empty());

        // A fresh Workspace Scope for the same directory gets a fresh ScopeId and subscription;
        // a stale session-scope binding fails the incarnation fence.
        let w2 = h.root.fork();
        assert_ne!(w1.id(), w2.id());
        h.add_live(&a1, s_a1.id(), Some(&w2));
        // Binding only the OLD session ScopeId under current live_session_scopes misses the fence.
        h.bindings
            .lock()
            .expect("bindings lock")
            .remove(&(a1.clone(), s_a1.id()));
        h.bindings
            .lock()
            .expect("bindings lock")
            .insert((a1.clone(), Scope::new_root(ConfigDocument::new()).id()), w1.clone());
        h.ui.sync_workspace_associations().await.expect("stale fence sync");
        assert!(h.subscribed_workspaces().is_empty());

        // Correct live scope association subscribes W2 and never resurrects W1.
        h.bindings
            .lock()
            .expect("bindings lock")
            .insert((a1.clone(), s_a1.id()), w2.clone());
        h.ui.sync_workspace_associations().await.expect("fresh rebind sync");
        assert_eq!(h.subscribed_workspaces(), vec![w2.id()]);
        assert_eq!(
            h.capture
                .lock()
                .expect("capture lock")
                .syncs
                .last()
                .cloned()
                .unwrap()
                .1,
            None
        );
        h.set_focus(Some(&a1));
        h.ui.sync_workspace_associations().await.expect("focus W2 sync");
        assert_eq!(
            h.capture
                .lock()
                .expect("capture lock")
                .syncs
                .last()
                .cloned()
                .unwrap()
                .1,
            Some(w2.id())
        );
    }

    // Spec: CLI-ACC-28(1,8), CLI-API-09, PROTO-API-06
    #[tokio::test]
    async fn ws_notice_activity_completed_cleans_correlation_silently_and_unbound_has_no_route() {
        let mut h = harness(false, true);
        let w_scope = h.root.fork();
        let s_u = h.root.fork();
        let u = SessionId::new("unbound-u");
        // Unbound U has workspace_for_session -> None: no subscription even though live.
        h.add_live(&u, s_u.id(), None);
        h.ui.sync_workspace_associations().await.expect("unbound sync");
        assert!(h.subscribed_workspaces().is_empty());
        assert_eq!(
            h.capture.lock().expect("capture lock").syncs.last().unwrap().1,
            None
        );

        // Bind W for A1 so activity.completed on W_scope exercises workspace origin routing.
        let s_a1 = h.root.fork();
        let a1 = SessionId::new("act-a1");
        h.add_live(&a1, s_a1.id(), Some(&w_scope));
        h.set_focus(Some(&u));
        h.ui.sync_workspace_associations().await.expect("bound sync");
        assert_eq!(h.subscribed_workspaces(), vec![w_scope.id()]);

        let tracked = h.ui.issue_operation_id().expect("operation id");
        let other = h.ui.issue_operation_id().expect("other operation id");
        h.ui.active_operations.insert(tracked.clone());
        h.ui.active_operations.insert(other.clone());

        let activity = ActivityCompletedEvent {
            operation_id: tracked.clone(),
            kind: "config.set_project".to_string(),
            status: ActivityStatus::Succeeded,
            session_id: None,
        };
        let wire = serde_json::to_value(&activity).expect("activity serializes");
        assert!(wire.get("cwd").is_none());
        assert!(wire.get("workspace_id").is_none());
        assert!(wire.get("session_id").is_none());

        w_scope
            .event_bus()
            .publish(
                &topics::ACTIVITY_COMPLETED,
                &w_scope,
                "test",
                None,
                activity,
            )
            .await
            .expect("activity published");
        let ev = h.next_envelope().await;
        assert_eq!(ev.scope_id, w_scope.id());
        assert!(!h.deliver(ev).await);
        assert!(!h.ui.active_operations.contains(&tracked));
        assert!(h.ui.active_operations.contains(&other));
        assert_eq!(h.notice_count(), 0);
        assert!(h.capture.lock().expect("capture lock").writes.is_empty());

        // Missing WorkspaceScopes service entirely: zero workspace subscriptions and zero fallback.
        let mut plain_no_svc = harness(false, false);
        plain_no_svc.add_live(&a1, s_a1.id(), Some(&w_scope));
        plain_no_svc
            .ui
            .sync_workspace_associations()
            .await
            .expect("no service sync");
        assert!(plain_no_svc.subscribed_workspaces().is_empty());
    }
}

#[path = "workspace_move.rs"]
mod workspace_move;

#[cfg(test)]
#[path = "move_tests.rs"]
mod move_tests;

#[cfg(all(test, feature = "tui"))]
#[path = "focus_tests.rs"]
mod focus_tests;

#[cfg(test)]
#[path = "w10_tests.rs"]
mod w10_tests;

#[cfg(all(test, feature = "tui"))]
#[path = "tool_preview_tests.rs"]
mod tool_preview_tests;

#[cfg(test)]
mod approval_tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{
        ApprovalBroker, ApprovalDecision, ApprovalOperation, ApprovalRequest,
        ApprovalUnavailable, ShellOperationKind,
    };
    use tokio::sync::mpsc;

    struct ApprovalSurface {
        shown: mpsc::UnboundedSender<Vec<ApprovalRequest>>,
        input: mpsc::UnboundedReceiver<InputEvent>,
        fail_approval: bool,
        active: Option<String>,
    }

    #[async_trait::async_trait]
    impl Surface for ApprovalSurface {
        fn accepts_input_while_busy(&self) -> bool { true }
        fn interactive_approvals(&self) -> bool { true }
        fn active_approval_id(&self) -> Option<&str> {
            self.active.as_deref()
        }
        async fn set_approvals(&mut self, requests: &[ApprovalRequest]) -> CoreResult<()> {
            if self.fail_approval && !requests.is_empty() {
                return Err(CoreError::External {
                    extension: "frontend_cli".into(),
                    message: "approval presentation failed".into(),
                });
            }
            self.active = requests.first().map(|request| request.request_id.clone());
            let _ = self.shown.send(requests.to_vec());
            Ok(())
        }
        async fn write(&mut self, _: OutputKind, _: &str, _: bool) -> CoreResult<()> { Ok(()) }
        async fn finish_stream(&mut self) -> CoreResult<()> { Ok(()) }
        async fn show_prompt(&mut self, _: &str) -> CoreResult<()> { Ok(()) }
        async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> { Ok(self.input.recv().await) }
        fn sync(&mut self, _: &UiView<'_>) -> CoreResult<()> { Ok(()) }
    }

    fn operation(command: &str) -> ApprovalOperation {
        ApprovalOperation::Shell {
            kind: ShellOperationKind::External,
            target: "echo".into(),
            args: vec!["hello".into()],
            cwd: "/tmp".into(),
            command: command.into(),
            shell_type: "bash".into(),
        }
    }

    fn ui_with(
        owner: Arc<ApprovalOwner>,
        fail_approval: bool,
    ) -> (Ui, mpsc::UnboundedReceiver<Vec<ApprovalRequest>>, mpsc::UnboundedSender<InputEvent>) {
        let scope = Scope::new_root(ConfigDocument::new());
        let events = EventStreams::subscribe(&scope).unwrap();
        let (shown_tx, shown_rx) = mpsc::unbounded_channel();
        let (input_tx, input_rx) = mpsc::unbounded_channel();
        let mut ui = Ui::new(
            scope, Arc::new(Mutex::new(CliState::default())), Arc::new(DrainControl::new()),
            Box::new(ApprovalSurface { shown: shown_tx, input: input_rx, fail_approval, active: None }), events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        ui.set_approval_owner(Some(owner));
        (ui, shown_rx, input_tx)
    }

    fn ui(
        owner: Arc<ApprovalOwner>,
    ) -> (Ui, mpsc::UnboundedReceiver<Vec<ApprovalRequest>>, mpsc::UnboundedSender<InputEvent>) {
        ui_with(owner, false)
    }

    #[tokio::test]
    async fn approval_is_serviced_while_awaiting_command_result() {
        let broker = ApprovalBroker::new();
        let owner = Arc::new(broker.subscribe_general().unwrap());
        let (mut ui, mut shown, input) = ui(owner);
        let decision = broker.request(
            SessionId::new("background"), AgentId::new("child"), TurnId::new("turn"),
            "call".into(), "echo greeting", operation("echo hello"),
        );
        let responder = tokio::spawn(async move {
            let requests = shown.recv().await.unwrap();
            assert_eq!(requests.len(), 1);
            let request = requests.into_iter().next().unwrap();
            assert_eq!(request.agent_id, AgentId::new("child"));
            assert_eq!(request.description, "echo greeting");
            input.send(InputEvent::Approval {
                request_id: request.request_id, allow: false, advice: Some("try read".into()),
            }).unwrap();
        });
        let result = ui.await_with_events(async move { Ok(decision.await) }).await.unwrap().unwrap();
        assert_eq!(result, ApprovalDecision::Deny(Some("try read".into())));
        responder.await.unwrap();
    }

    #[tokio::test]
    async fn explicit_allow_is_single_use_and_dropped_ui_disconnects_remaining_requests() {
        let broker = ApprovalBroker::new();
        let owner = Arc::new(broker.subscribe_general().unwrap());
        let (mut ui, _shown, _input) = ui(owner);
        let first = broker.request(SessionId::new("session"), AgentId::new("child"), TurnId::new("turn"), "first".into(), "run first command", operation("echo hello"));
        let second = broker.request(SessionId::new("session"), AgentId::new("child"), TurnId::new("turn"), "second".into(), "run second command", operation("echo hello"));
        ui.refresh_approvals().await.unwrap();
        let first_id = ui.surface.active_approval_id().unwrap().to_owned();
        ui.respond_approval(first_id.clone(), true, None).await.unwrap();
        assert_eq!(first.await, ApprovalDecision::Allow);
        let second_id = ui.approval_owner.as_ref().unwrap().snapshot()[0].request_id.clone();
        assert_eq!(ui.surface.active_approval_id(), Some(second_id.as_str()));
        ui.respond_approval(first_id, true, None).await.unwrap();
        assert_eq!(ui.approval_owner.as_ref().unwrap().snapshot().len(), 1);
        ui.disconnect_approvals().await.unwrap();
        assert_eq!(
            second.await,
            ApprovalDecision::Unavailable(ApprovalUnavailable::Disconnected)
        );
        assert!(ui.surface.active_approval_id().is_none());
    }

    #[tokio::test]
    async fn explicit_ctrl_c_denies_while_quit_disconnects() {
        let broker = ApprovalBroker::new();
        let owner = Arc::new(broker.subscribe_general().unwrap());
        let (mut ctrl_c_ui, mut shown, input) = ui(owner);
        let denied = broker.request(
            SessionId::new("session"), AgentId::new("child"), TurnId::new("turn"),
            "ctrl-c".into(), "echo greeting", operation("echo hello"),
        );
        let responder = tokio::spawn(async move {
            let _requests = shown.recv().await.unwrap();
            input.send(InputEvent::Interrupt).unwrap();
        });
        let result = ctrl_c_ui
            .await_with_events(async move { Ok(denied.await) })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result, ApprovalDecision::Deny(None));
        responder.await.unwrap();

        let broker = ApprovalBroker::new();
        let owner = Arc::new(broker.subscribe_general().unwrap());
        let (mut quit_ui, mut shown, input) = ui(owner);
        let disconnected = broker.request(
            SessionId::new("session"), AgentId::new("child"), TurnId::new("turn"),
            "quit".into(), "echo greeting", operation("echo hello"),
        );
        let responder = tokio::spawn(async move {
            let _requests = shown.recv().await.unwrap();
            input.send(InputEvent::Quit).unwrap();
        });
        let result = quit_ui.await_with_events(async move { Ok(disconnected.await) }).await.unwrap().unwrap();
        assert_eq!(
            result,
            ApprovalDecision::Unavailable(ApprovalUnavailable::Disconnected)
        );
        responder.await.unwrap();
    }

    #[tokio::test]
    async fn stale_response_cannot_affect_replacement_or_other_session() {
        let broker = ApprovalBroker::new();
        let owner = Arc::new(broker.subscribe_general().unwrap());
        let (mut ui, _shown, _input) = ui(Arc::clone(&owner));
        let first = broker.request(SessionId::new("one"), AgentId::new("child"), TurnId::new("turn"), "first".into(), "run first command", operation("echo hello"));
        ui.refresh_approvals().await.unwrap();
        let stale = owner.snapshot()[0].request_id.clone();
        let second = broker.request(SessionId::new("two"), AgentId::new("child"), TurnId::new("turn"), "second".into(), "run second command", operation("echo hello"));
        drop(first);
        ui.refresh_approvals().await.unwrap();
        ui.respond_approval(stale, true, None).await.unwrap();
        assert_eq!(owner.snapshot().len(), 1);
        broker.close_session(&SessionId::new("one"));
        assert_eq!(owner.snapshot().len(), 1);
        broker.close_session(&SessionId::new("two"));
        assert_eq!(
            second.await,
            ApprovalDecision::Unavailable(ApprovalUnavailable::SessionClosed)
        );
        ui.refresh_approvals().await.unwrap();
        assert!(ui.surface.active_approval_id().is_none());
    }

    #[tokio::test]
    async fn presentation_delivery_failure_is_reported_delivery_failed() {
        let broker = ApprovalBroker::new();
        let owner = Arc::new(broker.subscribe_general().unwrap());
        let (mut ui, _shown, _input) = ui_with(owner, true);
        let decision = broker.request(
            SessionId::new("session"), AgentId::new("child"), TurnId::new("turn"),
            "delivery".into(), "echo greeting", operation("echo hello"),
        );
        assert!(ui.refresh_approvals().await.is_err());
        assert_eq!(
            decision.await,
            ApprovalDecision::Unavailable(ApprovalUnavailable::DeliveryFailed)
        );
        assert!(ui.surface.active_approval_id().is_none());
    }

    #[tokio::test]
    async fn queued_approvals_present_in_arrival_order_and_only_active_is_actionable() {
        let broker = ApprovalBroker::new();
        let owner = Arc::new(broker.subscribe_general().unwrap());
        let (mut ui, mut shown, _input) = ui(owner);
        let first = broker.request(
            SessionId::new("one"), AgentId::new("child"), TurnId::new("turn-1"),
            "first".into(), "echo one", operation("echo one"),
        );
        ui.refresh_approvals().await.unwrap();
        let first_snapshot = shown.recv().await.unwrap();
        assert_eq!(first_snapshot.len(), 1);
        assert_eq!(first_snapshot[0].description, "echo one");
        let first_id = first_snapshot[0].request_id.clone();

        let second = broker.request(
            SessionId::new("two"), AgentId::new("child"), TurnId::new("turn-2"),
            "second".into(), "echo two", operation("echo two"),
        );
        ui.refresh_approvals().await.unwrap();
        let queued = shown.recv().await.unwrap();
        assert_eq!(queued.len(), 2);
        assert_eq!(queued[0].request_id, first_id);
        let second_id = queued[1].request_id.clone();
        assert_eq!(ui.surface.active_approval_id(), Some(first_id.as_str()));

        ui.respond_approval(second_id.clone(), true, None)
            .await
            .unwrap();
        let pending = ui.approval_owner.as_ref().unwrap().snapshot();
        assert_eq!(pending.len(), 2, "inactive request response must be ignored");

        ui.handle_approval_wait_input(Ok(Some(InputEvent::Interrupt)))
            .await
            .unwrap();
        assert_eq!(first.await, ApprovalDecision::Deny(None));
        assert_eq!(ui.surface.active_approval_id(), Some(second_id.as_str()));

        ui.respond_approval(second_id, true, None)
            .await
            .unwrap();
        assert_eq!(second.await, ApprovalDecision::Allow);
        assert!(ui.surface.active_approval_id().is_none());
    }
}
