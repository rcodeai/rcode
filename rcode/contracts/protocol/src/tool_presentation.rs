//! Display-only tool presentation snapshots, compact persistence metadata, and paging.
//!
//! Spec: PROTO-API-13

use crate::domain::root_agent_id;
use crate::{
    AgentEventOwner, AgentId, BgTaskFuture, BgTaskReport, BgTaskStatus, DialogMessage, Role,
    SessionId, Tool, ToolCallRequest, ToolCallResult, ToolRegistry, TurnId, TurnInterval,
    BACKGROUND_TASK_ARGUMENT, BGTASK_REPORT_EXECUTION_PREFIX, BGTASK_REPORT_KEY,
    TOOL_RESULT_IS_ERROR_KEY, TOOL_RESULT_OUTCOME_KEY, TOOL_RESULT_OUTCOME_UNKNOWN,
};
use rcode_core::{CoreError, CoreResult, EventOwner};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZeroU16;
use std::ops::Deref;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

/// Reserved `DialogMessage.extra` key for compact tool-presentation metadata.
///
/// Spec: PROTO-API-13
pub const TOOL_PRESENTATION_KEY: &str = "tool_presentation";

/// Default number of items returned by a tool-presentation page.
pub const TOOL_PRESENTATION_PAGE_DEFAULT_LIMIT: usize = 50;
/// Maximum number of items returned by a tool-presentation page.
pub const TOOL_PRESENTATION_PAGE_MAX_LIMIT: usize = 100;
/// Default character limit for a tool-presentation detail read.
pub const TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT: usize = 16_384;
/// Maximum character limit for a tool-presentation detail read.
pub const TOOL_PRESENTATION_DETAIL_MAX_LIMIT: usize = 16_384;
/// Maximum Unicode scalar count retained by a live rolling preview.
pub const TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS: usize = 4_096;
/// Maximum compact JSON byte length of one accepted provider display object.
pub const TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES: usize = 512 * 1024;
/// Maximum Unicode scalar count of one rendered result segment including its marker.
pub const TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS: usize = 65_535;
/// Maximum Unicode scalar count of one terminal-safe single-line result header suffix.
pub const TOOL_PRESENTATION_RESULT_HEADER_SUFFIX_MAX_CHARS: usize = 256;
/// Maximum Unicode scalar count of one terminal-safe single-line compact presentation target.
///
/// Targets are bounded independently from the intent title under the same title budget.
pub const TOOL_PRESENTATION_TARGET_MAX_CHARS: usize = 256;
const TOOL_PRESENTATION_RESULT_TRUNCATION_MARKER: &str = "\n\n[truncated]";
const TOOL_PRESENTATION_FAILURE_SUMMARY_MAX_SCALARS: usize = 240;

fn is_false(value: &bool) -> bool {
    !*value
}

/// How a frontend should display the projected tool invocation.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolPresentationMode {
    Inline,
    Collapsible,
    Stream,
    Reference,
}

impl Default for ToolPresentationMode {
    fn default() -> Self {
        Self::Collapsible
    }
}

/// Lifecycle status of one projected tool invocation.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolPresentationStatus {
    Running,
    Succeeded,
    Failed,
    Cancelled,
    OutcomeUnknown,
    /// The original invocation row was settled as a background handoff acknowledgement.
    /// Terminal for that row and distinct from the execution's actual completion.
    Backgrounded,
}

impl ToolPresentationStatus {
    fn is_terminal(self) -> bool {
        !matches!(self, Self::Running)
    }

    fn label(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::Backgrounded => "backgrounded",
        }
    }
}

/// Typed reference to display-only detail owned by another session object.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolReference {
    Subagent { child_agent_id: AgentId },
}

/// Visibility class of a provider-pushed live tool preview.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolPreviewKind {
    Status,
    Thinking,
    Answer,
    Tool,
}

/// Bounded transient live preview pushed by a tool provider for one invocation.
///
/// `max_lines` is normalized to `1..=32` visual rows and the combined `title` prefix plus
/// `message` tail is kept within [`TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS`] Unicode scalars.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolPreview {
    pub title: String,
    pub message: String,
    pub max_lines: u16,
    pub kind: ToolPreviewKind,
}

/// One ordered result block, its render format and its advisory visual-row hint.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolResultSegment {
    pub format: crate::TextFormat,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lines: Option<NonZeroU16>,
}

/// Typed display-only result hints returned by [`Tool::render_result`].
///
/// Each segment's `text` is bounded independently to
/// [`TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS`] including an explicit omission marker, with
/// no aggregate cap across segments. `max_lines` is an advisory client hint that is preserved
/// only with nonempty segment text and never triggers a server-side line cut.
/// `header_suffix` is terminal-safe single-line plain text within
/// [`TOOL_PRESENTATION_RESULT_HEADER_SUFFIX_MAX_CHARS`] Unicode scalars and may stand alone with
/// empty `segments`. `failure_reason` is an optional direct tool-owned failure reason selected
/// only for confirmed failures and never rendered as Markdown body or header suffix.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolResultDisplay {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segments: Vec<ToolResultSegment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header_suffix: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
}

impl ToolResultDisplay {
    /// Creates a single-segment Markdown display with no line hint, header suffix or direct reason.
    ///
    /// Spec: PROTO-API-13
    pub fn markdown(markdown: String) -> Self {
        Self {
            segments: vec![ToolResultSegment {
                format: crate::TextFormat::Markdown,
                text: markdown,
                max_lines: None,
            }],
            header_suffix: None,
            failure_reason: None,
        }
    }
}

/// Self-contained display snapshot for one tool invocation.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolPresentation {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub execution_id: String,
    pub call_id: String,
    pub name: String,
    pub title: String,
    /// Compact display-only operation target, separate from the intent title.
    ///
    /// Omitted when absent and independently bounded and sanitized as terminal-safe
    /// single-line text within the title budget.
    ///
    /// Spec: PROTO-API-13
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    pub summary: String,
    pub is_root: bool,
    pub truncated: bool,
    pub revision: u64,
    pub mode: ToolPresentationMode,
    pub status: ToolPresentationStatus,
    pub references: Vec<ToolReference>,
    /// Ordered report presentation identities consumed by an accepted wait result.
    ///
    /// Runtime-authored only; never provider-authored, model-visible, or used for request
    /// identity. Omitted when empty and missing metadata defaults empty.
    ///
    /// Spec: PROTO-API-13
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumed_report_execution_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_execution_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// Live-only frozen display interval on the last ordered execution of a fully settled batch.
    /// Never serialized into message metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_interval: Option<TurnInterval>,
    /// Transient provider-pushed live preview. Never serialized into message metadata and cleared
    /// on settlement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<ToolPreview>,
    /// Ordered display-only segments rendered from the canonical tool result. Never serialized
    /// into message metadata.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub result_segments: Vec<ToolResultSegment>,
    /// Terminal-safe single-line header suffix returned with or without Markdown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_header_suffix: Option<String>,
    /// Whether before/after hooks actually changed this invocation's arguments or outcome.
    #[serde(default, skip_serializing_if = "is_false")]
    pub hook_rewritten: bool,
}

impl ToolPresentation {
    /// Builds the initial generic collapsible snapshot for a running invocation.
    ///
    /// Spec: PROTO-API-13
    pub fn running(
        session_id: SessionId,
        agent_id: AgentId,
        turn_id: TurnId,
        execution_id: String,
        parent_execution_id: Option<String>,
        is_root: bool,
        call: &ToolCallRequest,
    ) -> Self {
        let status = ToolPresentationStatus::Running;
        Self {
            session_id,
            agent_id,
            turn_id,
            execution_id,
            call_id: call.id.clone(),
            name: call.name.clone(),
            title: fallback_title(&call.name),
            target: None,
            summary: status.label().to_string(),
            is_root,
            truncated: false,
            revision: 0,
            mode: ToolPresentationMode::Collapsible,
            status,
            references: Vec::new(),
            consumed_report_execution_ids: Vec::new(),
            parent_execution_id,
            content: None,
            duration_ms: None,
            turn_interval: None,
            preview: None,
            result_segments: Vec::new(),
            result_header_suffix: None,
            hook_rewritten: false,
        }
    }

    /// Replaces this snapshot's callback-derived result display fields after shared sanitation.
    ///
    /// Each segment's Markdown is capped independently at
    /// [`TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS`] with an explicit omission marker and no
    /// aggregate cap; empty or whitespace-only segments are dropped; each segment's line hint is
    /// preserved with its nonempty Markdown; and the header suffix is reduced to terminal-safe
    /// single-line plain text within [`TOOL_PRESENTATION_RESULT_HEADER_SUFFIX_MAX_CHARS`] Unicode
    /// scalars, standing alone when `result_segments` is empty. Reference and backgrounded rows
    /// never retain callback display output.
    ///
    /// Spec: PROTO-API-13
    pub fn set_result_display(&mut self, display: Option<ToolResultDisplay>) {
        self.result_segments = Vec::new();
        self.result_header_suffix = None;
        if self.mode == ToolPresentationMode::Reference
            || self.status == ToolPresentationStatus::Backgrounded
        {
            return;
        }
        let Some(ToolResultDisplay {
            segments,
            header_suffix,
            ..
        }) = display
        else {
            return;
        };
        self.result_segments = normalize_result_segments(segments);
        self.result_header_suffix = header_suffix
            .as_deref()
            .and_then(sanitize_result_header_suffix);
    }

    /// Replaces this snapshot's ordered consumed report presentation identities.
    ///
    /// Validates unique nonempty report presentation identities
    /// (`bgtask-report:<task_id>@<origin_execution_id>`); an empty list clears any links.
    /// Used by runtime report metadata projection; provider-facing handles remain unable to
    /// author links.
    ///
    /// Spec: PROTO-API-13
    pub fn set_consumed_report_execution_ids(
        &mut self,
        report_execution_ids: Vec<String>,
    ) -> CoreResult<()> {
        validate_consumed_report_execution_ids(&report_execution_ids)?;
        self.consumed_report_execution_ids = report_execution_ids;
        Ok(())
    }

    /// Writes this snapshot as compact version-1 metadata onto its canonical tool message.
    ///
    /// The canonical message body is never copied into metadata, unrelated `extra` entries are
    /// preserved, and a mismatched role/call identity or invalid linkage leaves the message
    /// unchanged. Snapshot-only callers persist legacy absence of provider extra; sealed owners
    /// use [`ToolPresentationOwner::write_metadata`] to include their accepted object.
    ///
    /// Spec: PROTO-API-13
    pub fn write_metadata(&self, message: &mut DialogMessage) {
        self.write_metadata_with_display(message, None);
    }

    fn write_metadata_with_display(
        &self,
        message: &mut DialogMessage,
        display: Option<&SealedDisplayRecord>,
    ) -> bool {
        if message.role != Role::Tool
            || message.tool_call_id.as_deref() != Some(self.call_id.as_str())
            || !self.is_valid_linkage()
        {
            return false;
        }
        let backgrounded = self.status == ToolPresentationStatus::Backgrounded;
        let display_eligible = display.map(|display| display.eligible);
        let display_id = display
            .and_then(|display| display.display_id.as_deref())
            .filter(|_| !backgrounded);
        let provider_extra = display
            .and_then(|display| display.provider_extra.as_ref())
            .filter(|extra| !backgrounded && provider_extra_within_budget(extra));
        let failure_reason_trusted = self.status == ToolPresentationStatus::Failed
            && trusted_failure_summary_valid(&self.summary)
            && confirmed_failure_output(message).is_some_and(|output| {
                self.summary != generic_failure_summary(output)
                    && match display {
                        Some(record) => record.failure_reason_trusted,
                        None => self.summary != ToolPresentationStatus::Failed.label(),
                    }
            });
        let target = self
            .target
            .as_deref()
            .and_then(sanitize_presentation_target);
        let metadata = ToolPresentationMetadataRef {
            version: 1,
            session_id: &self.session_id,
            agent_id: &self.agent_id,
            turn_id: &self.turn_id,
            execution_id: &self.execution_id,
            call_id: &self.call_id,
            name: &self.name,
            title: &self.title,
            target: target.as_deref(),
            summary: &self.summary,
            is_root: self.is_root,
            truncated: self.truncated,
            revision: self.revision,
            mode: self.mode,
            status: self.status,
            references: &self.references,
            consumed_report_execution_ids: &self.consumed_report_execution_ids,
            parent_execution_id: self.parent_execution_id.as_deref(),
            duration_ms: self.duration_ms,
            hook_rewritten: self.hook_rewritten,
            display_eligible,
            display_id,
            provider_extra,
            failure_reason_trusted,
        };
        if let Ok(value) = serde_json::to_value(metadata) {
            message
                .extra
                .insert(TOOL_PRESENTATION_KEY.to_string(), value);
            true
        } else {
            false
        }
    }

    /// Projects a validated terminal background report into its independent display snapshot.
    ///
    /// The report execution identity is derived from the task ID and original execution, the
    /// description becomes the title, an optional report target is sanitized and preserved, the
    /// true result supplies optional content and the verified provider callback renders Markdown
    /// only when eligible. Returns `None` when the report is invalid or does not belong to the
    /// expected session and owning agent.
    ///
    /// Spec: PROTO-API-13, AGT-API-04
    pub fn from_bg_task_report(
        report: &BgTaskReport,
        expected_session: &SessionId,
        expected_agent_id: &AgentId,
        provider: Option<&dyn Tool>,
    ) -> Option<Self> {
        report_presentation_inner(
            report,
            expected_session,
            expected_agent_id,
            provider,
            true,
        )
    }

    /// Writes sanitized public presentation metadata onto one report system row.
    ///
    /// Valid consumed report links are included; when this snapshot has none, valid matching
    /// same-message compact links are preserved. Private display provenance is never written,
    /// content and rendered Markdown remain absent from metadata, and unrelated messages or
    /// non-report identities are left unchanged.
    ///
    /// Spec: PROTO-API-13, PROTO-API-01
    pub fn write_report_replay_metadata(&self, message: &mut DialogMessage) -> bool {
        if message.role != Role::System
            || !message.tool_calls.is_empty()
            || message.tool_call_id.is_some()
            || !self.execution_id.starts_with(BGTASK_REPORT_EXECUTION_PREFIX)
            || !self.status.is_terminal()
            || !self.is_valid_linkage()
        {
            return false;
        }
        let consumed_report_execution_ids = if self.consumed_report_execution_ids.is_empty() {
            report_metadata_consumed_report_execution_ids(message, self)
                .unwrap_or_default()
        } else {
            self.consumed_report_execution_ids.clone()
        };
        let failure_reason_trusted = report_failure_reason_trusted(self, message);
        let target = self
            .target
            .as_deref()
            .and_then(sanitize_presentation_target);
        let metadata = ToolPresentationMetadataRef {
            version: 1,
            session_id: &self.session_id,
            agent_id: &self.agent_id,
            turn_id: &self.turn_id,
            execution_id: &self.execution_id,
            call_id: &self.call_id,
            name: &self.name,
            title: &self.title,
            target: target.as_deref(),
            summary: &self.summary,
            is_root: self.is_root,
            truncated: self.truncated,
            revision: self.revision,
            mode: self.mode,
            status: self.status,
            references: &self.references,
            consumed_report_execution_ids: &consumed_report_execution_ids,
            parent_execution_id: self.parent_execution_id.as_deref(),
            duration_ms: self.duration_ms,
            hook_rewritten: self.hook_rewritten,
            display_eligible: None,
            display_id: None,
            provider_extra: None,
            failure_reason_trusted,
        };
        let Ok(value) = serde_json::to_value(metadata) else {
            return false;
        };
        message
            .extra
            .insert(TOOL_PRESENTATION_KEY.to_string(), value);
        true
    }

    /// Projects ordered tool-result and validated report messages into display snapshots.
    ///
    /// Valid version-1 metadata supplies the stored snapshot and the canonical message supplies
    /// the full body except for a successful `reference` mode; a confirmed failed reference
    /// restores its canonical error. Confirmed failures always derive a bounded terminal-safe
    /// summary reason from the canonical error, including legacy status-only summaries. Missing,
    /// unknown, or invalid metadata falls back to a generic projection whose identity is derived
    /// from the validated message view rather than a bare position. Validated report
    /// `Role::System` rows are included in message order for the session's root owner; result
    /// text is never parsed to infer a name, status, or reference.
    /// This full-body form is retained for ordered replay; summary and detail reads use
    /// [`ToolPresentation::history_summaries`] and [`ToolPresentation::history_detail`].
    ///
    /// Spec: PROTO-API-13
    pub fn history(session_id: &SessionId, messages: &[DialogMessage]) -> Vec<ToolPresentation> {
        let agent_id = root_agent_id(session_id);
        project_history_for_agent(session_id, &agent_id, messages, true)
            .into_values()
            .collect()
    }

    /// Projects ordered messages into body-free summary snapshots.
    ///
    /// The execution identities, ordering, statuses, and metadata match [`ToolPresentation::history`],
    /// but no canonical body is copied into any returned row.
    ///
    /// Spec: PROTO-API-13
    pub fn history_summaries(
        session_id: &SessionId,
        messages: &[DialogMessage],
    ) -> Vec<ToolPresentation> {
        let agent_id = root_agent_id(session_id);
        project_history_for_agent(session_id, &agent_id, messages, false)
            .into_values()
            .collect()
    }

    /// Projects ordered messages into a message-indexed public snapshot map.
    ///
    /// Keys are absolute zero-based message indices. Valid tool-result rows and validated report
    /// rows appear in the same order and rule as [`ToolPresentation::history`].
    ///
    /// Spec: PROTO-API-13
    pub fn history_indexed(
        session_id: &SessionId,
        messages: &[DialogMessage],
    ) -> BTreeMap<usize, ToolPresentation> {
        let agent_id = root_agent_id(session_id);
        project_history_for_agent(session_id, &agent_id, messages, true)
    }

    /// Projects the same message-indexed rows as [`ToolPresentation::history_indexed`] without
    /// copying canonical bodies or result output into any snapshot.
    ///
    /// Spec: PROTO-API-13
    pub fn history_indexed_summaries(
        session_id: &SessionId,
        messages: &[DialogMessage],
    ) -> BTreeMap<usize, ToolPresentation> {
        let agent_id = root_agent_id(session_id);
        project_history_for_agent(session_id, &agent_id, messages, false)
    }

    /// Projects deterministic display-only result displays for ordered replay.
    ///
    /// Each returned entry is keyed by the absolute zero-based tool or report message index in
    /// `messages`.
    /// Every assistant tool batch is validated in full—unique ordered calls, exact ordered tool
    /// results, and valid public metadata session/call/name attribution under `session_id`—
    /// before any provider callback runs. A batch attribution failure suppresses the whole batch;
    /// a valid unknown outcome or reference frame suppresses only itself. Private display fields
    /// are validated separately and a malformed private value omits only its own frame. Legacy
    /// no-extra messages keep ordered unambiguous matching. Provider callbacks run without
    /// holding registry locks and never re-execute tools.
    ///
    /// Validated report `Role::System` rows use the report request, claimed result and accepted
    /// provider extra only; independent reports never join an assistant batch.
    ///
    /// Spec: PROTO-API-13
    pub fn history_results(
        session_id: &SessionId,
        messages: &[DialogMessage],
        registry: &ToolRegistry,
    ) -> BTreeMap<usize, ToolResultDisplay> {
        let agent_id = root_agent_id(session_id);
        Self::history_results_for_agent(session_id, &agent_id, messages, registry)
    }

    /// Projects deterministic display-only result displays for one agent's ordered history.
    ///
    /// Report rows are validated against `session_id` and `agent_id`; ordinary tool batches keep
    /// their existing session/call/name batch validation.
    ///
    /// Spec: PROTO-API-13, AGT-API-04
    pub fn history_results_for_agent(
        session_id: &SessionId,
        agent_id: &AgentId,
        messages: &[DialogMessage],
        registry: &ToolRegistry,
    ) -> BTreeMap<usize, ToolResultDisplay> {
        let mut results = BTreeMap::new();
        for (assistant_index, message) in messages.iter().enumerate() {
            if message.role != Role::Assistant || message.tool_calls.is_empty() {
                continue;
            }
            if !assistant_batch_valid(session_id, messages, assistant_index, message) {
                continue;
            }
            for (call_index, call) in message.tool_calls.iter().enumerate() {
                let Some(result_index) = assistant_index
                    .checked_add(call_index)
                    .and_then(|index| index.checked_add(1))
                else {
                    continue;
                };
                let Some(result_message) = messages.get(result_index) else {
                    continue;
                };
                if let Some(display) =
                    history_result_display(session_id, call, result_message, registry)
                {
                    results.insert(result_index, display);
                }
            }
        }
        let mut seen_reports = HashSet::new();
        for (index, message) in messages.iter().enumerate() {
            if message.role != Role::System || !message.extra.contains_key(BGTASK_REPORT_KEY) {
                continue;
            }
            let Some(report) = message.bg_task_report() else {
                continue;
            };
            if !report_owner_matches(&report, session_id, agent_id) {
                continue;
            }
            if !report_ordered_provenance_valid(messages, index, &report) {
                continue;
            }
            if !seen_reports.insert(report.presentation_execution_id()) {
                continue;
            }
            let Some(provider) = registry.get(&report.request.name) else {
                continue;
            };
            if let Some(display) = report_result_display(&report, &*provider) {
                results.insert(index, display);
            }
        }
        results
    }

    /// Renders only the requested ordered tool or report message index after validation.
    ///
    /// The batch preflight matches [`ToolPresentation::history_results`], but provider callbacks
    /// run only for `index`; other frames in the owning batch are neither rendered nor invoked.
    /// Report rows are rendered only from validated store provenance and display eligibility.
    ///
    /// Spec: PROTO-API-13
    pub fn history_result_at(
        session_id: &SessionId,
        messages: &[DialogMessage],
        registry: &ToolRegistry,
        index: usize,
    ) -> Option<ToolResultDisplay> {
        let agent_id = root_agent_id(session_id);
        history_result_at_for_agent(session_id, &agent_id, messages, registry, index)
    }

    /// Projects one bounded Unicode scalar range of a historical presentation's body.
    ///
    /// The matching row is selected by stable execution identity, its summary fields are built
    /// without copying the canonical body, and only the requested slice is placed on the
    /// returned presentation. Missing IDs return `Ok(None)`; invalid limits and offsets return
    /// errors. Reference presentations never expose a successful canonical bridge body; a
    /// confirmed failed reference exposes its stored canonical error through the same paging.
    ///
    /// Validated report `Role::System` rows resolve by their independent report execution ID;
    /// unknown outcomes expose no body and any detail offset is rejected.
    ///
    /// Spec: PROTO-API-13
    pub fn history_detail(
        session_id: &SessionId,
        messages: &[DialogMessage],
        execution_id: &str,
        offset: usize,
        limit: usize,
    ) -> CoreResult<Option<ToolPresentationDetail>> {
        let agent_id = root_agent_id(session_id);
        history_detail_for_agent(
            session_id,
            &agent_id,
            messages,
            execution_id,
            offset,
            limit,
        )
    }

    /// Whether `newer` is a valid replacement snapshot for this one.
    ///
    /// Revisions increase monotonically within one execution, identity fields cannot change, and a
    /// terminal snapshot rejects every later replacement. Invalid linkage is rejected.
    ///
    /// Spec: PROTO-API-13
    pub fn accepts(&self, newer: &Self) -> bool {
        if self.status.is_terminal()
            || !self.is_valid_linkage()
            || !newer.is_valid_linkage()
            || newer.revision <= self.revision
        {
            return false;
        }
        self.session_id == newer.session_id
            && self.agent_id == newer.agent_id
            && self.turn_id == newer.turn_id
            && self.execution_id == newer.execution_id
            && self.call_id == newer.call_id
            && self.name == newer.name
            && self.is_root == newer.is_root
            && self.parent_execution_id == newer.parent_execution_id
    }

    fn is_valid_linkage(&self) -> bool {
        if self.execution_id.is_empty() || self.call_id.is_empty() || self.name.is_empty() {
            return false;
        }
        let parent_valid = if self.is_root {
            self.parent_execution_id.is_none()
        } else {
            match self.parent_execution_id.as_deref() {
                None => true,
                Some(parent) => !parent.is_empty() && parent != self.execution_id,
            }
        };
        if !parent_valid {
            return false;
        }
        let mut seen = HashSet::with_capacity(self.references.len());
        if !self.references.iter().all(|reference| match reference {
            ToolReference::Subagent { child_agent_id } => {
                !child_agent_id.0.is_empty()
                    && *child_agent_id != self.agent_id
                    && seen.insert(child_agent_id.0.as_str())
            }
        }) {
            return false;
        }
        let mut seen_reports = HashSet::with_capacity(self.consumed_report_execution_ids.len());
        self.consumed_report_execution_ids.iter().all(|id| {
            is_valid_report_execution_id(id) && seen_reports.insert(id.as_str())
        })
    }
}

/// Display hints declared by a tool for one invocation.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolPresentationHints {
    pub mode: ToolPresentationMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Compact display-only operation target, separate from the intent title.
    ///
    /// Omitted when absent; independently bounded and sanitized as terminal-safe single-line
    /// text within the title budget.
    ///
    /// Spec: PROTO-API-13
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

/// One process-local, single-use inline result delivery action.
///
/// The action is bound to exactly one invocation's stable execution identity (the Stable ID
/// carried by `ToolPresentation.execution_id` and produced by
/// [`tool_invocation_execution_id`]). It is accepted through
/// [`ToolPresentationHandle::stage_delivery`] only while that enrolled invocation is open, and
/// taken exclusively by the owner through [`ToolPresentationOwner::take_delivery`]. It is never
/// serialized, never placed in wire DTOs or presentation metadata, and dropping it never invokes
/// it. Rejected, unaccepted, cancelled, backgrounded or sealed invocations discard the action
/// outside all locks so no captured scope is retained.
///
/// Spec: PROTO-API-04, PROTO-API-13
pub type InlineResultDelivery =
    Box<dyn FnOnce(ToolCallResult) -> BgTaskFuture + Send + 'static>;

/// Process-local custody state for one invocation's inline result delivery action.
///
/// Custody is single-use: an action can be staged once and taken once. Transitions out of
/// `Open` are terminal so a rejected, transferred, backgrounded, cancelled or sealed invocation
/// can never be taken over by a later action.
enum InlineDelivery {
    Unenrolled,
    Open,
    Staged(InlineResultDelivery),
    Taken,
    Closed,
}

impl InlineDelivery {
    /// Moves any retained action out of the slot and closes open custody so it can never be
    /// taken later. The caller drops the returned action outside the handle lock.
    fn close(&mut self) -> Option<InlineResultDelivery> {
        let next = match self {
            Self::Unenrolled => Self::Unenrolled,
            Self::Taken => Self::Taken,
            Self::Open | Self::Closed | Self::Staged(_) => Self::Closed,
        };
        match std::mem::replace(self, next) {
            Self::Staged(action) => Some(action),
            _ => None,
        }
    }
}

/// Cloneable per-invocation handle shared by a tool execution and its observer.
///
/// Clones share one inner snapshot; the handle is concrete (no `dyn` indirection), and all
/// mutations are serialized internally.
///
/// Spec: PROTO-API-13
#[derive(Clone)]
pub struct ToolPresentationHandle {
    inner: Arc<Mutex<HandleInner>>,
}

struct HandleInner {
    presentation: ToolPresentation,
    started: Instant,
    sealed: bool,
    finishing: bool,
    backgrounded: bool,
    hook_rewritten: bool,
    title_override: Option<String>,
    summary_override: Option<String>,
    provider: Option<BoundProvider>,
    preview_notifier: Option<Arc<dyn Fn() + Send + Sync>>,
    preview_closed: bool,
    provider_extra: Option<Map<String, Value>>,
    extra_closed: bool,
    render_revoked: bool,
    display_record: Option<SealedDisplayRecord>,
    delivery: InlineDelivery,
}

#[derive(Clone)]
struct SealedDisplayRecord {
    eligible: bool,
    display_id: Option<String>,
    provider_extra: Option<Map<String, Value>>,
    failure_reason_trusted: bool,
}

#[derive(Clone)]
struct BoundProvider {
    tool: Arc<dyn Tool>,
    call: ToolCallRequest,
}

impl std::fmt::Debug for ToolPresentationHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inner = self.lock();
        formatter
            .debug_struct("ToolPresentationHandle")
            .field("presentation", &inner.presentation)
            .field("sealed", &inner.sealed)
            .finish()
    }
}

impl ToolPresentationHandle {
    /// Creates a non-sealable handle around an initial snapshot.
    ///
    /// Non-sealable handles support observation and live display hints; sealing is only
    /// available through [`ToolPresentationOwner::finish`]. Directly created handles are
    /// unenrolled and never accept inline result delivery actions.
    ///
    /// Spec: PROTO-API-13
    pub fn new(initial: ToolPresentation) -> Self {
        Self::from_initial(initial, false)
    }

    fn from_initial(mut initial: ToolPresentation, enrolled: bool) -> Self {
        let target = initial
            .target
            .as_deref()
            .and_then(sanitize_presentation_target);
        initial.target = target;
        let sealed = initial.status.is_terminal();
        let hook_rewritten = initial.hook_rewritten;
        let delivery = if !enrolled {
            InlineDelivery::Unenrolled
        } else if sealed {
            InlineDelivery::Closed
        } else {
            InlineDelivery::Open
        };
        Self {
            inner: Arc::new(Mutex::new(HandleInner {
                presentation: initial,
                started: Instant::now(),
                sealed,
                finishing: false,
                backgrounded: false,
                hook_rewritten,
                title_override: None,
                summary_override: None,
                provider: None,
                preview_notifier: None,
                preview_closed: false,
                provider_extra: None,
                extra_closed: false,
                render_revoked: false,
                display_record: None,
                delivery,
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, HandleInner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether two handles observe the exact same invocation inner state.
    ///
    /// Spec: PROTO-API-13
    pub fn same_invocation(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// Whether this invocation was created enrolled for inline batch settlement.
    ///
    /// Direct [`ToolPresentationOwner::new`] invocations are unenrolled and finalize inline.
    /// Invocations from [`ToolPresentationOwner::new_enrolled`] stay enrolled for their whole
    /// lifetime, including after their one delivery action is taken, rejected, cancelled or
    /// sealed; enrollment itself is never serialized.
    ///
    /// Spec: PROTO-API-13
    pub fn is_enrolled(&self) -> bool {
        !matches!(&self.lock().delivery, InlineDelivery::Unenrolled)
    }

    /// Stages this invocation's single inline result delivery action.
    ///
    /// Accepted at most once while an enrolled invocation is open: before transfer, background
    /// handoff, cancellation, discard or sealing. The action is bound to this invocation's
    /// Stable ID (`ToolPresentation.execution_id`), is never serialized, is not invoked here,
    /// and retains no provisional IDs. Unenrolled invocations, late registration, replacement of
    /// an already staged action, and background acknowledgement delivery return `false`. Every
    /// rejected action is dropped outside the handle lock; rejection during an open state closes
    /// custody so no later action can take over, and transfer, background handoff or sealing
    /// likewise reject all further staging.
    ///
    /// Spec: PROTO-API-04, PROTO-API-13
    pub fn stage_delivery(&self, action: InlineResultDelivery) -> bool {
        let (accepted, rejected, staged_old) = {
            let mut inner = self.lock();
            if inner.sealed || inner.finishing || inner.backgrounded {
                (false, Some(action), inner.delivery.close())
            } else if matches!(&inner.delivery, InlineDelivery::Open) {
                inner.delivery = InlineDelivery::Staged(action);
                (true, None, None)
            } else {
                (false, Some(action), None)
            }
        };
        drop(rejected);
        drop(staged_old);
        accepted
    }

    /// Returns the current replacement snapshot.
    ///
    /// Spec: PROTO-API-13
    pub fn snapshot(&self) -> ToolPresentation {
        self.lock().presentation.clone()
    }

    /// Replaces or clears this invocation's transient live preview.
    ///
    /// `max_lines` is normalized to `1..=32`; the title prefix and message tail are kept within
    /// [`TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS`] Unicode scalars. Sealed
    /// handles and unchanged values are suppressed without a revision change. An optional
    /// notifier runs outside the handle lock only when an update is applied.
    ///
    /// Spec: PROTO-API-13
    pub fn set_preview(&self, preview: Option<ToolPreview>) {
        let preview = preview.map(normalize_preview);
        let notifier = {
            let mut inner = self.lock();
            if inner.sealed
                || inner.finishing
                || inner.preview_closed
                || inner.presentation.preview == preview
            {
                return;
            }
            inner.presentation.preview = preview;
            inner.presentation.revision = inner.presentation.revision.saturating_add(1);
            inner.preview_notifier.clone()
        };
        invoke_preview_notifier(notifier);
    }

    /// Revokes future preview writes and clears any live preview with one revisioned replacement.
    ///
    /// The closing gate and clear happen atomically under the handle lock; an applied clearing
    /// revision notifies outside the lock once. Closing an already closed, empty, sealed, or
    /// finishing invocation is suppressed without a revision change.
    ///
    /// Spec: PROTO-API-13
    pub fn close_preview(&self) {
        let notifier = {
            let mut inner = self.lock();
            if inner.sealed || inner.finishing {
                return;
            }
            inner.preview_closed = true;
            if inner.presentation.preview.take().is_none() {
                return;
            }
            inner.presentation.revision = inner.presentation.revision.saturating_add(1);
            inner.preview_notifier.clone()
        };
        invoke_preview_notifier(notifier);
    }

    /// Installs or removes the scoped notifier invoked after applied preview changes.
    ///
    /// The notifier is always called outside the handle lock and its panics are contained.
    ///
    /// Spec: PROTO-API-13
    pub fn set_preview_notifier(&self, notifier: Option<Arc<dyn Fn() + Send + Sync>>) {
        self.lock().preview_notifier = notifier;
    }

    /// Accepts one provider display object for this invocation as compact JSON.
    ///
    /// The object must serialize to at most [`TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES`]
    /// compact JSON bytes. Submissions are rejected without replacing accepted data when closed,
    /// late, duplicate, oversized, or unserializable. Successful acceptance is frozen when the
    /// executor closes submission or the unique owner seals the invocation.
    ///
    /// Spec: PROTO-API-13
    pub fn submit_extra(&self, extra: Map<String, Value>) -> CoreResult<()> {
        let compact_len = compact_json_len(&extra)
            .ok_or_else(|| provider_extra_error("invalid tool provider extra object"))?;
        let mut inner = self.lock();
        if inner.finishing || inner.extra_closed || (inner.sealed && !inner.backgrounded) {
            return Err(provider_extra_error(
                "tool provider extra submission is closed",
            ));
        }
        if inner.provider_extra.is_some() {
            return Err(provider_extra_error(
                "tool provider extra was already accepted",
            ));
        }
        if compact_len > TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES {
            return Err(provider_extra_error(
                "tool provider extra exceeds the compact JSON byte budget",
            ));
        }
        inner.provider_extra = Some(extra);
        Ok(())
    }

    /// Returns the invocation's accepted provider display object while it is retained.
    ///
    /// A normal terminal seal moves accepted extra into the sealed display record; a background
    /// handoff acknowledgement keeps it available so settlement can bind the real outcome to the
    /// terminal report after acknowledging the original row. Returns `None` before acceptance or
    /// after discard.
    ///
    /// Spec: PROTO-API-13
    pub fn accepted_extra(&self) -> Option<Map<String, Value>> {
        let inner = self.lock();
        inner.provider_extra.clone().or_else(|| {
            inner
                .display_record
                .as_ref()
                .and_then(|record| record.provider_extra.clone())
        })
    }

    /// Closes provider-extra submission at execution return or cancellation, retaining any
    /// already accepted object for final rendering and metadata.
    ///
    /// A backgrounded acknowledgement has already sealed the original row but its execution may
    /// still be running, so submission remains open until this call or [`Self::discard_extra`].
    ///
    /// Spec: PROTO-API-13
    pub fn close_extra(&self) {
        let mut inner = self.lock();
        if inner.finishing || (inner.sealed && !inner.backgrounded) {
            return;
        }
        inner.extra_closed = true;
    }

    /// Closes provider-extra submission, discards any accepted object, and permanently revokes
    /// provider result rendering even before a provider is bound.
    ///
    /// Executors call this for unobserved, malformed, rejected, simulated, or unknown outcomes
    /// so no provider callback runs and no provider extra is persisted. A backgrounded
    /// acknowledgement remains discardable until its real execution outcome settles. Any staged
    /// inline delivery action is discarded outside the lock and its custody closed so cancelled
    /// or invalid invocations neither retain a captured scope nor allow a later action to take
    /// over.
    ///
    /// Spec: PROTO-API-13
    pub fn discard_extra(&self) {
        let dropped = {
            let mut inner = self.lock();
            if inner.finishing || (inner.sealed && !inner.backgrounded) {
                return;
            }
            inner.provider_extra = None;
            inner.extra_closed = true;
            inner.render_revoked = true;
            inner.delivery.close()
        };
        drop(dropped);
    }

    /// Whether provider result rendering remains eligible after close/discard.
    ///
    /// Closing accepted submissions keeps rendering eligible for a normal provider outcome;
    /// `discard_extra` permanently revokes it for synthetic, rejected, timed-out, or cancelled
    /// outcomes. Background report construction uses this to keep executor-generated timeout
    /// and cancellation failures from resolving the provider display callback.
    ///
    /// Spec: PROTO-API-13
    pub fn render_result_eligible(&self) -> bool {
        !self.lock().render_revoked
    }

    /// Records that before/after hooks actually changed this invocation's arguments or outcome.
    ///
    /// The flag reaches live snapshots, compact metadata, and background report provenance so a
    /// separate rewrite notice is shown even when result display is hidden. The first mark on an
    /// open invocation sets the snapshot flag and advances the live revision; duplicate marks
    /// are no-ops. A backgrounded handoff acknowledgement stays immutable, so a late mark records
    /// only the private provenance readable through [`Self::hook_rewritten`]. Marks after a
    /// non-backgrounded terminal seal or while sealing are ignored.
    ///
    /// Spec: PROTO-API-13
    pub fn mark_hook_rewritten(&self) {
        let mut inner = self.lock();
        if inner.hook_rewritten {
            return;
        }
        if inner.sealed {
            if inner.backgrounded {
                inner.hook_rewritten = true;
            }
            return;
        }
        if inner.finishing {
            return;
        }
        inner.hook_rewritten = true;
        inner.presentation.hook_rewritten = true;
        inner.presentation.revision = inner.presentation.revision.saturating_add(1);
    }

    /// Whether before/after hooks actually changed this invocation's arguments or outcome.
    ///
    /// Remains readable after sealing and after a backgrounded acknowledgement accepts a late
    /// rewrite mark for the terminal report.
    ///
    /// Spec: PROTO-API-13
    pub fn hook_rewritten(&self) -> bool {
        self.lock().hook_rewritten
    }

    /// Captures the resolved provider and original assistant call for result rendering.
    ///
    /// Binding is accepted only before sealing, only once, and only when the call identity
    /// matches this invocation's `call_id` and `name`. Binding never changes the snapshot or its
    /// revision.
    ///
    /// Spec: PROTO-API-13
    pub fn bind_provider(&self, tool: Arc<dyn Tool>, call: ToolCallRequest) {
        let mut inner = self.lock();
        if inner.sealed
            || inner.finishing
            || inner.provider.is_some()
            || call.id != inner.presentation.call_id
            || call.name != inner.presentation.name
        {
            return;
        }
        inner.provider = Some(BoundProvider { tool, call });
    }

    /// Applies declared title/target/mode/summary hints without changing identity or outcome.
    ///
    /// The optional target is sanitized as terminal-safe single-line text under the title budget
    /// and cleared when absent.
    ///
    /// Spec: PROTO-API-13
    pub fn configure(&self, hints: ToolPresentationHints) {
        let mut inner = self.lock();
        if inner.sealed || inner.finishing {
            return;
        }
        let ToolPresentationHints {
            mode,
            title,
            target,
            summary,
        } = hints;
        let new_title = title
            .clone()
            .unwrap_or_else(|| fallback_title(&inner.presentation.name));
        let new_target = target
            .as_deref()
            .and_then(sanitize_presentation_target);
        let new_summary = summary
            .clone()
            .unwrap_or_else(|| inner.presentation.status.label().to_string());
        let mut changed = false;
        if inner.presentation.mode != mode {
            inner.presentation.mode = mode;
            changed = true;
        }
        if inner.presentation.title != new_title {
            inner.presentation.title = new_title;
            changed = true;
        }
        if inner.presentation.target != new_target {
            inner.presentation.target = new_target;
            changed = true;
        }
        if inner.presentation.summary != new_summary {
            inner.presentation.summary = new_summary;
            changed = true;
        }
        if mode == ToolPresentationMode::Reference && inner.presentation.content.is_some() {
            inner.presentation.content = None;
            changed = true;
        }
        inner.title_override = title;
        inner.summary_override = summary;
        if changed {
            inner.presentation.revision = inner.presentation.revision.saturating_add(1);
        }
    }

    /// Attaches one typed subagent child reference, ignoring duplicates and invalid self/empty
    /// linkage.
    ///
    /// Spec: PROTO-API-13
    pub fn add_child(&self, id: AgentId) {
        let mut inner = self.lock();
        if inner.sealed
            || inner.finishing
            || id.0.is_empty()
            || id == inner.presentation.agent_id
            || inner.presentation.references.iter().any(|reference| {
                matches!(
                    reference,
                    ToolReference::Subagent { child_agent_id } if *child_agent_id == id
                )
            })
        {
            return;
        }
        inner
            .presentation
            .references
            .push(ToolReference::Subagent { child_agent_id: id });
        inner.presentation.revision = inner.presentation.revision.saturating_add(1);
    }

    /// Appends a real streamed chunk to the bounded rolling preview and returns the replacement
    /// snapshot when it changed. Sealed handles and `reference` presentations never copy a body.
    ///
    /// Spec: PROTO-API-13
    pub fn chunk(&self, text: &str) -> Option<ToolPresentation> {
        let mut inner = self.lock();
        if inner.sealed
            || inner.finishing
            || text.is_empty()
            || inner.presentation.mode == ToolPresentationMode::Reference
        {
            return None;
        }
        let mut preview = inner.presentation.content.clone().unwrap_or_default();
        append_utf8_tail(
            &mut preview,
            text,
            TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS,
        );
        if inner.presentation.content.as_deref() == Some(preview.as_str()) {
            return None;
        }
        inner.presentation.content = Some(preview);
        inner.presentation.revision = inner.presentation.revision.saturating_add(1);
        Some(inner.presentation.clone())
    }
}

/// Owner-only sealer for one tool-presentation invocation.
///
/// Clones retain the same shared invocation state. The owner can be converted into a
/// [`ToolPresentationHandle`] for tool-facing dispatch, but a handle can never obtain an owner.
/// Only the owner can seal the invocation, and only with a terminal status.
///
/// Spec: PROTO-API-13
#[derive(Clone, Debug)]
pub struct ToolPresentationOwner {
    handle: ToolPresentationHandle,
}

impl ToolPresentationOwner {
    /// Creates an owner and its non-sealable tool-facing handle around an initial snapshot.
    ///
    /// Directly created invocations are unenrolled and finalize inline; staging an inline
    /// delivery action on their handle is rejected.
    ///
    /// Spec: PROTO-API-13
    pub fn new(initial: ToolPresentation) -> Self {
        Self {
            handle: ToolPresentationHandle::new(initial),
        }
    }

    /// Creates an enrolled owner and its non-sealable tool-facing handle around an initial
    /// snapshot.
    ///
    /// Enrollment lets the executor stage exactly one process-local
    /// [`InlineResultDelivery`] on this invocation's handle before the accepting batch takes it
    /// exclusively with [`Self::take_delivery`]. Enrollment is bound to this invocation's Stable
    /// ID (`ToolPresentation.execution_id`) and is never serialized. The owner still seals
    /// normally with [`Self::finish`] once the delivered result arrives.
    ///
    /// Spec: PROTO-API-04, PROTO-API-13
    pub fn new_enrolled(initial: ToolPresentation) -> Self {
        Self {
            handle: ToolPresentationHandle::from_initial(initial, true),
        }
    }

    /// Returns another tool-facing handle sharing this invocation's inner state.
    ///
    /// Spec: PROTO-API-13
    pub fn handle(&self) -> ToolPresentationHandle {
        self.handle.clone()
    }

    /// Exclusively takes this invocation's staged inline result delivery action, if any.
    ///
    /// An open enrolled invocation yields its single staged action exactly once; a never staged,
    /// already taken, rejected, backgrounded, cancelled or sealed invocation yields `None`.
    /// Taking does not seal or otherwise finalize the presentation, and the action is moved out
    /// without running under the handle lock. Dropping the action never invokes it; an untaken
    /// action retained on cancellation, background handoff, discard or sealing is dropped
    /// outside all locks so its captured scope cannot form a retention cycle. The invocation's
    /// Stable ID (`ToolPresentation.execution_id`) is never serialized with the action.
    ///
    /// Spec: PROTO-API-04, PROTO-API-13
    pub fn take_delivery(&self) -> Option<InlineResultDelivery> {
        let (taken, dropped) = {
            let mut inner = self.handle.lock();
            if inner.sealed || inner.finishing || inner.backgrounded {
                (None, inner.delivery.close())
            } else if matches!(&inner.delivery, InlineDelivery::Staged(_)) {
                match std::mem::replace(&mut inner.delivery, InlineDelivery::Taken) {
                    InlineDelivery::Staged(action) => (Some(action), None),
                    _ => (None, None),
                }
            } else {
                if matches!(&inner.delivery, InlineDelivery::Open) {
                    // An empty take rejects the open custody window so a later stage cannot
                    // take over after this rejection.
                    inner.delivery = InlineDelivery::Closed;
                }
                (None, None)
            }
        };
        drop(dropped);
        taken
    }

    /// Marks this invocation as handed off to background execution.
    ///
    /// A later terminal [`Self::finish`] then seals the original invocation row with
    /// [`ToolPresentationStatus::Backgrounded`] regardless of the supplied completion status or
    /// result: it carries no final content, truncation, or rendered Markdown, never invokes the
    /// bound provider callback, and persists no provider display metadata. The accepted provider
    /// extra stays readable through [`ToolPresentationHandle::accepted_extra`] and late
    /// submissions remain open until execution return closes or discards them.
    ///
    /// Marking is rejected without change once sealing has begun or completed, and is idempotent
    /// while the invocation is open. Any staged inline delivery action is dropped outside the
    /// handle lock because transferred acknowledgements never run inline actions.
    ///
    /// Spec: PROTO-API-13
    pub fn mark_backgrounded(&self) -> bool {
        let dropped = {
            let mut inner = self.handle.lock();
            if inner.sealed || inner.finishing {
                return false;
            }
            inner.backgrounded = true;
            inner.delivery.close()
        };
        drop(dropped);
        true
    }

    /// Whether this invocation was marked for background handoff or sealed as backgrounded.
    ///
    /// This is trusted typed state only; tool output or metadata text never determines it.
    ///
    /// Spec: PROTO-API-13
    pub fn is_backgrounded(&self) -> bool {
        let inner = self.handle.lock();
        inner.backgrounded || inner.presentation.status == ToolPresentationStatus::Backgrounded
    }

    /// Replaces the ordered report presentation identities consumed by an accepted wait result.
    ///
    /// Owner-only trusted setter; provider-facing handles have no such method. The ordered list
    /// must contain unique nonempty report presentation identities
    /// (`bgtask-report:<task_id>@<origin_execution_id>`); an empty list clears any links.
    /// Rejected without change while sealing or after any terminal seal. Accepted links survive
    /// the terminal transition, compact metadata serialization, and history hydration.
    ///
    /// Spec: PROTO-API-13
    pub fn set_consumed_report_execution_ids(
        &self,
        report_execution_ids: Vec<String>,
    ) -> CoreResult<()> {
        validate_consumed_report_execution_ids(&report_execution_ids)?;
        let mut inner = self.handle.lock();
        if inner.sealed || inner.finishing {
            return Err(tool_presentation_error(
                "tool presentation is sealed",
            ));
        }
        if inner.presentation.consumed_report_execution_ids != report_execution_ids {
            inner.presentation.consumed_report_execution_ids = report_execution_ids;
            inner.presentation.revision = inner.presentation.revision.saturating_add(1);
        }
        Ok(())
    }

    /// Writes compact version-1 metadata from the sealed snapshot and sealed private display
    /// record onto the canonical tool message.
    ///
    /// This is a no-op until this owner has sealed, so provisional/running state is never
    /// persisted. Every sealed owner writes an explicit `display_eligible` result (including
    /// negatives for synthetic outcomes and background handoff acknowledgements); a confirmed
    /// display-eligible outcome may also carry the provider's stable `display_id` and accepted
    /// `provider_extra`. Callback Markdown and transient previews are never included.
    ///
    /// Spec: PROTO-API-13
    pub fn write_metadata(&self, message: &mut DialogMessage) {
        let (presentation, record) = {
            let inner = self.handle.lock();
            if !inner.sealed {
                return;
            }
            let record = inner
                .display_record
                .clone()
                .unwrap_or(SealedDisplayRecord {
                    eligible: false,
                    display_id: None,
                    provider_extra: None,
                    failure_reason_trusted: false,
                });
            (inner.presentation.clone(), record)
        };
        presentation.write_metadata_with_display(message, Some(&record));
    }

    /// Writes compact version-1 metadata for this sealed invocation with supplied validated
    /// consumed report links, without mutating the owner's shared snapshot or display record.
    ///
    /// Invalid or duplicate links are rejected without changing the message, as are an
    /// unsealed owner and a message whose role or call identity does not match. Accepted
    /// display record provenance is preserved exactly as in [`Self::write_metadata`], so a
    /// queued result row can carry durable links while live snapshots and child capture remain
    /// link-free until [`Self::commit_consumed_report_execution_ids`] runs after append
    /// acceptance.
    ///
    /// Spec: PROTO-API-13
    pub fn write_metadata_with_consumed_report_execution_ids(
        &self,
        message: &mut DialogMessage,
        report_execution_ids: &[String],
    ) -> CoreResult<()> {
        validate_consumed_report_execution_ids(report_execution_ids)?;
        let (mut presentation, record) = {
            let inner = self.handle.lock();
            if !inner.sealed {
                return Err(tool_presentation_error(
                    "tool presentation is not sealed",
                ));
            }
            let record = inner
                .display_record
                .clone()
                .unwrap_or(SealedDisplayRecord {
                    eligible: false,
                    display_id: None,
                    provider_extra: None,
                    failure_reason_trusted: false,
                });
            (inner.presentation.clone(), record)
        };
        presentation.consumed_report_execution_ids = report_execution_ids.to_vec();
        if !presentation.write_metadata_with_display(message, Some(&record)) {
            return Err(tool_presentation_error(
                "tool presentation metadata was not written",
            ));
        }
        Ok(())
    }

    /// Commits validated consumed report links onto an already sealed owner after durable
    /// append acceptance, updating the shared snapshot and revision for post-append live and
    /// terminal publication.
    ///
    /// Invalid or duplicate links are rejected without changing the sealed snapshot. The
    /// committed snapshot is returned; an identical list is idempotent without a revision
    /// change. Links are not written into this owner's state by the metadata-only path, so
    /// callers apply this only after the paired result append succeeds.
    ///
    /// Spec: PROTO-API-13
    pub fn commit_consumed_report_execution_ids(
        &self,
        report_execution_ids: Vec<String>,
    ) -> CoreResult<ToolPresentation> {
        validate_consumed_report_execution_ids(&report_execution_ids)?;
        let mut inner = self.handle.lock();
        if inner.finishing || !inner.sealed {
            return Err(tool_presentation_error(
                "tool presentation is not sealed",
            ));
        }
        if inner.presentation.consumed_report_execution_ids != report_execution_ids {
            inner.presentation.consumed_report_execution_ids = report_execution_ids;
            inner.presentation.revision = inner.presentation.revision.saturating_add(1);
        }
        Ok(inner.presentation.clone())
    }

    /// Seals this invocation once with a terminal status and elapsed milliseconds.
    ///
    /// A `Running` status is rejected without sealing. When this invocation was handed off with
    /// [`Self::mark_backgrounded`] (or sealed directly as
    /// [`ToolPresentationStatus::Backgrounded`]), the original row is settled as a
    /// `Backgrounded` acknowledgement regardless of the supplied status or result: it carries no
    /// final content, truncation, rendered Markdown, or provider display metadata, never invokes
    /// the bound provider callback, and keeps accepted and late provider extra available to the
    /// owner for the real outcome's report.
    ///
    /// Otherwise the provided result contributes raw content and truncation only when both its
    /// call ID and name match this invocation; the summary never copies the body. Missing,
    /// unknown, or mismatched results never invent content and are persisted as explicitly
    /// display-ineligible synthetic outcomes. The unique owner freezes the terminal outcome and
    /// accepted provider extra before invoking the bound provider once outside all locks; callback
    /// failures or panics are contained and never change execution, reference-mode bridges never
    /// render, and [`ToolPresentationHandle::discard_extra`] permanently revokes render
    /// eligibility. Rendered Markdown is capped at
    /// [`TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS`] per segment including an omission marker. Any live
    /// preview is closed and cleared, and the terminal snapshot plus rendered Markdown are
    /// installed atomically so no provisional terminal state is observable without its result.
    ///
    /// Spec: PROTO-API-13
    pub fn finish(
        &self,
        status: ToolPresentationStatus,
        result: Option<&ToolCallResult>,
    ) -> Option<ToolPresentation> {
        if !status.is_terminal() {
            return None;
        }
        let (
            backgrounded,
            provider,
            frozen_extra,
            rendered_mode,
            staged,
            had_preview,
            pre_render_eligible,
            confirmed_failure,
            discarded_delivery,
        ) = {
            let mut inner = self.handle.lock();
            if inner.sealed || inner.finishing {
                return None;
            }
            let backgrounded =
                inner.backgrounded || status == ToolPresentationStatus::Backgrounded;
            inner.finishing = true;
            inner.backgrounded = backgrounded;
            if !backgrounded {
                inner.extra_closed = true;
            }
            inner.preview_closed = true;
            let discarded_delivery = inner.delivery.close();
            let mode = inner.presentation.mode;
            let matches_result = !backgrounded
                && result.is_some_and(|result| {
                    result.call_id == inner.presentation.call_id
                        && result.name == inner.presentation.name
                });
            let confirmed_failure = !backgrounded
                && status == ToolPresentationStatus::Failed
                && matches_result
                && result.is_some_and(|result| result.is_error);
            let pre_render_eligible = !backgrounded
                && status != ToolPresentationStatus::OutcomeUnknown
                && matches_result
                && mode != ToolPresentationMode::Reference
                && !inner.render_revoked
                && inner.provider.is_some();
            let frozen_extra = if pre_render_eligible {
                inner.provider_extra.clone()
            } else if backgrounded {
                None
            } else {
                inner.provider_extra = None;
                None
            };
            let elapsed_ms =
                u64::try_from(inner.started.elapsed().as_millis()).unwrap_or(u64::MAX);
            let mut staged = inner.presentation.clone();
            if backgrounded {
                staged.status = ToolPresentationStatus::Backgrounded;
                if inner.summary_override.is_none() {
                    staged.summary = ToolPresentationStatus::Backgrounded.label().to_string();
                }
                staged.truncated = false;
                staged.content = None;
            } else {
                staged.status = status;
                if inner.summary_override.is_none() {
                    staged.summary = status.label().to_string();
                }
                match result {
                    Some(result) if matches_result => {
                        staged.truncated = result.truncated;
                        if mode == ToolPresentationMode::Reference {
                            staged.content = None;
                        } else {
                            staged.content = Some(result.output.clone());
                        }
                    }
                    _ if mode == ToolPresentationMode::Reference => {
                        staged.content = None;
                    }
                    _ => {}
                }
            }
            let had_preview = staged.preview.take().is_some();
            staged.set_result_display(None);
            staged.hook_rewritten = inner.hook_rewritten;
            staged.duration_ms = Some(elapsed_ms);
            staged.revision = staged.revision.saturating_add(1);
            (
                backgrounded,
                inner.provider.clone(),
                frozen_extra,
                mode,
                staged,
                had_preview,
                pre_render_eligible,
                confirmed_failure,
                discarded_delivery,
            )
        };
        drop(discarded_delivery);
        let hook_rewritten = staged.hook_rewritten;
        let (rendered, rendered_eligible, declared_display_id) = if pre_render_eligible {
            match (provider.as_ref(), result) {
                (Some(bound), Some(result)) => {
                    let display_id = safe_display_id(bound.tool.as_ref());
                    let projection = project_render_result(
                        bound.tool.as_ref(),
                        &bound.call,
                        result,
                        frozen_extra.as_ref(),
                        status,
                        rendered_mode,
                        hook_rewritten,
                    );
                    (
                        projection.display,
                        !projection.reference,
                        display_id,
                    )
                }
                _ => (None, false, None),
            }
        } else {
            (None, false, None)
        };
        let (snapshot, notifier) = {
            let mut inner = self.handle.lock();
            if inner.sealed || !inner.finishing {
                return None;
            }
            let mut finalized = staged;
            let rendered = if rendered_eligible { rendered } else { None };
            let mut failure_reason_trusted = false;
            if confirmed_failure {
                let (summary, trusted) = projected_failure_summary(
                    result.map(|result| result.output.as_str()).unwrap_or_default(),
                    rendered
                        .as_ref()
                        .and_then(|display| display.failure_reason.as_deref()),
                );
                finalized.summary = summary;
                failure_reason_trusted = trusted;
            }
            finalized.set_result_display(rendered);
            inner.presentation = finalized;
            inner.sealed = true;
            inner.finishing = false;
            if !backgrounded {
                inner.provider_extra = None;
            }
            inner.display_record = Some(SealedDisplayRecord {
                eligible: rendered_eligible,
                display_id: if rendered_eligible {
                    declared_display_id
                } else {
                    None
                },
                provider_extra: if rendered_eligible {
                    frozen_extra
                } else {
                    None
                },
                failure_reason_trusted,
            });
            let notifier = if had_preview {
                inner.preview_notifier.clone()
            } else {
                None
            };
            (inner.presentation.clone(), notifier)
        };
        invoke_preview_notifier(notifier);
        Some(snapshot)
    }
}

impl Deref for ToolPresentationOwner {
    type Target = ToolPresentationHandle;

    fn deref(&self) -> &Self::Target {
        &self.handle
    }
}

/// Encodes one managed invocation's stable execution identity.
///
/// Format: `tool:<UTF-8 byte length>:<record_id>:<iteration>:<position>` with canonical
/// unsigned decimal numbers. Record IDs must be nonempty and may contain colons.
///
/// Spec: PROTO-API-13
pub fn tool_invocation_execution_id(record_id: &str, iteration: u32, position: usize) -> String {
    format!(
        "tool:{}:{}:{}:{}",
        record_id.len(),
        record_id,
        iteration,
        position
    )
}

/// Parses one managed invocation execution identity produced by
/// [`tool_invocation_execution_id`].
///
/// The length prefix counts the record ID's UTF-8 bytes, so record IDs containing colons and
/// multi-byte characters round-trip without ambiguity. Malformed, overflowing, noncanonical
/// and unrelated IDs return `None`.
///
/// Spec: PROTO-API-13
pub fn parse_tool_invocation_execution_id(id: &str) -> Option<(&str, u32, usize)> {
    let rest = id.strip_prefix("tool:")?;
    let (length_text, rest) = rest.split_once(':')?;
    let record_len = parse_canonical_decimal_usize(length_text)?;
    if record_len == 0 || record_len > rest.len() || !rest.is_char_boundary(record_len) {
        return None;
    }
    let record_id = &rest[..record_len];
    let rest = rest[record_len..].strip_prefix(':')?;
    let (iteration_text, position_text) = rest.split_once(':')?;
    let iteration = parse_canonical_decimal_u32(iteration_text)?;
    let position = parse_canonical_decimal_usize(position_text)?;
    Some((record_id, iteration, position))
}

fn parse_canonical_decimal_bytes(text: &str) -> Option<&[u8]> {
    let bytes = text.as_bytes();
    if bytes.is_empty()
        || (bytes.len() > 1 && bytes[0] == b'0')
        || !bytes.iter().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    Some(bytes)
}

fn parse_canonical_decimal_u32(text: &str) -> Option<u32> {
    let bytes = parse_canonical_decimal_bytes(text)?;
    let mut value = 0u32;
    for &byte in bytes {
        value = value
            .checked_mul(10)?
            .checked_add(u32::from(byte - b'0'))?;
    }
    Some(value)
}

fn parse_canonical_decimal_usize(text: &str) -> Option<usize> {
    let bytes = parse_canonical_decimal_bytes(text)?;
    let mut value = 0usize;
    for &byte in bytes {
        value = value
            .checked_mul(10)?
            .checked_add(usize::from(byte - b'0'))?;
    }
    Some(value)
}

/// Returns whether a live snapshot carries captured root ownership matching the session's
/// deterministic root agent and a valid root presentation identity.
///
/// Missing or mistyped owners, child owners and spoofed payload claims are rejected. The check is
/// process-local and never changes wire or replay data.
///
/// Spec: PROTO-API-13
pub fn is_root_tool_presentation(
    owner: Option<&EventOwner>,
    presentation: &ToolPresentation,
) -> bool {
    let Some(owner) = owner.and_then(|owner| owner.downcast_ref::<AgentEventOwner>()) else {
        return false;
    };
    owner.is_root
        && owner.session_id == presentation.session_id
        && owner.agent_id == presentation.agent_id
        && presentation.agent_id == root_agent_id(&presentation.session_id)
        && presentation.is_root
        && presentation.parent_execution_id.is_none()
        && !presentation.execution_id.is_empty()
}

/// One ordered page of tool-presentation snapshots.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolPresentationPage {
    pub items: Vec<ToolPresentation>,
    pub next_cursor: Option<String>,
}

/// One Unicode scalar-paged content view of a tool-presentation snapshot.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolPresentationDetail {
    pub presentation: ToolPresentation,
    pub next_offset_chars: Option<usize>,
}

/// Pure page projection over ordered, already merged session rows.
///
/// The opaque cursor is the previous page's final stable execution identity and is validated
/// against the supplied view; an unknown or stale cursor is rejected rather than treated as a
/// numeric offset after pruning.
///
/// Spec: PROTO-API-13
pub fn tool_presentation_page(
    rows: &[ToolPresentation],
    cursor: Option<&str>,
    limit: usize,
) -> CoreResult<ToolPresentationPage> {
    if !(1..=TOOL_PRESENTATION_PAGE_MAX_LIMIT).contains(&limit) {
        return Err(tool_presentation_error(
            "invalid tool presentation page limit",
        ));
    }
    let start = match cursor {
        None => 0,
        Some(cursor) => {
            if cursor.is_empty() {
                return Err(tool_presentation_error("invalid tool presentation cursor"));
            }
            rows.iter()
                .position(|row| row.execution_id == cursor)
                .map(|index| index + 1)
                .ok_or_else(|| {
                    tool_presentation_error("tool presentation cursor was not found")
                })?
        }
    };
    let end = start.saturating_add(limit).min(rows.len());
    let next_cursor = if end < rows.len() {
        rows.get(end.wrapping_sub(1))
            .map(|row| row.execution_id.clone())
    } else {
        None
    };
    let items = if start < end {
        rows[start..end].iter().map(summary_without_body).collect()
    } else {
        Vec::new()
    };
    Ok(ToolPresentationPage { items, next_cursor })
}

/// Pure Unicode scalar-range projection of one presentation's content.
///
/// Limits must be in `1..=16384`. Reference presentations never expose a successful canonical
/// bridge body; a confirmed failed reference exposes its stored canonical error.
/// Only the requested slice is cloned into the returned presentation.
///
/// Spec: PROTO-API-13
pub fn tool_presentation_detail(
    row: &ToolPresentation,
    offset: usize,
    limit: usize,
) -> CoreResult<ToolPresentationDetail> {
    let content = if row.status == ToolPresentationStatus::Backgrounded
        || (row.mode == ToolPresentationMode::Reference
            && row.status != ToolPresentationStatus::Failed)
    {
        None
    } else {
        row.content.as_deref()
    };
    detail_from_summary(without_body(row), content, offset, limit)
}

fn validate_detail_limit(limit: usize) -> CoreResult<()> {
    if !(1..=TOOL_PRESENTATION_DETAIL_MAX_LIMIT).contains(&limit) {
        return Err(tool_presentation_error(
            "invalid tool presentation detail limit",
        ));
    }
    Ok(())
}

fn detail_from_summary(
    mut presentation: ToolPresentation,
    content: Option<&str>,
    offset: usize,
    limit: usize,
) -> CoreResult<ToolPresentationDetail> {
    validate_detail_limit(limit)?;
    let Some(content) = content else {
        if offset != 0 {
            return Err(tool_presentation_error(
                "invalid tool presentation detail offset",
            ));
        }
        presentation.content = None;
        return Ok(ToolPresentationDetail {
            presentation,
            next_offset_chars: None,
        });
    };

    let mut indices = content.char_indices();
    let start = if offset == 0 {
        0
    } else {
        match indices.nth(offset - 1) {
            Some((index, ch)) => index + ch.len_utf8(),
            None => return Err(tool_presentation_error("invalid tool presentation detail offset")),
        }
    };
    let mut end = start;
    let mut taken = 0;
    for ch in content[start..].chars().take(limit) {
        end += ch.len_utf8();
        taken += 1;
    }
    presentation.content = Some(content[start..end].to_string());
    let next_offset_chars = (end < content.len()).then_some(offset + taken);
    Ok(ToolPresentationDetail {
        presentation,
        next_offset_chars,
    })
}

fn without_body(row: &ToolPresentation) -> ToolPresentation {
    let redact_result = row.mode == ToolPresentationMode::Reference
        || row.status == ToolPresentationStatus::Backgrounded;
    ToolPresentation {
        session_id: row.session_id.clone(),
        agent_id: row.agent_id.clone(),
        turn_id: row.turn_id.clone(),
        execution_id: row.execution_id.clone(),
        call_id: row.call_id.clone(),
        name: row.name.clone(),
        title: row.title.clone(),
        target: row.target.clone(),
        summary: row.summary.clone(),
        is_root: row.is_root,
        truncated: row.truncated,
        revision: row.revision,
        mode: row.mode,
        status: row.status,
        references: row.references.clone(),
        consumed_report_execution_ids: row.consumed_report_execution_ids.clone(),
        parent_execution_id: row.parent_execution_id.clone(),
        content: None,
        duration_ms: row.duration_ms,
        turn_interval: row.turn_interval.clone(),
        preview: if row.status == ToolPresentationStatus::Backgrounded {
            None
        } else {
            row.preview.clone()
        },
        result_segments: if redact_result {
            Vec::new()
        } else {
            row.result_segments.clone()
        },
        result_header_suffix: if redact_result {
            None
        } else {
            row.result_header_suffix.clone()
        },
        hook_rewritten: row.hook_rewritten,
    }
}

fn summary_without_body(row: &ToolPresentation) -> ToolPresentation {
    let mut summary = without_body(row);
    summary.preview = None;
    summary.result_segments.clear();
    summary.result_header_suffix = None;
    summary
}

fn tool_presentation_error(message: &'static str) -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: message.to_string(),
    }
}

fn provider_extra_error(message: &'static str) -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: message.to_string(),
    }
}

fn compact_json_len(value: &impl Serialize) -> Option<usize> {
    serde_json::to_vec(value).ok().map(|bytes| bytes.len())
}

fn provider_extra_within_budget(extra: &Map<String, Value>) -> bool {
    compact_json_len(extra)
        .is_some_and(|len| len <= TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES)
}

fn fallback_title(name: &str) -> String {
    if name.is_empty() {
        "tool".to_string()
    } else {
        name.to_string()
    }
}

fn normalize_preview(mut preview: ToolPreview) -> ToolPreview {
    preview.max_lines = preview.max_lines.clamp(1, 32);
    let budget = TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS;
    let title_chars = preview.title.chars().count();
    if title_chars > budget {
        truncate_utf8_prefix(&mut preview.title, budget);
        preview.message.clear();
    } else {
        let remaining = budget - title_chars;
        retain_utf8_tail(&mut preview.message, remaining);
    }
    preview
}

fn truncate_utf8_prefix(target: &mut String, max_chars: usize) {
    if let Some((end, _)) = target.char_indices().nth(max_chars) {
        target.truncate(end);
    }
}

fn retain_utf8_tail(target: &mut String, max_chars: usize) {
    let start = target.char_indices().rev().nth(max_chars)
        .map(|(index, ch)| index + ch.len_utf8());
    if let Some(start) = start {
        target.drain(..start);
    }
}

fn invoke_preview_notifier(notifier: Option<Arc<dyn Fn() + Send + Sync>>) {
    if let Some(notifier) = notifier {
        let _ = catch_unwind(AssertUnwindSafe(|| notifier()));
    }
}

fn batch_calls_valid(calls: &[ToolCallRequest]) -> bool {
    let mut ids = HashSet::with_capacity(calls.len());
    calls.iter().all(|call| {
        !call.id.is_empty() && !call.name.is_empty() && ids.insert(call.id.as_str())
    })
}

fn locate_ordered_result(messages: &[DialogMessage], index: usize) -> Option<(usize, usize)> {
    for (assistant_index, message) in messages.iter().enumerate() {
        if assistant_index >= index {
            break;
        }
        if message.role != Role::Assistant || message.tool_calls.is_empty() {
            continue;
        }
        let offset = index - assistant_index - 1;
        if offset < message.tool_calls.len() {
            return Some((assistant_index, offset));
        }
    }
    None
}

fn assistant_batch_valid(
    session_id: &SessionId,
    messages: &[DialogMessage],
    assistant_index: usize,
    assistant: &DialogMessage,
) -> bool {
    if assistant.role != Role::Assistant
        || assistant.tool_calls.is_empty()
        || assistant.extra.contains_key(TOOL_RESULT_IS_ERROR_KEY)
        || assistant.extra.contains_key(TOOL_RESULT_OUTCOME_KEY)
        || !batch_calls_valid(&assistant.tool_calls)
    {
        return false;
    }
    for (call_index, call) in assistant.tool_calls.iter().enumerate() {
        let Some(result_index) = assistant_index
            .checked_add(call_index)
            .and_then(|index| index.checked_add(1))
        else {
            return false;
        };
        let Some(result_message) = messages.get(result_index) else {
            return false;
        };
        if result_message.role != Role::Tool
            || !result_message.tool_calls.is_empty()
            || result_message.tool_call_id.as_deref() != Some(call.id.as_str())
        {
            return false;
        }
        if result_message.extra.contains_key(TOOL_PRESENTATION_KEY) {
            let Some(decoded) = metadata_details(Some(session_id), result_message, false) else {
                return false;
            };
            if decoded.presentation.call_id != call.id
                || decoded.presentation.name != call.name
            {
                return false;
            }
        }
    }
    true
}

fn history_result_display(
    session_id: &SessionId,
    call: &ToolCallRequest,
    message: &DialogMessage,
    registry: &ToolRegistry,
) -> Option<ToolResultDisplay> {
    if message.extra.contains_key(TOOL_RESULT_OUTCOME_KEY) {
        return None;
    }
    let metadata = if message.extra.contains_key(TOOL_PRESENTATION_KEY) {
        let decoded = metadata_details(Some(session_id), message, false)?;
        if decoded.presentation.call_id != call.id || decoded.presentation.name != call.name {
            return None;
        }
        Some(decoded)
    } else {
        None
    };
    if metadata.as_ref().is_some_and(|decoded| {
        decoded.presentation.status == ToolPresentationStatus::OutcomeUnknown
            || decoded.presentation.status == ToolPresentationStatus::Running
            || decoded.presentation.status == ToolPresentationStatus::Backgrounded
            || decoded.presentation.mode == ToolPresentationMode::Reference
    }) {
        return None;
    }
    let is_error = match message.extra.get(TOOL_RESULT_IS_ERROR_KEY) {
        Some(Value::Bool(is_error)) => *is_error,
        Some(_) => return None,
        None => false,
    };
    let tool = registry.get(&call.name)?;
    let presentation = metadata.as_ref().map(|decoded| &decoded.presentation);
    let status = match presentation {
        Some(presentation) => presentation.status,
        None if is_error => ToolPresentationStatus::Failed,
        None => ToolPresentationStatus::Succeeded,
    };
    let mode = presentation
        .map(|presentation| presentation.mode)
        .unwrap_or(ToolPresentationMode::Collapsible);
    if mode == ToolPresentationMode::Reference {
        return None;
    }
    let extra = match decode_private_display_metadata(message) {
        PrivateDisplayMetadata::Legacy => None,
        PrivateDisplayMetadata::Malformed => return None,
        PrivateDisplayMetadata::Declared { eligible: false, .. } => return None,
        PrivateDisplayMetadata::Declared {
            eligible: true,
            display_id,
            provider_extra,
        } => {
            if safe_display_id(tool.as_ref()) != display_id {
                return None;
            }
            if provider_extra.is_some() && display_id.is_none() {
                return None;
            }
            provider_extra
        }
    };
    let result = ToolCallResult {
        call_id: call.id.clone(),
        name: call.name.clone(),
        output: message.content.clone(),
        is_error,
        truncated: presentation.is_some_and(|presentation| presentation.truncated),
        images: Vec::new(),
    };
    let hook_rewritten = presentation.is_some_and(|presentation| presentation.hook_rewritten);
    project_render_result(
        tool.as_ref(),
        call,
        &result,
        extra.as_ref(),
        status,
        mode,
        hook_rewritten,
    )
    .display
}

struct RenderProjection {
    display: Option<ToolResultDisplay>,
    reference: bool,
}

fn project_render_result(
    tool: &dyn Tool,
    call: &ToolCallRequest,
    result: &ToolCallResult,
    extra: Option<&Map<String, Value>>,
    status: ToolPresentationStatus,
    mode: ToolPresentationMode,
    hook_rewritten: bool,
) -> RenderProjection {
    if !status.is_terminal()
        || status == ToolPresentationStatus::OutcomeUnknown
        || status == ToolPresentationStatus::Backgrounded
        || mode == ToolPresentationMode::Reference
        || call.id.is_empty()
        || call.name.is_empty()
        || result.call_id != call.id
        || result.name != call.name
    {
        return RenderProjection {
            display: None,
            reference: mode == ToolPresentationMode::Reference,
        };
    }
    match catch_unwind(AssertUnwindSafe(|| {
        if tool.presentation(call).mode == ToolPresentationMode::Reference {
            return RenderProjection {
                display: None,
                reference: true,
            };
        }
        let display = tool
            .render_result(call, result, extra, hook_rewritten)
            .and_then(normalize_result_display);
        RenderProjection {
            display,
            reference: false,
        }
    })) {
        Ok(projection) => projection,
        Err(_) => RenderProjection {
            display: None,
            reference: false,
        },
    }
}

fn normalize_result_display(display: ToolResultDisplay) -> Option<ToolResultDisplay> {
    let ToolResultDisplay {
        segments,
        header_suffix,
        failure_reason,
    } = display;
    let segments = normalize_result_segments(segments);
    let header_suffix = header_suffix
        .as_deref()
        .and_then(sanitize_result_header_suffix);
    let failure_reason = failure_reason
        .as_deref()
        .and_then(sanitize_failure_reason);
    if segments.is_empty() && header_suffix.is_none() && failure_reason.is_none() {
        return None;
    }
    Some(ToolResultDisplay {
        segments,
        header_suffix,
        failure_reason,
    })
}

fn normalize_result_segments(segments: Vec<ToolResultSegment>) -> Vec<ToolResultSegment> {
    segments
        .into_iter()
        .filter_map(|segment| {
            let text = normalize_result_markdown(segment.text)?;
            Some(ToolResultSegment {
                format: segment.format,
                text,
                max_lines: segment.max_lines,
            })
        })
        .collect()
}

fn normalize_result_markdown(markdown: String) -> Option<String> {
    if markdown.trim().is_empty() {
        return None;
    }
    if markdown.chars().count() <= TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS {
        return Some(markdown);
    }
    let budget = TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS
        .saturating_sub(TOOL_PRESENTATION_RESULT_TRUNCATION_MARKER.chars().count());
    let mut truncated = markdown;
    truncate_utf8_prefix(&mut truncated, budget);
    truncated.push_str(TOOL_PRESENTATION_RESULT_TRUNCATION_MARKER);
    Some(truncated)
}

fn sanitize_result_header_suffix(raw: &str) -> Option<String> {
    let mut suffix = String::new();
    let mut pending_space = false;
    for character in raw.chars() {
        if character.is_control() || character.is_whitespace() {
            pending_space = !suffix.is_empty();
        } else {
            if pending_space {
                suffix.push(' ');
                pending_space = false;
            }
            suffix.push(character);
        }
    }
    if suffix.is_empty() {
        return None;
    }
    if suffix.chars().count() > TOOL_PRESENTATION_RESULT_HEADER_SUFFIX_MAX_CHARS {
        let budget = TOOL_PRESENTATION_RESULT_HEADER_SUFFIX_MAX_CHARS
            .saturating_sub(1);
        truncate_utf8_prefix(&mut suffix, budget);
        while suffix.ends_with(' ') {
            suffix.pop();
        }
        suffix.push('…');
    }
    Some(suffix)
}

fn sanitize_presentation_target(raw: &str) -> Option<String> {
    let mut target = String::new();
    let mut pending_space = false;
    let mut characters = raw.chars().peekable();
    while let Some(character) = characters.next() {
        if character == '\u{1b}' {
            match characters.peek().copied() {
                Some('[') => {
                    characters.next();
                    for next in characters.by_ref() {
                        if matches!(next, '\u{40}'..='\u{7e}') {
                            break;
                        }
                    }
                }
                Some(']') => {
                    characters.next();
                    while let Some(next) = characters.next() {
                        if next == '\u{7}' {
                            break;
                        }
                        if next == '\u{1b}' {
                            if characters.peek() == Some(&'\\') {
                                characters.next();
                            }
                            break;
                        }
                    }
                }
                _ => {}
            }
            continue;
        }
        if character.is_control() || character.is_whitespace() {
            pending_space = !target.is_empty();
        } else {
            if pending_space {
                target.push(' ');
                pending_space = false;
            }
            target.push(character);
        }
    }
    if target.is_empty() {
        return None;
    }
    if target.chars().count() > TOOL_PRESENTATION_TARGET_MAX_CHARS {
        let budget = TOOL_PRESENTATION_TARGET_MAX_CHARS.saturating_sub(1);
        truncate_utf8_prefix(&mut target, budget);
        while target.ends_with(' ') {
            target.pop();
        }
        target.push('…');
    }
    Some(target)
}

fn safe_display_id(tool: &dyn Tool) -> Option<String> {
    match catch_unwind(AssertUnwindSafe(|| tool.display_id().map(str::to_string))) {
        Ok(Some(display_id)) if !display_id.is_empty() => Some(display_id),
        _ => None,
    }
}

fn is_valid_report_execution_id(id: &str) -> bool {
    let Some(remainder) = id.strip_prefix(BGTASK_REPORT_EXECUTION_PREFIX) else {
        return false;
    };
    let Some((task_id, origin_execution_id)) = remainder.split_once('@') else {
        return false;
    };
    !task_id.trim().is_empty() && !origin_execution_id.is_empty()
}

fn validate_consumed_report_execution_ids(ids: &[String]) -> CoreResult<()> {
    let mut seen = HashSet::with_capacity(ids.len());
    if ids
        .iter()
        .any(|id| !is_valid_report_execution_id(id) || !seen.insert(id.as_str()))
    {
        return Err(tool_presentation_error(
            "invalid consumed report execution identity",
        ));
    }
    Ok(())
}

fn is_empty_consumed_report_ids(ids: &[String]) -> bool {
    ids.is_empty()
}

/// Reads report-consumed links from same-message compact metadata only when the metadata
/// matches this exact validated report presentation identity.
fn report_metadata_consumed_report_execution_ids(
    message: &DialogMessage,
    expected: &ToolPresentation,
) -> Option<Vec<String>> {
    if !expected.status.is_terminal()
        || !expected
            .execution_id
            .starts_with(BGTASK_REPORT_EXECUTION_PREFIX)
    {
        return None;
    }
    let value = message.extra.get(TOOL_PRESENTATION_KEY)?;
    let metadata: ToolPresentationMetadata = serde_json::from_value(value.clone()).ok()?;
    if metadata.version != 1
        || metadata.session_id != expected.session_id
        || metadata.agent_id != expected.agent_id
        || metadata.turn_id != expected.turn_id
        || metadata.execution_id != expected.execution_id
        || metadata.call_id != expected.call_id
        || metadata.name != expected.name
        || metadata.is_root != expected.is_root
        || metadata.parent_execution_id != expected.parent_execution_id
        || metadata.status != expected.status
        || metadata._display_eligible.is_some()
        || metadata._display_id.is_some()
        || metadata._provider_extra.is_some()
    {
        return None;
    }
    validate_consumed_report_execution_ids(&metadata.consumed_report_execution_ids).ok()?;
    Some(metadata.consumed_report_execution_ids)
}

fn apply_report_consumed_report_execution_ids(
    presentation: &mut ToolPresentation,
    message: &DialogMessage,
) {
    if let Some(ids) = report_metadata_consumed_report_execution_ids(message, presentation) {
        if !ids.is_empty() {
            presentation.consumed_report_execution_ids = ids;
        }
    }
}

fn apply_report_trusted_summary(
    presentation: &mut ToolPresentation,
    message: &DialogMessage,
    report: &BgTaskReport,
    expected_session: &SessionId,
    expected_agent: &AgentId,
) {
    if presentation.status != ToolPresentationStatus::Failed {
        return;
    }
    if report.validate().is_err()
        || report.status != BgTaskStatus::Failed
        || !report_owner_matches(report, expected_session, expected_agent)
        || !report.result.as_ref().is_some_and(|result| {
            result.is_error
                && result.call_id == report.request.id
                && result.name == report.request.name
        })
    {
        return;
    }
    let Some(value) = message.extra.get(TOOL_PRESENTATION_KEY) else {
        return;
    };
    let Ok(metadata) = serde_json::from_value::<ToolPresentationMetadata>(value.clone()) else {
        return;
    };
    if metadata.version != 1
        || !metadata.failure_reason_trusted
        || metadata.session_id != presentation.session_id
        || metadata.agent_id != presentation.agent_id
        || metadata.turn_id != presentation.turn_id
        || metadata.execution_id != presentation.execution_id
        || metadata.call_id != presentation.call_id
        || metadata.name != presentation.name
        || metadata.is_root != presentation.is_root
        || metadata.parent_execution_id != presentation.parent_execution_id
        || metadata.status != ToolPresentationStatus::Failed
        || metadata._display_eligible.is_some()
        || metadata._display_id.is_some()
        || metadata._provider_extra.is_some()
        || !trusted_failure_summary_valid(&metadata.summary)
    {
        return;
    }
    presentation.summary = metadata.summary;
}

fn report_failure_reason_trusted(
    presentation: &ToolPresentation,
    message: &DialogMessage,
) -> bool {
    if presentation.status != ToolPresentationStatus::Failed
        || !trusted_failure_summary_valid(&presentation.summary)
        || presentation.summary == ToolPresentationStatus::Failed.label()
    {
        return false;
    }
    let Some(report) = message.bg_task_report() else {
        return false;
    };
    if report.validate().is_err() || report.status != BgTaskStatus::Failed {
        return false;
    }
    let Some(result) = report.result.as_ref() else {
        return false;
    };
    if !result.is_error
        || result.call_id != report.request.id
        || result.name != report.request.name
    {
        return false;
    }
    presentation.summary != generic_failure_summary(&result.output)
}

fn append_utf8_tail(target: &mut String, text: &str, max_chars: usize) {
    let text_chars = text.chars().count();
    if text_chars >= max_chars {
        let start = text.char_indices().rev().nth(max_chars)
            .map_or(0, |(index, ch)| index + ch.len_utf8());
        target.clear();
        target.push_str(&text[start..]);
    } else {
        retain_utf8_tail(target, max_chars - text_chars);
        target.push_str(text);
    }
}

#[derive(Serialize)]
struct ToolPresentationMetadataRef<'a> {
    version: u32,
    session_id: &'a SessionId,
    agent_id: &'a AgentId,
    turn_id: &'a TurnId,
    execution_id: &'a str,
    call_id: &'a str,
    name: &'a str,
    title: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    target: Option<&'a str>,
    summary: &'a str,
    is_root: bool,
    truncated: bool,
    revision: u64,
    mode: ToolPresentationMode,
    status: ToolPresentationStatus,
    references: &'a [ToolReference],
    #[serde(skip_serializing_if = "is_empty_consumed_report_ids")]
    consumed_report_execution_ids: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_execution_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_ms: Option<u64>,
    #[serde(skip_serializing_if = "is_false")]
    hook_rewritten: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_eligible: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_extra: Option<&'a Map<String, Value>>,
    #[serde(default, skip_serializing_if = "is_false")]
    failure_reason_trusted: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct ToolPresentationMetadata {
    version: u32,
    session_id: SessionId,
    agent_id: AgentId,
    turn_id: TurnId,
    execution_id: String,
    call_id: String,
    name: String,
    title: String,
    #[serde(default)]
    target: Option<String>,
    summary: String,
    is_root: bool,
    truncated: bool,
    revision: u64,
    mode: ToolPresentationMode,
    status: ToolPresentationStatus,
    references: Vec<ToolReference>,
    #[serde(default)]
    consumed_report_execution_ids: Vec<String>,
    #[serde(default)]
    parent_execution_id: Option<String>,
    #[serde(default)]
    duration_ms: Option<u64>,
    #[serde(default)]
    hook_rewritten: bool,
    // Private display fields are validated separately from the public presentation contract so
    // malformed private values never invalidate metadata decoding or reference redaction.
    #[serde(default, rename = "display_eligible")]
    _display_eligible: Option<Value>,
    #[serde(default, rename = "display_id")]
    _display_id: Option<Value>,
    #[serde(default, rename = "provider_extra")]
    _provider_extra: Option<Value>,
    #[serde(default)]
    failure_reason_trusted: bool,
}

struct DecodedMetadata {
    presentation: ToolPresentation,
}

enum PrivateDisplayMetadata {
    Legacy,
    Malformed,
    Declared {
        eligible: bool,
        display_id: Option<String>,
        provider_extra: Option<Map<String, Value>>,
    },
}

fn decode_private_display_metadata(message: &DialogMessage) -> PrivateDisplayMetadata {
    let Some(value) = message.extra.get(TOOL_PRESENTATION_KEY) else {
        return PrivateDisplayMetadata::Legacy;
    };
    let Some(object) = value.as_object() else {
        return PrivateDisplayMetadata::Malformed;
    };
    let has_eligible = object.contains_key("display_eligible");
    let has_id = object.contains_key("display_id");
    let has_extra = object.contains_key("provider_extra");
    if !has_eligible && !has_id && !has_extra {
        return PrivateDisplayMetadata::Legacy;
    }
    let eligible = match object.get("display_eligible") {
        Some(Value::Bool(eligible)) => *eligible,
        _ => return PrivateDisplayMetadata::Malformed,
    };
    let display_id = if has_id {
        match object.get("display_id") {
            Some(Value::String(display_id)) if !display_id.is_empty() => {
                Some(display_id.clone())
            }
            _ => return PrivateDisplayMetadata::Malformed,
        }
    } else {
        None
    };
    let provider_extra = if has_extra {
        match object.get("provider_extra") {
            Some(Value::Object(extra)) if provider_extra_within_budget(extra) => {
                Some(extra.clone())
            }
            _ => return PrivateDisplayMetadata::Malformed,
        }
    } else {
        None
    };
    if provider_extra.is_some() && display_id.is_none() {
        return PrivateDisplayMetadata::Malformed;
    }
    PrivateDisplayMetadata::Declared {
        eligible,
        display_id,
        provider_extra,
    }
}

fn project_history_for_agent(
    session_id: &SessionId,
    agent_id: &AgentId,
    messages: &[DialogMessage],
    include_body: bool,
) -> BTreeMap<usize, ToolPresentation> {
    let mut presentations = BTreeMap::new();
    let mut legacy_occurrences: HashMap<u64, u32> = HashMap::new();
    let mut seen_reports = HashSet::new();

    for (index, message) in messages.iter().enumerate() {
        match message.role {
            Role::System => {
                let Some(presentation) =
                    report_projection(session_id, agent_id, message, include_body)
                else {
                    continue;
                };
                if !seen_reports.insert(presentation.execution_id.clone()) {
                    continue;
                }
                presentations.insert(index, presentation);
            }
            Role::Tool => {
                if let Some(presentation) =
                    metadata_presentation(Some(session_id), message, include_body)
                {
                    presentations.insert(index, presentation);
                    continue;
                }
                let identity = legacy_identity_hash(session_id, message);
                let occurrence = legacy_occurrences.entry(identity).or_insert(0);
                let ordinal = *occurrence;
                *occurrence = ordinal.saturating_add(1);
                presentations.insert(
                    index,
                    legacy_presentation(session_id, message, identity, ordinal, include_body),
                );
            }
            _ => {}
        }
    }

    presentations
}

fn report_owner_matches(
    report: &BgTaskReport,
    expected_session: &SessionId,
    expected_agent_id: &AgentId,
) -> bool {
    report.origin.session_id == *expected_session
        && report.origin.agent_id == *expected_agent_id
        && report.origin.is_root == (*expected_agent_id == root_agent_id(expected_session))
}

fn report_presentation_inner(
    report: &BgTaskReport,
    expected_session: &SessionId,
    expected_agent_id: &AgentId,
    provider: Option<&dyn Tool>,
    include_body: bool,
) -> Option<ToolPresentation> {
    if report.validate().is_err()
        || !report_owner_matches(report, expected_session, expected_agent_id)
    {
        return None;
    }
    let status = report.presentation_status();
    let rendered = provider.and_then(|provider| report_result_display(report, provider));
    let mut presentation = ToolPresentation::running(
        report.origin.session_id.clone(),
        report.origin.agent_id.clone(),
        report.origin.turn_id.clone(),
        report.presentation_execution_id(),
        report.origin.parent_execution_id.clone(),
        report.origin.is_root,
        &report.request,
    );
    presentation.title = report.description.clone();
    presentation.target = report
        .target
        .as_deref()
        .and_then(sanitize_presentation_target);
    presentation.status = status;
    presentation.summary = report_summary(report, status, rendered.as_ref());
    presentation.revision = 1;
    presentation.truncated = report.result.as_ref().is_some_and(|result| result.truncated);
    presentation.duration_ms = report.duration_ms;
    presentation.hook_rewritten = report.hook_rewritten;
    if include_body {
        if let Some(result) = report.result.as_ref() {
            presentation.content = Some(result.output.clone());
        }
    }
    if let Some(display) = rendered {
        presentation.set_result_display(Some(display));
    }
    Some(presentation)
}

/// Projects one validated report message for an exact session and owning agent.
pub(crate) fn report_projection(
    expected_session: &SessionId,
    expected_agent: &AgentId,
    message: &DialogMessage,
    include_body: bool,
) -> Option<ToolPresentation> {
    if message.role != Role::System
        || !message.tool_calls.is_empty()
        || message.tool_call_id.is_some()
    {
        return None;
    }
    if message.extra.contains_key(BGTASK_REPORT_KEY) {
        let report = message.bg_task_report()?;
        let mut presentation = report_presentation_inner(
            &report,
            expected_session,
            expected_agent,
            None,
            include_body,
        )?;
        apply_report_trusted_summary(
            &mut presentation,
            message,
            &report,
            expected_session,
            expected_agent,
        );
        apply_report_consumed_report_execution_ids(&mut presentation, message);
        return Some(presentation);
    }
    if !message.extra.contains_key(TOOL_PRESENTATION_KEY) {
        return None;
    }
    system_report_metadata_presentation(expected_session, expected_agent, message)
}

fn report_detail_projection(
    expected_session: &SessionId,
    expected_agent: &AgentId,
    message: &DialogMessage,
) -> Option<(ToolPresentation, Option<String>)> {
    if message.role != Role::System
        || !message.tool_calls.is_empty()
        || message.tool_call_id.is_some()
    {
        return None;
    }
    if message.extra.contains_key(BGTASK_REPORT_KEY) {
        let report = message.bg_task_report()?;
        let mut presentation = report_presentation_inner(
            &report,
            expected_session,
            expected_agent,
            None,
            false,
        )?;
        apply_report_trusted_summary(
            &mut presentation,
            message,
            &report,
            expected_session,
            expected_agent,
        );
        apply_report_consumed_report_execution_ids(&mut presentation, message);
        let body = report.result.as_ref().map(|result| result.output.clone());
        return Some((presentation, body));
    }
    if !message.extra.contains_key(TOOL_PRESENTATION_KEY) {
        return None;
    }
    let presentation =
        system_report_metadata_presentation(expected_session, expected_agent, message)?;
    Some((presentation, None))
}

fn system_report_metadata_presentation(
    expected_session: &SessionId,
    expected_agent: &AgentId,
    message: &DialogMessage,
) -> Option<ToolPresentation> {
    let value = message.extra.get(TOOL_PRESENTATION_KEY)?;
    let metadata: ToolPresentationMetadata = serde_json::from_value(value.clone()).ok()?;
    if metadata.version != 1
        || metadata.session_id != *expected_session
        || metadata.agent_id != *expected_agent
        || metadata.is_root != (*expected_agent == root_agent_id(expected_session))
        || !metadata.execution_id.starts_with(BGTASK_REPORT_EXECUTION_PREFIX)
        || !metadata.status.is_terminal()
        || metadata._display_eligible.is_some()
        || metadata._display_id.is_some()
        || metadata._provider_extra.is_some()
    {
        return None;
    }
    let mut presentation = ToolPresentation {
        session_id: metadata.session_id,
        agent_id: metadata.agent_id,
        turn_id: metadata.turn_id,
        execution_id: metadata.execution_id,
        call_id: metadata.call_id,
        name: metadata.name,
        title: metadata.title,
        target: metadata
            .target
            .as_deref()
            .and_then(sanitize_presentation_target),
        summary: metadata.summary,
        is_root: metadata.is_root,
        truncated: metadata.truncated,
        revision: metadata.revision,
        mode: metadata.mode,
        status: metadata.status,
        references: metadata.references,
        consumed_report_execution_ids: metadata.consumed_report_execution_ids,
        parent_execution_id: metadata.parent_execution_id,
        content: None,
        duration_ms: metadata.duration_ms,
        turn_interval: None,
        preview: None,
        result_segments: Vec::new(),
        result_header_suffix: None,
        hook_rewritten: metadata.hook_rewritten,
    };
    if !presentation.is_valid_linkage() {
        return None;
    }
    if presentation.status == ToolPresentationStatus::Failed
        && !(metadata.failure_reason_trusted
            && trusted_failure_summary_valid(&presentation.summary))
    {
        presentation.summary = ToolPresentationStatus::Failed.label().to_string();
    }
    Some(presentation)
}

fn report_ordered_provenance_valid(
    messages: &[DialogMessage],
    report_index: usize,
    report: &BgTaskReport,
) -> bool {
    let mut matches = 0usize;
    for (assistant_index, assistant) in messages
        .iter()
        .enumerate()
        .take(report_index)
    {
        if assistant.role != Role::Assistant || assistant.tool_calls.is_empty() {
            continue;
        }
        for (call_index, call) in assistant.tool_calls.iter().enumerate() {
            let Some(result_index) = assistant_index
                .checked_add(call_index)
                .and_then(|index| index.checked_add(1))
            else {
                continue;
            };
            if result_index >= report_index {
                break;
            }
            let Some(result_message) = messages.get(result_index) else {
                break;
            };
            if result_message.role != Role::Tool
                || !result_message.tool_calls.is_empty()
                || result_message.tool_call_id.as_deref() != Some(call.id.as_str())
            {
                continue;
            }
            let Some(ack) = result_message.bg_task_ack() else {
                continue;
            };
            if ack.task_id != report.task_id
                || ack.description != report.description
                || ack.policy != report.policy
                || ack.origin != report.origin
            {
                continue;
            }
            if report_original_call_matches(call, &report.request) {
                matches += 1;
            }
        }
    }
    matches == 1
}

fn report_original_call_matches(call: &ToolCallRequest, request: &ToolCallRequest) -> bool {
    if call.id != request.id || call.name != request.name {
        return false;
    }
    if request.arguments.contains_key(BACKGROUND_TASK_ARGUMENT) {
        return false;
    }
    if request.arguments.len()
        + usize::from(call.arguments.contains_key(BACKGROUND_TASK_ARGUMENT))
        != call.arguments.len()
    {
        return false;
    }
    request
        .arguments
        .iter()
        .all(|(key, value)| call.arguments.get(key) == Some(value))
        && call.arguments.iter().all(|(key, value)| {
            key == BACKGROUND_TASK_ARGUMENT || request.arguments.get(key) == Some(value)
        })
}

fn report_summary(
    report: &BgTaskReport,
    status: ToolPresentationStatus,
    rendered: Option<&ToolResultDisplay>,
) -> String {
    if status != ToolPresentationStatus::Failed {
        return status.label().to_string();
    }
    let Some(result) = report.result.as_ref().filter(|result| {
        result.is_error
            && result.call_id == report.request.id
            && result.name == report.request.name
    }) else {
        return status.label().to_string();
    };
    projected_failure_summary(
        &result.output,
        rendered.and_then(|display| display.failure_reason.as_deref()),
    )
    .0
}

fn report_result_display(report: &BgTaskReport, provider: &dyn Tool) -> Option<ToolResultDisplay> {
    if report.validate().is_err()
        || !report.display_eligible
        || report.status == BgTaskStatus::OutcomeUnknown
        || report.status == BgTaskStatus::Running
    {
        return None;
    }
    let result = report.result.as_ref()?;
    if result.call_id != report.request.id || result.name != report.request.name {
        return None;
    }
    if safe_display_id(provider) != report.display_id {
        return None;
    }
    if report.provider_extra.is_some() && report.display_id.is_none() {
        return None;
    }
    project_render_result(
        provider,
        &report.request,
        result,
        report.provider_extra.as_ref(),
        report.presentation_status(),
        ToolPresentationMode::Collapsible,
        report.hook_rewritten,
    )
    .display
}

fn history_result_at_for_agent(
    session_id: &SessionId,
    agent_id: &AgentId,
    messages: &[DialogMessage],
    registry: &ToolRegistry,
    index: usize,
) -> Option<ToolResultDisplay> {
    let message = messages.get(index)?;
    if message.role == Role::System {
        if !message.extra.contains_key(BGTASK_REPORT_KEY) {
            return None;
        }
        let report = message.bg_task_report()?;
        if !report_owner_matches(&report, session_id, agent_id) {
            return None;
        }
        if !report_ordered_provenance_valid(messages, index, &report) {
            return None;
        }
        let provider = registry.get(&report.request.name)?;
        return report_result_display(&report, &*provider);
    }
    let (assistant_index, call_index) = locate_ordered_result(messages, index)?;
    let assistant = messages.get(assistant_index)?;
    if !assistant_batch_valid(session_id, messages, assistant_index, assistant) {
        return None;
    }
    let call = assistant.tool_calls.get(call_index)?;
    let result_message = messages.get(index)?;
    history_result_display(session_id, call, result_message, registry)
}

fn history_detail_for_agent(
    session_id: &SessionId,
    agent_id: &AgentId,
    messages: &[DialogMessage],
    execution_id: &str,
    offset: usize,
    limit: usize,
) -> CoreResult<Option<ToolPresentationDetail>> {
    validate_detail_limit(limit)?;
    let mut legacy_occurrences: HashMap<u64, u32> = HashMap::new();
    let mut seen_reports = HashSet::new();
    for message in messages {
        match message.role {
            Role::System => {
                let Some((presentation, body)) =
                    report_detail_projection(session_id, agent_id, message)
                else {
                    continue;
                };
                if !seen_reports.insert(presentation.execution_id.clone()) {
                    continue;
                }
                if presentation.execution_id == execution_id {
                    let detail =
                        detail_from_summary(presentation, body.as_deref(), offset, limit)?;
                    return Ok(Some(detail));
                }
            }
            Role::Tool => {
                if let Some(presentation) =
                    metadata_presentation(Some(session_id), message, false)
                {
                    if presentation.execution_id == execution_id {
                        let content = if presentation.status
                            == ToolPresentationStatus::Backgrounded
                            || (presentation.mode == ToolPresentationMode::Reference
                                && presentation_failure_output(&presentation, message).is_none())
                        {
                            None
                        } else {
                            Some(message.content.as_str())
                        };
                        let detail = detail_from_summary(presentation, content, offset, limit)?;
                        return Ok(Some(detail));
                    }
                    continue;
                }
                let identity = legacy_identity_hash(session_id, message);
                let occurrence = legacy_occurrences.entry(identity).or_insert(0);
                let ordinal = *occurrence;
                *occurrence = ordinal.saturating_add(1);
                let presentation =
                    legacy_presentation(session_id, message, identity, ordinal, false);
                if presentation.execution_id == execution_id {
                    let detail = detail_from_summary(
                        presentation,
                        Some(message.content.as_str()),
                        offset,
                        limit,
                    )?;
                    return Ok(Some(detail));
                }
            }
            _ => {}
        }
    }
    Ok(None)
}

/// Projects one child-history tool message into a display snapshot before extras are dropped.
///
/// Stored metadata is self-identifying and validated without guessing a session from the parent
/// view. Missing or invalid metadata falls back to the generic legacy projection; the result is
/// `None` for non-tool messages.
pub(crate) fn child_tool_presentation(message: &DialogMessage) -> Option<ToolPresentation> {
    if message.role != Role::Tool {
        return None;
    }
    if let Some(presentation) = metadata_presentation(None, message, true) {
        return Some(presentation);
    }
    let session_id = message
        .turn_display_anchor()
        .map(|anchor| anchor.session_id)
        .unwrap_or_else(|| SessionId::new(""));
    let identity = legacy_identity_hash(&session_id, message);
    Some(legacy_presentation(
        &session_id,
        message,
        identity,
        0,
        true,
    ))
}

fn metadata_presentation(
    expected_session: Option<&SessionId>,
    message: &DialogMessage,
    include_body: bool,
) -> Option<ToolPresentation> {
    metadata_details(expected_session, message, include_body).map(|decoded| decoded.presentation)
}

fn metadata_details(
    expected_session: Option<&SessionId>,
    message: &DialogMessage,
    include_body: bool,
) -> Option<DecodedMetadata> {
    let tool_call_id = message.tool_call_id.as_deref()?;
    let value = message.extra.get(TOOL_PRESENTATION_KEY)?;
    let metadata: ToolPresentationMetadata = serde_json::from_value(value.clone()).ok()?;
    if metadata.version != 1
        || expected_session.is_some_and(|session_id| metadata.session_id != *session_id)
        || metadata.call_id.as_str() != tool_call_id
    {
        return None;
    }
    let mut presentation = ToolPresentation {
        session_id: metadata.session_id,
        agent_id: metadata.agent_id,
        turn_id: metadata.turn_id,
        execution_id: metadata.execution_id,
        call_id: metadata.call_id,
        name: metadata.name,
        title: metadata.title,
        target: metadata
            .target
            .as_deref()
            .and_then(sanitize_presentation_target),
        summary: metadata.summary,
        is_root: metadata.is_root,
        truncated: metadata.truncated,
        revision: metadata.revision,
        mode: metadata.mode,
        status: metadata.status,
        references: metadata.references,
        consumed_report_execution_ids: metadata.consumed_report_execution_ids,
        parent_execution_id: metadata.parent_execution_id,
        content: None,
        duration_ms: metadata.duration_ms,
        turn_interval: None,
        preview: None,
        result_segments: Vec::new(),
        result_header_suffix: None,
        hook_rewritten: metadata.hook_rewritten,
    };
    if !presentation.is_valid_linkage() {
        return None;
    }
    let failure_output = presentation_failure_output(&presentation, message);
    if presentation.status == ToolPresentationStatus::Failed {
        if let Some(output) = failure_output {
            if !(metadata.failure_reason_trusted
                && trusted_failure_summary_valid(&presentation.summary))
            {
                presentation.summary = generic_failure_summary(output);
            }
        } else {
            presentation.summary = ToolPresentationStatus::Failed.label().to_string();
        }
    }
    if include_body
        && presentation.status != ToolPresentationStatus::Backgrounded
        && (presentation.mode != ToolPresentationMode::Reference || failure_output.is_some())
    {
        presentation.content = Some(message.content.clone());
    }
    Some(DecodedMetadata { presentation })
}

fn legacy_identity_hash(session_id: &SessionId, message: &DialogMessage) -> u64 {
    fn mix_bytes(hash: &mut u64, bytes: &[u8]) {
        for byte in bytes {
            *hash ^= u64::from(*byte);
            *hash = hash.wrapping_mul(0x100000001b3);
        }
    }
    fn mix_field(hash: &mut u64, bytes: &[u8]) {
        mix_bytes(hash, &(bytes.len() as u64).to_le_bytes());
        mix_bytes(hash, bytes);
    }

    let mut hash = 0xcbf29ce484222325u64;
    mix_field(&mut hash, session_id.0.as_bytes());
    mix_field(
        &mut hash,
        message.tool_call_id.as_deref().unwrap_or("").as_bytes(),
    );
    mix_field(&mut hash, &message.timestamp_ms.to_le_bytes());
    mix_field(&mut hash, message.content.as_bytes());
    hash
}

fn legacy_presentation(
    session_id: &SessionId,
    message: &DialogMessage,
    identity: u64,
    occurrence: u32,
    include_body: bool,
) -> ToolPresentation {
    let execution_id = if occurrence == 0 {
        format!("legacy-{identity:016x}")
    } else {
        format!("legacy-{identity:016x}-{}", occurrence.saturating_add(1))
    };
    let status = legacy_status(message);
    let summary = if status == ToolPresentationStatus::Failed {
        confirmed_failure_output(message)
            .map(generic_failure_summary)
            .unwrap_or_else(|| status.label().to_string())
    } else {
        status.label().to_string()
    };
    ToolPresentation {
        session_id: session_id.clone(),
        agent_id: AgentId::new("legacy"),
        turn_id: TurnId::new("legacy"),
        execution_id,
        call_id: message.tool_call_id.clone().unwrap_or_default(),
        name: "tool".to_string(),
        title: "tool".to_string(),
        target: None,
        summary,
        is_root: true,
        truncated: false,
        revision: 0,
        mode: ToolPresentationMode::Collapsible,
        status,
        references: Vec::new(),
        consumed_report_execution_ids: Vec::new(),
        parent_execution_id: None,
        content: if include_body {
            Some(message.content.clone())
        } else {
            None
        },
        duration_ms: None,
        turn_interval: None,
        preview: None,
        result_segments: Vec::new(),
        result_header_suffix: None,
        hook_rewritten: false,
    }
}

fn legacy_status(message: &DialogMessage) -> ToolPresentationStatus {
    if message
        .extra
        .get(TOOL_RESULT_OUTCOME_KEY)
        .and_then(Value::as_str)
        == Some(TOOL_RESULT_OUTCOME_UNKNOWN)
    {
        ToolPresentationStatus::OutcomeUnknown
    } else if matches!(
        message.extra.get(TOOL_RESULT_IS_ERROR_KEY),
        Some(Value::Bool(true))
    ) {
        ToolPresentationStatus::Failed
    } else {
        ToolPresentationStatus::Succeeded
    }
}

/// Returns the canonical output of a persisted message only when it is a confirmed error result.
pub(crate) fn confirmed_failure_output(message: &DialogMessage) -> Option<&str> {
    if message.role != Role::Tool
        || message
            .extra
            .get(TOOL_RESULT_OUTCOME_KEY)
            .and_then(Value::as_str)
            == Some(TOOL_RESULT_OUTCOME_UNKNOWN)
        || !matches!(
            message.extra.get(TOOL_RESULT_IS_ERROR_KEY),
            Some(Value::Bool(true))
        )
    {
        return None;
    }
    Some(message.content.as_str())
}

fn presentation_failure_output<'a>(
    presentation: &ToolPresentation,
    message: &'a DialogMessage,
) -> Option<&'a str> {
    if presentation.status != ToolPresentationStatus::Failed {
        return None;
    }
    confirmed_failure_output(message)
}

fn projected_failure_summary(output: &str, direct: Option<&str>) -> (String, bool) {
    if let Some(reason) = direct.and_then(sanitize_failure_reason) {
        return (reason, true);
    }
    (generic_failure_summary(output), false)
}

fn generic_failure_summary(output: &str) -> String {
    if serde_json::from_str::<Value>(output).is_ok_and(|value| {
        matches!(value, Value::Object(_) | Value::Array(_))
    }) {
        return ToolPresentationStatus::Failed.label().to_string();
    }
    sanitize_failure_reason(output)
        .unwrap_or_else(|| ToolPresentationStatus::Failed.label().to_string())
}

fn sanitize_failure_reason(raw: &str) -> Option<String> {
    raw.split('\n').find_map(|line| {
        let line = sanitize_failure_line(line);
        (!line.is_empty()).then(|| {
            clip_failure_scalars(&line, TOOL_PRESENTATION_FAILURE_SUMMARY_MAX_SCALARS)
        })
    })
}

fn sanitize_failure_line(line: &str) -> String {
    let mut output = String::new();
    let mut pending_space = false;
    let mut characters = line.chars().peekable();
    while let Some(character) = characters.next() {
        if character == '\u{1b}' {
            match characters.peek().copied() {
                Some('[') => {
                    characters.next();
                    for next in characters.by_ref() {
                        if matches!(next, '\u{40}'..='\u{7e}') {
                            break;
                        }
                    }
                }
                Some(']') => {
                    characters.next();
                    while let Some(next) = characters.next() {
                        if next == '\u{7}' {
                            break;
                        }
                        if next == '\u{1b}' {
                            if characters.peek() == Some(&'\\') {
                                characters.next();
                            }
                            break;
                        }
                    }
                }
                _ => {}
            }
            continue;
        }
        if character.is_whitespace() {
            pending_space = !output.is_empty();
        } else if character.is_control() {
            continue;
        } else {
            if pending_space {
                output.push(' ');
                pending_space = false;
            }
            output.push(character);
        }
    }
    output
}

fn clip_failure_scalars(text: &str, max_scalars: usize) -> String {
    if max_scalars == 0 {
        return String::new();
    }
    if text.chars().count() <= max_scalars {
        return text.to_string();
    }
    let mut clipped: String = text.chars().take(max_scalars - 1).collect();
    while clipped.ends_with(' ') {
        clipped.pop();
    }
    clipped.push('…');
    clipped
}

fn trusted_failure_summary_valid(summary: &str) -> bool {
    if summary.is_empty()
        || summary.trim() != summary
        || summary.chars().count() > TOOL_PRESENTATION_FAILURE_SUMMARY_MAX_SCALARS
        || summary.contains("  ")
    {
        return false;
    }
    summary
        .chars()
        .all(|character| !character.is_control() && (!character.is_whitespace() || character == ' '))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BgTaskAck, BgTaskId, BgTaskOrigin, BgTaskPolicy, BgTaskReport, BgTaskStatus,
        BACKGROUND_TASK_ARGUMENT, BGTASK_RECORD_VERSION, BGTASK_REPORT_KEY,
    };
    use crate::{ToolDefinition, ToolPresentationHints, ToolVisibility, WorkspacePolicy};
    use rcode_core::{CoreResult, Scope};
    use serde_json::{json, Map, Value};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Barrier;

    type RenderFn = dyn Fn(
            &ToolCallRequest,
            &ToolCallResult,
            Option<&Map<String, Value>>,
            bool,
        ) -> Option<ToolResultDisplay>
        + Send
        + Sync
        + 'static;

    fn markdown_display(markdown: impl Into<String>) -> ToolResultDisplay {
        ToolResultDisplay::markdown(markdown.into())
    }

    struct ProviderTool {
        name: String,
        mode: ToolPresentationMode,
        display_id: Option<String>,
        render: Option<Arc<RenderFn>>,
        valid: Arc<AtomicBool>,
    }

    impl ProviderTool {
        fn new(name: &str, mode: ToolPresentationMode) -> Self {
            Self {
                name: name.to_string(),
                mode,
                display_id: None,
                render: None,
                valid: Arc::new(AtomicBool::new(true)),
            }
        }

        fn with_display_id(mut self, display_id: &str) -> Self {
            self.display_id = Some(display_id.to_string());
            self
        }

        fn with_render<F>(mut self, render: F) -> Self
        where
            F: Fn(
                    &ToolCallRequest,
                    &ToolCallResult,
                    Option<&Map<String, Value>>,
                    bool,
                ) -> Option<ToolResultDisplay>
                + Send
                + Sync
                + 'static,
        {
            self.render = Some(Arc::new(render));
            self
        }

        fn with_valid(mut self, valid: Arc<AtomicBool>) -> Self {
            self.valid = valid;
            self
        }
    }

    #[async_trait::async_trait]
    impl Tool for ProviderTool {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: if self.valid.load(Ordering::SeqCst) {
                    self.name.clone()
                } else {
                    String::new()
                },
                description: "provider display test tool".to_string(),
                parameters: Vec::new(),
                raw_json_schema: None,
            }
        }

        fn presentation(&self, _call: &ToolCallRequest) -> ToolPresentationHints {
            ToolPresentationHints {
                mode: self.mode,
                title: None,
                target: None,
                summary: None,
            }
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _workspace_policy: &WorkspacePolicy,
            _args: Map<String, Value>,
        ) -> CoreResult<String> {
            Ok(String::new())
        }

        fn render_result(
            &self,
            call: &ToolCallRequest,
            result: &ToolCallResult,
            extra: Option<&Map<String, Value>>,
            hook_rewritten: bool,
        ) -> Option<ToolResultDisplay> {
            self.render
                .as_ref()
                .and_then(|render| render(call, result, extra, hook_rewritten))
        }

        fn display_id(&self) -> Option<&str> {
            self.display_id.as_deref()
        }
    }

    fn call(id: &str, name: &str) -> ToolCallRequest {
        ToolCallRequest {
            id: id.to_string(),
            name: name.to_string(),
            arguments: Map::new(),
        }
    }

    fn call_with_tag(id: &str, name: &str, tag: &str) -> ToolCallRequest {
        let mut arguments = Map::new();
        arguments.insert("tag".to_string(), json!(tag));
        ToolCallRequest {
            id: id.to_string(),
            name: name.to_string(),
            arguments,
        }
    }

    fn result_for(
        call_id: &str,
        name: &str,
        output: &str,
        is_error: bool,
        truncated: bool,
    ) -> ToolCallResult {
        ToolCallResult {
            call_id: call_id.to_string(),
            name: name.to_string(),
            output: output.to_string(),
            is_error,
            truncated,
            images: Vec::new(),
        }
    }

    fn extra_map(value: Value) -> Map<String, Value> {
        value.as_object().cloned().expect("provider extra object")
    }

    fn running(call: &ToolCallRequest, execution_id: &str) -> ToolPresentation {
        ToolPresentation::running(
            SessionId::new("session"),
            AgentId::new("agent"),
            TurnId::new("turn"),
            execution_id.to_string(),
            None,
            true,
            call,
        )
    }

    fn message_with_metadata(
        result: &ToolCallResult,
        mode: ToolPresentationMode,
        status: ToolPresentationStatus,
        truncated: bool,
    ) -> DialogMessage {
        let call = call(&result.call_id, &result.name);
        let mut presentation = running(&call, "exec-metadata");
        presentation.mode = mode;
        presentation.status = status;
        presentation.truncated = truncated;
        presentation.revision = 1;
        let mut message = DialogMessage::tool_result(result, 1);
        presentation.write_metadata(&mut message);
        message
    }

    #[test]
    fn preview_updates_are_bounded_deduped_revisioned_and_notify_outside_lock() {
        let request = call("call-preview", "stream_command");
        let owner = ToolPresentationOwner::new(running(&request, "exec-preview"));
        let handle = owner.handle();

        let notifications = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let notifier_handle = handle.clone();
        let notifier_count = Arc::clone(&notifications);
        let notifier_observed = Arc::clone(&observed);
        handle.set_preview_notifier(Some(Arc::new(move || {
            let snapshot = notifier_handle.snapshot();
            notifier_observed.lock().unwrap().push(snapshot.revision);
            notifier_count.fetch_add(1, Ordering::SeqCst);
        })));

        let initial = handle.snapshot();
        handle.set_preview(Some(ToolPreview {
            title: "Running".to_string(),
            message: "first".to_string(),
            max_lines: 0,
            kind: ToolPreviewKind::Status,
        }));
        let first = handle.snapshot();
        assert_eq!(first.revision, initial.revision + 1);
        assert_eq!(
            first.preview,
            Some(ToolPreview {
                title: "Running".to_string(),
                message: "first".to_string(),
                max_lines: 1,
                kind: ToolPreviewKind::Status,
            })
        );
        assert_eq!(notifications.load(Ordering::SeqCst), 1);
        assert_eq!(*observed.lock().unwrap(), vec![first.revision]);

        handle.set_preview(Some(ToolPreview {
            title: "Running".to_string(),
            message: "first".to_string(),
            max_lines: 1,
            kind: ToolPreviewKind::Status,
        }));
        assert_eq!(
            handle.snapshot(),
            first,
            "unchanged previews are suppressed"
        );
        assert_eq!(notifications.load(Ordering::SeqCst), 1);

        let huge_title = format!("T{}", "é".repeat(4_500));
        handle.set_preview(Some(ToolPreview {
            title: huge_title,
            message: "tail-must-not-fit".to_string(),
            max_lines: 99,
            kind: ToolPreviewKind::Tool,
        }));
        let title_only = handle.snapshot();
        assert!(title_only.revision > first.revision);
        let preview = title_only.preview.expect("bounded title preview");
        assert_eq!(preview.max_lines, 32);
        assert!(preview.title.chars().count() <= TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS);
        assert!(preview.title.starts_with('T'));
        assert!(preview.message.is_empty());
        assert!(preview.title.chars().all(|character| !character.is_control()));

        let long_message = format!("HEAD-{}", "é".repeat(5_000));
        handle.set_preview(Some(ToolPreview {
            title: "Title".to_string(),
            message: long_message,
            max_lines: 8,
            kind: ToolPreviewKind::Answer,
        }));
        let tail = handle.snapshot();
        let preview = tail.preview.expect("tail preview");
        assert_eq!(preview.title, "Title");
        assert!(preview.title.chars().count() + preview.message.chars().count() <= 4_096);
        assert!(preview.message.chars().count() <= 4_096 - preview.title.chars().count());
        assert!(preview.message.chars().all(|character| character == 'é'));
        assert!(!preview.message.contains("HEAD-"));
        assert_eq!(notifications.load(Ordering::SeqCst), 3);

        handle.set_preview(None);
        let cleared = handle.snapshot();
        assert!(cleared.revision > tail.revision);
        assert_eq!(cleared.preview, None);
        assert_eq!(notifications.load(Ordering::SeqCst), 4);

        handle.set_preview(Some(ToolPreview {
            title: "Final".to_string(),
            message: "before seal".to_string(),
            max_lines: 2,
            kind: ToolPreviewKind::Thinking,
        }));
        let before_finish = handle.snapshot();
        assert!(before_finish.preview.is_some());
        let finished = owner
            .finish(ToolPresentationStatus::Succeeded, None)
            .expect("finish seals");
        assert_eq!(finished.preview, None, "settlement clears preview");
        assert!(finished.revision > before_finish.revision);
        assert_eq!(notifications.load(Ordering::SeqCst), 6);

        let sealed_revision = finished.revision;
        handle.set_preview(Some(ToolPreview {
            title: "Late".to_string(),
            message: "ignored".to_string(),
            max_lines: 1,
            kind: ToolPreviewKind::Tool,
        }));
        assert_eq!(handle.snapshot(), finished);
        assert_eq!(handle.snapshot().revision, sealed_revision);
        assert_eq!(notifications.load(Ordering::SeqCst), 6);
    }

    #[test]
    fn finish_renders_bound_provider_from_original_call_and_canonical_result_only() {
        let request = call_with_tag("call-render", "renderer", "alpha");
        let owner = ToolPresentationOwner::new(running(&request, "exec-render"));
        let handle = owner.handle();
        let seen_call = Arc::new(Mutex::new(None));
        let seen_result = Arc::new(Mutex::new(None));
        let callback_status = Arc::new(Mutex::new(None));
        let callback_handle = handle.clone();
        let seen_call_capture = Arc::clone(&seen_call);
        let seen_result_capture = Arc::clone(&seen_result);
        let callback_status_capture = Arc::clone(&callback_status);
        let tool = ProviderTool::new("renderer", ToolPresentationMode::Collapsible).with_render(
            move |call, result, _extra, _| {
                *seen_call_capture.lock().unwrap() = Some(call.clone());
                *seen_result_capture.lock().unwrap() = Some(result.clone());
                *callback_status_capture.lock().unwrap() =
                    Some(callback_handle.snapshot().status);
                Some(markdown_display(format!("```text\n{}\n```", result.output)))
            },
        );
        handle.bind_provider(Arc::new(tool), request.clone());
        handle.set_preview(Some(ToolPreview {
            title: "Rendering".to_string(),
            message: "working".to_string(),
            max_lines: 4,
            kind: ToolPreviewKind::Tool,
        }));
        let canonical = result_for("call-render", "renderer", "canonical-output", false, true);
        let finished = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&canonical))
            .expect("finish seals");
        assert_eq!(
            finished.result_segments[0].text.as_str(),
            "```text\ncanonical-output\n```"
        );
        assert_eq!(finished.content.as_deref(), Some("canonical-output"));
        assert!(finished.truncated);
        assert_eq!(finished.preview, None);
        assert_eq!(*seen_call.lock().unwrap(), Some(request.clone()));
        assert_eq!(*seen_result.lock().unwrap(), Some(canonical.clone()));
        assert_eq!(
            *callback_status.lock().unwrap(),
            Some(ToolPresentationStatus::Running),
            "provider callback runs before sealing and outside the handle lock"
        );
        let sealed_revision = finished.revision;
        handle.bind_provider(
            Arc::new(
                ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
                    .with_render(|_, _, _, _| Some(markdown_display("late"))),
            ),
            request,
        );
        assert_eq!(handle.snapshot().revision, sealed_revision);
    }

    #[test]
    fn finish_never_renders_unknown_mismatched_reference_or_empty_results() {
        struct Case {
            mode: ToolPresentationMode,
            status: ToolPresentationStatus,
            result: Option<ToolCallResult>,
        }
        let cases = [
            Case {
                mode: ToolPresentationMode::Collapsible,
                status: ToolPresentationStatus::OutcomeUnknown,
                result: Some(result_for("call-x", "renderer", "observed", false, false)),
            },
            Case {
                mode: ToolPresentationMode::Collapsible,
                status: ToolPresentationStatus::Succeeded,
                result: Some(result_for("call-x", "other-tool", "observed", false, false)),
            },
            Case {
                mode: ToolPresentationMode::Reference,
                status: ToolPresentationStatus::Succeeded,
                result: Some(result_for("call-x", "renderer", "bridge", false, false)),
            },
            Case {
                mode: ToolPresentationMode::Collapsible,
                status: ToolPresentationStatus::Succeeded,
                result: Some(result_for("other-call", "renderer", "observed", false, false)),
            },
            Case {
                mode: ToolPresentationMode::Collapsible,
                status: ToolPresentationStatus::Failed,
                result: None,
            },
        ];
        for case in cases {
            let request = call("call-x", "renderer");
            let owner = ToolPresentationOwner::new(running(&request, "exec-case"));
            let handle = owner.handle();
            handle.configure(ToolPresentationHints {
                mode: case.mode,
                title: None,
                target: None,
                summary: None,
            });
            let calls = Arc::new(AtomicUsize::new(0));
            let call_count = Arc::clone(&calls);
            let tool = ProviderTool::new("renderer", case.mode).with_render(move |_, _, _, _| {
                call_count.fetch_add(1, Ordering::SeqCst);
                Some(markdown_display("**must-not-render**"))
            });
            handle.bind_provider(Arc::new(tool), request);
            let finished = owner
                .finish(case.status, case.result.as_ref())
                .expect("terminal status seals");
            assert!(finished.result_segments.is_empty());
            assert_eq!(
                calls.load(Ordering::SeqCst),
                0,
                "ineligible results never invoke the provider"
            );
            if case.mode == ToolPresentationMode::Reference {
                assert_eq!(finished.content, None);
            }
        }

        for display in [
            Some(markdown_display(String::new())),
            Some(markdown_display("  \n")),
            None,
        ] {
            let request = call("call-empty", "renderer");
            let owner = ToolPresentationOwner::new(running(&request, "exec-empty"));
            let handle = owner.handle();
            let tool = ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
                .with_render(move |_, _, _, _| display.clone());
            handle.bind_provider(Arc::new(tool), request.clone());
            let canonical = result_for("call-empty", "renderer", "body", false, false);
            let finished = owner
                .finish(ToolPresentationStatus::Succeeded, Some(&canonical))
                .expect("empty return still seals");
            assert!(finished.result_segments.is_empty());
            assert_eq!(finished.content.as_deref(), Some("body"));
        }

        let request = call("call-bind", "renderer");
        let owner = ToolPresentationOwner::new(running(&request, "exec-bind"));
        let handle = owner.handle();
        let calls = Arc::new(AtomicUsize::new(0));
        let call_count = Arc::clone(&calls);
        let tool = ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
            .with_render(move |_, _, _, _| {
                call_count.fetch_add(1, Ordering::SeqCst);
                Some(markdown_display("**no**"))
            });
        handle.bind_provider(Arc::new(tool), call("wrong-id", "renderer"));
        let canonical = result_for("call-bind", "renderer", "body", false, false);
        let finished = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&canonical))
            .expect("mismatched bind seals without rendering");
        assert!(finished.result_segments.is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn finish_contains_provider_panics_without_changing_execution_outcome() {
        let request = call("call-panic", "renderer");
        let owner = ToolPresentationOwner::new(running(&request, "exec-panic"));
        let handle = owner.handle();
        let tool = ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
            .with_render(|_, _, _, _| panic!("display callback failure"));
        handle.bind_provider(Arc::new(tool), request.clone());
        let canonical = result_for("call-panic", "renderer", "body", true, true);
        let finished = owner
            .finish(ToolPresentationStatus::Failed, Some(&canonical))
            .expect("panic does not prevent sealing");
        assert_eq!(finished.status, ToolPresentationStatus::Failed);
        assert_eq!(finished.content.as_deref(), Some("body"));
        assert!(finished.truncated);
        assert!(finished.result_segments.is_empty());
    }

    #[test]
    fn display_fields_survive_detail_but_are_excluded_from_summaries_and_metadata() {
        let request = call("call-detail", "renderer");
        let mut row = running(&request, "exec-detail");
        row.status = ToolPresentationStatus::Succeeded;
        row.revision = 1;
        row.content = Some("aé😀z".to_string());
        row.preview = Some(ToolPreview {
            title: "Detail".to_string(),
            message: "live tail".to_string(),
            max_lines: 3,
            kind: ToolPreviewKind::Answer,
        });
        row.result_segments = vec![ToolResultSegment {
            format: crate::TextFormat::Markdown, text: "**rendered**".to_string(),
            max_lines: NonZeroU16::new(8),
        }];
        row.result_header_suffix = Some("12 lines".to_string());
        row.hook_rewritten = true;

        let detail = tool_presentation_detail(&row, 1, 2).expect("detail slice");
        assert_eq!(detail.presentation.content.as_deref(), Some("é😀"));
        assert_eq!(detail.presentation.preview, row.preview);
        assert_eq!(detail.presentation.result_segments, row.result_segments);
        assert_eq!(
            detail.presentation.result_header_suffix,
            row.result_header_suffix
        );
        assert!(detail.presentation.hook_rewritten);
        assert_eq!(detail.next_offset_chars, Some(3));

        let page = tool_presentation_page(std::slice::from_ref(&row), None, 10)
            .expect("page");
        assert_eq!(page.items[0].content, None);
        assert_eq!(page.items[0].preview, None);
        assert!(page.items[0].result_segments.is_empty());
        assert_eq!(page.items[0].result_header_suffix, None);
        assert!(page.items[0].hook_rewritten, "lists keep the rewrite flag");

        let mut reference = row.clone();
        reference.mode = ToolPresentationMode::Reference;
        reference.result_segments = vec![ToolResultSegment {
            format: crate::TextFormat::Markdown, text: "bridge".to_string(),
            max_lines: None,
        }];
        let reference_detail =
            tool_presentation_detail(&reference, 0, TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT)
                .expect("reference detail");
        assert_eq!(reference_detail.presentation.content, None);
        assert_eq!(reference_detail.presentation.preview, reference.preview);
        assert!(reference_detail.presentation.result_segments.is_empty());
        assert_eq!(reference_detail.presentation.result_header_suffix, None);
        assert!(
            reference_detail.presentation.hook_rewritten,
            "rewrite notice survives reference result redaction"
        );

        let mut message = DialogMessage::tool_result(
            &result_for("call-detail", "renderer", "aé😀z", false, true),
            1,
        );
        row.write_metadata(&mut message);
        let metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("metadata written");
        assert!(metadata.get("preview").is_none());
        assert!(metadata.get("result_markdown").is_none());
        assert!(metadata.get("result_max_lines").is_none());
        assert!(metadata.get("result_segments").is_none());
        assert!(metadata.get("result_header_suffix").is_none());
        assert_eq!(metadata.get("hook_rewritten"), Some(&json!(true)));
        let metadata_json = serde_json::to_string(metadata).expect("serialize metadata");
        assert!(!metadata_json.contains("rendered"));
        assert!(!metadata_json.contains("12 lines"));

        let messages = vec![message.clone()];
        let history = ToolPresentation::history(&session_id_for_tests(), &messages);
        let summaries = ToolPresentation::history_summaries(&session_id_for_tests(), &messages);
        assert_eq!(history[0].preview, None);
        assert!(history[0].result_segments.is_empty());
        assert_eq!(history[0].result_header_suffix, None);
        assert!(history[0].hook_rewritten);
        assert_eq!(summaries[0].preview, None);
        assert!(summaries[0].result_segments.is_empty());
        assert_eq!(summaries[0].result_header_suffix, None);
        assert!(summaries[0].hook_rewritten);
        let history_detail = ToolPresentation::history_detail(
            &session_id_for_tests(),
            &messages,
            &row.execution_id,
            0,
            TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
        )
        .expect("history detail")
        .expect("row present");
        assert_eq!(history_detail.presentation.preview, None);
        assert!(history_detail.presentation.result_segments.is_empty());
        assert_eq!(history_detail.presentation.result_header_suffix, None);
        assert!(history_detail.presentation.hook_rewritten);
        assert_eq!(
            history_detail.presentation.content.as_deref(),
            Some("aé😀z")
        );

        let mut injected = message;
        let object = injected
            .extra
            .get_mut(TOOL_PRESENTATION_KEY)
            .and_then(Value::as_object_mut)
            .expect("metadata object");
        object.insert(
            "preview".to_string(),
            serde_json::to_value(row.preview.clone()).expect("preview value"),
        );
        object.insert(
            "result_markdown".to_string(),
            json!("**injected**"),
        );
        let fallback = ToolPresentation::history(&session_id_for_tests(), &[injected]);
        assert!(fallback[0].execution_id.starts_with("legacy-"));
        assert_eq!(fallback[0].preview, None);
        assert!(fallback[0].result_segments.is_empty());
        assert_eq!(fallback[0].result_header_suffix, None);
        assert!(!fallback[0].hook_rewritten);
    }

    #[test]
    fn set_result_display_sanitizes_hints_and_suffix_and_bounds_each_segment() {
        let request = call("call-display", "read_file");
        let mut presentation = running(&request, "exec-display");
        presentation.status = ToolPresentationStatus::Succeeded;

        presentation.set_result_display(Some(ToolResultDisplay {
            segments: vec![ToolResultSegment {
                format: crate::TextFormat::Markdown, text: " \n\t ".to_string(),
                max_lines: NonZeroU16::new(12),
            }],
            header_suffix: Some("  line\t1\nline 2\u{1b}[31m  ".to_string()),
            failure_reason: None,
        }));
        assert!(presentation.result_segments.is_empty());
        assert_eq!(
            presentation.result_header_suffix.as_deref(),
            Some("line 1 line 2 [31m")
        );

        let many_lines = (0..500)
            .map(|line| format!("line-{line}"))
            .collect::<Vec<_>>()
            .join("\n");
        presentation.set_result_display(Some(ToolResultDisplay {
            segments: vec![
                ToolResultSegment {
                    format: crate::TextFormat::Markdown,
                    text: many_lines.clone(),
                    max_lines: NonZeroU16::new(3),
                },
                ToolResultSegment {
                    format: crate::TextFormat::Markdown, text: "second".to_string(),
                    max_lines: None,
                },
            ],
            header_suffix: Some("8 lines".to_string()),
            failure_reason: None,
        }));
        assert_eq!(presentation.result_segments.len(), 2);
        assert_eq!(presentation.result_segments[0].text, many_lines);
        assert_eq!(presentation.result_segments[0].max_lines, NonZeroU16::new(3));
        assert_eq!(presentation.result_segments[1].text, "second");
        assert_eq!(presentation.result_segments[1].max_lines, None);
        assert_eq!(presentation.result_header_suffix.as_deref(), Some("8 lines"));
        assert_eq!(
            presentation.result_segments[0].text.lines().count(),
            500,
            "the line hint is advisory and never truncates server-side"
        );

        let long_suffix = format!("HEAD-{}\tTAIL", "é".repeat(300));
        presentation.set_result_display(Some(ToolResultDisplay {
            segments: Vec::new(),
            header_suffix: Some(long_suffix),
            failure_reason: None,
        }));
        assert!(presentation.result_segments.is_empty());
        let suffix = presentation
            .result_header_suffix
            .as_deref()
            .expect("suffix stands alone without segments");
        assert!(suffix.chars().count() <= TOOL_PRESENTATION_RESULT_HEADER_SUFFIX_MAX_CHARS);
        assert!(!suffix.chars().any(char::is_control));
        assert!(suffix.starts_with("HEAD-"));
        assert!(suffix.ends_with('…'));

        let huge_markdown = format!("{}TAIL-SENTINEL", "é".repeat(70_000));
        presentation.set_result_display(Some(ToolResultDisplay {
            segments: vec![
                ToolResultSegment {
                    format: crate::TextFormat::Markdown,
                    text: huge_markdown.clone(),
                    max_lines: NonZeroU16::new(8),
                },
                ToolResultSegment {
                    format: crate::TextFormat::Markdown,
                    text: huge_markdown,
                    max_lines: NonZeroU16::new(4),
                },
            ],
            header_suffix: Some("kept".to_string()),
            failure_reason: None,
        }));
        assert_eq!(presentation.result_segments.len(), 2);
        assert_eq!(
            presentation.result_segments[0].text,
            presentation.result_segments[1].text
        );
        for (segment, hint) in presentation
            .result_segments
            .iter()
            .zip([NonZeroU16::new(8), NonZeroU16::new(4)])
        {
            assert_eq!(
                segment.text.chars().count(),
                TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS
            );
            assert_eq!(
                TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS,
                65_535,
                "per-segment scalar cap is 65,535 (`PROTO-API-13`)"
            );
            assert!(segment.text.ends_with(TOOL_PRESENTATION_RESULT_TRUNCATION_MARKER));
            assert!(!segment.text.contains("TAIL-SENTINEL"));
            assert_eq!(segment.max_lines, hint);
        }
        assert_eq!(presentation.result_header_suffix.as_deref(), Some("kept"));

        presentation.set_result_display(None);
        assert!(presentation.result_segments.is_empty());
        assert_eq!(presentation.result_header_suffix, None);

        presentation.mode = ToolPresentationMode::Reference;
        presentation.set_result_display(Some(ToolResultDisplay::markdown("**bridge**".to_string())));
        assert!(presentation.result_segments.is_empty());
        assert_eq!(presentation.result_header_suffix, None);
    }

    #[test]
    fn finish_keeps_result_display_identical_live_and_replayed_with_one_callback() {
        let session = session_id_for_tests();
        let request = call("call-live-display", "read_file");
        let registry = Arc::new(ToolRegistry::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_capture = Arc::clone(&calls);
        let flags = Arc::new(Mutex::new(Vec::new()));
        let flags_capture = Arc::clone(&flags);
        let tool = Arc::new(
            ProviderTool::new("read_file", ToolPresentationMode::Stream)
                .with_display_id("read_file-v1")
                .with_render(move |_call, _result, _extra, hook_rewritten| {
                    calls_capture.fetch_add(1, Ordering::SeqCst);
                    flags_capture.lock().unwrap().push(hook_rewritten);
                    Some(ToolResultDisplay {
                        segments: vec![ToolResultSegment {
                            format: crate::TextFormat::Markdown, text: "**1-8 of 8**".to_string(),
                            max_lines: NonZeroU16::new(8),
                        }],
                        header_suffix: Some("8 lines".to_string()),
                        failure_reason: None,
                    })
                }),
        );
        let registered: Arc<dyn Tool> = tool.clone();
        registry.register(registered).expect("register read_file");
        let owner = ToolPresentationOwner::new(running(&request, "exec-live-display"));
        let handle = owner.handle();
        handle.configure(ToolPresentationHints {
            mode: ToolPresentationMode::Stream,
            title: Some("Read".to_string()),
            target: Some("src/main.rs:10".to_string()),
            summary: Some("reading".to_string()),
        });
        handle.bind_provider(tool, request.clone());
        handle.mark_hook_rewritten();
        let result = result_for("call-live-display", "read_file", "content", false, false);
        let finished = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&result))
            .expect("live seal");
        assert!(finished.hook_rewritten);
        assert_eq!(finished.result_segments[0].text, "**1-8 of 8**");
        assert_eq!(finished.result_segments[0].max_lines, NonZeroU16::new(8));
        assert_eq!(finished.result_header_suffix.as_deref(), Some("8 lines"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(*flags.lock().unwrap(), vec![true]);

        let mut message = DialogMessage::tool_result(&result, 1);
        owner.write_metadata(&mut message);
        let metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("metadata written");
        assert!(metadata.get("result_markdown").is_none());
        assert!(metadata.get("result_max_lines").is_none());
        assert!(metadata.get("result_segments").is_none());
        assert!(metadata.get("result_header_suffix").is_none());
        let messages = vec![
            DialogMessage::assistant("", vec![request.clone()], 0),
            message,
        ];
        let replayed = ToolPresentation::history_results(&session, &messages, &registry);
        assert_eq!(
            replayed.get(&1),
            Some(&ToolResultDisplay {
                segments: vec![ToolResultSegment {
                    format: crate::TextFormat::Markdown, text: "**1-8 of 8**".to_string(),
                    max_lines: NonZeroU16::new(8),
                }],
                header_suffix: Some("8 lines".to_string()),
                failure_reason: None,
            })
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2, "live and replay each invoke once");
        assert_eq!(*flags.lock().unwrap(), vec![true, true]);
        assert_eq!(
            ToolPresentation::history_result_at(&session, &messages, &registry, 1),
            replayed.get(&1).cloned()
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            3,
            "history_result_at invokes only its requested frame once"
        );
        assert_eq!(*flags.lock().unwrap(), vec![true, true, true]);
    }

    #[test]
    fn hook_rewritten_reaches_snapshots_metadata_and_backgrounded_provenance() {
        let session = session_id_for_tests();
        let request = call("call-rewrite", "renderer");
        let owner = ToolPresentationOwner::new(running(&request, "exec-rewrite"));
        let handle = owner.handle();
        assert!(!handle.hook_rewritten());
        let before = handle.snapshot();
        handle.mark_hook_rewritten();
        let marked = handle.snapshot();
        assert!(marked.hook_rewritten);
        assert!(handle.hook_rewritten());
        assert_eq!(marked.revision, before.revision + 1);
        handle.mark_hook_rewritten();
        assert_eq!(
            handle.snapshot().revision,
            marked.revision,
            "duplicate marks do not advance the revision"
        );

        let result = result_for("call-rewrite", "renderer", "body", false, false);
        let sealed = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&result))
            .expect("seal");
        assert!(sealed.hook_rewritten);
        assert!(handle.hook_rewritten());
        let mut message = DialogMessage::tool_result(&result, 1);
        owner.write_metadata(&mut message);
        let metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("metadata");
        assert_eq!(metadata.get("hook_rewritten"), Some(&json!(true)));
        let history = ToolPresentation::history(&session, &[message.clone()]);
        assert!(history[0].hook_rewritten);
        let summaries = ToolPresentation::history_summaries(&session, &[message]);
        assert!(summaries[0].hook_rewritten);

        let closed_owner = ToolPresentationOwner::new(running(&request, "exec-closed"));
        let closed_handle = closed_owner.handle();
        closed_owner
            .finish(ToolPresentationStatus::Succeeded, None)
            .expect("close");
        closed_handle.mark_hook_rewritten();
        assert!(!closed_handle.hook_rewritten());
        assert!(!closed_handle.snapshot().hook_rewritten);

        let bg_owner = ToolPresentationOwner::new(running(&request, "exec-bg-rewrite"));
        let bg_handle = bg_owner.handle();
        assert!(bg_owner.mark_backgrounded());
        let ack = bg_owner
            .finish(ToolPresentationStatus::Succeeded, Some(&result))
            .expect("ack seal");
        assert_eq!(ack.status, ToolPresentationStatus::Backgrounded);
        assert!(!ack.hook_rewritten);
        let published = bg_handle.snapshot();
        bg_handle.mark_hook_rewritten();
        assert!(
            bg_handle.hook_rewritten(),
            "late rewrite provenance reaches report construction"
        );
        assert_eq!(
            bg_handle.snapshot(),
            published,
            "late marks never mutate the published acknowledgement"
        );
        assert!(!published.hook_rewritten);
    }

    fn session_id_for_tests() -> SessionId {
        SessionId::new("session")
    }

    #[test]
    fn history_results_pairs_ordered_batches_and_keeps_repeated_call_ids_distinct() {
        let registry = Arc::new(ToolRegistry::new());
        let observed_calls = Arc::new(Mutex::new(Vec::new()));
        let observed_calls_capture = Arc::clone(&observed_calls);
        let registry_probe = Arc::clone(&registry);
        registry
            .register(Arc::new(
                ProviderTool::new("render", ToolPresentationMode::Collapsible).with_render(
                    move |call, result, _extra, _| {
                        assert!(
                            registry_probe
                                .reserve(&format!(
                                    "probe-{}:{}",
                                    call.id, result.output
                                ))
                                .is_ok(),
                            "provider callback must run without registry locks"
                        );
                        observed_calls_capture.lock().unwrap().push(call.clone());
                        Some(markdown_display(format!(
                            "md:{}:{}:{}",
                            call.id,
                            call.arguments
                                .get("tag")
                                .and_then(Value::as_str)
                                .unwrap_or(""),
                            result.output
                        )))
                    },
                ),
            ))
            .expect("register render");

        let messages = vec![
            DialogMessage::user("go", 1),
            DialogMessage::assistant("", vec![call_with_tag("call-1", "render", "A")], 2),
            DialogMessage::tool_result(
                &result_for("call-1", "render", "first", false, false),
                3,
            ),
            DialogMessage::assistant(
                "",
                vec![
                    call_with_tag("call-1", "render", "B"),
                    call_with_tag("call-2", "render", "C"),
                ],
                4,
            ),
            DialogMessage::tool_result(
                &result_for("call-1", "render", "second", false, false),
                5,
            ),
            DialogMessage::tool_result(
                &result_for("call-2", "render", "third", false, false),
                6,
            ),
        ];
        let rendered = ToolPresentation::history_results(&session_id_for_tests(), &messages, &registry);
        assert_eq!(
            rendered
                .into_iter()
                .map(|(index, display)| (index, display.segments[0].text.clone()))
                .collect::<Vec<_>>(),
            vec![
                (2usize, "md:call-1:A:first".to_string()),
                (4usize, "md:call-1:B:second".to_string()),
                (5usize, "md:call-2:C:third".to_string()),
            ]
        );
        let seen = observed_calls.lock().unwrap();
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[0], call_with_tag("call-1", "render", "A"));
        assert_eq!(seen[1], call_with_tag("call-1", "render", "B"));
        assert_eq!(seen[2], call_with_tag("call-2", "render", "C"));
    }

    #[test]
    fn history_results_skips_unknown_ambiguous_hidden_invalid_reference_and_empty() {
        let registry = Arc::new(ToolRegistry::new());
        let registry_probe = Arc::clone(&registry);
        registry
            .register(Arc::new(
                ProviderTool::new("render", ToolPresentationMode::Collapsible).with_render(
                    move |call, result, _extra, _| {
                        assert!(registry_probe
                            .reserve(&format!("probe-{}:{}", call.id, result.output))
                            .is_ok());
                        Some(markdown_display(format!(
                            "ok:{}:{}:{}",
                            call.id, result.is_error, result.truncated
                        )))
                    },
                ),
            ))
            .expect("register render");
        let hidden_reservation = registry.reserve("hidden").expect("reserve hidden");
        registry
            .register_reserved(
                &hidden_reservation,
                Arc::new(
                    ProviderTool::new("hidden", ToolPresentationMode::Collapsible)
                        .with_render(|_, _, _, _| Some(markdown_display("hidden"))),
                ),
                ToolVisibility::Hidden,
            )
            .expect("register hidden");
        let invalid_flag = Arc::new(AtomicBool::new(true));
        registry
            .register(Arc::new(
                ProviderTool::new("invalid", ToolPresentationMode::Collapsible)
                    .with_valid(Arc::clone(&invalid_flag))
                    .with_render(|_, _, _, _| Some(markdown_display("invalid"))),
            ))
            .expect("register invalid");
        invalid_flag.store(false, Ordering::SeqCst);
        registry
            .register(Arc::new(
                ProviderTool::new("bridge", ToolPresentationMode::Reference)
                    .with_render(|_, _, _, _| Some(markdown_display("bridge"))),
            ))
            .expect("register bridge");
        registry
            .register(Arc::new(
                ProviderTool::new("empty", ToolPresentationMode::Collapsible)
                    .with_render(|_, _, _, _| Some(markdown_display(String::new()))),
            ))
            .expect("register empty");
        registry
            .register(Arc::new(ProviderTool::new(
                "none",
                ToolPresentationMode::Collapsible,
            )))
            .expect("register none");

        let ok_result = result_for("call-ok", "render", "body", false, false);
        let meta_result = result_for("call-meta", "render", "trimmed", false, true);
        let messages = vec![
            DialogMessage::assistant("", vec![call("call-u", "render")], 1),
            DialogMessage::tool_outcome_unknown("call-u".to_string(), 2),
            DialogMessage::assistant("", vec![call("call-ok", "render")], 3),
            DialogMessage::tool_result(&ok_result, 4),
            DialogMessage::assistant("", vec![call("call-h", "hidden")], 5),
            DialogMessage::tool_result(
                &result_for("call-h", "hidden", "hidden body", false, false),
                6,
            ),
            DialogMessage::assistant("", vec![call("call-i", "invalid")], 7),
            DialogMessage::tool_result(
                &result_for("call-i", "invalid", "invalid body", false, false),
                8,
            ),
            DialogMessage::assistant("", vec![call("call-b", "bridge")], 9),
            DialogMessage::tool_result(
                &result_for("call-b", "bridge", "bridge body", false, false),
                10,
            ),
            DialogMessage::assistant("", vec![call("call-e", "empty")], 11),
            DialogMessage::tool_result(
                &result_for("call-e", "empty", "empty body", false, false),
                12,
            ),
            DialogMessage::assistant("", vec![call("call-n", "none")], 13),
            DialogMessage::tool_result(
                &result_for("call-n", "none", "none body", false, false),
                14,
            ),
            DialogMessage::assistant("", vec![call("call-malformed", "render")], 15),
            {
                let mut malformed = DialogMessage::tool_result(
                    &result_for("call-malformed", "render", "body", false, false),
                    16,
                );
                malformed
                    .extra
                    .insert(TOOL_RESULT_IS_ERROR_KEY.to_string(), json!("true"));
                malformed
            },
            DialogMessage::assistant("", vec![call("call-refmeta", "render")], 17),
            message_with_metadata(
                &result_for("call-refmeta", "render", "body", false, false),
                ToolPresentationMode::Reference,
                ToolPresentationStatus::Succeeded,
                false,
            ),
            DialogMessage::assistant("", vec![call("call-unkmeta", "render")], 19),
            message_with_metadata(
                &result_for("call-unkmeta", "render", "body", false, false),
                ToolPresentationMode::Collapsible,
                ToolPresentationStatus::OutcomeUnknown,
                false,
            ),
            DialogMessage::assistant(
                "",
                vec![call("call-dup", "render"), call("call-dup", "render")],
                21,
            ),
            DialogMessage::tool_result(
                &result_for("call-dup", "render", "one", false, false),
                22,
            ),
            DialogMessage::tool_result(
                &result_for("call-dup", "render", "two", false, false),
                23,
            ),
            DialogMessage::assistant("", vec![call("call-meta", "render")], 24),
            message_with_metadata(
                &meta_result,
                ToolPresentationMode::Collapsible,
                ToolPresentationStatus::Succeeded,
                true,
            ),
            DialogMessage::tool_result(
                &result_for("call-stray", "render", "stray", false, false),
                26,
            ),
            DialogMessage::assistant(
                "",
                vec![
                    call_with_tag("call-o1", "render", "O1"),
                    call_with_tag("call-o2", "render", "O2"),
                ],
                27,
            ),
            DialogMessage::tool_result(
                &result_for("call-o2", "render", "two", false, false),
                28,
            ),
            DialogMessage::tool_result(
                &result_for("call-o1", "render", "one", false, false),
                29,
            ),
        ];
        let rendered = ToolPresentation::history_results(&session_id_for_tests(), &messages, &registry);
        assert_eq!(
            rendered
                .into_iter()
                .map(|(index, display)| (index, display.segments[0].text.clone()))
                .collect::<Vec<_>>(),
            vec![
                (3usize, "ok:call-ok:false:false".to_string()),
                (24usize, "ok:call-meta:false:true".to_string()),
            ]
        );
    }

    #[test]
    fn submit_extra_accepts_once_rejects_bad_submissions_and_discard_clears() {
        let request = call("call-extra", "renderer");
        let owner = ToolPresentationOwner::new(running(&request, "exec-extra"));
        let handle = owner.handle();
        let accepted = extra_map(json!({"kind": "table", "rows": [1, 2]}));
        let oversized = extra_map(json!({
            "payload": "x".repeat(TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES)
        }));

        assert!(handle.submit_extra(oversized).is_err());
        assert!(handle.submit_extra(accepted.clone()).is_ok());
        assert!(
            handle
                .submit_extra(extra_map(json!({"kind": "replacement"})))
                .is_err(),
            "duplicate submissions are rejected"
        );
        handle.close_extra();
        assert!(
            handle
                .submit_extra(extra_map(json!({"kind": "late"})))
                .is_err(),
            "closed submission rejects late writes"
        );

        let discarded_owner =
            ToolPresentationOwner::new(running(&request, "exec-discard-extra"));
        let discarded = discarded_owner.handle();
        let mut message = DialogMessage::tool_result(
            &result_for("call-extra", "renderer", "body", false, false),
            1,
        );
        discarded_owner.write_metadata(&mut message);
        assert!(
            !message.extra.contains_key(TOOL_PRESENTATION_KEY),
            "unsealed owners never write provisional metadata"
        );
        assert!(discarded.submit_extra(accepted.clone()).is_ok());
        discarded.discard_extra();
        discarded.discard_extra();
        discarded.close_extra();
        assert!(discarded
            .submit_extra(extra_map(json!({"kind": "late"})))
            .is_err());
        let canonical = result_for("call-extra", "renderer", "body", false, false);
        discarded_owner
            .finish(ToolPresentationStatus::Succeeded, Some(&canonical))
            .expect("discarded owner seals");
        let mut message = DialogMessage::tool_result(&canonical, 2);
        discarded_owner.write_metadata(&mut message);
        let metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("sealed metadata");
        assert!(metadata.get("provider_extra").is_none());
    }

    #[test]
    fn submit_extra_accepts_exact_512_kib_for_generic_provider_without_replacement() {
        assert_eq!(TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES, 512 * 1024);
        let overhead = serde_json::to_vec(&json!({"payload": ""}))
            .expect("serialize empty payload")
            .len();
        let exact = extra_map(json!({
            "payload": "x".repeat(TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES - overhead)
        }));
        assert_eq!(
            serde_json::to_vec(&exact).expect("serialize exact").len(),
            TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES
        );
        let mut above = exact.clone();
        above.insert("extra".to_string(), Value::Bool(true));
        assert!(
            serde_json::to_vec(&above).expect("serialize above").len()
                > TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES
        );

        let request = call("call-extra-limit", "custom_non_shell_tool");
        let owner = ToolPresentationOwner::new(running(&request, "exec-extra-limit"));
        let handle = owner.handle();
        assert!(handle.submit_extra(above).is_err());
        assert_eq!(handle.accepted_extra(), None);
        assert!(handle.submit_extra(exact.clone()).is_ok());
        assert!(handle
            .submit_extra(extra_map(json!({"replacement": true})))
            .is_err());
        assert_eq!(handle.accepted_extra(), Some(exact));
    }

    #[test]
    fn finish_freezes_extra_once_before_callback_and_owner_metadata_persists_it() {
        let request = call_with_tag("call-freeze", "renderer", "alpha");
        let owner = ToolPresentationOwner::new(running(&request, "exec-freeze"));
        let handle = owner.handle();
        let accepted = extra_map(json!({"tag": "v1", "count": 2}));
        assert!(handle.submit_extra(accepted.clone()).is_ok());

        let calls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let callback_handle = handle.clone();
        let expected_extra = accepted.clone();
        let call_count = Arc::clone(&calls);
        let observed_capture = Arc::clone(&observed);
        let tool = ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
            .with_display_id("renderer-v1")
            .with_render(
            move |_call, _result, extra, _| {
                call_count.fetch_add(1, Ordering::SeqCst);
                let late_rejected = callback_handle
                    .submit_extra(extra_map(json!({"late": true})))
                    .is_err();
                let status = callback_handle.snapshot().status;
                observed_capture
                    .lock()
                    .unwrap()
                    .push((extra.cloned(), late_rejected, status));
                assert_eq!(extra, Some(&expected_extra));
                Some(markdown_display("**frozen**"))
            },
        );
        handle.bind_provider(Arc::new(tool), request.clone());
        let live_json = serde_json::to_value(handle.snapshot()).expect("live presentation JSON");
        assert!(live_json.get("provider_extra").is_none());
        assert!(live_json.get("result_markdown").is_none());

        let canonical = result_for("call-freeze", "renderer", "canonical", false, false);
        let barrier = Arc::new(Barrier::new(2));
        let left_owner = owner.clone();
        let right_owner = owner.clone();
        let left_result = canonical.clone();
        let right_result = canonical.clone();
        let left_barrier = Arc::clone(&barrier);
        let right_barrier = Arc::clone(&barrier);
        let left = std::thread::spawn(move || {
            left_barrier.wait();
            left_owner.finish(ToolPresentationStatus::Succeeded, Some(&left_result))
        });
        let right = std::thread::spawn(move || {
            right_barrier.wait();
            right_owner.finish(ToolPresentationStatus::Succeeded, Some(&right_result))
        });
        let left = left.join().expect("left finish thread");
        let right = right.join().expect("right finish thread");
        let winner = match (left, right) {
            (Some(presentation), None) | (None, Some(presentation)) => presentation,
            other => panic!("exactly one finish must win, got {other:?}"),
        };
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the unique owner invokes the provider once"
        );
        let observed = observed.lock().unwrap().clone();
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].0, Some(accepted.clone()));
        assert!(observed[0].1, "extra is frozen before the callback");
        assert_eq!(observed[0].2, ToolPresentationStatus::Running);
        assert_eq!(winner.result_segments[0].text, "**frozen**");
        assert_eq!(winner.preview, None);
        assert_eq!(handle.snapshot(), winner);

        assert!(handle
            .submit_extra(extra_map(json!({"late": true})))
            .is_err());
        handle.close_extra();
        handle.discard_extra();
        let mut message = DialogMessage::tool_result(&canonical, 7);
        message
            .extra
            .insert("opaque_extension".to_string(), json!({"kept": true}));
        owner.write_metadata(&mut message);
        let metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("owner metadata");
        assert_eq!(
            metadata.get("provider_extra"),
            Some(&json!({"tag": "v1", "count": 2}))
        );
        assert_eq!(metadata.get("display_eligible"), Some(&json!(true)));
        assert_eq!(metadata.get("display_id"), Some(&json!("renderer-v1")));
        assert!(metadata.get("result_markdown").is_none());
        assert!(metadata.get("preview").is_none());
        assert_eq!(message.extra.get("opaque_extension"), Some(&json!({"kept": true})));
    }

    #[test]
    fn finish_discards_extra_for_unknown_or_mismatched_results() {
        let request = call("call-discard", "renderer");
        let cases: [(ToolPresentationStatus, Option<ToolCallResult>, Option<String>); 3] = [
            (
                ToolPresentationStatus::OutcomeUnknown,
                Some(result_for("call-discard", "renderer", "observed", false, false)),
                None,
            ),
            (
                ToolPresentationStatus::Succeeded,
                Some(result_for("call-discard", "other-tool", "observed", false, false)),
                None,
            ),
            (ToolPresentationStatus::Succeeded, None, None),
        ];
        for (status, result, expected_markdown) in cases {
            let owner = ToolPresentationOwner::new(running(&request, "exec-discard-case"));
            let handle = owner.handle();
            assert!(handle
                .submit_extra(extra_map(json!({"tag": "keep?"})))
                .is_ok());
            let seen = Arc::new(Mutex::new(Vec::new()));
            let seen_capture = Arc::clone(&seen);
            let tool = ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
                .with_render(move |_, _, extra, _| {
                    seen_capture.lock().unwrap().push(extra.cloned());
                    Some(markdown_display("**must-not-render**"))
                });
            handle.bind_provider(Arc::new(tool), request.clone());
            let finished = owner
                .finish(status, result.as_ref())
                .expect("terminal status seals");
            assert_eq!(finished.result_segments.is_empty(), expected_markdown.is_none());
            assert_eq!(seen.lock().unwrap().len(), 0);
            let message_result =
                result_for("call-discard", "renderer", "observed", false, false);
            let mut message = DialogMessage::tool_result(&message_result, 3);
            owner.write_metadata(&mut message);
            let metadata = message
                .extra
                .get(TOOL_PRESENTATION_KEY)
                .expect("sealed metadata");
            assert_eq!(metadata.get("display_eligible"), Some(&json!(false)));
            assert!(metadata.get("provider_extra").is_none());
        }

        let owner = ToolPresentationOwner::new(running(&request, "exec-discarded"));
        let handle = owner.handle();
        assert!(handle
            .submit_extra(extra_map(json!({"tag": "discard-before-finish"})))
            .is_ok());
        handle.discard_extra();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_capture = Arc::clone(&seen);
        let tool = ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
            .with_display_id("renderer-v1")
            .with_render(move |_, _, extra, _| {
                seen_capture.lock().unwrap().push(extra.cloned());
                Some(markdown_display("**rendered**"))
            });
        handle.bind_provider(Arc::new(tool), request.clone());
        let canonical = result_for("call-discard", "renderer", "observed", false, false);
        let finished = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&canonical))
            .expect("finish after discard");
        assert!(finished.result_segments.is_empty());
        assert!(seen.lock().unwrap().is_empty());
        let mut message = DialogMessage::tool_result(&canonical, 4);
        owner.write_metadata(&mut message);
        let metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("sealed metadata");
        assert_eq!(metadata.get("display_eligible"), Some(&json!(false)));
        assert!(metadata.get("display_id").is_none());
        assert!(metadata.get("provider_extra").is_none());
    }

    #[test]
    fn history_results_replays_valid_provider_extra_and_treats_invalid_or_legacy_as_absent() {
        let registry = Arc::new(ToolRegistry::new());
        let seen_extras = Arc::new(Mutex::new(Vec::new()));
        let seen_capture = Arc::clone(&seen_extras);
        let seen_flags = Arc::new(Mutex::new(Vec::new()));
        let seen_flags_capture = Arc::clone(&seen_flags);
        let live_tool = Arc::new(
            ProviderTool::new("render", ToolPresentationMode::Collapsible)
                .with_display_id("render-v1")
                .with_render(move |_call, _result, extra, hook_rewritten| {
                    seen_capture.lock().unwrap().push(extra.cloned());
                    seen_flags_capture.lock().unwrap().push(hook_rewritten);
                    let tag = extra
                        .and_then(|extra| extra.get("tag"))
                        .and_then(Value::as_str)
                        .unwrap_or("none");
                    Some(markdown_display(format!("md:{tag}")))
                }),
        );
        let registered_tool: Arc<dyn Tool> = live_tool.clone();
        registry
            .register(registered_tool)
            .expect("register render");

        let accepted = extra_map(json!({"tag": "v1"}));
        let live_call = call("call-live-extra", "render");
        let live_owner =
            ToolPresentationOwner::new(running(&live_call, "exec-live-extra"));
        let live_handle = live_owner.handle();
        assert!(live_handle.submit_extra(accepted.clone()).is_ok());
        live_handle.bind_provider(live_tool, live_call.clone());
        live_handle.mark_hook_rewritten();
        let live_result = result_for("call-live-extra", "render", "body", false, false);
        let live_sealed = live_owner
            .finish(ToolPresentationStatus::Succeeded, Some(&live_result))
            .expect("live finish");
        assert!(live_sealed.hook_rewritten);
        assert_eq!(live_sealed.result_segments[0].text, "md:v1");
        let mut live_message = DialogMessage::tool_result(&live_result, 10);
        live_owner.write_metadata(&mut live_message);
        let live_metadata = live_message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("live metadata");
        assert_eq!(live_metadata.get("provider_extra"), Some(&json!({"tag": "v1"})));
        assert_eq!(live_metadata.get("display_eligible"), Some(&json!(true)));
        assert_eq!(live_metadata.get("display_id"), Some(&json!("render-v1")));
        seen_extras.lock().unwrap().clear();
        seen_flags.lock().unwrap().clear();

        let legacy_message = DialogMessage::tool_result(
            &result_for("call-legacy", "render", "body", false, false),
            11,
        );
        let absent_call = call("call-absent", "render");
        let absent_presentation = {
            let mut presentation = running(&absent_call, "exec-absent");
            presentation.status = ToolPresentationStatus::Succeeded;
            presentation.revision = 1;
            presentation
        };
        let mut absent_message = DialogMessage::tool_result(
            &result_for("call-absent", "render", "body", false, false),
            12,
        );
        absent_presentation.write_metadata(&mut absent_message);
        assert!(absent_message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("absent metadata")
            .get("provider_extra")
            .is_none());

        let oversized_call = call("call-oversized-meta", "render");
        let oversized_presentation = {
            let mut presentation = running(&oversized_call, "exec-oversized-meta");
            presentation.status = ToolPresentationStatus::Succeeded;
            presentation.revision = 1;
            presentation
        };
        let mut oversized_message = DialogMessage::tool_result(
            &result_for("call-oversized-meta", "render", "body", false, false),
            13,
        );
        oversized_presentation.write_metadata(&mut oversized_message);
        oversized_message
            .extra
            .get_mut(TOOL_PRESENTATION_KEY)
            .and_then(Value::as_object_mut)
            .expect("metadata object")
            .insert(
                "provider_extra".to_string(),
                json!({"payload": "x".repeat(TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES)}),
            );

        let messages = vec![
            DialogMessage::assistant("", vec![live_call], 1),
            live_message,
            DialogMessage::assistant("", vec![call("call-legacy", "render")], 2),
            legacy_message,
            DialogMessage::assistant("", vec![absent_call], 3),
            absent_message,
            DialogMessage::assistant("", vec![oversized_call], 4),
            oversized_message,
        ];
        let session = session_id_for_tests();
        let rendered = ToolPresentation::history_results(&session, &messages, &registry);
        assert_eq!(
            rendered
                .into_iter()
                .map(|(index, display)| (index, display.segments[0].text.clone()))
                .collect::<Vec<_>>(),
            vec![
                (1usize, "md:v1".to_string()),
                (3usize, "md:none".to_string()),
                (5usize, "md:none".to_string()),
            ]
        );
        assert_eq!(
            *seen_extras.lock().unwrap(),
            vec![Some(accepted), None, None]
        );
        assert_eq!(*seen_flags.lock().unwrap(), vec![true, false, false]);
        assert_eq!(
            ToolPresentation::history_result_at(&session, &messages, &registry, 5)
                .map(|display| display.segments[0].text.clone()),
            Some("md:none".to_string())
        );
        assert_eq!(*seen_flags.lock().unwrap(), vec![true, false, false, false]);
        assert_eq!(
            ToolPresentation::history_result_at(&session, &messages, &registry, 7),
            None
        );
        assert_eq!(*seen_flags.lock().unwrap(), vec![true, false, false, false]);
        let decoded_history = ToolPresentation::history(&session, &messages[6..8]);
        assert_eq!(
            decoded_history[0].execution_id, "exec-oversized-meta",
            "malformed private display fields never invalidate public metadata decode"
        );
    }

    #[test]
    fn close_preview_atomically_gates_writes_and_clears_with_one_revision() {
        let request = call("call-close-preview", "renderer");
        let owner = ToolPresentationOwner::new(running(&request, "exec-close-preview"));
        let handle = owner.handle();
        let notifications = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let notifier_handle = handle.clone();
        let notifier_count = Arc::clone(&notifications);
        let notifier_observed = Arc::clone(&observed);
        handle.set_preview_notifier(Some(Arc::new(move || {
            let snapshot = notifier_handle.snapshot();
            notifier_observed
                .lock()
                .unwrap()
                .push((snapshot.revision, snapshot.preview));
            notifier_count.fetch_add(1, Ordering::SeqCst);
        })));

        let preview = ToolPreview {
            title: "Running".to_string(),
            message: "streaming".to_string(),
            max_lines: 2,
            kind: ToolPreviewKind::Tool,
        };
        handle.set_preview(Some(preview.clone()));
        let live = handle.snapshot();
        assert_eq!(live.preview, Some(preview.clone()));
        assert_eq!(notifications.load(Ordering::SeqCst), 1);

        handle.close_preview();
        let cleared = handle.snapshot();
        assert_eq!(cleared.preview, None);
        assert_eq!(cleared.revision, live.revision + 1);
        assert_eq!(notifications.load(Ordering::SeqCst), 2);
        assert_eq!(
            observed.lock().unwrap().last().cloned(),
            Some((cleared.revision, None::<ToolPreview>))
        );

        handle.close_preview();
        handle.set_preview(Some(preview.clone()));
        assert_eq!(handle.snapshot(), cleared);
        assert_eq!(notifications.load(Ordering::SeqCst), 2);

        let finished = owner
            .finish(ToolPresentationStatus::Succeeded, None)
            .expect("close_preview does not prevent sealing");
        assert_eq!(finished.preview, None);
        assert!(finished.revision > cleared.revision);
        assert_eq!(notifications.load(Ordering::SeqCst), 2);
        handle.close_preview();
        handle.set_preview(Some(preview));
        assert_eq!(handle.snapshot(), finished);
    }

    #[test]
    fn discard_extra_before_bind_revokes_render_and_persists_explicit_negative() {
        let session = session_id_for_tests();
        let registry = Arc::new(ToolRegistry::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let call_count = Arc::clone(&calls);
        let tool = Arc::new(
            ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
                .with_display_id("renderer-v1")
                .with_render(move |_, _, _, _| {
                    call_count.fetch_add(1, Ordering::SeqCst);
                    Some(markdown_display("**must-not-render**"))
                }),
        );
        let registered: Arc<dyn Tool> = tool.clone();
        registry.register(registered).expect("register renderer");

        let request = call("call-revoked", "renderer");
        let owner = ToolPresentationOwner::new(running(&request, "exec-revoked"));
        let handle = owner.handle();
        handle.discard_extra();
        assert!(handle
            .submit_extra(extra_map(json!({"late": true})))
            .is_err());
        handle.bind_provider(tool, request.clone());
        let canonical = result_for("call-revoked", "renderer", "body", false, false);
        let finished = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&canonical))
            .expect("revoked owner still seals");
        assert!(finished.result_segments.is_empty());
        assert_eq!(finished.content.as_deref(), Some("body"));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let mut message = DialogMessage::tool_result(&canonical, 1);
        owner.write_metadata(&mut message);
        let metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("sealed metadata");
        assert_eq!(metadata.get("display_eligible"), Some(&json!(false)));
        assert!(metadata.get("display_id").is_none());
        assert!(metadata.get("provider_extra").is_none());

        let messages = vec![
            DialogMessage::assistant("", vec![call("call-revoked", "renderer")], 0),
            message,
        ];
        assert!(ToolPresentation::history_results(&session, &messages, &registry).is_empty());
        assert_eq!(
            ToolPresentation::history_result_at(&session, &messages, &registry, 1),
            None
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        let owner = ToolPresentationOwner::new(running(&request, "exec-revoked-extra"));
        let handle = owner.handle();
        assert!(handle
            .submit_extra(extra_map(json!({"tag": "discarded"})))
            .is_ok());
        handle.discard_extra();
        let second_call_count = Arc::clone(&calls);
        handle.bind_provider(
            Arc::new(
                ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
                    .with_display_id("renderer-v1")
                    .with_render(move |_, _, _, _| {
                        second_call_count.fetch_add(1, Ordering::SeqCst);
                        Some(markdown_display("**must-not-render**"))
                    }),
            ),
            request.clone(),
        );
        let finished = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&canonical))
            .expect("revoked extra owner seals");
        assert!(finished.result_segments.is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let mut message = DialogMessage::tool_result(&canonical, 2);
        owner.write_metadata(&mut message);
        let metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("sealed metadata");
        assert_eq!(metadata.get("display_eligible"), Some(&json!(false)));
        assert!(metadata.get("provider_extra").is_none());
    }

    #[test]
    fn malformed_private_metadata_preserves_reference_redaction_and_omits_only_frame() {
        let session = session_id_for_tests();
        let request = call("call-ref-private", "bridge");
        let result = result_for("call-ref-private", "bridge", "bridge body", false, false);
        let mut presentation = running(&request, "exec-ref-private");
        presentation.mode = ToolPresentationMode::Reference;
        presentation.status = ToolPresentationStatus::Succeeded;
        presentation.revision = 1;
        let mut message = DialogMessage::tool_result(&result, 1);
        presentation.write_metadata(&mut message);
        let metadata = message
            .extra
            .get_mut(TOOL_PRESENTATION_KEY)
            .and_then(Value::as_object_mut)
            .expect("metadata object");
        metadata.insert("display_eligible".to_string(), json!("not-a-bool"));
        metadata.insert("display_id".to_string(), json!(""));
        metadata.insert(
            "provider_extra".to_string(),
            json!({"payload": "x".repeat(TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES)}),
        );

        let history = ToolPresentation::history(&session, &[message.clone()]);
        assert_eq!(history[0].execution_id, "exec-ref-private");
        assert_eq!(history[0].mode, ToolPresentationMode::Reference);
        assert_eq!(history[0].content, None);
        let detail = ToolPresentation::history_detail(
            &session,
            &[message.clone()],
            "exec-ref-private",
            0,
            TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
        )
        .expect("detail read")
        .expect("reference row preserved");
        assert_eq!(detail.presentation.mode, ToolPresentationMode::Reference);
        assert_eq!(detail.presentation.content, None);
        assert!(detail.presentation.result_segments.is_empty());

        let registry = Arc::new(ToolRegistry::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let call_count = Arc::clone(&calls);
        registry
            .register(Arc::new(
                ProviderTool::new("bridge", ToolPresentationMode::Reference)
                    .with_display_id("bridge-v1")
                    .with_render(move |_, _, _, _| {
                        call_count.fetch_add(1, Ordering::SeqCst);
                        Some(markdown_display("**bridge**"))
                    }),
            ))
            .expect("register bridge");
        let messages = vec![
            DialogMessage::assistant("", vec![request], 0),
            message,
        ];
        assert!(ToolPresentation::history_results(&session, &messages, &registry).is_empty());
        assert_eq!(
            ToolPresentation::history_result_at(&session, &messages, &registry, 1),
            None
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn replay_validates_whole_batches_and_unknown_suppresses_only_its_own_frame() {
        let session = session_id_for_tests();
        let registry = Arc::new(ToolRegistry::new());
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_capture = Arc::clone(&observed);
        registry
            .register(Arc::new(
                ProviderTool::new("render", ToolPresentationMode::Collapsible)
                    .with_display_id("render-v1")
                    .with_render(move |call, _, _, _| {
                        observed_capture.lock().unwrap().push(call.id.clone());
                        Some(markdown_display(format!("md:{}", call.id)))
                    }),
            ))
            .expect("register render");

        let unknown_call = call("call-unknown", "render");
        let ok_call = call("call-ok", "render");
        let unknown_message = message_with_metadata(
            &result_for("call-unknown", "render", "unknown", false, false),
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::OutcomeUnknown,
            false,
        );
        let ok_message = DialogMessage::tool_result(
            &result_for("call-ok", "render", "ok", false, false),
            3,
        );
        let batch = vec![
            DialogMessage::assistant("", vec![unknown_call, ok_call], 1),
            unknown_message,
            ok_message,
        ];
        let rendered = ToolPresentation::history_results(&session, &batch, &registry);
        assert_eq!(
            rendered
                .into_iter()
                .map(|(index, display)| (index, display.segments[0].text.clone()))
                .collect::<Vec<_>>(),
            vec![(2usize, "md:call-ok".to_string())]
        );
        assert_eq!(*observed.lock().unwrap(), vec!["call-ok".to_string()]);

        observed.lock().unwrap().clear();
        assert_eq!(
            ToolPresentation::history_result_at(&session, &batch, &registry, 1),
            None
        );
        assert!(observed.lock().unwrap().is_empty());
        assert_eq!(
            ToolPresentation::history_result_at(&session, &batch, &registry, 2)
                .map(|display| display.segments[0].text.clone()),
            Some("md:call-ok".to_string())
        );
        assert_eq!(
            *observed.lock().unwrap(),
            vec!["call-ok".to_string()],
            "history_result_at renders only its requested index"
        );
        assert_eq!(
            ToolPresentation::history_result_at(&session, &batch, &registry, 99),
            None
        );

        observed.lock().unwrap().clear();
        let mut mismatched_name = message_with_metadata(
            &result_for("call-m2", "render", "two", false, false),
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            false,
        );
        mismatched_name
            .extra
            .get_mut(TOOL_PRESENTATION_KEY)
            .and_then(Value::as_object_mut)
            .expect("metadata object")
            .insert("name".to_string(), json!("other-tool"));
        let invalid_name_batch = vec![
            DialogMessage::assistant(
                "",
                vec![call("call-m1", "render"), call("call-m2", "render")],
                4,
            ),
            DialogMessage::tool_result(
                &result_for("call-m1", "render", "one", false, false),
                5,
            ),
            mismatched_name,
        ];
        assert!(ToolPresentation::history_results(&session, &invalid_name_batch, &registry)
            .is_empty());
        assert_eq!(
            ToolPresentation::history_result_at(&session, &invalid_name_batch, &registry, 1),
            None
        );
        assert!(observed.lock().unwrap().is_empty());

        let mut wrong_session = message_with_metadata(
            &result_for("call-s2", "render", "two", false, false),
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            false,
        );
        wrong_session
            .extra
            .get_mut(TOOL_PRESENTATION_KEY)
            .and_then(Value::as_object_mut)
            .expect("metadata object")
            .insert("session_id".to_string(), json!("foreign-session"));
        let invalid_session_batch = vec![
            DialogMessage::assistant(
                "",
                vec![call("call-s1", "render"), call("call-s2", "render")],
                6,
            ),
            DialogMessage::tool_result(
                &result_for("call-s1", "render", "one", false, false),
                7,
            ),
            wrong_session,
        ];
        assert!(ToolPresentation::history_results(&session, &invalid_session_batch, &registry)
            .is_empty());
        assert!(observed.lock().unwrap().is_empty());

        let duplicate_batch = vec![
            DialogMessage::assistant(
                "",
                vec![call("call-dup", "render"), call("call-dup", "render")],
                8,
            ),
            DialogMessage::tool_result(
                &result_for("call-dup", "render", "one", false, false),
                9,
            ),
            DialogMessage::tool_result(
                &result_for("call-dup", "render", "two", false, false),
                10,
            ),
        ];
        assert!(ToolPresentation::history_results(&session, &duplicate_batch, &registry).is_empty());
        assert!(observed.lock().unwrap().is_empty());
    }

    #[test]
    fn replay_requires_matching_stable_display_id_before_passing_saved_extra() {
        let session = session_id_for_tests();
        let extra = extra_map(json!({"tag": "saved"}));
        let registry = Arc::new(ToolRegistry::new());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_capture = Arc::clone(&seen);
        let live_tool = Arc::new(
            ProviderTool::new("render", ToolPresentationMode::Collapsible)
                .with_display_id("render-v1")
                .with_render(move |_call, _result, extra, _| {
                    seen_capture.lock().unwrap().push(extra.cloned());
                    Some(markdown_display("md"))
                }),
        );
        let registered: Arc<dyn Tool> = live_tool.clone();
        registry.register(registered).expect("register render");

        let request = call("call-id-proof", "render");
        let owner = ToolPresentationOwner::new(running(&request, "exec-id-proof"));
        let handle = owner.handle();
        assert!(handle.submit_extra(extra.clone()).is_ok());
        handle.bind_provider(live_tool, request.clone());
        let result = result_for("call-id-proof", "render", "body", false, false);
        owner
            .finish(ToolPresentationStatus::Succeeded, Some(&result))
            .expect("seal");
        let mut message = DialogMessage::tool_result(&result, 1);
        owner.write_metadata(&mut message);
        let metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("metadata");
        assert_eq!(metadata.get("display_eligible"), Some(&json!(true)));
        assert_eq!(metadata.get("display_id"), Some(&json!("render-v1")));
        assert_eq!(metadata.get("provider_extra"), Some(&json!({"tag": "saved"})));
        seen.lock().unwrap().clear();

        let messages = vec![DialogMessage::assistant("", vec![request], 0), message.clone()];
        let rendered = ToolPresentation::history_results(&session, &messages, &registry);
        assert_eq!(
            rendered
                .into_iter()
                .map(|(index, display)| (index, display.segments[0].text.clone()))
                .collect::<Vec<_>>(),
            vec![(1usize, "md".to_string())]
        );
        assert_eq!(*seen.lock().unwrap(), vec![Some(extra.clone())]);

        seen.lock().unwrap().clear();
        let mismatch_registry = Arc::new(ToolRegistry::new());
        let mismatch_seen = Arc::new(Mutex::new(Vec::new()));
        let mismatch_capture = Arc::clone(&mismatch_seen);
        mismatch_registry
            .register(Arc::new(
                ProviderTool::new("render", ToolPresentationMode::Collapsible)
                    .with_display_id("render-v2")
                    .with_render(move |_call, _result, extra, _| {
                        mismatch_capture.lock().unwrap().push(extra.cloned());
                        Some(markdown_display("md"))
                    }),
            ))
            .expect("register mismatched render");
        assert!(ToolPresentation::history_results(&session, &messages, &mismatch_registry)
            .is_empty());
        assert!(mismatch_seen.lock().unwrap().is_empty());

        let mut wrong_metadata_id = message.clone();
        wrong_metadata_id
            .extra
            .get_mut(TOOL_PRESENTATION_KEY)
            .and_then(Value::as_object_mut)
            .expect("metadata object")
            .insert("display_id".to_string(), json!("render-v2"));
        let wrong_id_messages = vec![
            DialogMessage::assistant("", vec![call("call-id-proof", "render")], 0),
            wrong_metadata_id,
        ];
        assert!(ToolPresentation::history_results(&session, &wrong_id_messages, &registry)
            .is_empty());
        assert!(seen.lock().unwrap().is_empty());

        let mut no_id_metadata = message.clone();
        no_id_metadata
            .extra
            .get_mut(TOOL_PRESENTATION_KEY)
            .and_then(Value::as_object_mut)
            .expect("metadata object")
            .remove("display_id");
        let no_id_messages = vec![
            DialogMessage::assistant("", vec![call("call-id-proof", "render")], 0),
            no_id_metadata,
        ];
        assert!(ToolPresentation::history_results(&session, &no_id_messages, &registry)
            .is_empty());
        assert!(
            seen.lock().unwrap().is_empty(),
            "saved extra is never passed without stable ID proof"
        );

        let mut negative_metadata = message.clone();
        negative_metadata
            .extra
            .get_mut(TOOL_PRESENTATION_KEY)
            .and_then(Value::as_object_mut)
            .expect("metadata object")
            .insert("display_eligible".to_string(), json!(false));
        let negative_messages = vec![
            DialogMessage::assistant("", vec![call("call-id-proof", "render")], 0),
            negative_metadata,
        ];
        assert!(ToolPresentation::history_results(&session, &negative_messages, &registry)
            .is_empty());
        assert!(seen.lock().unwrap().is_empty());

        let no_id_registry = Arc::new(ToolRegistry::new());
        let no_id_seen = Arc::new(Mutex::new(Vec::new()));
        let no_id_capture = Arc::clone(&no_id_seen);
        let no_id_tool = Arc::new(
            ProviderTool::new("render", ToolPresentationMode::Collapsible).with_render(
                move |_call, _result, extra, _| {
                    no_id_capture.lock().unwrap().push(extra.cloned());
                    Some(markdown_display("md:none"))
                },
            ),
        );
        let no_id_registered: Arc<dyn Tool> = no_id_tool.clone();
        no_id_registry
            .register(no_id_registered)
            .expect("register no-id render");
        let no_id_request = call("call-no-id", "render");
        let no_id_owner =
            ToolPresentationOwner::new(running(&no_id_request, "exec-no-id"));
        let no_id_handle = no_id_owner.handle();
        assert!(no_id_handle.submit_extra(extra.clone()).is_ok());
        no_id_handle.bind_provider(no_id_tool.clone(), no_id_request.clone());
        let no_id_result = result_for("call-no-id", "render", "body", false, false);
        no_id_owner
            .finish(ToolPresentationStatus::Succeeded, Some(&no_id_result))
            .expect("seal no-id");
        let mut no_id_extra_message = DialogMessage::tool_result(&no_id_result, 2);
        no_id_owner.write_metadata(&mut no_id_extra_message);
        let no_id_metadata = no_id_extra_message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("no-id metadata");
        assert_eq!(no_id_metadata.get("display_eligible"), Some(&json!(true)));
        assert!(no_id_metadata.get("display_id").is_none());
        assert_eq!(no_id_metadata.get("provider_extra"), Some(&json!({"tag": "saved"})));
        no_id_seen.lock().unwrap().clear();
        let no_id_extra_messages = vec![
            DialogMessage::assistant("", vec![no_id_request.clone()], 0),
            no_id_extra_message,
        ];
        assert!(
            ToolPresentation::history_results(&session, &no_id_extra_messages, &no_id_registry)
                .is_empty()
        );
        assert!(no_id_seen.lock().unwrap().is_empty());

        let no_extra_owner =
            ToolPresentationOwner::new(running(&no_id_request, "exec-no-id-no-extra"));
        let no_extra_handle = no_extra_owner.handle();
        no_extra_handle.bind_provider(no_id_tool, no_id_request.clone());
        let no_extra_result = result_for("call-no-id", "render", "body", false, false);
        no_extra_owner
            .finish(ToolPresentationStatus::Succeeded, Some(&no_extra_result))
            .expect("seal no-id no-extra");
        let mut no_extra_message = DialogMessage::tool_result(&no_extra_result, 3);
        no_extra_owner.write_metadata(&mut no_extra_message);
        no_id_seen.lock().unwrap().clear();
        let no_extra_messages = vec![
            DialogMessage::assistant("", vec![no_id_request], 0),
            no_extra_message,
        ];
        let rendered = ToolPresentation::history_results(
            &session,
            &no_extra_messages,
            &no_id_registry,
        );
        assert_eq!(
            rendered
                .into_iter()
                .map(|(index, display)| (index, display.segments[0].text.clone()))
                .collect::<Vec<_>>(),
            vec![(1usize, "md:none".to_string())]
        );
        assert_eq!(*no_id_seen.lock().unwrap(), vec![None]);
    }

    #[test]
    fn final_markdown_is_capped_on_utf8_boundary_identically_live_and_replayed() {
        let session = session_id_for_tests();
        let huge = format!("{}TAIL-SENTINEL", "é".repeat(70_000));
        let rendered_markdown = Arc::new(huge);
        let render_source = Arc::clone(&rendered_markdown);
        let tool = Arc::new(
            ProviderTool::new("render", ToolPresentationMode::Collapsible)
                .with_display_id("render-cap")
                .with_render(move |_call, _result, _extra, _| {
                    Some(markdown_display(render_source.as_ref().clone()))
                }),
        );
        let registry = Arc::new(ToolRegistry::new());
        let registered: Arc<dyn Tool> = tool.clone();
        registry.register(registered).expect("register render");
        let request = call("call-cap", "render");
        let owner = ToolPresentationOwner::new(running(&request, "exec-cap"));
        let handle = owner.handle();
        handle.bind_provider(tool, request.clone());
        let result = result_for("call-cap", "render", "body", false, false);
        let finished = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&result))
            .expect("seal cap");
        let live = finished.result_segments[0].text.clone();
        assert!(live.chars().count() <= TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS);
        assert!(live.ends_with(TOOL_PRESENTATION_RESULT_TRUNCATION_MARKER));
        let prefix_len = live.len() - TOOL_PRESENTATION_RESULT_TRUNCATION_MARKER.len();
        assert!(live[..prefix_len].chars().all(|character| character == 'é'));
        assert!(!live.contains("TAIL-SENTINEL"));
        let mut message = DialogMessage::tool_result(&result, 1);
        owner.write_metadata(&mut message);
        let metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("metadata");
        assert!(metadata.get("result_markdown").is_none());
        let messages = vec![DialogMessage::assistant("", vec![request], 0), message];
        let replay = ToolPresentation::history_results(&session, &messages, &registry);
        assert_eq!(replay.get(&1), Some(&markdown_display(live.clone())));
        assert_eq!(
            ToolPresentation::history_result_at(&session, &messages, &registry, 1)
                .map(|display| display.segments[0].text.clone()),
            Some(live)
        );
    }

    #[test]
    fn finish_requires_matching_result_name_and_id_for_raw_content() {
        let request = call("call-raw", "renderer");
        let owner = ToolPresentationOwner::new(running(&request, "exec-raw"));
        let handle = owner.handle();
        let tool = ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
            .with_display_id("renderer-v1")
            .with_render(|_, _, _, _| Some(markdown_display("**rendered**")));
        handle.bind_provider(Arc::new(tool), request);
        let wrong_name = result_for("call-raw", "other-tool", "foreign-body", false, true);
        let finished = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&wrong_name))
            .expect("mismatched name still seals");
        assert_eq!(finished.content, None);
        assert!(!finished.truncated);
        assert!(finished.result_segments.is_empty());
        let mut message = DialogMessage::tool_result(&wrong_name, 1);
        owner.write_metadata(&mut message);
        let metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("metadata");
        assert_eq!(metadata.get("display_eligible"), Some(&json!(false)));

        let request = call("call-raw-ok", "renderer");
        let owner = ToolPresentationOwner::new(running(&request, "exec-raw-ok"));
        let handle = owner.handle();
        let tool = ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
            .with_display_id("renderer-v1")
            .with_render(|_, _, _, _| Some(markdown_display("**rendered**")));
        handle.bind_provider(Arc::new(tool), request);
        let matching = result_for("call-raw-ok", "renderer", "canonical-body", false, true);
        let finished = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&matching))
            .expect("matching result seals");
        assert_eq!(finished.content.as_deref(), Some("canonical-body"));
        assert!(finished.truncated);
        assert_eq!(finished.result_segments[0].text, "**rendered**");
    }

    #[test]
    fn backgrounded_handoff_never_renders_or_persists_body_and_keeps_real_extra_readable() {
        let session = SessionId::new("session-bg");
        let request = call("call-bg-hook", "renderer");
        let owner = ToolPresentationOwner::new(ToolPresentation::running(
            session.clone(),
            AgentId::new("agent"),
            TurnId::new("turn"),
            "exec-bg-hook".to_string(),
            None,
            true,
            &request,
        ));
        let handle = owner.handle();
        handle.configure(ToolPresentationHints {
            mode: ToolPresentationMode::Stream,
            title: Some("Render".to_string()),
            target: Some("render-target".to_string()),
            summary: None,
        });
        handle
            .chunk("streamed-preview-sentinel")
            .expect("streamed preview updates");
        handle.set_preview(Some(ToolPreview {
            title: "Render".to_string(),
            message: "preview-sentinel".to_string(),
            max_lines: 2,
            kind: ToolPreviewKind::Tool,
        }));

        let callbacks = Arc::new(AtomicUsize::new(0));
        let callback_count = Arc::clone(&callbacks);
        let tool = ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
            .with_display_id("renderer-v1")
            .with_render(move |_call, result, extra, _| {
                callback_count.fetch_add(1, Ordering::SeqCst);
                assert!(extra.is_none(), "backgrounded ack never renders provider extra");
                Some(markdown_display(format!("**{}**", result.output)))
            });
        handle.bind_provider(Arc::new(tool), request.clone());

        assert!(owner.mark_backgrounded());
        assert!(owner.is_backgrounded());
        assert!(owner.mark_backgrounded(), "marking stays idempotent before sealing");
        assert_eq!(handle.snapshot().status, ToolPresentationStatus::Running);

        let ack_result = result_for("call-bg-hook", "renderer", "ack-body-sentinel", false, true);
        let sealed = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&ack_result))
            .expect("backgrounded handoff seals once");
        assert!(owner.is_backgrounded());
        assert_eq!(sealed.status, ToolPresentationStatus::Backgrounded);
        assert_eq!(sealed.status.label(), "backgrounded");
        assert_eq!(sealed.summary, "backgrounded");
        assert_eq!(sealed.content, None);
        assert!(!sealed.truncated);
        assert_eq!(sealed.preview, None);
        assert!(sealed.result_segments.is_empty());
        assert!(sealed.duration_ms.is_some());
        assert_eq!(callbacks.load(Ordering::SeqCst), 0, "ack has no callback");
        assert!(!owner.mark_backgrounded(), "sealed owner rejects marking");
        assert_eq!(
            owner.finish(ToolPresentationStatus::Failed, Some(&ack_result)),
            None,
            "acknowledgement is terminal for the original row"
        );

        let late_extra = extra_map(json!({"tag": "late-extra-sentinel"}));
        handle
            .submit_extra(late_extra.clone())
            .expect("late real-result extra remains accepted after ack");
        assert_eq!(owner.accepted_extra(), Some(late_extra.clone()));
        assert!(handle
            .submit_extra(extra_map(json!({"tag": "duplicate"})))
            .is_err());
        handle.close_extra();
        assert!(handle
            .submit_extra(extra_map(json!({"tag": "closed"})))
            .is_err());
        assert_eq!(owner.accepted_extra(), Some(late_extra.clone()));

        let mut ack_message = DialogMessage::tool_result(&ack_result, 10);
        owner.write_metadata(&mut ack_message);
        let metadata = ack_message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("acknowledgement metadata");
        assert_eq!(metadata["status"], json!("backgrounded"));
        assert_eq!(metadata["display_eligible"], json!(false));
        assert!(metadata.get("content").is_none());
        assert!(metadata.get("result_markdown").is_none());
        assert!(metadata.get("display_id").is_none());
        assert!(metadata.get("provider_extra").is_none());
        let metadata_json = serde_json::to_string(metadata).expect("metadata json");
        assert!(!metadata_json.contains("ack-body-sentinel"));
        assert!(!metadata_json.contains("streamed-preview-sentinel"));
        assert!(!metadata_json.contains("preview-sentinel"));
        assert!(!metadata_json.contains("late-extra-sentinel"));

        let messages = vec![
            DialogMessage::assistant("calling", vec![request.clone()], 5),
            ack_message.clone(),
        ];
        let registry = Arc::new(ToolRegistry::new());
        let replay_tool: Arc<dyn Tool> = Arc::new(
            ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
                .with_display_id("renderer-v1")
                .with_render(|_, _, _, _| panic!("replay must not render a backgrounded ack")),
        );
        registry.register(replay_tool).expect("register replay provider");
        let history = ToolPresentation::history(&session, &messages);
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].status, ToolPresentationStatus::Backgrounded);
        assert_eq!(history[0].summary, "backgrounded");
        assert_eq!(history[0].content, None);
        assert!(history[0].result_segments.is_empty());
        assert_eq!(history[0].preview, None);
        let summaries = ToolPresentation::history_summaries(&session, &messages);
        assert_eq!(summaries[0].content, None);
        assert!(summaries[0].result_segments.is_empty());
        let page = tool_presentation_page(&history, None, 10).expect("page");
        assert_eq!(page.items[0].content, None);
        assert!(page.items[0].result_segments.is_empty());
        let detail = ToolPresentation::history_detail(
            &session,
            &messages,
            &history[0].execution_id,
            0,
            TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
        )
        .expect("detail")
        .expect("row");
        assert_eq!(detail.presentation.content, None);
        assert!(detail.presentation.result_segments.is_empty());
        assert!(ToolPresentation::history_detail(
            &session,
            &messages,
            &history[0].execution_id,
            1,
            TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
        )
        .is_err());
        assert!(ToolPresentation::history_results(&session, &messages, &registry).is_empty());
        assert_eq!(
            ToolPresentation::history_result_at(&session, &messages, &registry, 1),
            None
        );

        let mut synthetic = history[0].clone();
        synthetic.content = Some("synthetic-body-sentinel".to_string());
        synthetic.result_segments = vec![ToolResultSegment {
            format: crate::TextFormat::Markdown, text: "**synthetic-markdown**".to_string(),
            max_lines: None,
        }];
        let synthetic_detail =
            tool_presentation_detail(&synthetic, 0, TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT)
                .expect("backgrounded row detail");
        assert_eq!(synthetic_detail.presentation.content, None);
        assert!(synthetic_detail.presentation.result_segments.is_empty());

        let child_message = crate::SubagentMessage::from_dialog(&ack_message);
        assert_eq!(child_message.content, "");
        let child_presentation = child_message
            .presentation
            .expect("child backgrounded presentation");
        assert_eq!(
            child_presentation.status,
            ToolPresentationStatus::Backgrounded
        );
        assert_eq!(child_presentation.content, None);
        assert!(child_presentation.result_segments.is_empty());

        let mut newer = history[0].clone();
        newer.revision += 1;
        newer.status = ToolPresentationStatus::Succeeded;
        assert!(!history[0].accepts(&newer), "ack is final for the original row");

        handle.discard_extra();
        assert_eq!(owner.accepted_extra(), None);
        assert!(handle
            .submit_extra(extra_map(json!({"tag": "discarded"})))
            .is_err());
    }

    #[test]
    fn backgrounded_ack_status_comes_from_typed_state_not_tool_text() {
        let request = call("call-text", "renderer");
        let owner = ToolPresentationOwner::new(running(&request, "exec-text"));
        let handle = owner.handle();
        let callbacks = Arc::new(AtomicUsize::new(0));
        let callback_count = Arc::clone(&callbacks);
        let tool = ProviderTool::new("renderer", ToolPresentationMode::Collapsible).with_render(
            move |_call, _result, _extra, _| {
                callback_count.fetch_add(1, Ordering::SeqCst);
                Some(markdown_display("**backgrounded**"))
            },
        );
        handle.bind_provider(Arc::new(tool), request.clone());
        let result = result_for("call-text", "renderer", "backgrounded", false, false);
        let normal = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&result))
            .expect("normal settlement seals");
        assert_eq!(normal.status, ToolPresentationStatus::Succeeded);
        assert_eq!(normal.content.as_deref(), Some("backgrounded"));
        assert_eq!(normal.result_segments[0].text, "**backgrounded**");
        assert_eq!(callbacks.load(Ordering::SeqCst), 1);
        assert!(!owner.is_backgrounded());

        let direct = ToolPresentationOwner::new(running(&request, "exec-direct"));
        let direct_handle = direct.handle();
        let direct_callbacks = Arc::new(AtomicUsize::new(0));
        let direct_count = Arc::clone(&direct_callbacks);
        let direct_tool =
            ProviderTool::new("renderer", ToolPresentationMode::Collapsible).with_render(
                move |_call, _result, _extra, _| {
                    direct_count.fetch_add(1, Ordering::SeqCst);
                    Some(markdown_display("**must-not-render**"))
                },
            );
        direct_handle.bind_provider(Arc::new(direct_tool), request);
        let sealed = direct
            .finish(ToolPresentationStatus::Backgrounded, Some(&result))
            .expect("typed backgrounded status seals");
        assert_eq!(sealed.status, ToolPresentationStatus::Backgrounded);
        assert_eq!(sealed.content, None);
        assert!(sealed.result_segments.is_empty());
        assert_eq!(direct_callbacks.load(Ordering::SeqCst), 0);
        assert!(direct.is_backgrounded());
    }

    #[test]
    fn report_rows_project_across_history_replay_child_and_verified_callbacks() {
        let session = session_id_for_tests();
        let root_agent = AgentId::new("session.agent-0");
        let child_agent = AgentId::new("child-report");
        let call = call("call-bg", "renderer");
        let mut assistant_arguments = call.arguments.clone();
        assistant_arguments.insert(
            BACKGROUND_TASK_ARGUMENT.to_string(),
            json!({"description": "background render"}),
        );
        let assistant_call = ToolCallRequest {
            id: call.id.clone(),
            name: call.name.clone(),
            arguments: assistant_arguments,
        };
        let origin = BgTaskOrigin {
            session_id: session.clone(),
            agent_id: root_agent.clone(),
            turn_id: TurnId::new("turn-bg"),
            execution_id: "exec-bg".to_string(),
            call_id: call.id.clone(),
            tool_name: call.name.clone(),
            is_root: true,
            parent_execution_id: None,
        };
        let ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("renderer-1"),
            description: "background render".to_string(),
            policy: BgTaskPolicy::Always,
            origin: origin.clone(),
        };
        let result = result_for("call-bg", "renderer", "real result", false, false);
        let mut extra = Map::new();
        extra.insert("tag".to_string(), json!("v1"));
        let report = BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: ack.task_id.clone(),
            description: ack.description.clone(),
            target: Some("report-target".to_string()),
            policy: ack.policy,
            status: BgTaskStatus::Succeeded,
            origin: origin.clone(),
            request: call.clone(),
            result: Some(result.clone()),
            provider_extra: Some(extra),
            display_eligible: true,
            display_id: Some("renderer-v1".to_string()),
            hook_rewritten: true,
            duration_ms: Some(12),
        };
        report.validate().expect("valid report");
        let mut report_message = DialogMessage::system("report body", 20);
        report
            .write_to_message(&mut report_message)
            .expect("report extra");

        let callbacks = Arc::new(AtomicUsize::new(0));
        let callback_count = Arc::clone(&callbacks);
        let hook_flags = Arc::new(Mutex::new(Vec::new()));
        let hook_flags_capture = Arc::clone(&hook_flags);
        let registry = Arc::new(ToolRegistry::new());
        registry
            .register(Arc::new(
                ProviderTool::new("renderer", ToolPresentationMode::Collapsible)
                    .with_display_id("renderer-v1")
                    .with_render(move |_call, result, extra, hook_rewritten| {
                        callback_count.fetch_add(1, Ordering::SeqCst);
                        hook_flags_capture.lock().unwrap().push(hook_rewritten);
                        Some(markdown_display(format!(
                            "md:{}:{}",
                            result.output,
                            extra
                                .and_then(|extra| extra.get("tag"))
                                .and_then(Value::as_str)
                                .unwrap_or("none")
                        )))
                    }),
            ))
            .expect("register renderer");

        let assistant = DialogMessage::assistant("calling", vec![assistant_call], 19);
        let original_owner = ToolPresentationOwner::new(ToolPresentation::running(
            session.clone(),
            root_agent.clone(),
            TurnId::new("turn-bg"),
            "exec-bg".to_string(),
            None,
            true,
            &call,
        ));
        assert!(original_owner.mark_backgrounded());
        original_owner
            .finish(ToolPresentationStatus::Succeeded, Some(&result))
            .expect("backgrounded ack seals");
        let mut ack_message = DialogMessage::tool_result(&ack.tool_result(), 19);
        original_owner.write_metadata(&mut ack_message);
        ack.write_to_message(&mut ack_message).expect("ack extra");
        let messages = vec![
            assistant.clone(),
            ack_message.clone(),
            report_message.clone(),
        ];

        let history = ToolPresentation::history(&session, &messages);
        assert_eq!(history.len(), 2);
        assert_eq!(history[1].execution_id, report.presentation_execution_id());
        assert_eq!(history[1].title, "background render");
        assert_eq!(history[1].summary, "succeeded");
        assert_eq!(history[1].content.as_deref(), Some("real result"));
        assert_eq!(history[1].duration_ms, Some(12));
        assert!(history[1].hook_rewritten);
        let summaries = ToolPresentation::history_summaries(&session, &messages);
        assert_eq!(summaries[1].content, None);
        assert!(summaries[1].hook_rewritten);
        let indexed = ToolPresentation::history_indexed(&session, &messages);
        assert_eq!(indexed.keys().copied().collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(
            indexed[&2].execution_id,
            report.presentation_execution_id()
        );

        let detail = ToolPresentation::history_detail(
            &session,
            &messages,
            &report.presentation_execution_id(),
            0,
            TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
        )
        .expect("report detail")
        .expect("report row");
        assert_eq!(detail.presentation.summary, "succeeded");
        assert_eq!(detail.presentation.content.as_deref(), Some("real result"));
        assert!(detail.presentation.hook_rewritten);

        let rendered = ToolPresentation::history_results(&session, &messages, &registry);
        assert_eq!(
            rendered.get(&2).map(|display| display.segments[0].text.as_str()),
            Some("md:real result:v1")
        );
        assert_eq!(
            ToolPresentation::history_result_at(&session, &messages, &registry, 2)
                .map(|display| display.segments[0].text.clone()),
            Some("md:real result:v1".to_string())
        );
        assert_eq!(callbacks.load(Ordering::SeqCst), 2);
        assert_eq!(*hook_flags.lock().unwrap(), vec![true, true]);

        let mut unknown = report.clone();
        unknown.status = BgTaskStatus::OutcomeUnknown;
        unknown.result = None;
        unknown.provider_extra = None;
        unknown.display_eligible = false;
        unknown.display_id = None;
        let mut unknown_message = DialogMessage::system("unknown body", 21);
        unknown
            .write_to_message(&mut unknown_message)
            .expect("unknown report extra");
        let unknown_messages = vec![
            assistant.clone(),
            ack_message.clone(),
            unknown_message,
        ];
        assert!(ToolPresentation::history_results(
            &session,
            &unknown_messages,
            &registry,
        )
        .is_empty());
        assert_eq!(
            ToolPresentation::history_result_at(&session, &unknown_messages, &registry, 2),
            None
        );
        assert!(ToolPresentation::history_detail(
            &session,
            &unknown_messages,
            &unknown.presentation_execution_id(),
            1,
            TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
        )
        .is_err());
        assert_eq!(callbacks.load(Ordering::SeqCst), 2);

        let mut mismatched = report.clone();
        mismatched.display_id = Some("other-renderer".to_string());
        let mut mismatched_message = DialogMessage::system("mismatched body", 22);
        mismatched
            .write_to_message(&mut mismatched_message)
            .expect("mismatched report extra");
        let mismatched_messages = vec![
            assistant.clone(),
            ack_message.clone(),
            mismatched_message,
        ];
        assert!(ToolPresentation::history_results(
            &session,
            &mismatched_messages,
            &registry,
        )
        .is_empty());
        assert_eq!(callbacks.load(Ordering::SeqCst), 2);

        let mut tampered = report.clone();
        tampered
            .request
            .arguments
            .insert("tampered".to_string(), json!(true));
        let mut tampered_message = DialogMessage::system("tampered body", 23);
        tampered
            .write_to_message(&mut tampered_message)
            .expect("tampered report extra");
        let tampered_messages = vec![
            assistant.clone(),
            ack_message.clone(),
            tampered_message,
        ];
        assert!(ToolPresentation::history_results(
            &session,
            &tampered_messages,
            &registry,
        )
        .is_empty());
        assert_eq!(
            ToolPresentation::history_result_at(&session, &tampered_messages, &registry, 2),
            None
        );
        let unpaired_messages = vec![assistant.clone(), report_message.clone()];
        assert!(ToolPresentation::history_results(
            &session,
            &unpaired_messages,
            &registry,
        )
        .is_empty());
        assert_eq!(
            ToolPresentation::history_result_at(&session, &unpaired_messages, &registry, 1),
            None
        );
        assert_eq!(callbacks.load(Ordering::SeqCst), 2);

        let child_expected = ToolPresentation::history_results_for_agent(
            &session,
            &child_agent,
            &messages,
            &registry,
        );
        assert!(child_expected.is_empty());
        assert_eq!(callbacks.load(Ordering::SeqCst), 2);

        let mut replay_copy = report_message.clone();
        replay_copy.extra.remove(BGTASK_REPORT_KEY);
        let report_presentation =
            ToolPresentation::from_bg_task_report(&report, &session, &root_agent, None)
                .expect("report presentation");
        assert!(report_presentation.write_report_replay_metadata(&mut replay_copy));
        let replay_metadata = replay_copy
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("sanitized replay metadata");
        let encoded_metadata = serde_json::to_string(replay_metadata).expect("metadata JSON");
        assert!(!encoded_metadata.contains("provider_extra"));
        assert!(!encoded_metadata.contains("display_id"));
        assert!(!encoded_metadata.contains("display_eligible"));
        assert!(!encoded_metadata.contains("real result"));
        assert!(encoded_metadata.contains("\"hook_rewritten\":true"));
        let replay_rows = ToolPresentation::history_indexed(&session, &[replay_copy]);
        assert_eq!(
            replay_rows[&0].execution_id,
            report.presentation_execution_id()
        );
        assert_eq!(replay_rows[&0].content, None);
        assert!(replay_rows[&0].hook_rewritten);
        assert!(ToolPresentation::from_bg_task_report(
            &report,
            &session,
            &child_agent,
            None,
        )
        .is_none());

        let child_message = crate::SubagentMessage::from_dialog_for(
            &session,
            &root_agent,
            &report_message,
        );
        assert_eq!(child_message.role, Role::System);
        let child_presentation = child_message
            .presentation
            .clone()
            .expect("child report presentation");
        assert_eq!(
            child_presentation.execution_id,
            report.presentation_execution_id()
        );
        assert_eq!(child_presentation.content.as_deref(), Some("real result"));
        assert!(child_presentation.hook_rewritten);
        let child_encoded =
            serde_json::to_string(&child_message).expect("child message JSON");
        assert!(!child_encoded.contains("bgtask_report"));
        assert!(!child_encoded.contains("provider_extra"));
        let foreign_child = crate::SubagentMessage::from_dialog_for(
            &session,
            &child_agent,
            &report_message,
        );
        assert!(foreign_child.presentation.is_none());
    }

    struct DeliveryDropFlag {
        dropped: Arc<AtomicBool>,
        unlocked: Option<Arc<AtomicBool>>,
        handle: Option<ToolPresentationHandle>,
    }

    impl Drop for DeliveryDropFlag {
        fn drop(&mut self) {
            if let (Some(unlocked), Some(handle)) = (&self.unlocked, &self.handle) {
                if handle.inner.try_lock().is_ok() {
                    unlocked.store(true, Ordering::SeqCst);
                }
            }
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    fn delivery_action(invoked: Arc<AtomicUsize>) -> InlineResultDelivery {
        Box::new(move |result| {
            invoked.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { result })
        })
    }

    fn dropping_delivery_action(
        invoked: Arc<AtomicUsize>,
        dropped: Arc<AtomicBool>,
    ) -> InlineResultDelivery {
        let flag = DeliveryDropFlag {
            dropped,
            unlocked: None,
            handle: None,
        };
        Box::new(move |result| {
            invoked.fetch_add(1, Ordering::SeqCst);
            drop(flag);
            Box::pin(async move { result })
        })
    }

    fn lock_observing_delivery_action(
        invoked: Arc<AtomicUsize>,
        dropped: Arc<AtomicBool>,
        unlocked: Arc<AtomicBool>,
        handle: ToolPresentationHandle,
    ) -> InlineResultDelivery {
        let flag = DeliveryDropFlag {
            dropped,
            unlocked: Some(unlocked),
            handle: Some(handle),
        };
        Box::new(move |result| {
            invoked.fetch_add(1, Ordering::SeqCst);
            drop(flag);
            Box::pin(async move { result })
        })
    }

    #[test]
    fn inline_delivery_is_single_use_enrolled_and_never_replaces_a_staged_action() {
        let request = call("call-inline", "shell");
        let canonical = result_for("call-inline", "shell", "done", false, false);
        let invoked = Arc::new(AtomicUsize::new(0));

        let direct = ToolPresentationOwner::new(running(&request, "exec-direct-inline"));
        let direct_handle = direct.handle();
        assert!(!direct_handle.is_enrolled());
        let dropped = Arc::new(AtomicBool::new(false));
        let unlocked = Arc::new(AtomicBool::new(false));
        assert!(!direct_handle.stage_delivery(lock_observing_delivery_action(
            Arc::clone(&invoked),
            Arc::clone(&dropped),
            Arc::clone(&unlocked),
            direct_handle.clone(),
        )));
        assert!(dropped.load(Ordering::SeqCst));
        assert!(
            unlocked.load(Ordering::SeqCst),
            "rejected action is dropped outside the handle lock"
        );
        assert_eq!(invoked.load(Ordering::SeqCst), 0);
        assert!(direct.take_delivery().is_none());
        assert!(
            direct
                .finish(ToolPresentationStatus::Succeeded, Some(&canonical))
                .is_some()
        );

        let owner = ToolPresentationOwner::new_enrolled(running(&request, "exec-enrolled-inline"));
        let handle = owner.handle();
        assert!(handle.is_enrolled());
        let first_invoked = Arc::new(AtomicUsize::new(0));
        assert!(handle.stage_delivery(delivery_action(Arc::clone(&first_invoked))));
        assert_eq!(
            first_invoked.load(Ordering::SeqCst),
            0,
            "staging never invokes the action"
        );

        let replacement_invoked = Arc::new(AtomicUsize::new(0));
        let replacement_dropped = Arc::new(AtomicBool::new(false));
        let replacement_unlocked = Arc::new(AtomicBool::new(false));
        assert!(!handle.stage_delivery(lock_observing_delivery_action(
            Arc::clone(&replacement_invoked),
            Arc::clone(&replacement_dropped),
            Arc::clone(&replacement_unlocked),
            handle.clone(),
        )));
        assert!(replacement_dropped.load(Ordering::SeqCst));
        assert!(replacement_unlocked.load(Ordering::SeqCst));
        assert_eq!(replacement_invoked.load(Ordering::SeqCst), 0);

        let action = owner
            .take_delivery()
            .expect("the original staged action transfers exclusively");
        assert!(owner.take_delivery().is_none(), "transfer is single-use");
        let late_invoked = Arc::new(AtomicUsize::new(0));
        let late_dropped = Arc::new(AtomicBool::new(false));
        let late_unlocked = Arc::new(AtomicBool::new(false));
        assert!(!handle.stage_delivery(lock_observing_delivery_action(
            Arc::clone(&late_invoked),
            Arc::clone(&late_dropped),
            Arc::clone(&late_unlocked),
            handle.clone(),
        )));
        assert!(late_dropped.load(Ordering::SeqCst));
        assert!(late_unlocked.load(Ordering::SeqCst));
        assert_eq!(late_invoked.load(Ordering::SeqCst), 0);

        let future = action(canonical.clone());
        drop(future);
        assert_eq!(first_invoked.load(Ordering::SeqCst), 1);
        assert!(
            owner
                .finish(ToolPresentationStatus::Succeeded, Some(&canonical))
                .is_some(),
            "taking does not seal; finish seals once the delivered result arrives"
        );
        assert!(handle.is_enrolled());
        assert!(owner.take_delivery().is_none());
    }

    #[test]
    fn inline_delivery_rejections_drop_outside_locks_and_prevent_takeover() {
        let request = call("call-inline-reject", "shell");
        let canonical = result_for("call-inline-reject", "shell", "done", false, false);
        let invoked = Arc::new(AtomicUsize::new(0));

        let owner = ToolPresentationOwner::new_enrolled(running(&request, "exec-inline-seal"));
        let handle = owner.handle();
        let dropped = Arc::new(AtomicBool::new(false));
        let unlocked = Arc::new(AtomicBool::new(false));
        assert!(handle.stage_delivery(lock_observing_delivery_action(
            Arc::clone(&invoked),
            Arc::clone(&dropped),
            Arc::clone(&unlocked),
            handle.clone(),
        )));
        assert!(!dropped.load(Ordering::SeqCst));
        assert!(owner.finish(ToolPresentationStatus::Cancelled, None).is_some());
        assert!(
            dropped.load(Ordering::SeqCst),
            "cancellation discards the untaken action"
        );
        assert!(unlocked.load(Ordering::SeqCst));
        assert_eq!(invoked.load(Ordering::SeqCst), 0);
        assert!(owner.take_delivery().is_none());
        let post_seal_dropped = Arc::new(AtomicBool::new(false));
        let post_seal_unlocked = Arc::new(AtomicBool::new(false));
        assert!(!handle.stage_delivery(lock_observing_delivery_action(
            Arc::clone(&invoked),
            Arc::clone(&post_seal_dropped),
            Arc::clone(&post_seal_unlocked),
            handle.clone(),
        )));
        assert!(post_seal_dropped.load(Ordering::SeqCst));
        assert!(post_seal_unlocked.load(Ordering::SeqCst));
        assert_eq!(invoked.load(Ordering::SeqCst), 0);

        let owner = ToolPresentationOwner::new_enrolled(running(&request, "exec-inline-bg"));
        let handle = owner.handle();
        let bg_dropped = Arc::new(AtomicBool::new(false));
        let bg_unlocked = Arc::new(AtomicBool::new(false));
        assert!(handle.stage_delivery(lock_observing_delivery_action(
            Arc::clone(&invoked),
            Arc::clone(&bg_dropped),
            Arc::clone(&bg_unlocked),
            handle.clone(),
        )));
        assert!(owner.mark_backgrounded());
        assert!(bg_dropped.load(Ordering::SeqCst));
        assert!(bg_unlocked.load(Ordering::SeqCst));
        assert!(owner.take_delivery().is_none());
        let bg_late_dropped = Arc::new(AtomicBool::new(false));
        let bg_late_unlocked = Arc::new(AtomicBool::new(false));
        assert!(!handle.stage_delivery(lock_observing_delivery_action(
            Arc::clone(&invoked),
            Arc::clone(&bg_late_dropped),
            Arc::clone(&bg_late_unlocked),
            handle.clone(),
        )));
        assert!(bg_late_dropped.load(Ordering::SeqCst));
        assert!(bg_late_unlocked.load(Ordering::SeqCst));
        let background_sealed = owner
            .finish(ToolPresentationStatus::Succeeded, Some(&canonical))
            .expect("background handoff seals its acknowledgement row");
        assert_eq!(background_sealed.status, ToolPresentationStatus::Backgrounded);
        assert_eq!(invoked.load(Ordering::SeqCst), 0);

        let owner =
            ToolPresentationOwner::new_enrolled(running(&request, "exec-inline-discard"));
        let handle = owner.handle();
        let discard_dropped = Arc::new(AtomicBool::new(false));
        let discard_unlocked = Arc::new(AtomicBool::new(false));
        assert!(handle.stage_delivery(lock_observing_delivery_action(
            Arc::clone(&invoked),
            Arc::clone(&discard_dropped),
            Arc::clone(&discard_unlocked),
            handle.clone(),
        )));
        handle.discard_extra();
        assert!(discard_dropped.load(Ordering::SeqCst));
        assert!(discard_unlocked.load(Ordering::SeqCst));
        assert!(owner.take_delivery().is_none());
        let after_discard_dropped = Arc::new(AtomicBool::new(false));
        let after_discard_unlocked = Arc::new(AtomicBool::new(false));
        assert!(!handle.stage_delivery(lock_observing_delivery_action(
            Arc::clone(&invoked),
            Arc::clone(&after_discard_dropped),
            Arc::clone(&after_discard_unlocked),
            handle.clone(),
        )));
        assert!(after_discard_dropped.load(Ordering::SeqCst));
        assert!(after_discard_unlocked.load(Ordering::SeqCst));

        let owner =
            ToolPresentationOwner::new_enrolled(running(&request, "exec-inline-empty-take"));
        let handle = owner.handle();
        assert!(owner.take_delivery().is_none());
        let empty_take_dropped = Arc::new(AtomicBool::new(false));
        let empty_take_unlocked = Arc::new(AtomicBool::new(false));
        assert!(!handle.stage_delivery(lock_observing_delivery_action(
            Arc::clone(&invoked),
            Arc::clone(&empty_take_dropped),
            Arc::clone(&empty_take_unlocked),
            handle.clone(),
        )));
        assert!(empty_take_dropped.load(Ordering::SeqCst));
        assert!(empty_take_unlocked.load(Ordering::SeqCst));
        assert!(owner.take_delivery().is_none());

        let mut terminal = running(&request, "exec-inline-terminal");
        terminal.status = ToolPresentationStatus::Succeeded;
        let owner = ToolPresentationOwner::new_enrolled(terminal);
        let handle = owner.handle();
        assert!(handle.is_enrolled());
        let terminal_dropped = Arc::new(AtomicBool::new(false));
        let terminal_unlocked = Arc::new(AtomicBool::new(false));
        assert!(!handle.stage_delivery(lock_observing_delivery_action(
            Arc::clone(&invoked),
            Arc::clone(&terminal_dropped),
            Arc::clone(&terminal_unlocked),
            handle.clone(),
        )));
        assert!(terminal_dropped.load(Ordering::SeqCst));
        assert!(terminal_unlocked.load(Ordering::SeqCst));
        assert!(owner.take_delivery().is_none());
        assert_eq!(invoked.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn inline_delivery_drops_retained_actions_on_unknown_and_owner_drop_without_invoking() {
        let request = call("call-inline-release", "shell");

        let owner = ToolPresentationOwner::new_enrolled(running(&request, "exec-inline-unknown"));
        let handle = owner.handle();
        let unknown_invoked = Arc::new(AtomicUsize::new(0));
        let unknown_dropped = Arc::new(AtomicBool::new(false));
        let unknown_unlocked = Arc::new(AtomicBool::new(false));
        assert!(handle.stage_delivery(lock_observing_delivery_action(
            Arc::clone(&unknown_invoked),
            Arc::clone(&unknown_dropped),
            Arc::clone(&unknown_unlocked),
            handle.clone(),
        )));
        assert!(
            owner
                .finish(ToolPresentationStatus::OutcomeUnknown, None)
                .is_some()
        );
        assert!(
            unknown_dropped.load(Ordering::SeqCst),
            "unknown outcomes release the retained action instead of retaining its scope"
        );
        assert!(unknown_unlocked.load(Ordering::SeqCst));
        drop(owner);
        drop(handle);
        assert_eq!(unknown_invoked.load(Ordering::SeqCst), 0);

        let owner = ToolPresentationOwner::new_enrolled(running(&request, "exec-inline-drop"));
        let handle = owner.handle();
        let drop_invoked = Arc::new(AtomicUsize::new(0));
        let drop_flag = Arc::new(AtomicBool::new(false));
        assert!(handle.stage_delivery(dropping_delivery_action(
            Arc::clone(&drop_invoked),
            Arc::clone(&drop_flag),
        )));
        assert!(!drop_flag.load(Ordering::SeqCst));
        drop(owner);
        drop(handle);
        assert!(
            drop_flag.load(Ordering::SeqCst),
            "dropping the owner and handle drops the untaken action"
        );
        assert_eq!(drop_invoked.load(Ordering::SeqCst), 0);
    }
}
