//! Display-only tool presentation snapshots, compact persistence metadata, and paging.
//!
//! Spec: PROTO-API-13

use crate::{
    AgentId, DialogMessage, Role, SessionId, ToolCallRequest, ToolCallResult, TurnId,
    TurnInterval, TOOL_RESULT_IS_ERROR_KEY, TOOL_RESULT_OUTCOME_KEY, TOOL_RESULT_OUTCOME_UNKNOWN,
};
use rcode_core::{CoreError, CoreResult};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::ops::Deref;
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
/// Default byte limit for a tool-presentation detail read.
pub const TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT: usize = 16_384;
/// Maximum byte limit for a tool-presentation detail read.
pub const TOOL_PRESENTATION_DETAIL_MAX_LIMIT: usize = 16_384;
/// Maximum UTF-8 byte length retained by a live rolling preview.
pub const TOOL_PRESENTATION_LIVE_PREVIEW_MAX_BYTES: usize = 4_096;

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
    pub summary: String,
    pub is_root: bool,
    pub truncated: bool,
    pub revision: u64,
    pub mode: ToolPresentationMode,
    pub status: ToolPresentationStatus,
    pub references: Vec<ToolReference>,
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
            summary: status.label().to_string(),
            is_root,
            truncated: false,
            revision: 0,
            mode: ToolPresentationMode::Collapsible,
            status,
            references: Vec::new(),
            parent_execution_id,
            content: None,
            duration_ms: None,
            turn_interval: None,
        }
    }

    /// Writes this snapshot as compact version-1 metadata onto its canonical tool message.
    ///
    /// The canonical message body is never copied into metadata, unrelated `extra` entries are
    /// preserved, and a mismatched role/call identity or invalid linkage leaves the message
    /// unchanged.
    ///
    /// Spec: PROTO-API-13
    pub fn write_metadata(&self, message: &mut DialogMessage) {
        if message.role != Role::Tool
            || message.tool_call_id.as_deref() != Some(self.call_id.as_str())
            || !self.is_valid_linkage()
        {
            return;
        }
        let metadata = ToolPresentationMetadataRef {
            version: 1,
            session_id: &self.session_id,
            agent_id: &self.agent_id,
            turn_id: &self.turn_id,
            execution_id: &self.execution_id,
            call_id: &self.call_id,
            name: &self.name,
            title: &self.title,
            summary: &self.summary,
            is_root: self.is_root,
            truncated: self.truncated,
            revision: self.revision,
            mode: self.mode,
            status: self.status,
            references: &self.references,
            parent_execution_id: self.parent_execution_id.as_deref(),
            duration_ms: self.duration_ms,
        };
        if let Ok(value) = serde_json::to_value(metadata) {
            message
                .extra
                .insert(TOOL_PRESENTATION_KEY.to_string(), value);
        }
    }

    /// Projects ordered tool-result messages into display snapshots.
    ///
    /// Valid version-1 metadata supplies the stored snapshot and the canonical message supplies
    /// the full body except for `reference` mode. Missing, unknown, or invalid metadata falls back
    /// to a generic projection whose identity is derived from the validated message view rather
    /// than a bare position. Result text is never parsed to infer a name, status, or reference.
    /// This full-body form is retained for ordered replay; summary and detail reads use
    /// [`ToolPresentation::history_summaries`] and [`ToolPresentation::history_detail`].
    ///
    /// Spec: PROTO-API-13
    pub fn history(session_id: &SessionId, messages: &[DialogMessage]) -> Vec<ToolPresentation> {
        project_history(session_id, messages, true)
    }

    /// Projects ordered tool-result messages into body-free summary snapshots.
    ///
    /// The execution identities, ordering, statuses, and metadata match [`ToolPresentation::history`],
    /// but no canonical body is copied into any returned row.
    ///
    /// Spec: PROTO-API-13
    pub fn history_summaries(
        session_id: &SessionId,
        messages: &[DialogMessage],
    ) -> Vec<ToolPresentation> {
        project_history(session_id, messages, false)
    }

    /// Projects one bounded UTF-8 byte range of a historical presentation's body.
    ///
    /// The matching row is selected by stable execution identity, its summary fields are built
    /// without copying the canonical body, and only the requested slice is placed on the
    /// returned presentation. Missing IDs return `Ok(None)`; invalid limits and offsets return
    /// errors. Reference presentations never expose a canonical bridge body.
    ///
    /// Spec: PROTO-API-13
    pub fn history_detail(
        session_id: &SessionId,
        messages: &[DialogMessage],
        execution_id: &str,
        offset: usize,
        limit: usize,
    ) -> CoreResult<Option<ToolPresentationDetail>> {
        validate_detail_limit(limit)?;
        let mut legacy_occurrences: HashMap<u64, u32> = HashMap::new();
        for message in messages {
            if message.role != Role::Tool {
                continue;
            }
            if let Some(presentation) =
                metadata_presentation(Some(session_id), message, false)
            {
                if presentation.execution_id == execution_id {
                    let content = if presentation.mode == ToolPresentationMode::Reference {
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
            let presentation = legacy_presentation(session_id, message, identity, ordinal, false);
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
        Ok(None)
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
        self.references.iter().all(|reference| match reference {
            ToolReference::Subagent { child_agent_id } => {
                !child_agent_id.0.is_empty()
                    && *child_agent_id != self.agent_id
                    && seen.insert(child_agent_id.0.as_str())
            }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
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
    title_override: Option<String>,
    summary_override: Option<String>,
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
    /// available through [`ToolPresentationOwner::finish`].
    ///
    /// Spec: PROTO-API-13
    pub fn new(initial: ToolPresentation) -> Self {
        let sealed = initial.status.is_terminal();
        Self {
            inner: Arc::new(Mutex::new(HandleInner {
                presentation: initial,
                started: Instant::now(),
                sealed,
                title_override: None,
                summary_override: None,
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

    /// Returns the current replacement snapshot.
    ///
    /// Spec: PROTO-API-13
    pub fn snapshot(&self) -> ToolPresentation {
        self.lock().presentation.clone()
    }

    /// Applies declared title/mode/summary hints without changing identity or outcome.
    ///
    /// Spec: PROTO-API-13
    pub fn configure(&self, hints: ToolPresentationHints) {
        let mut inner = self.lock();
        if inner.sealed {
            return;
        }
        let ToolPresentationHints {
            mode,
            title,
            summary,
        } = hints;
        let new_title = title
            .clone()
            .unwrap_or_else(|| fallback_title(&inner.presentation.name));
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
            || text.is_empty()
            || inner.presentation.mode == ToolPresentationMode::Reference
        {
            return None;
        }
        let mut preview = inner.presentation.content.clone().unwrap_or_default();
        append_utf8_tail(
            &mut preview,
            text,
            TOOL_PRESENTATION_LIVE_PREVIEW_MAX_BYTES,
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
    /// Spec: PROTO-API-13
    pub fn new(initial: ToolPresentation) -> Self {
        Self {
            handle: ToolPresentationHandle::new(initial),
        }
    }

    /// Returns another tool-facing handle sharing this invocation's inner state.
    ///
    /// Spec: PROTO-API-13
    pub fn handle(&self) -> ToolPresentationHandle {
        self.handle.clone()
    }

    /// Seals this invocation once with a terminal status and elapsed milliseconds.
    ///
    /// A `Running` status is rejected without sealing. The provided result contributes only the
    /// display body and truncation flag to non-reference presentations; the summary never copies
    /// the body, and a mismatched call identity never injects foreign content. Missing results
    /// (including unknown settlement) never invent one.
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
        let mut inner = self.handle.lock();
        if inner.sealed {
            return None;
        }
        let elapsed_ms = u64::try_from(inner.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        inner.presentation.status = status;
        if inner.summary_override.is_none() {
            inner.presentation.summary = status.label().to_string();
        }
        match result {
            Some(result) if result.call_id == inner.presentation.call_id => {
                inner.presentation.truncated = result.truncated;
                if inner.presentation.mode == ToolPresentationMode::Reference {
                    inner.presentation.content = None;
                } else {
                    inner.presentation.content = Some(result.output.clone());
                }
            }
            _ if inner.presentation.mode == ToolPresentationMode::Reference => {
                inner.presentation.content = None;
            }
            _ => {}
        }
        inner.presentation.duration_ms = Some(elapsed_ms);
        inner.presentation.revision = inner.presentation.revision.saturating_add(1);
        inner.sealed = true;
        Some(inner.presentation.clone())
    }
}

impl Deref for ToolPresentationOwner {
    type Target = ToolPresentationHandle;

    fn deref(&self) -> &Self::Target {
        &self.handle
    }
}

/// One ordered page of tool-presentation snapshots.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolPresentationPage {
    pub items: Vec<ToolPresentation>,
    pub next_cursor: Option<String>,
}

/// One UTF-8 byte-paged content view of a tool-presentation snapshot.
///
/// Spec: PROTO-API-13
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolPresentationDetail {
    pub presentation: ToolPresentation,
    pub next_offset: Option<usize>,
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

/// Pure UTF-8 byte-range projection of one presentation's content.
///
/// Byte offsets must fall on UTF-8 code-point boundaries and limits must be in `1..=16384`.
/// Reference presentations never expose a canonical bridge body, and a body whose first code
/// point cannot fit in the requested byte limit is rejected rather than split or stalled.
/// Only the requested slice is cloned into the returned presentation.
///
/// Spec: PROTO-API-13
pub fn tool_presentation_detail(
    row: &ToolPresentation,
    offset: usize,
    limit: usize,
) -> CoreResult<ToolPresentationDetail> {
    let content = if row.mode == ToolPresentationMode::Reference {
        None
    } else {
        row.content.as_deref()
    };
    detail_from_summary(summary_without_body(row), content, offset, limit)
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
            next_offset: None,
        });
    };

    let length = content.len();
    if offset > length {
        return Err(tool_presentation_error(
            "invalid tool presentation detail offset",
        ));
    }
    if !content.is_char_boundary(offset) {
        return Err(tool_presentation_error(
            "tool presentation detail offset splits a UTF-8 code point",
        ));
    }
    let mut end = offset.saturating_add(limit).min(length);
    while end > offset && !content.is_char_boundary(end) {
        end -= 1;
    }
    if end == offset && offset < length {
        return Err(tool_presentation_error(
            "tool presentation detail limit splits a UTF-8 code point",
        ));
    }
    presentation.content = Some(content[offset..end].to_string());
    let next_offset = (end < length).then_some(end);
    Ok(ToolPresentationDetail {
        presentation,
        next_offset,
    })
}

fn summary_without_body(row: &ToolPresentation) -> ToolPresentation {
    ToolPresentation {
        session_id: row.session_id.clone(),
        agent_id: row.agent_id.clone(),
        turn_id: row.turn_id.clone(),
        execution_id: row.execution_id.clone(),
        call_id: row.call_id.clone(),
        name: row.name.clone(),
        title: row.title.clone(),
        summary: row.summary.clone(),
        is_root: row.is_root,
        truncated: row.truncated,
        revision: row.revision,
        mode: row.mode,
        status: row.status,
        references: row.references.clone(),
        parent_execution_id: row.parent_execution_id.clone(),
        content: None,
        duration_ms: row.duration_ms,
        turn_interval: row.turn_interval.clone(),
    }
}

fn tool_presentation_error(message: &'static str) -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: message.to_string(),
    }
}

fn fallback_title(name: &str) -> String {
    if name.is_empty() {
        "tool".to_string()
    } else {
        name.to_string()
    }
}

fn append_utf8_tail(target: &mut String, text: &str, max_bytes: usize) {
    if text.len() >= max_bytes {
        let mut start = text.len() - max_bytes;
        while start < text.len() && !text.is_char_boundary(start) {
            start += 1;
        }
        target.clear();
        target.push_str(&text[start..]);
        return;
    }
    target.push_str(text);
    if target.len() > max_bytes {
        let mut cut = target.len() - max_bytes;
        while cut < target.len() && !target.is_char_boundary(cut) {
            cut += 1;
        }
        target.drain(..cut);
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
    summary: &'a str,
    is_root: bool,
    truncated: bool,
    revision: u64,
    mode: ToolPresentationMode,
    status: ToolPresentationStatus,
    references: &'a [ToolReference],
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_execution_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolPresentationMetadata {
    version: u32,
    session_id: SessionId,
    agent_id: AgentId,
    turn_id: TurnId,
    execution_id: String,
    call_id: String,
    name: String,
    title: String,
    summary: String,
    is_root: bool,
    truncated: bool,
    revision: u64,
    mode: ToolPresentationMode,
    status: ToolPresentationStatus,
    references: Vec<ToolReference>,
    #[serde(default)]
    parent_execution_id: Option<String>,
    #[serde(default)]
    duration_ms: Option<u64>,
}

fn project_history(
    session_id: &SessionId,
    messages: &[DialogMessage],
    include_body: bool,
) -> Vec<ToolPresentation> {
    let mut presentations = Vec::new();
    let mut legacy_occurrences: HashMap<u64, u32> = HashMap::new();

    for message in messages {
        if message.role != Role::Tool {
            continue;
        }
        if let Some(presentation) =
            metadata_presentation(Some(session_id), message, include_body)
        {
            presentations.push(presentation);
            continue;
        }
        let identity = legacy_identity_hash(session_id, message);
        let occurrence = legacy_occurrences.entry(identity).or_insert(0);
        let ordinal = *occurrence;
        *occurrence = ordinal.saturating_add(1);
        presentations.push(legacy_presentation(
            session_id,
            message,
            identity,
            ordinal,
            include_body,
        ));
    }

    presentations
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
        summary: metadata.summary,
        is_root: metadata.is_root,
        truncated: metadata.truncated,
        revision: metadata.revision,
        mode: metadata.mode,
        status: metadata.status,
        references: metadata.references,
        parent_execution_id: metadata.parent_execution_id,
        content: None,
        duration_ms: metadata.duration_ms,
        turn_interval: None,
    };
    if !presentation.is_valid_linkage() {
        return None;
    }
    if include_body && presentation.mode != ToolPresentationMode::Reference {
        presentation.content = Some(message.content.clone());
    }
    Some(presentation)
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
    ToolPresentation {
        session_id: session_id.clone(),
        agent_id: AgentId::new("legacy"),
        turn_id: TurnId::new("legacy"),
        execution_id,
        call_id: message.tool_call_id.clone().unwrap_or_default(),
        name: "tool".to_string(),
        title: "tool".to_string(),
        summary: status.label().to_string(),
        is_root: true,
        truncated: false,
        revision: 0,
        mode: ToolPresentationMode::Collapsible,
        status,
        references: Vec::new(),
        parent_execution_id: None,
        content: if include_body {
            Some(message.content.clone())
        } else {
            None
        },
        duration_ms: None,
        turn_interval: None,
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
