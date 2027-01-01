//! Shared CLI output formatting for ordinary events and private child inspection.
//!
//! Spec: CLI-API-03, CLI-API-06

use crate::surface::OutputKind;
use rcode_protocol::{
    InjectionRole, SessionId, ToolPresentation, ToolPresentationDetail, ToolPresentationMode,
    ToolPresentationStatus, ToolReference,
};
use std::collections::HashMap;

pub(crate) const LLM_ERROR_PREFIX: &str = "llm error: ";
pub(crate) const TURN_FAILED_PREFIX: &str = "turn failed: ";
/// Separate notice shown once when a before/after hook changed an invocation
/// (`PROTO-API-13`, `CLI-API-10`). Distinct from any failure reason.
pub(crate) const TOOL_REWRITE_NOTICE: &str = "rewritten by hook";

/// Role-preserving live and replay text for one committed ordinary injection (`CLI-API-03`).
///
/// User content keeps its ordinary user-message rendering; system content shares the system
/// notice row shape used by stored-history replay.
pub(crate) fn committed_injection_text(role: InjectionRole, content: &str) -> String {
    match role {
        InjectionRole::User => content.to_string(),
        InjectionRole::System => format!("[system] {content}"),
    }
}

pub(crate) fn llm_error_notice(message: &str, retryable: bool) -> String {
    if retryable {
        format!("{LLM_ERROR_PREFIX}{message} (retryable)")
    } else {
        format!("{LLM_ERROR_PREFIX}{message}")
    }
}

pub(crate) fn turn_error_notice(message: Option<&str>) -> String {
    match message {
        Some(message) => format!("{TURN_FAILED_PREFIX}{message}"),
        None => format!("{TURN_FAILED_PREFIX}unknown error"),
    }
}


pub(crate) fn tool_started_notice(name: &str) -> String {
    format!("[tool] {name} started")
}

pub(crate) fn tool_completed_notice(
    name: &str,
    is_error: bool,
    output: &str,
    duration_ms: u64,
    show_output: bool,
    delegated: bool,
) -> Option<(OutputKind, String)> {
    if delegated || (!show_output && !is_error) {
        return None;
    }
    if is_error {
        let snippet = if show_output {
            truncate_chars(output, 200)
        } else {
            String::new()
        };
        let text = if !snippet.is_empty() {
            format!("[tool] {name} error: {snippet}")
        } else {
            format!("[tool] {name} error")
        };
        Some((OutputKind::Error, text))
    } else {
        Some((
            OutputKind::Content,
            format!("[tool] {name} ok ({duration_ms} ms)"),
        ))
    }
}

pub(crate) fn tool_status_label(status: ToolPresentationStatus) -> &'static str {
    match status {
        ToolPresentationStatus::Running => "running",
        ToolPresentationStatus::Succeeded => "succeeded",
        ToolPresentationStatus::Failed => "failed",
        ToolPresentationStatus::Cancelled => "cancelled",
        ToolPresentationStatus::OutcomeUnknown => "outcome unknown",
        ToolPresentationStatus::Backgrounded => "backgrounded",
    }
}

pub(crate) fn tool_mode_label(mode: ToolPresentationMode) -> &'static str {
    match mode {
        ToolPresentationMode::Inline => "inline",
        ToolPresentationMode::Collapsible => "collapsible",
        ToolPresentationMode::Stream => "stream",
        ToolPresentationMode::Reference => "reference",
    }
}

pub(crate) fn subagent_status_label(summary: &rcode_protocol::SubagentSummary) -> &'static str {
    if summary.running {
        "running"
    } else if summary.failed == Some(true) {
        "failed"
    } else {
        "not running"
    }
}

pub(crate) fn subagent_retryable(summary: &rcode_protocol::SubagentSummary) -> bool {
    summary.retryable == Some(true)
}

pub(crate) fn subagent_status_with_retry(
    summary: &rcode_protocol::SubagentSummary,
) -> String {
    let mut status = subagent_status_label(summary).to_string();
    if subagent_retryable(summary) {
        status.push_str(" · retryable");
    }
    status
}

#[cfg(feature = "tui")]
pub(crate) fn tool_display_title(presentation: &ToolPresentation) -> String {
    single_line_display_text(&presentation.title)
        .or_else(|| single_line_display_text(&presentation.name))
        .unwrap_or_else(|| "tool".to_string())
}

fn display_labels_equivalent(left: &str, right: &str) -> bool {
    if left.is_ascii() && right.is_ascii() {
        left.eq_ignore_ascii_case(right)
    } else {
        left.to_lowercase() == right.to_lowercase()
    }
}

pub(crate) fn tool_header_names(presentation: &ToolPresentation) -> (String, Option<String>) {
    let title = single_line_display_text(&presentation.title);
    let name = single_line_display_text(&presentation.name);
    match (title, name) {
        (Some(title), Some(name)) if display_labels_equivalent(&title, &name) => (name, None),
        (Some(title), Some(name)) => (title, Some(name)),
        (Some(title), None) => (title, None),
        (None, Some(name)) => (name, None),
        (None, None) => ("tool".to_string(), None),
    }
}

fn tool_header_identity(presentation: &ToolPresentation) -> String {
    let (title, name) = tool_header_names(presentation);
    match name {
        Some(name) => format!("{title} · {name}"),
        None => title,
    }
}

pub(crate) fn tool_display_summary(presentation: &ToolPresentation) -> Option<String> {
    let summary = single_line_display_text(&presentation.summary)?;
    let status = tool_status_label(presentation.status);
    if summary == "outcome_unknown" || display_labels_equivalent(&summary, status) {
        return None;
    }
    let title = single_line_display_text(&presentation.title);
    let name = single_line_display_text(&presentation.name);
    let duplicates_identity = title
        .iter()
        .chain(name.iter())
        .any(|label| display_labels_equivalent(&summary, label));
    let duplicates_fallback = title.is_none()
        && name.is_none()
        && display_labels_equivalent(&summary, "tool");
    (!duplicates_identity && !duplicates_fallback).then_some(summary)
}

/// Terminal-safe single-line compact invocation target (`PROTO-API-13`).
pub(crate) fn tool_header_target(presentation: &ToolPresentation) -> Option<String> {
    presentation
        .target
        .as_deref()
        .and_then(single_line_display_text)
}

/// Terminal-safe single-line provider header suffix (`PROTO-API-13`).
pub(crate) fn tool_header_suffix(presentation: &ToolPresentation) -> Option<String> {
    presentation
        .result_header_suffix
        .as_deref()
        .and_then(single_line_display_text)
}

pub(crate) fn tool_reference_ids(presentation: &ToolPresentation) -> Vec<String> {
    presentation
        .references
        .iter()
        .map(|reference| {
            let ToolReference::Subagent { child_agent_id } = reference;
            single_line_display_text(&child_agent_id.0)
                .unwrap_or_else(|| child_agent_id.0.clone())
        })
        .collect()
}

pub(crate) fn plain_tool_presentation(
    presentation: &ToolPresentation,
    show_tool_output: bool,
) -> Option<(OutputKind, String)> {
    plain_tool_presentation_for(presentation, show_tool_output, true)
}

fn plain_tool_presentation_for(
    presentation: &ToolPresentation,
    _show_tool_output: bool,
    require_root: bool,
) -> Option<(OutputKind, String)> {
    if require_root && !presentation.is_root {
        return None;
    }
    let title = tool_header_identity(presentation);
    let mut line = match presentation.status {
        ToolPresentationStatus::Running => format!("[tool] {title} started"),
        ToolPresentationStatus::Succeeded => match presentation.duration_ms {
            Some(duration_ms) => format!("[tool] {title} ok ({duration_ms} ms)"),
            None => format!("[tool] {title} ok"),
        },
        ToolPresentationStatus::Failed => format!("[tool] {title} error"),
        ToolPresentationStatus::Cancelled => format!("[tool] {title} cancelled"),
        ToolPresentationStatus::OutcomeUnknown => {
            format!("[tool] {title} outcome unknown")
        }
        ToolPresentationStatus::Backgrounded => format!("[tool] {title} backgrounded"),
    };
    if let Some(summary) = tool_display_summary(presentation) {
        line.push_str(" · ");
        line.push_str(&summary);
    }
    if let Some(target) = tool_header_target(presentation) {
        line.push_str(" · ");
        line.push_str(&target);
    }
    if let Some(suffix) = tool_header_suffix(presentation) {
        line.push_str(" · ");
        line.push_str(&suffix);
    }
    if presentation.hook_rewritten && presentation.status != ToolPresentationStatus::Running {
        line.push('\n');
        line.push_str("[tool] ");
        line.push_str(&title);
        line.push_str(" · ");
        line.push_str(TOOL_REWRITE_NOTICE);
    }
    let kind = if presentation.status == ToolPresentationStatus::Failed {
        OutputKind::Error
    } else {
        OutputKind::Content
    };
    Some((kind, line))
}

fn plain_tool_duration(duration_ms: u64) -> String {
    format!("{duration_ms} ms")
}

pub(crate) fn tool_presentation_list_line(presentation: &ToolPresentation) -> String {
    tool_presentation_list_line_with_duration(presentation, plain_tool_duration)
}

pub(crate) fn tool_presentation_list_line_with_duration(
    presentation: &ToolPresentation,
    format_duration: impl Fn(u64) -> String,
) -> String {
    let mut parts = vec![
        single_line_display_text(&presentation.execution_id)
            .unwrap_or_else(|| presentation.execution_id.clone()),
        tool_header_identity(presentation),
        tool_status_label(presentation.status).to_string(),
        tool_mode_label(presentation.mode).to_string(),
    ];
    if let Some(summary) = tool_display_summary(presentation) {
        parts.push(summary);
    }
    if let Some(duration_ms) = presentation.duration_ms {
        parts.push(format_duration(duration_ms));
    }
    let references = tool_reference_ids(presentation);
    if !references.is_empty() {
        parts.push(format!("children: {}", references.join(", ")));
    }
    if let Some(target) = tool_header_target(presentation) {
        parts.push(target);
    }
    if let Some(suffix) = tool_header_suffix(presentation) {
        parts.push(suffix);
    }
    parts.join(" · ")
}

pub(crate) fn plain_tool_list(rows: &[ToolPresentation]) -> String {
    if rows.is_empty() {
        return "no tool presentations in the focused session".to_string();
    }
    rows.iter()
        .map(tool_presentation_list_line)
        .collect::<Vec<_>>()
        .join("\n")
}

/// Whether an explicit detail read may expose the invocation's stored content.
///
/// Reference invocations keep their bridge body private, but confirmed failures expose the
/// stored error alongside any typed references (`PROTO-API-13`, `CLI-API-10`).
pub(crate) fn tool_detail_reveals_content(presentation: &ToolPresentation) -> bool {
    presentation.mode != ToolPresentationMode::Reference
        || presentation.status == ToolPresentationStatus::Failed
}

fn push_tool_detail_content(
    lines: &mut Vec<String>,
    content: Option<&str>,
    next_offset: Option<usize>,
) {
    match content {
        Some(content) if !content.is_empty() => {
            lines.push("content:".to_string());
            lines.push(content.to_string());
        }
        _ if next_offset.is_some() => {
            lines.push("(content continues; reopen to load more)".to_string());
        }
        _ => lines.push("(no content)".to_string()),
    }
}

pub(crate) fn tool_detail_lines(detail: &ToolPresentationDetail) -> Vec<String> {
    let presentation = &detail.presentation;
    let mut lines = vec![
        format!(
            "{} · {}",
            tool_header_identity(presentation),
            single_line_display_text(&presentation.execution_id)
                .unwrap_or_else(|| presentation.execution_id.clone())
        ),
        format!(
            "status: {} · mode: {}",
            tool_status_label(presentation.status),
            tool_mode_label(presentation.mode)
        ),
    ];
    if let Some(summary) = tool_display_summary(presentation) {
        lines.push(format!("summary: {summary}"));
    }
    if let Some(duration_ms) = presentation.duration_ms {
        lines.push(format!("duration: {duration_ms} ms"));
    }
    if presentation.truncated
        && presentation.mode != ToolPresentationMode::Reference
    {
        lines.push("truncated: yes".to_string());
    }
    if let Some(target) = tool_header_target(presentation) {
        lines.push(format!("target: {target}"));
    }
    if let Some(suffix) = tool_header_suffix(presentation) {
        lines.push(format!("result suffix: {suffix}"));
    }
    if presentation.hook_rewritten {
        lines.push(TOOL_REWRITE_NOTICE.to_string());
    }
    if let Some(preview) = presentation.preview.as_ref() {
        if let Some(title) = single_line_display_text(&preview.title) {
            lines.push(format!("preview: {title}"));
        }
        if !preview.message.is_empty() {
            lines.push(format!("preview message:\n{}", preview.message));
        }
    }
    for segment in presentation
        .result_segments
        .iter()
        .filter(|segment| !segment.text.trim().is_empty())
    {
        let kind = match segment.format {
            rcode_protocol::TextFormat::Plain => "plain",
            rcode_protocol::TextFormat::Markdown => "markdown",
        };
        lines.push(format!("result {kind}:\n{}", segment.text));
    }
    let references = tool_reference_ids(presentation);
    if presentation.mode == ToolPresentationMode::Reference {
        lines.push("references:".to_string());
        if references.is_empty() {
            lines.push("  (no child references)".to_string());
        } else {
            for child in references {
                lines.push(format!("  child {child} · inspect with /subagent {child}"));
            }
        }
        if tool_detail_reveals_content(presentation) {
            push_tool_detail_content(
                &mut lines,
                presentation.content.as_deref(),
                detail.next_offset_chars,
            );
        }
        return lines;
    }
    if !references.is_empty() {
        lines.push("references:".to_string());
        for child in references {
            lines.push(format!("  child {child} · inspect with /subagent {child}"));
        }
    }
    push_tool_detail_content(
        &mut lines,
        presentation.content.as_deref(),
        detail.next_offset_chars,
    );
    lines
}

pub(crate) fn plain_tool_detail(detail: &ToolPresentationDetail) -> String {
    tool_detail_lines(detail).join("\n")
}

pub(crate) fn truncate_chars(text: &str, max_chars: usize) -> String {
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

pub(crate) fn single_line_display_text(value: &str) -> Option<String> {
    let mut normalized = String::with_capacity(value.len());
    let mut pending_space = false;
    for character in value.chars() {
        if character.is_control() || character.is_whitespace() {
            pending_space = !normalized.is_empty();
        } else {
            if pending_space {
                normalized.push(' ');
                pending_space = false;
            }
            normalized.push(character);
        }
    }
    (!normalized.is_empty()).then_some(normalized)
}

pub(crate) fn plain_subagent_summary(summary: &rcode_protocol::SubagentSummary) -> String {
    let title = summary
        .title
        .as_deref()
        .and_then(single_line_display_text)
        .or_else(|| {
            summary
                .task_summary
                .as_deref()
                .and_then(single_line_display_text)
        });
    let role = summary
        .role
        .as_deref()
        .and_then(single_line_display_text)
        .unwrap_or_else(|| "subagent".to_string());
    let status = subagent_status_label(summary);
    let child_id = single_line_display_text(&summary.child_agent_id.0);
    let mut parts = Vec::with_capacity(5);
    if let Some(title) = title {
        parts.push(title);
    }
    parts.push(role);
    parts.push(status.to_string());
    if subagent_retryable(summary) {
        parts.push("retryable".to_string());
    }
    if let Some(child_id) = child_id {
        parts.push(child_id);
    }
    parts.join(" · ")
}

#[derive(Default)]
struct PlainChildToolState {
    latest: Option<ToolPresentation>,
    printed_start: bool,
    printed_terminal: bool,
}

fn append_plain_child_tool_presentation(
    lines: &mut Vec<String>,
    presentation: &ToolPresentation,
    show_tool_output: bool,
    states: &mut HashMap<String, PlainChildToolState>,
) {
    if presentation.execution_id.is_empty() {
        return;
    }
    let state = states
        .entry(presentation.execution_id.clone())
        .or_default();
    if let Some(latest) = state.latest.as_ref() {
        if !latest.accepts(presentation) {
            return;
        }
    }
    let running = presentation.status == ToolPresentationStatus::Running;
    let should_print = if running {
        !state.printed_start
    } else {
        !state.printed_terminal
    };
    if running {
        state.printed_start = true;
    } else {
        state.printed_terminal = true;
    }
    state.latest = Some(presentation.clone());
    if should_print {
        if let Some((_, text)) =
            plain_tool_presentation_for(presentation, show_tool_output, false)
        {
            if !text.is_empty() {
                lines.push(text);
            }
        }
    }
}

pub(crate) fn plain_subagent_view(
    view: &rcode_protocol::SubagentView,
    show_thinking: bool,
    show_tool_output: bool,
) -> String {
    use rcode_protocol::{ContextMode, Role, SubagentActivity, SubagentMessage};

    fn append_message(
        lines: &mut Vec<String>,
        message: &SubagentMessage,
        show_thinking: bool,
        show_tool_output: bool,
        tool_states: &mut HashMap<String, PlainChildToolState>,
    ) {
        if matches!(message.role, Role::Tool | Role::System) {
            if let Some(presentation) = message.presentation.as_ref() {
                append_plain_child_tool_presentation(
                    lines,
                    presentation,
                    show_tool_output,
                    tool_states,
                );
                if show_thinking {
                    if let Some(thinking) = message.thinking.as_ref() {
                        lines.push(format!("thinking: {}", thinking.text));
                    }
                }
                return;
            }
            if message.role == Role::Tool {
                let dialog = message.to_dialog();
                if let Some(presentation) = ToolPresentation::history(
                    &SessionId(String::new()),
                    std::slice::from_ref(&dialog),
                )
                .into_iter()
                .next()
                {
                    if let Some((_, text)) =
                        plain_tool_presentation_for(&presentation, show_tool_output, false)
                    {
                        if !text.is_empty() {
                            lines.push(text);
                        }
                    }
                }
                if show_thinking {
                    if let Some(thinking) = message.thinking.as_ref() {
                        lines.push(format!("thinking: {}", thinking.text));
                    }
                }
                return;
            }
        }
        let role = match message.role {
            Role::Assistant => "assistant",
            Role::User => "user",
            Role::System => "system",
            Role::Tool => "tool",
        };
        if !message.content.is_empty() {
            lines.push(format!("{role}: {}", message.content));
        }
        if show_tool_output {
            for name in &message.tool_call_names {
                lines.push(tool_started_notice(name));
            }
        }
        if show_thinking {
            if let Some(thinking) = message.thinking.as_ref() {
                lines.push(format!("thinking: {}", thinking.text));
            }
        }
    }

    let summary = &view.summary;
    let role = summary.role.as_deref().unwrap_or("subagent");
    let context = match summary.context_mode {
        ContextMode::Isolated => "isolated",
        ContextMode::ForkedSnapshot => "forked snapshot",
        ContextMode::SharedWorkspace => "shared workspace",
    };
    let status = subagent_status_with_retry(summary);
    let mut lines = vec![
        format!("{role} · {}", summary.child_agent_id.0),
        format!(
            "Parent: {} · Context: {context} · Status: {status}",
            summary.parent_agent_id.0
        ),
    ];
    if let Some(task) = summary.task_summary.as_deref() {
        lines.push(format!("Task: {task}"));
    }
    if view.truncated {
        lines.push("Child display was truncated".to_string());
    }
    let mut tool_states = HashMap::new();
    for message in &view.messages {
        append_message(
            &mut lines,
            message,
            show_thinking,
            show_tool_output,
            &mut tool_states,
        );
    }
    for activity in &view.live {
        match activity {
            SubagentActivity::Message(message) => append_message(
                &mut lines,
                message,
                show_thinking,
                show_tool_output,
                &mut tool_states,
            ),
            SubagentActivity::Thinking(text) if show_thinking => {
                lines.push(format!("thinking: {text}"))
            }
            SubagentActivity::Thinking(_) => {}
            SubagentActivity::Answer(text) => lines.push(format!("assistant: {text}")),
            SubagentActivity::Error(message) => {
                lines.push(llm_error_notice(message, false));
            }
            SubagentActivity::ToolStarted {
                name, presentation, ..
            } => match presentation {
                Some(presentation) => append_plain_child_tool_presentation(
                    &mut lines,
                    presentation,
                    show_tool_output,
                    &mut tool_states,
                ),
                None if show_tool_output => lines.push(tool_started_notice(name)),
                None => {}
            },
            SubagentActivity::ToolChunk {
                call_id,
                text,
                presentation,
                ..
            } => match presentation {
                Some(presentation) => append_plain_child_tool_presentation(
                    &mut lines,
                    presentation,
                    show_tool_output,
                    &mut tool_states,
                ),
                None if show_tool_output => lines.push(format!("[tool] {call_id}: {text}")),
                None => {}
            },
            SubagentActivity::ToolCompleted {
                name,
                is_error,
                content,
                duration_ms,
                delegated,
                presentation,
                ..
            } => match presentation {
                Some(presentation) => append_plain_child_tool_presentation(
                    &mut lines,
                    presentation,
                    show_tool_output,
                    &mut tool_states,
                ),
                None => {
                    if let Some((_, notice)) = tool_completed_notice(
                        name,
                        *is_error,
                        content,
                        *duration_ms,
                        show_tool_output,
                        *delegated,
                    ) {
                        lines.push(notice);
                    }
                }
            },
        }
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::{
        plain_subagent_summary, plain_subagent_view, plain_tool_detail, plain_tool_list,
        plain_tool_presentation, tool_detail_lines, tool_display_summary, TOOL_REWRITE_NOTICE,
    };
    use crate::surface::OutputKind;
    use rcode_protocol::{
        AgentId, ContextMode, Role, SessionId, SubagentActivity, SubagentMessage,
        SubagentSummary, SubagentView, ToolPresentation, ToolPresentationDetail,
        ToolPresentationMode, ToolPresentationStatus, ToolPreview, ToolPreviewKind,
        ToolReference, TurnId,
    };

    fn test_presentation(
        execution_id: &str,
        mode: ToolPresentationMode,
        status: ToolPresentationStatus,
        revision: u64,
        content: &str,
        is_root: bool,
    ) -> ToolPresentation {
        ToolPresentation {
            session_id: SessionId::new("s-1"),
            agent_id: AgentId::new("agent-1"),
            turn_id: TurnId::new("t-1"),
            execution_id: execution_id.to_string(),
            call_id: format!("call-{execution_id}"),
            name: "shell".to_string(),
            title: "Shell".to_string(),
            summary: String::new(),
            is_root,
            truncated: false,
            revision,
            mode,
            status,
            references: Vec::new(),
            parent_execution_id: None,
            content: Some(content.to_string()),
            duration_ms: Some(4),
            turn_interval: None,
            preview: None,
            result_segments: Vec::new(),
            result_header_suffix: None,
            target: None,
            hook_rewritten: false,
            consumed_report_execution_ids: Vec::new(),
        }
    }

    fn test_summary() -> SubagentSummary {
        SubagentSummary {
            child_agent_id: AgentId::new("child-1"),
            parent_agent_id: AgentId::new("parent-1"),
            role: Some(" writer\trole ".to_string()),
            title: Some(" Child\n title ".to_string()),
            context_mode: ContextMode::ForkedSnapshot,
            created_at: None,
            resumed_at: None,
            running: true,
            task_summary: Some("task summary".to_string()),
            failed: None,
            retryable: None,
        }
    }

    #[test]
    fn plain_subagent_summary_prefers_title_then_safe_task_fallback() {
        let mut summary = test_summary();

        assert_eq!(
            plain_subagent_summary(&summary),
            "Child title · writer role · running · child-1"
        );

        summary.title = Some(" \t\n ".to_string());
        assert_eq!(
            plain_subagent_summary(&summary),
            "task summary · writer role · running · child-1"
        );

        summary.title = None;
        summary.task_summary = None;
        assert_eq!(
            plain_subagent_summary(&summary),
            "writer role · running · child-1"
        );
    }

    #[test]
    fn subagent_status_shows_failed_and_retryable_independently() {
        let mut summary = test_summary();
        summary.running = false;
        summary.failed = Some(true);
        summary.retryable = None;
        assert_eq!(
            plain_subagent_summary(&summary),
            "Child title · writer role · failed · child-1"
        );

        summary.retryable = Some(true);
        assert!(
            plain_subagent_summary(&summary).contains("writer role · failed · retryable"),
            "{}",
            plain_subagent_summary(&summary)
        );
        let view = SubagentView {
            summary: summary.clone(),
            messages: Vec::new(),
            live: Vec::new(),
            metrics: Vec::new(),
            truncated: false,
        };
        let output = plain_subagent_view(&view, false, true);
        assert!(output.contains("Status: failed · retryable"), "{output}");
        assert!(!output.contains("not running"), "{output}");

        summary.failed = Some(false);
        summary.retryable = Some(true);
        let summary_line = plain_subagent_summary(&summary);
        assert!(summary_line.contains("writer role · not running · retryable"));
        assert!(!summary_line.contains("failed"));

        summary.failed = None;
        summary.retryable = Some(false);
        let summary_line = plain_subagent_summary(&summary);
        assert!(summary_line.contains("writer role · not running"));
        assert!(!summary_line.contains("retryable"));
        assert!(!summary_line.contains("failed"));

        summary.running = true;
        summary.failed = Some(true);
        summary.retryable = Some(true);
        let summary_line = plain_subagent_summary(&summary);
        assert!(summary_line.contains("writer role · running · retryable"));
        assert!(!summary_line.contains("failed"));
    }

    #[test]
    fn plain_tool_presentation_keeps_suffix_at_header_end_and_separate_rewrite_notice() {
        let mut presentation = test_presentation(
            "exec-suffix",
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Failed,
            1,
            "stored failure body",
            true,
        );
        presentation.summary = "permission denied".to_string();
        presentation.result_header_suffix = Some("42 lines".to_string());
        presentation.target = Some("src/main.rs:10@301-600".to_string());
        presentation.hook_rewritten = true;
        let (kind, text) = plain_tool_presentation(&presentation, true)
            .expect("failed presentation with suffix renders");
        assert_eq!(kind, OutputKind::Error);
        let mut lines = text.lines();
        let header = lines.next().expect("header line");
        assert!(
            header.ends_with(" · permission denied · src/main.rs:10@301-600 · 42 lines"),
            "{text}"
        );
        assert!(!header.contains(TOOL_REWRITE_NOTICE), "{text}");
        assert_eq!(lines.collect::<Vec<_>>(), vec!["[tool] shell · rewritten by hook"]);

        let mut running = presentation.clone();
        running.status = ToolPresentationStatus::Running;
        let (_, running_text) = plain_tool_presentation(&running, true)
            .expect("running presentation renders once");
        assert!(!running_text.contains(TOOL_REWRITE_NOTICE), "{running_text}");

        let list = plain_tool_list(std::slice::from_ref(&presentation));
        assert!(list.ends_with(" · src/main.rs:10@301-600 · 42 lines"), "{list}");
        let detail = plain_tool_detail(&ToolPresentationDetail {
            presentation,
            next_offset_chars: None,
        });
        let target = detail.find("target: src/main.rs:10@301-600").expect("detail target");
        let suffix = detail.find("result suffix: 42 lines").expect("detail suffix");
        assert!(target < suffix, "{detail}");
        assert!(detail.contains(TOOL_REWRITE_NOTICE), "{detail}");
    }

    #[test]
    fn plain_tool_rows_place_target_before_suffix_for_running_failed_and_legacy() {
        let mut running = test_presentation(
            "exec-target-running",
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Running,
            0,
            "body",
            true,
        );
        running.name = "read".to_string();
        running.title = "Read file".to_string();
        running.summary = "loading".to_string();
        running.target = Some("notes.txt:10@301-600".to_string());
        running.result_header_suffix = Some("3 lines".to_string());
        running.duration_ms = None;
        let (kind, line) = plain_tool_presentation(&running, false)
            .expect("running presentation with target renders");
        assert_eq!(kind, OutputKind::Content);
        assert_eq!(
            line,
            "[tool] Read file · read started · loading · notes.txt:10@301-600 · 3 lines"
        );
        assert_eq!(line.matches("Read file").count(), 1, "{line}");
        assert_eq!(line.matches("· read").count(), 1, "{line}");

        let mut failed = running.clone();
        failed.status = ToolPresentationStatus::Failed;
        failed.summary = "permission denied".to_string();
        failed.duration_ms = Some(9);
        let (kind, line) = plain_tool_presentation(&failed, false)
            .expect("failed presentation with target renders");
        assert_eq!(kind, OutputKind::Error);
        assert_eq!(
            line,
            "[tool] Read file · read error · permission denied · notes.txt:10@301-600 · 3 lines"
        );

        let legacy_message = rcode_protocol::DialogMessage {
            id: None,
            role: Role::Tool,
            content: "legacy body".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some("call-legacy".to_string()),
            timestamp_ms: 1,
            extra: serde_json::Map::new(),
        };
        let legacy = ToolPresentation::history(
            &SessionId::new("s-1"),
            std::slice::from_ref(&legacy_message),
        )
        .into_iter()
        .next()
        .expect("legacy tool message projects");
        assert!(legacy.target.is_none());
        let (_, line) = plain_tool_presentation(&legacy, false)
            .expect("legacy presentation renders");
        assert_eq!(line, "[tool] tool ok");
        assert!(!line.contains("tool · tool"), "{line}");
    }

    #[test]
    fn plain_tool_list_and_detail_keep_milliseconds() {
        let presentation = test_presentation(
            "exec-plain",
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Succeeded,
            1,
            "body",
            true,
        );
        let list = plain_tool_list(std::slice::from_ref(&presentation));
        assert!(list.contains(" · 4 ms"), "{list}");
        assert!(!list.contains("0.004 s"), "{list}");

        let detail = plain_tool_detail(&ToolPresentationDetail {
            presentation,
            next_offset_chars: None,
        });
        assert!(detail.contains("duration: 4 ms"), "{detail}");
        assert!(!detail.contains("0.004 s"), "{detail}");
    }

    #[test]
    fn plain_tool_presentation_omits_raw_bodies_previews_and_inline_child_ids() {
        let mut failed_collapsible = test_presentation(
            "exec-fail-collapsible",
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Failed,
            1,
            "collapsible secret body",
            true,
        );
        failed_collapsible.summary = "permission denied".to_string();
        let (kind, text) = plain_tool_presentation(&failed_collapsible, true)
            .expect("root failed collapsible presentation renders");
        assert_eq!(kind, OutputKind::Error);
        assert!(text.contains("[tool] shell error · permission denied"), "{text}");
        assert!(!text.contains("collapsible secret body"), "{text}");

        let mut failed_inline = test_presentation(
            "exec-fail-inline",
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Failed,
            1,
            "inline failure detail",
            true,
        );
        failed_inline.summary = "inline failure summary".to_string();
        let (_, text) = plain_tool_presentation(&failed_inline, true)
            .expect("root failed inline presentation renders");
        assert!(
            text.contains("[tool] shell error · inline failure summary"),
            "{text}"
        );
        assert!(!text.contains("inline failure detail"), "{text}");

        let mut succeeded_inline = test_presentation(
            "exec-inline",
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Succeeded,
            1,
            "raw inline detail",
            true,
        );
        succeeded_inline.preview = Some(ToolPreview {
            title: "Status".to_string(),
            message: "live preview body".to_string(),
            max_lines: 3,
            kind: ToolPreviewKind::Tool,
        });
        succeeded_inline.result_segments = vec![rcode_protocol::ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown,
            text: "**result frame body**".to_string(),
            max_lines: None,
        }];
        let (_, text) = plain_tool_presentation(&succeeded_inline, true)
            .expect("root succeeded inline presentation renders");
        assert!(text.contains("[tool] shell ok (4 ms)"), "{text}");
        for leaked in ["raw inline detail", "live preview body", "result frame body"] {
            assert!(!text.contains(leaked), "{leaked} leaked into: {text}");
        }

        let mut reference = test_presentation(
            "exec-reference",
            ToolPresentationMode::Reference,
            ToolPresentationStatus::Succeeded,
            1,
            "presentation bridge body",
            true,
        );
        reference.name = "subagent".to_string();
        reference.title = "Subagent".to_string();
        reference.references = vec![ToolReference::Subagent {
            child_agent_id: AgentId::new("child-2"),
        }];
        let (_, text) = plain_tool_presentation(&reference, true)
            .expect("root reference presentation renders");
        assert!(text.contains("[tool] subagent ok (4 ms)"), "{text}");
        assert!(!text.contains("child-2"), "{text}");
        assert!(!text.contains("inspect with /subagent"), "{text}");
        assert!(!text.contains("presentation bridge body"), "{text}");

        let child_scoped = test_presentation(
            "exec-child",
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Succeeded,
            1,
            "child body",
            false,
        );
        assert!(plain_tool_presentation(&child_scoped, true).is_none());
    }

    #[test]
    fn plain_failed_reference_detail_shows_stored_error_alongside_references() {
        let reason = "subagent is not registered";
        let mut without_links = test_presentation(
            "exec-fail-reference-nolinks",
            ToolPresentationMode::Reference,
            ToolPresentationStatus::Failed,
            1,
            reason,
            true,
        );
        without_links.name = "resume_subagent".to_string();
        without_links.title = "Resume subagent".to_string();
        without_links.summary = reason.to_string();
        without_links.duration_ms = Some(34);
        let (kind, line) = plain_tool_presentation(&without_links, false)
            .expect("failed reference presentation renders a terminal summary");
        assert_eq!(kind, OutputKind::Error);
        assert_eq!(
            line,
            format!("[tool] Resume subagent · resume_subagent error · {reason}")
        );
        assert_eq!(line.matches(reason).count(), 1, "{line}");
        let detail = plain_tool_detail(&ToolPresentationDetail {
            presentation: without_links,
            next_offset_chars: None,
        });
        let summary_line = format!("summary: {reason}");
        for expected in [
            "Resume subagent",
            "status: failed · mode: reference",
            summary_line.as_str(),
            "duration: 34 ms",
            "references:",
            "(no child references)",
            "content:",
            reason,
        ] {
            assert!(detail.contains(expected), "missing {expected:?} in {detail}");
        }

        let mut with_link = test_presentation(
            "exec-fail-reference-link",
            ToolPresentationMode::Reference,
            ToolPresentationStatus::Failed,
            1,
            "stored failure detail",
            true,
        );
        with_link.name = "resume_subagent".to_string();
        with_link.title = "Resume subagent".to_string();
        with_link.summary = reason.to_string();
        with_link.references = vec![ToolReference::Subagent {
            child_agent_id: AgentId::new("child-7"),
        }];
        let detail = plain_tool_detail(&ToolPresentationDetail {
            presentation: with_link,
            next_offset_chars: None,
        });
        assert!(detail.contains("child child-7"), "{detail}");
        assert!(detail.contains("content:"), "{detail}");
        assert!(detail.contains("stored failure detail"), "{detail}");

        let mut succeeded_reference = test_presentation(
            "exec-succeeded-reference",
            ToolPresentationMode::Reference,
            ToolPresentationStatus::Succeeded,
            1,
            "PRIVATE-BRIDGE-BODY",
            true,
        );
        succeeded_reference.name = "resume_subagent".to_string();
        succeeded_reference.title = "Resume subagent".to_string();
        succeeded_reference.summary = "opened child".to_string();
        let detail = plain_tool_detail(&ToolPresentationDetail {
            presentation: succeeded_reference,
            next_offset_chars: None,
        });
        assert!(detail.contains("references:"), "{detail}");
        assert!(!detail.contains("content:"), "{detail}");
        assert!(!detail.contains("PRIVATE-BRIDGE-BODY"), "{detail}");
    }

    #[test]
    fn plain_subagent_view_uses_typed_presentations_and_merges_live_updates() {
        let mut reference = test_presentation(
            "exec-reference",
            ToolPresentationMode::Reference,
            ToolPresentationStatus::Succeeded,
            1,
            "PRESENTATION BRIDGE BODY",
            false,
        );
        reference.name = "subagent".to_string();
        reference.title = "Subagent".to_string();
        reference.references = vec![ToolReference::Subagent {
            child_agent_id: AgentId::new("child-2"),
        }];
        reference.target = Some("child/src.rs:2@1-4".to_string());
        let historical_reference = SubagentMessage {
            role: Role::Tool,
            content: "BRIDGE LEAK BODY".to_string(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor: None,
            presentation: Some(reference),
        };
        let legacy_tool = SubagentMessage {
            role: Role::Tool,
            content: "LEGACY RAW BODY".to_string(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor: None,
            presentation: None,
        };
        let started = test_presentation(
            "exec-live",
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Running,
            0,
            "starting preview",
            false,
        );
        let mut chunk = test_presentation(
            "exec-live",
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Running,
            1,
            "PARTIAL BRIDGE BODY",
            false,
        );
        chunk.preview = Some(ToolPreview {
            title: "Live".to_string(),
            message: "PREVIEW LEAK BODY".to_string(),
            max_lines: 2,
            kind: ToolPreviewKind::Tool,
        });
        let mut completed = test_presentation(
            "exec-live",
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Succeeded,
            2,
            "final body",
            false,
        );
        completed.summary = "completed summary".to_string();
        completed.result_segments = vec![rcode_protocol::ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown,
            text: "**RESULT FRAME LEAK**".to_string(),
            max_lines: None,
        }];
        let view = SubagentView {
            summary: test_summary(),
            messages: vec![
                SubagentMessage {
                    role: Role::Assistant,
                    content: "working".to_string(),
                    tool_call_names: Vec::new(),
                    thinking: None,
                    anchor: None,
                    presentation: None,
                },
                historical_reference,
                legacy_tool,
            ],
            live: vec![
                SubagentActivity::ToolStarted {
                    call_id: started.call_id.clone(),
                    name: started.name.clone(),
                    presentation: Some(started),
                },
                SubagentActivity::ToolChunk {
                    call_id: chunk.call_id.clone(),
                    stream: "stdout".to_string(),
                    text: "RAW CHUNK LEAK".to_string(),
                    presentation: Some(chunk.clone()),
                },
                SubagentActivity::ToolChunk {
                    call_id: chunk.call_id.clone(),
                    stream: "stdout".to_string(),
                    text: "RAW CHUNK LEAK".to_string(),
                    presentation: Some(chunk),
                },
                SubagentActivity::ToolCompleted {
                    call_id: completed.call_id.clone(),
                    name: completed.name.clone(),
                    is_error: false,
                    content: "raw completion bridge".to_string(),
                    truncated: false,
                    duration_ms: 4,
                    delegated: false,
                    presentation: Some(completed),
                },
            ],
            metrics: Vec::new(),
            truncated: false,
        };

        let output = plain_subagent_view(&view, false, true);
        assert!(output.contains("assistant: working"), "{output}");
        assert!(
            !output.contains("child-2"),
            "transcript tool rows never render inline child IDs: {output}"
        );
        assert!(
            !output.contains("inspect with /subagent"),
            "transcript tool rows never render inline child IDs: {output}"
        );
        assert_eq!(output.matches("[tool] shell started").count(), 1, "{output}");
        assert_eq!(
            output
                .matches("[tool] shell ok (4 ms) · completed summary")
                .count(),
            1,
            "{output}"
        );
        assert!(output.contains("[tool] subagent ok (4 ms)"), "{output}");
        assert!(output.contains("child/src.rs:2@1-4"), "{output}");
        assert!(output.contains("[tool] tool ok"), "{output}");
        for leaked in [
            "BRIDGE LEAK BODY",
            "PRESENTATION BRIDGE BODY",
            "PARTIAL BRIDGE BODY",
            "RAW CHUNK LEAK",
            "raw completion bridge",
            "LEGACY RAW BODY",
            "final body",
            "PREVIEW LEAK BODY",
            "RESULT FRAME LEAK",
        ] {
            assert!(!output.contains(leaked), "{leaked} leaked into: {output}");
        }

        let hidden = plain_subagent_view(&view, false, false);
        assert!(hidden.contains("[tool] shell started"), "{hidden}");
        assert!(
            hidden.contains("[tool] shell ok (4 ms) · completed summary"),
            "{hidden}"
        );
        assert!(hidden.contains("child/src.rs:2@1-4"), "{hidden}");
        assert!(!hidden.contains("final body"), "{hidden}");
        assert!(!hidden.contains("child-2"), "{hidden}");
    }

    #[test]
    fn plain_subagent_view_renders_report_system_message_once_without_raw_system_row() {
        let mut report = test_presentation(
            "bgtask-report:task-1@exec-origin",
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            1,
            "REPORT PRIVATE BODY",
            false,
        );
        report.name = "spawn_subagent".to_string();
        report.title = "Background task".to_string();
        report.summary = "succeeded".to_string();
        report.duration_ms = Some(12);
        let message = SubagentMessage {
            role: Role::System,
            content: "REPORT SYSTEM BODY".to_string(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor: None,
            presentation: Some(report),
        };
        let view = SubagentView {
            summary: test_summary(),
            messages: vec![message],
            live: Vec::new(),
            metrics: Vec::new(),
            truncated: false,
        };
        let output = plain_subagent_view(&view, false, true);
        assert_eq!(
            output
                .matches("[tool] Background task · spawn_subagent ok (12 ms)")
                .count(),
            1,
            "{output}"
        );
        assert!(!output.contains("[system]"), "{output}");
        assert!(!output.contains("system:"), "{output}");
        assert!(!output.contains("REPORT SYSTEM BODY"), "{output}");
        assert!(!output.contains("REPORT PRIVATE BODY"), "{output}");
    }

    #[cfg(feature = "tui")]
    #[test]
    fn tool_header_names_show_tool_name_once_for_absent_or_case_equivalent_title() {
        use super::tool_header_names;

        let mut presentation = test_presentation(
            "exec-header-names",
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            1,
            "body",
            true,
        );
        assert_eq!(
            tool_header_names(&presentation),
            ("shell".to_string(), None),
            "case-equivalent title shows only the tool name"
        );

        presentation.title = "Read file".to_string();
        presentation.name = "read".to_string();
        assert_eq!(
            tool_header_names(&presentation),
            ("Read file".to_string(), Some("read".to_string())),
            "distinct title and tool name are both retained"
        );

        presentation.title = "READ".to_string();
        assert_eq!(
            tool_header_names(&presentation),
            ("read".to_string(), None),
            "case-equivalent title shows the tool name only"
        );

        presentation.title = " \t ".to_string();
        assert_eq!(
            tool_header_names(&presentation),
            ("read".to_string(), None),
            "blank title falls back to the tool name"
        );

        presentation.name = " \n ".to_string();
        assert_eq!(
            tool_header_names(&presentation),
            ("tool".to_string(), None),
            "blank title and name use the safe fallback"
        );
    }

    #[test]
    fn tool_display_summary_omits_status_and_identity_duplicates() {
        let mut presentation = test_presentation(
            "exec-summary",
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            1,
            "body",
            true,
        );
        presentation.summary = "succeeded".to_string();
        assert_eq!(tool_display_summary(&presentation), None);
        presentation.summary = "Succeeded".to_string();
        assert_eq!(tool_display_summary(&presentation), None);
        presentation.summary = "shell".to_string();
        assert_eq!(tool_display_summary(&presentation), None);
        presentation.summary = "Shell".to_string();
        assert_eq!(tool_display_summary(&presentation), None);
        presentation.title = "Read file".to_string();
        presentation.name = "read".to_string();
        presentation.summary = "read a file".to_string();
        assert_eq!(
            tool_display_summary(&presentation),
            Some("read a file".to_string())
        );
        presentation.summary = "Read file".to_string();
        assert_eq!(tool_display_summary(&presentation), None);
        presentation.summary = "read".to_string();
        assert_eq!(tool_display_summary(&presentation), None);
        presentation.status = ToolPresentationStatus::OutcomeUnknown;
        presentation.summary = "outcome_unknown".to_string();
        assert_eq!(tool_display_summary(&presentation), None);
        presentation.title = " \t ".to_string();
        presentation.name = " \n ".to_string();
        presentation.summary = "tool".to_string();
        assert_eq!(tool_display_summary(&presentation), None);
    }

    #[test]
    fn plain_child_tool_failure_keeps_header_reason_once_without_body() {
        let reason = "permission denied";
        let mut failed = test_presentation(
            "exec-child-failed",
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Failed,
            1,
            reason,
            false,
        );
        failed.name = "resume_subagent".to_string();
        failed.title = "Resume subagent".to_string();
        failed.summary = reason.to_string();
        failed.result_segments = vec![rcode_protocol::ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown,
            text: format!("```\n{reason}\n```"),
            max_lines: None,
        }];
        let message = SubagentMessage {
            role: Role::Tool,
            content: "PRIVATE CHILD ERROR BODY".to_string(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor: None,
            presentation: Some(failed),
        };
        let view = SubagentView {
            summary: test_summary(),
            messages: vec![message],
            live: Vec::new(),
            metrics: Vec::new(),
            truncated: false,
        };
        let output = plain_subagent_view(&view, false, true);
        assert_eq!(
            output
                .matches("[tool] Resume subagent · resume_subagent error · permission denied")
                .count(),
            1,
            "{output}"
        );
        assert_eq!(output.matches(reason).count(), 1, "{output}");
        assert!(!output.contains("PRIVATE CHILD ERROR BODY"), "{output}");
    }

    #[test]
    fn plain_segments_stay_out_of_summaries_and_appear_only_in_explicit_detail() {
        let mut completed = test_presentation(
            "exec-plain-segments",
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            1,
            "done summary",
            true,
        );
        completed.name = "shell".to_string();
        completed.title = "shell".to_string();
        completed.summary = "done summary".to_string();
        completed.result_segments = vec![
            rcode_protocol::ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown,
                text: "```bash\nCMD-SEGMENT-SECRET\n```".to_string(),
                max_lines: std::num::NonZeroU16::new(4),
            },
            rcode_protocol::ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown,
                text: "```\nOUTPUT-SEGMENT-SECRET\n```".to_string(),
                max_lines: std::num::NonZeroU16::new(8),
            },
        ];
        for show_tool_output in [false, true] {
            let (_, text) = plain_tool_presentation(&completed, show_tool_output)
                .expect("plain summary renders");
            assert!(text.contains("[tool] shell ok"), "{text}");
            assert!(text.contains("done summary"), "{text}");
            assert!(!text.contains("CMD-SEGMENT-SECRET"), "{text}");
            assert!(!text.contains("OUTPUT-SEGMENT-SECRET"), "{text}");
            assert!(!text.contains("```"), "{text}");
        }

        let detail = ToolPresentationDetail {
            presentation: completed,
            next_offset_chars: None,
        };
        let lines = tool_detail_lines(&detail).join("\n");
        assert!(lines.contains("result markdown:\n```bash\nCMD-SEGMENT-SECRET\n```"), "{lines}");
        assert!(lines.contains("result markdown:\n```\nOUTPUT-SEGMENT-SECRET\n```"), "{lines}");
    }
}
