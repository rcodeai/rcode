//! Shared CLI output formatting for ordinary events and private child inspection.
//!
//! Spec: CLI-API-03, CLI-API-06

use crate::surface::OutputKind;

pub(crate) fn llm_error_notice(message: &str, retryable: bool) -> String {
    if retryable {
        format!("llm error: {message} (retryable)")
    } else {
        format!("llm error: {message}")
    }
}

pub(crate) fn turn_error_notice(message: Option<&str>) -> String {
    match message {
        Some(message) => format!("turn failed: {message}"),
        None => "turn failed: unknown error".to_string(),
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
    let status = if summary.running {
        "running"
    } else {
        "not running"
    };
    let child_id = single_line_display_text(&summary.child_agent_id.0);
    let mut parts = Vec::with_capacity(4);
    if let Some(title) = title {
        parts.push(title);
    }
    parts.push(role);
    parts.push(status.to_string());
    if let Some(child_id) = child_id {
        parts.push(child_id);
    }
    parts.join(" · ")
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
    ) {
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
    let status = if summary.running { "running" } else { "not running" };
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
    for message in &view.messages {
        append_message(&mut lines, message, show_thinking, show_tool_output);
    }
    for activity in &view.live {
        match activity {
            SubagentActivity::Message(message) => {
                append_message(&mut lines, message, show_thinking, show_tool_output)
            }
            SubagentActivity::Thinking(text) if show_thinking => {
                lines.push(format!("thinking: {text}"))
            }
            SubagentActivity::Thinking(_) => {}
            SubagentActivity::Answer(text) => lines.push(format!("assistant: {text}")),
            SubagentActivity::Error(message) => {
                lines.push(llm_error_notice(message, false));
            }
            SubagentActivity::ToolStarted { name, .. } if show_tool_output => {
                lines.push(tool_started_notice(name));
            }
            SubagentActivity::ToolStarted { .. } => {}
            SubagentActivity::ToolChunk {
                call_id, text, ..
            } if show_tool_output => lines.push(format!("[tool] {call_id}: {text}")),
            SubagentActivity::ToolChunk { .. } => {}
            SubagentActivity::ToolCompleted {
                name,
                is_error,
                content,
                duration_ms,
                delegated,
                ..
            } => {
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
        }
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::plain_subagent_summary;
    use rcode_protocol::{AgentId, ContextMode, SubagentSummary};

    #[test]
    fn plain_subagent_summary_prefers_title_then_safe_task_fallback() {
        let mut summary = SubagentSummary {
            child_agent_id: AgentId::new("child-1"),
            parent_agent_id: AgentId::new("parent-1"),
            title: Some(" Child\n title ".to_string()),
            role: Some(" writer\trole ".to_string()),
            context_mode: ContextMode::ForkedSnapshot,
            running: true,
            task_summary: Some("task summary".to_string()),
        };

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
}
