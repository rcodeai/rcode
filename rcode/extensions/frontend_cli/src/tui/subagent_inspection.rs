use super::*;
use super::transcript_reading::{TranscriptAnchor, TranscriptReading};
use rcode_protocol::{ContextMode, SubagentActivity, SubagentView};

/// CLI-API-07: keep child metadata pinned over the shared transcript projection.
pub(super) struct SubagentInspection {
    child_agent_id: AgentId,
    summary: Option<SubagentSummary>,
    view: Option<SubagentView>,
    pub(super) transcript: Box<TuiModel>,
}

impl SubagentInspection {
    pub(super) fn new(
        parent: &TuiModel,
        view: &SubagentView,
        previous: Option<&Self>,
    ) -> Self {
        let mut transcript = new_child_transcript(parent);

        let session_id = view_session_id(view)
            .unwrap_or_else(|| SessionId(String::new()));
        let messages = view
            .messages
            .iter()
            .map(rcode_protocol::SubagentMessage::to_dialog)
            .collect::<Vec<_>>();
        seed_transcript_history_with_child_agent(
            &mut transcript.lines,
            &mut transcript.stream_open,
            &mut transcript.streams,
            &mut transcript.current_history_seeded,
            &transcript.prompt_text,
            &session_id,
            &messages,
            &[],
            transcript.highlight,
            Some(&view.summary.child_agent_id),
        );

        let turn_id = view_turn_id(view);
        for activity in &view.live {
            match activity {
                SubagentActivity::Message(message) => {
                    let message = message.to_dialog();
                    let anchor = inspected_final_anchor(
                        &message,
                        &session_id,
                        &view.summary.child_agent_id,
                    );
                    append_dialog_message(
                        &mut transcript.lines,
                        &mut transcript.stream_open,
                        &mut transcript.streams,
                        &transcript.prompt_text,
                        &message,
                        anchor,
                        transcript.highlight,
                    );
                }
                SubagentActivity::Thinking(text) => push_thinking_transcript(
                    &mut transcript.lines,
                    &mut transcript.streams,
                    &turn_id,
                    text,
                    transcript.highlight,
                ),
                SubagentActivity::Answer(text) => {
                    push_answer_transcript(
                        &mut transcript.lines,
                        &mut transcript.streams,
                        &turn_id,
                        text,
                        true,
                        transcript.highlight,
                        None,
                        None,
                    );
                }
                SubagentActivity::Error(message) => {
                    let notice = crate::display::llm_error_notice(message, false);
                    push_transcript(
                        &mut transcript.lines,
                        &mut transcript.stream_open,
                        &mut transcript.streams,
                        OutputKind::Error,
                        &notice,
                        false,
                        transcript.highlight,
                    );
                }
                SubagentActivity::ToolStarted { call_id, name } => {
                    if transcript.show_tool_output {
                        let notice = crate::display::tool_started_notice(name);
                        push_tool_transcript(
                            &mut transcript.lines,
                            &mut transcript.streams,
                            &turn_id,
                            call_id,
                            OutputKind::Content,
                            &notice,
                            false,
                            transcript.highlight,
                        );
                    }
                }
                SubagentActivity::ToolChunk {
                    call_id,
                    stream,
                    text,
                } => {
                    if transcript.show_tool_output {
                        push_tool_transcript(
                            &mut transcript.lines,
                            &mut transcript.streams,
                            &turn_id,
                            call_id,
                            if stream == "stderr" {
                                OutputKind::Error
                            } else {
                                OutputKind::Content
                            },
                            text,
                            true,
                            transcript.highlight,
                        );
                    }
                }
                SubagentActivity::ToolCompleted {
                    call_id,
                    name,
                    is_error,
                    content,
                    duration_ms,
                    delegated,
                    ..
                } => {
                    if let Some((kind, notice)) = crate::display::tool_completed_notice(
                        name,
                        *is_error,
                        content,
                        *duration_ms,
                        transcript.show_tool_output,
                        *delegated,
                    ) {
                        push_tool_transcript(
                            &mut transcript.lines,
                            &mut transcript.streams,
                            &turn_id,
                            call_id,
                            kind,
                            &notice,
                            false,
                            transcript.highlight,
                        );
                    }
                    finish_tool_transcript(
                        &mut transcript.lines,
                        &mut transcript.streams,
                        &turn_id,
                        call_id,
                        transcript.highlight,
                    );
                }
            }
        }
        hydrate_metrics_in(
            &transcript.lines,
            &mut transcript.streams,
            &session_id,
            &view.metrics,
            &transcript.turn_footer,
        );
        transcript.projection.invalidate();
        if let Some(previous) = previous.filter(|previous| {
            previous.child_agent_id == view.summary.child_agent_id
        }) {
            transcript.reading = remap_reading(&previous.transcript, &transcript);
        }

        Self {
            child_agent_id: view.summary.child_agent_id.clone(),
            summary: Some(view.summary.clone()),
            view: Some(view.clone()),
            transcript,
        }
    }
    pub(super) fn pending(
        parent: &TuiModel,
        child_agent_id: AgentId,
        summary: Option<SubagentSummary>,
    ) -> Self {
        let mut transcript = new_child_transcript(parent);
        push_transcript(
            &mut transcript.lines,
            &mut transcript.stream_open,
            &mut transcript.streams,
            OutputKind::Notice,
            "Loading child conversation...",
            false,
            transcript.highlight,
        );
        transcript.projection.invalidate();
        let summary = summary.filter(|summary| &summary.child_agent_id == &child_agent_id);
        Self {
            child_agent_id,
            summary,
            view: None,
            transcript,
        }
    }

    pub(super) fn child_agent_id(&self) -> &AgentId {
        &self.child_agent_id
    }

    #[cfg(test)]
    pub(super) fn is_pending(&self) -> bool {
        self.view.is_none()
    }

    pub(super) fn sync_summary(&mut self, summary: &SubagentSummary) -> bool {
        if &summary.child_agent_id != &self.child_agent_id
            || self.summary.as_ref() == Some(summary)
        {
            return false;
        }
        self.summary = Some(summary.clone());
        if let Some(view) = self.view.as_mut() {
            view.summary = summary.clone();
        }
        true
    }

    pub(super) fn header_lines(&self, width: usize) -> Vec<Line<'static>> {
        let width = width.max(1);
        let child_id = safe_status_value(&self.child_agent_id.0);
        let role = self
            .summary
            .as_ref()
            .and_then(|summary| summary.role.as_deref())
            .map(safe_status_value)
            .unwrap_or_else(|| Cow::Borrowed("subagent"));
        let mut rows = Vec::new();
        let first = format!("{} · {}", role, child_id);
        rows.extend(wrap_str_words(&first, width).into_iter().map(|row| {
            Line::from(Span::styled(
                row.to_owned(),
                Style::default().fg(Color::Cyan),
            ))
        }));

        if let Some(summary) = self.summary.as_ref() {
            let parent_id = safe_status_value(&summary.parent_agent_id.0);
            let context = match summary.context_mode {
                ContextMode::Isolated => "isolated",
                ContextMode::ForkedSnapshot => "forked snapshot",
                ContextMode::SharedWorkspace => "shared workspace",
            };
            let status = if summary.running {
                "running"
            } else {
                "not running"
            };
            let descriptor = format!(
                "Parent: {} · Context: {} · Status: {}",
                parent_id, context, status
            );
            rows.extend(wrap_str_words(&descriptor, width).into_iter().map(|row| {
                Line::from(Span::styled(
                    row.to_owned(),
                    Style::default().fg(Color::DarkGray),
                ))
            }));
            if let Some(task) = summary.task_summary.as_deref() {
                let task = safe_status_value(task);
                rows.extend(
                    wrap_str_words(&format!("Task: {}", task), width)
                        .into_iter()
                        .map(|row| {
                            Line::from(Span::styled(
                                row.to_owned(),
                                Style::default().fg(Color::Yellow),
                            ))
                        }),
                );
            }
        } else {
            rows.push(Line::from(Span::styled(
                "Loading child metadata",
                Style::default().fg(Color::DarkGray),
            )));
        }
        if self.view.as_ref().is_some_and(|view| view.truncated) {
            rows.push(Line::from(Span::styled(
                "Child display was truncated",
                Style::default().fg(Color::Yellow),
            )));
        }
        rows
    }


    pub(super) fn navigate(&mut self, motion: ScrollMotion) -> bool {
        self.transcript.scroll_transcript(motion)
    }

    pub(super) fn render_transcript(&mut self, frame: &mut Frame, area: ratatui::layout::Rect) {
        self.transcript.viewport_width = usize::from(area.width);
        self.transcript.render_transcript(frame, area);
    }

    pub(super) fn sync_display_options(
        &mut self,
        highlight: bool,
        show_thinking: bool,
        show_tool_output: bool,
        notification_grouping: NotificationGrouping,
        hidden_notifications: &[String],
        turn_footer: &[String],
    ) {
        let show_tool_output_changed = self.transcript.show_tool_output != show_tool_output;
        if self.transcript.highlight != highlight {
            self.transcript.highlight = highlight;
            self.transcript.refresh_projection_highlight();
        }
        if self.transcript.show_thinking != show_thinking {
            self.transcript.show_thinking = show_thinking;
            self.transcript.projection.invalidate();
        }
        self.transcript.show_tool_output = show_tool_output;
        if self.transcript.notification_grouping != notification_grouping {
            self.transcript.notification_grouping = notification_grouping;
            self.transcript.projection.invalidate();
        }
        if self.transcript.hidden_notifications.as_slice() != hidden_notifications {
            self.transcript.hidden_notifications.clear();
            self.transcript
                .hidden_notifications
                .extend_from_slice(hidden_notifications);
            self.transcript.projection.invalidate();
        }
        if self.transcript.turn_footer.as_slice() != turn_footer {
            self.transcript.turn_footer.clear();
            self.transcript.turn_footer.extend_from_slice(turn_footer);
            self.transcript.refresh_all_turn_footers();
        }
        if show_tool_output_changed {
            let mut parent = TuiModel::new_with_templates(
                &CliConfig::default(),
                &SharedFrontendTemplates::default(),
            );
            parent.prompt = self.transcript.prompt.clone();
            parent.prompt_text = Arc::clone(&self.transcript.prompt_text);
            parent.prompt_explicit = self.transcript.prompt_explicit;
            parent.highlight = highlight;
            parent.show_thinking = show_thinking;
            parent.show_tool_output = show_tool_output;
            parent.notification_grouping = notification_grouping;
            parent.hidden_notifications.clear();
            parent
                .hidden_notifications
                .extend_from_slice(hidden_notifications);
            parent.turn_footer.clear();
            parent.turn_footer.extend_from_slice(turn_footer);
            if let Some(view) = self.view.clone() {
                *self = Self::new(&parent, &view, Some(self));
            }
        }
    }

}
fn new_child_transcript(parent: &TuiModel) -> Box<TuiModel> {
    let mut transcript = Box::new(TuiModel::new_with_templates(
        &CliConfig::default(),
        &SharedFrontendTemplates::default(),
    ));
    transcript.prompt = parent.prompt.clone();
    transcript.prompt_text = Arc::clone(&parent.prompt_text);
    transcript.prompt_explicit = parent.prompt_explicit;
    transcript.highlight = parent.highlight;
    transcript.show_thinking = parent.show_thinking;
    transcript.show_tool_output = parent.show_tool_output;
    transcript.notification_grouping = parent.notification_grouping;
    transcript.hidden_notifications.clone_from(&parent.hidden_notifications);
    transcript.turn_footer.clone_from(&parent.turn_footer);
    transcript
}

fn remap_reading(previous: &TuiModel, replacement: &TuiModel) -> TranscriptReading {
    let TranscriptReading::Manual(anchor) = previous.reading else {
        return TranscriptReading::FollowTail;
    };
    let Some(source_index) = previous.lines.iter().position(|line| {
        line.block == Some(anchor.block) && line.source_line == anchor.source_line
    }) else {
        return TranscriptReading::FollowTail;
    };
    let source = &previous.lines[source_index];
    let source_anchor = answer_anchor(&previous.streams, source);
    let source_prompt = source.prompt.as_ref().map(|prompt| prompt.text.as_str());
    let source_turn = source.turn.as_deref();
    let structure_matches = |candidate: &TuiLine| {
        candidate.kind == source.kind
            && candidate.answer == source.answer
            && candidate.source_line == source.source_line
            && candidate
                .prompt
                .as_ref()
                .map(|prompt| prompt.text.as_str())
                == source_prompt
            && match (source_anchor, answer_anchor(&replacement.streams, candidate)) {
                (Some(source), Some(candidate)) => source == candidate,
                _ => true,
            }
    };
    let exact = unique_matching_anchor(
        replacement,
        anchor.visual_row,
        |candidate| structure_matches(candidate) && candidate.text == source.text,
    );
    if let Some(anchor) = exact {
        return TranscriptReading::Manual(anchor);
    }
    if source_turn.is_some() {
        if let Some(anchor) = unique_matching_anchor(replacement, anchor.visual_row, |candidate| {
            structure_matches(candidate) && candidate.turn.as_deref() == source_turn
        }) {
            return TranscriptReading::Manual(anchor);
        }
    }
    clamped_anchor(replacement, source_index)
        .map_or(TranscriptReading::FollowTail, TranscriptReading::Manual)
}

fn answer_anchor<'a>(
    streams: &'a TranscriptStreams,
    line: &TuiLine,
) -> Option<&'a TurnDisplayAnchor> {
    line.block
        .and_then(|block| streams.answer_blocks.get(&block))
        .and_then(|answer| answer.anchor.as_ref())
}

fn unique_matching_anchor(
    model: &TuiModel,
    visual_row: usize,
    matches: impl Fn(&TuiLine) -> bool,
) -> Option<TranscriptAnchor> {
    let mut found = None;
    for line in model.lines.iter().filter(|line| line.block.is_some() && matches(line)) {
        if found.is_some() {
            return None;
        }
        found = line.block.map(|block| TranscriptAnchor {
            block,
            source_line: line.source_line,
            visual_row,
        });
    }
    found
}

fn clamped_anchor(model: &TuiModel, source_index: usize) -> Option<TranscriptAnchor> {
    if model.lines.is_empty() {
        return None;
    }
    let center = source_index.min(model.lines.len() - 1);
    for distance in 0..model.lines.len() {
        for index in [center.checked_add(distance), center.checked_sub(distance)]
            .into_iter()
            .flatten()
        {
            if let Some(block) = model.lines.get(index).and_then(|line| line.block) {
                return Some(TranscriptAnchor {
                    block,
                    source_line: model.lines[index].source_line,
                    visual_row: 0,
                });
            }
        }
    }
    None
}


fn view_session_id(view: &SubagentView) -> Option<SessionId> {
    view.messages
        .iter()
        .find_map(|message| message.anchor.as_ref().map(|anchor| anchor.session_id.clone()))
        .or_else(|| {
            view.live.iter().find_map(|activity| match activity {
                SubagentActivity::Message(message) => message
                    .anchor
                    .as_ref()
                    .map(|anchor| anchor.session_id.clone()),
                _ => None,
            })
        })
}

fn view_turn_id(view: &SubagentView) -> TurnId {
    let live_message = view.live.iter().rev().find_map(|activity| match activity {
        SubagentActivity::Message(message) => Some(message),
        _ => None,
    });
    live_message
        .filter(|message| message.role == rcode_protocol::Role::Assistant)
        .and_then(|message| {
            message
                .thinking
                .as_ref()
                .map(|thinking| thinking.turn_id.clone())
                .or_else(|| message.anchor.as_ref().map(|anchor| anchor.turn_id.clone()))
        })
        .unwrap_or_else(|| TurnId(format!("subagent:{}", view.summary.child_agent_id.0)))
}

fn inspected_final_anchor(
    message: &rcode_protocol::DialogMessage,
    session_id: &SessionId,
    child_agent_id: &AgentId,
) -> Option<TurnDisplayAnchor> {
    let anchor = message.turn_display_anchor()?;
    (valid_root_final_anchor(&anchor, session_id)
        || (anchor.agent_id == *child_agent_id && valid_child_final_anchor(&anchor, session_id)))
    .then_some(anchor)
}
