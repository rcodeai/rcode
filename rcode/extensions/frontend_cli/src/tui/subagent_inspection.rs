use super::*;
use super::transcript_reading::{TranscriptAnchor, TranscriptReading};
use rcode_protocol::{ContextMode, SubagentActivity, SubagentView};

/// CLI-API-07: keep child metadata pinned over the shared transcript projection.
pub(super) struct SubagentInspection {
    child_agent_id: AgentId,
    pub(super) summary: Option<SubagentSummary>,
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
        let child_agent_id = &view.summary.child_agent_id;
        let dialogs = view
            .messages
            .iter()
            .map(inspected_dialog)
            .collect::<Vec<_>>();
        seed_inspected_history(
            &mut transcript,
            &session_id,
            child_agent_id,
            &view.messages,
            &dialogs,
        );

        let turn_id = view_turn_id(view);
        for activity in &view.live {
            match activity {
                SubagentActivity::Message(message) => {
                    let dialog = inspected_dialog(message);
                    let anchor = inspected_final_anchor(&dialog, &session_id, child_agent_id)
                        .filter(|anchor| {
                            !transcript.streams.answer_blocks.values().any(|answer| {
                                answer.anchor.as_ref() == Some(anchor)
                            })
                        });
                    append_inspected_message(
                        &mut transcript,
                        message,
                        &dialog,
                        &session_id,
                        anchor,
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
                    transcript.push_session_notice(
                        None,
                        OutputKind::Error,
                        &notice,
                        SessionNoticeOrigin::Llm,
                        true,
                        false,
                    );
                }
                SubagentActivity::ToolStarted {
                    call_id,
                    name,
                    presentation,
                } => {
                    if let Some(presentation) = valid_presentation(presentation.as_ref()) {
                        append_inspected_tool_presentation(&mut transcript, presentation, true);
                    } else if presentation.is_none() && transcript.show_tool_output {
                        let notice = crate::display::tool_started_notice(name);
                        push_inspector_tool_transcript(
                            &mut transcript,
                            &turn_id,
                            call_id,
                            OutputKind::Content,
                            &notice,
                            false,
                        );
                    }
                }
                SubagentActivity::ToolChunk {
                    call_id,
                    stream,
                    text,
                    presentation,
                } => {
                    if let Some(presentation) = valid_presentation(presentation.as_ref()) {
                        append_inspected_tool_presentation(&mut transcript, presentation, true);
                    } else if presentation.is_none() && transcript.show_tool_output {
                        push_inspector_tool_transcript(
                            &mut transcript,
                            &turn_id,
                            call_id,
                            if stream == "stderr" {
                                OutputKind::Error
                            } else {
                                OutputKind::Content
                            },
                            text,
                            true,
                        );
                    }
                }
                SubagentActivity::ToolCompleted {
                    call_id,
                    name,
                    is_error,
                    content,
                    truncated,
                    duration_ms,
                    delegated,
                    presentation,
                    ..
                } => {
                    if let Some(presentation) = valid_presentation(presentation.as_ref()) {
                        append_inspected_tool_presentation(&mut transcript, presentation, true);
                    } else if presentation.is_none() {
                        if let Some((kind, notice)) = crate::display::tool_completed_notice(
                            name,
                            *is_error,
                            content,
                            *duration_ms,
                            transcript.show_tool_output,
                            *delegated,
                        ) {
                            let notice = if *truncated {
                                format!("{notice} (truncated)")
                            } else {
                                notice
                            };
                            push_inspector_tool_transcript(
                                &mut transcript,
                                &turn_id,
                                call_id,
                                kind,
                                &notice,
                                false,
                            );
                        }
                    }
                    finish_inspector_tool_transcript(&mut transcript, &turn_id, call_id);
                }
            }
        }
        let _ = hydrate_metrics_in(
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

    pub(super) fn matches_view(&self, view: &SubagentView) -> bool {
        self.view.as_ref() == Some(view)
    }

    pub(super) fn has_same_view_content(&self, view: &SubagentView) -> bool {
        self.view.as_ref().is_some_and(|current| {
            current.messages == view.messages
                && current.live == view.live
                && current.metrics == view.metrics
                && current.truncated == view.truncated
        })
    }

    pub(super) fn sync_view_summary(&mut self, view: &SubagentView) -> bool {
        if !self.has_same_view_content(view) {
            return false;
        }
        let changed = self.summary.as_ref() != Some(&view.summary)
            || self
                .view
                .as_ref()
                .is_some_and(|current| current.summary != view.summary);
        self.summary = Some(view.summary.clone());
        if let Some(current) = self.view.as_mut() {
            current.summary = view.summary.clone();
        }
        changed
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
        let title = self
            .summary
            .as_ref()
            .and_then(|summary| summary.title.as_deref())
            .and_then(crate::display::single_line_display_text);
        let mut rows = Vec::new();
        let first = match title {
            Some(title) => format!("{title} · {role} · {child_id}"),
            None => format!("{role} · {child_id}"),
        };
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
            let status = crate::display::subagent_status_with_retry(summary);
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
        self.transcript.render_transcript(frame, area);
    }

    pub(super) fn sync_display_options(
        &mut self,
        highlight: bool,
        show_thinking: bool,
        show_tool_output: bool,
        tool_result_mode: ToolResultMode,
        notification_grouping: NotificationGrouping,
        merge_notifications: bool,
        hidden_notifications: &[String],
        turn_footer: &[String],
    ) -> bool {
        let mut changed = false;
        let show_tool_output_changed = self.transcript.show_tool_output != show_tool_output;
        changed |= show_tool_output_changed;
        if self.transcript.tool_result_mode != tool_result_mode {
            self.transcript.set_tool_result_mode(tool_result_mode);
            changed = true;
        }
        if self.transcript.highlight != highlight {
            self.transcript.highlight = highlight;
            self.transcript.refresh_projection_highlight();
            changed = true;
        }
        if self.transcript.show_thinking != show_thinking {
            self.transcript.show_thinking = show_thinking;
            self.transcript.projection.invalidate();
            changed = true;
        }
        self.transcript.show_tool_output = show_tool_output;
        if self.transcript.notification_grouping != notification_grouping {
            self.transcript.notification_grouping = notification_grouping;
            self.transcript.projection.invalidate();
            changed = true;
        }
        if self.transcript.merge_notifications != merge_notifications {
            self.transcript.merge_notifications = merge_notifications;
            self.transcript.projection.invalidate();
            changed = true;
        }
        if self.transcript.hidden_notifications.as_slice() != hidden_notifications {
            self.transcript.hidden_notifications.clear();
            self.transcript
                .hidden_notifications
                .extend_from_slice(hidden_notifications);
            self.transcript.projection.invalidate();
            changed = true;
        }
        if self.transcript.turn_footer.as_slice() != turn_footer {
            self.transcript.turn_footer.clear();
            self.transcript.turn_footer.extend_from_slice(turn_footer);
            self.transcript.refresh_all_turn_footers();
            changed = true;
        }
        if show_tool_output_changed {
            let mut parent = TuiModel::new_with_templates(
                &CliConfig::default(),
                &SharedFrontendTemplates::default(),
            );
            parent.prompt = self.transcript.prompt.clone();
            parent.prompt_text = Arc::clone(&self.transcript.prompt_text);
            parent.prompt_explicit = self.transcript.prompt_explicit;
            parent.prompt_config = self.transcript.prompt_config.clone();
            parent.prompt_templates = Arc::clone(&self.transcript.prompt_templates);
            parent.prompt_scroll = self.transcript.prompt_scroll;
            parent.highlight = highlight;
            parent.show_thinking = show_thinking;
            parent.show_tool_output = show_tool_output;
            parent.tool_result_mode = tool_result_mode;
            parent.config_tool_result_mode = tool_result_mode;
            parent.notification_grouping = notification_grouping;
            parent.merge_notifications = merge_notifications;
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
        changed
    }

}
fn valid_presentation(presentation: Option<&ToolPresentation>) -> Option<&ToolPresentation> {
    presentation.filter(|presentation| !presentation.execution_id.is_empty())
}

fn inspected_dialog(message: &rcode_protocol::SubagentMessage) -> rcode_protocol::DialogMessage {
    if matches!(
        message.role,
        rcode_protocol::Role::Tool | rcode_protocol::Role::System
    ) && valid_presentation(message.presentation.as_ref()).is_some()
    {
        return rcode_protocol::DialogMessage {
            id: None,
            role: message.role,
            content: String::new(),
            tool_calls: Vec::new(),
            tool_call_id: None,
            timestamp_ms: 0,
            extra: serde_json::Map::new(),
        };
    }
    message.to_dialog()
}

fn seed_inspected_history(
    transcript: &mut TuiModel,
    session_id: &SessionId,
    child_agent_id: &AgentId,
    messages: &[rcode_protocol::SubagentMessage],
    dialogs: &[rcode_protocol::DialogMessage],
) {
    if transcript.current_history_seeded {
        return;
    }
    transcript.current_history_seeded = true;
    if transcript.lines.is_empty() {
        let roots = root_input_anchors(session_id, dialogs);
        let root_finals = unique_root_final_anchors(session_id, dialogs, &roots, &[]);
        let child_finals = unique_child_final_anchors(session_id, dialogs, child_agent_id);
        for (index, message) in messages.iter().enumerate() {
            let dialog = &dialogs[index];
            let final_anchor = root_finals
                .get(&index)
                .cloned()
                .or_else(|| child_finals.get(&index).cloned());
            append_inspected_message(transcript, message, dialog, session_id, final_anchor);
        }
        finish_transcript_block(
            &mut transcript.lines,
            &mut transcript.streams,
            transcript.highlight,
        );
    }
    let trimmed = trim_transcript_lines(&mut transcript.lines, &mut transcript.streams, None);
    apply_trim(
        &mut transcript.lines,
        &mut transcript.streams,
        trimmed,
        transcript.highlight,
        None,
    );
}

fn append_inspected_message(
    transcript: &mut TuiModel,
    message: &rcode_protocol::SubagentMessage,
    dialog: &rcode_protocol::DialogMessage,
    session_id: &SessionId,
    anchor: Option<TurnDisplayAnchor>,
) {
    if matches!(
        message.role,
        rcode_protocol::Role::Tool | rcode_protocol::Role::System
    ) {
        match message.presentation.as_ref() {
            Some(presentation) => {
                if let Some(presentation) = valid_presentation(Some(presentation)) {
                    append_inspected_tool_presentation(transcript, presentation, false);
                }
                return;
            }
            None if message.role == rcode_protocol::Role::Tool => {
                if let Some(presentation) =
                    ToolPresentation::history(session_id, std::slice::from_ref(dialog))
                        .into_iter()
                        .next()
                {
                    append_inspected_tool_presentation(transcript, &presentation, false);
                }
                return;
            }
            None => {}
        }
    }
    append_dialog_message(
        &mut transcript.lines,
        &mut transcript.stream_open,
        &mut transcript.streams,
        dialog,
        anchor,
        transcript.highlight,
        None,
        false,
        &transcript.turn_footer,
    );
}

fn append_inspected_tool_presentation(
    transcript: &mut TuiModel,
    presentation: &ToolPresentation,
    live: bool,
) -> bool {
    let merged = merge_tool_presentation_in(
        &mut transcript.lines,
        &mut transcript.streams,
        presentation,
        false,
        live,
        transcript.highlight,
        &transcript.turn_footer,
    );
    if merged {
        finish_transcript_block(
            &mut transcript.lines,
            &mut transcript.streams,
            transcript.highlight,
        );
    }
    merged
}

fn new_child_transcript(parent: &TuiModel) -> Box<TuiModel> {
    let mut transcript = Box::new(TuiModel::new_with_templates(
        &CliConfig::default(),
        &SharedFrontendTemplates::default(),
    ));
    transcript.prompt = parent.prompt.clone();
    transcript.prompt_text = Arc::clone(&parent.prompt_text);
    transcript.prompt_explicit = parent.prompt_explicit;
    transcript.prompt_config = parent.prompt_config.clone();
    transcript.prompt_templates = Arc::clone(&parent.prompt_templates);
    transcript.prompt_scroll = parent.prompt_scroll;
    transcript.highlight = parent.highlight;
    transcript.show_thinking = parent.show_thinking;
    transcript.show_tool_output = parent.show_tool_output;
    transcript.tool_result_mode = parent.tool_result_mode;
    transcript.config_tool_result_mode = parent.config_tool_result_mode;
    transcript.notification_grouping = parent.notification_grouping;
    transcript.merge_notifications = parent.merge_notifications;
    transcript.hidden_notifications.clone_from(&parent.hidden_notifications);
    transcript.turn_footer.clone_from(&parent.turn_footer);
    transcript.tool_spinner_frame = parent.tool_spinner_frame;
    transcript
}
fn push_inspector_tool_transcript(
    transcript: &mut TuiModel,
    turn_id: &TurnId,
    call_id: &str,
    kind: OutputKind,
    content: &str,
    stream_chunk: bool,
) {
    let line_kind = match kind {
        OutputKind::Error => LineKind::Error,
        OutputKind::Notice => LineKind::Notice,
        OutputKind::Content => LineKind::Text,
    };
    let key = (turn_id.clone(), call_id.to_string());
    let highlight = transcript.highlight;
    let appended = if stream_chunk {
        if !transcript.streams.inspector_tools.contains_key(&key) {
            let cursor = transcript.streams.new_cursor(line_kind, Some(turn_id));
            transcript.streams.inspector_tools.insert(key.clone(), cursor);
        }
        let mut cursor = transcript
            .streams
            .inspector_tools
            .remove(&key)
            .expect("inspector tool cursor exists");
        let appended = append_stream_block(
            &mut transcript.lines,
            &mut transcript.streams,
            &mut cursor,
            content,
            false,
            highlight,
            None,
        );
        transcript.streams.inspector_tools.insert(key, cursor);
        appended
    } else {
        if let Some(cursor) = transcript.streams.inspector_tools.remove(&key) {
            finish_stream_block(&mut transcript.lines, cursor.block, highlight);
        }
        if content.is_empty() {
            false
        } else {
            let mut cursor = transcript.streams.new_cursor(line_kind, Some(turn_id));
            append_stream_block(
                &mut transcript.lines,
                &mut transcript.streams,
                &mut cursor,
                content,
                false,
                highlight,
                None,
            )
        }
    };
    if appended {
        transcript.streams.display_order.take();
    }
}

fn finish_inspector_tool_transcript(
    transcript: &mut TuiModel,
    turn_id: &TurnId,
    call_id: &str,
) {
    if let Some(cursor) = transcript
        .streams
        .inspector_tools
        .remove(&(turn_id.clone(), call_id.to_string()))
    {
        finish_stream_block(&mut transcript.lines, cursor.block, transcript.highlight);
    }
}

fn remap_reading(previous: &TuiModel, replacement: &TuiModel) -> TranscriptReading {
    let TranscriptReading::Manual(anchor) = previous.reading else {
        return TranscriptReading::FollowTail;
    };
    if let Some(anchor) = remap_tool_reading(previous, replacement, anchor) {
        return TranscriptReading::Manual(anchor);
    }
    let source_index = match previous.lines.iter().position(|line| {
        line.block == Some(anchor.block) && line.source_line == anchor.source_line
    }) {
        Some(index) => index,
        None => match previous
            .lines
            .iter()
            .position(|line| line.block == Some(anchor.block))
        {
            Some(index) => index,
            None => return TranscriptReading::FollowTail,
        },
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

fn remap_tool_reading(
    previous: &TuiModel,
    replacement: &TuiModel,
    anchor: TranscriptAnchor,
) -> Option<TranscriptAnchor> {
    let execution_id = previous
        .streams
        .tool_executions
        .iter()
        .find_map(|(execution_id, state)| {
            (state.block == anchor.block).then_some(execution_id)
        })?;
    let state = replacement.streams.tool_executions.get(execution_id)?;
    let has_visible_result = replacement.show_tool_output
        && replacement.tool_result_mode != ToolResultMode::Hidden
        && state.result.is_some();
    let has_visible_preview = replacement.show_tool_output
        && state.result.is_none()
        && state
            .presentation
            .preview
            .as_ref()
            .is_some_and(|preview| {
                replacement.show_thinking || preview.kind != ToolPreviewKind::Thinking
            });
    let has_visible_body = has_visible_result || has_visible_preview;
    if anchor.source_line > 0 && !has_visible_body {
        return Some(TranscriptAnchor {
            block: state.block,
            source_line: 0,
            visual_row: 0,
        });
    }
    Some(TranscriptAnchor {
        block: state.block,
        source_line: anchor.source_line,
        visual_row: anchor.visual_row,
    })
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
        .or_else(|| {
            view.messages.iter().find_map(|message| {
                message
                    .presentation
                    .as_ref()
                    .map(|presentation| presentation.session_id.clone())
            })
        })
        .or_else(|| {
            view.live.iter().find_map(|activity| match activity {
                SubagentActivity::Message(message) => message
                    .presentation
                    .as_ref()
                    .map(|presentation| presentation.session_id.clone()),
                SubagentActivity::ToolStarted { presentation, .. }
                | SubagentActivity::ToolChunk { presentation, .. }
                | SubagentActivity::ToolCompleted { presentation, .. } => presentation
                    .as_ref()
                    .map(|presentation| presentation.session_id.clone()),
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
    if message.role != rcode_protocol::Role::Assistant
        || !message.tool_calls.is_empty()
        || message.content.is_empty()
    {
        return None;
    }
    let anchor = message.turn_display_anchor()?;
    (valid_root_final_anchor(&anchor, session_id)
        || (anchor.agent_id == *child_agent_id && valid_child_final_anchor(&anchor, session_id)))
    .then_some(anchor)
}
