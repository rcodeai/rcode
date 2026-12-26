//! Opt-in full-screen TUI renderer and input surface (`CLI-ACC-04`).
//!
//! Compiled only with `feature = "tui"`; the default build links zero TUI crates
//! (`CLI-EXC-03`). Terminal restoration is RAII-guarded so raw mode is never left active
//! (`CLI-EXC-04`).

use crate::config::{
    parse_tui_color, CliConfig, NotificationGrouping, ResolvedFrontendConfig,
    SharedFrontendTemplates, ToolResultMode, TuiColor, TuiKeybindings, DEFAULT_PROMPT,
};
use crate::keys::{KeyAction, ParsedKeybindings};
use crate::surface::{
    AnswerOrigin, AnswerOutputHandle, InputEvent, OutputKind,
    SessionNoticeOrigin, SessionNoticeSource, Surface, UiView,
};
use async_trait::async_trait;
use crossterm::event::{
    DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture, Event,
    KeyboardEnhancementFlags, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseEvent,
    MouseEventKind, PopKeyboardEnhancementFlags, PushKeyboardEnhancementFlags,
};
use crossterm::terminal::{EnterAlternateScreen, LeaveAlternateScreen};
use crossterm::{cursor::Hide, execute};
use ratatui::backend::{Backend, CrosstermBackend};
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Paragraph};
use ratatui::{Frame, Terminal};
use rcode_core::{CoreError, CoreResult, ScopeId};
use rcode_protocol::{
    ActivityStatus, AgentId, CommandCandidateValue, CommandCompletionContext, CommandInputs,
    CompletionSession, CommandOutput, InjectionRole, InjectionTarget, LlmThinkingChunkEvent,
    PendingInjection, PresentationTarget, SessionId, SessionReplay, SubagentSummary,
    SubagentView, ThinkingDisplay, ToolPresentation, ToolPresentationDetail,
    ToolPresentationMode, ToolPresentationStatus, ToolPreviewKind, ToolReference,
    TurnDisplayAnchor, TurnDisplayAnchorKind, TurnId, TurnMetricsView, THINKING_DISPLAY_KEY,
};
use std::borrow::Cow;
#[cfg(test)]
use std::cell::Cell;
use std::cell::{OnceCell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::IsTerminal;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::path::PathBuf;
use std::ops::Range;
use std::time::Duration;
use tokio::sync::mpsc;

mod markdown;
mod status_format;
mod tool_render;
mod transcript_reading;
mod subagent_inspection;

const MAX_TRANSCRIPT_LINES: usize = 2_000;
const TRIM_BATCH_LINES: usize = 512;
const MAX_INPUT_LINES: usize = 6;
const SUBAGENT_COMPLETION_KEY: &str = "subagent_id"; // CLI-API-06
const INJECTION_TARGETS_COMPLETION_KEY: &str = "injection.targets";
const MAX_SUBAGENT_NOTICE_ROWS: usize = 4;
const TOOL_SPINNER_FRAMES: [&str; 10] =
    ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

static NEXT_TRANSCRIPT_GENERATION: AtomicU64 = AtomicU64::new(1);

fn next_transcript_generation() -> u64 {
    NEXT_TRANSCRIPT_GENERATION
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |generation| {
            generation.checked_add(1)
        })
        .expect("TUI transcript generation exhausted")
}

fn char_display_width(ch: char) -> usize {
    let mut utf8 = [0; 4];
    let text = ch.encode_utf8(&mut utf8);
    Span::raw(&*text).width()
}

fn str_display_width(text: &str) -> usize {
    Span::raw(text).width()
}

fn pending_injection_preview(content: &str, max_width: usize) -> String {
    if max_width == 0 {
        return String::new();
    }
    let compact = content
        .split_whitespace()
        .map(|word| {
            word.chars()
                .map(|ch| {
                    if ch.is_control() || matches!(ch, '\u{2028}' | '\u{2029}') {
                        ' '
                    } else {
                        ch
                    }
                })
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join(" ");
    if str_display_width(&compact) <= max_width {
        return compact;
    }
    if max_width == 1 {
        return "…".to_string();
    }
    let mut preview = String::new();
    let mut width: usize = 0;
    for ch in compact.chars() {
        let ch_width = char_display_width(ch);
        if width.saturating_add(ch_width) > max_width - 1 {
            break;
        }
        preview.push(ch);
        width = width.saturating_add(ch_width);
    }
    preview.push('…');
    preview
}

#[derive(Default)]
struct StyledText {
    text: String,
    spans: Vec<StyledSpan>,
    width: usize,
}

struct StyledSpan {
    start: usize,
    end: usize,
    style: Style,
}

impl StyledText {
    fn push(&mut self, text: &str, style: Style) {
        if text.is_empty() {
            return;
        }
        let start = self.text.len();
        self.text.push_str(text);
        let end = self.text.len();
        if let Some(span) = self.spans.last_mut() {
            if span.end == start && span.style == style {
                span.end = end;
                return;
            }
        }
        self.spans.push(StyledSpan { start, end, style });
    }

    fn display_width(&self) -> usize {
        self.width
    }

    fn spans(&self) -> impl Iterator<Item = Span<'_>> + '_ {
        self.spans.iter().map(|span| {
            Span::styled(&self.text[span.start..span.end], span.style)
        })
    }
}

fn ratatui_color(color: TuiColor) -> Color {
    match color {
        TuiColor::DarkGray => Color::DarkGray,
        TuiColor::Gray => Color::Gray,
        TuiColor::Black => Color::Black,
        TuiColor::White => Color::White,
        TuiColor::Red => Color::Red,
        TuiColor::Green => Color::Green,
        TuiColor::Yellow => Color::Yellow,
        TuiColor::Blue => Color::Blue,
        TuiColor::Magenta => Color::Magenta,
        TuiColor::Cyan => Color::Cyan,
        TuiColor::Rust => Color::Rgb(206, 65, 43),
        TuiColor::Rgb(red, green, blue) => Color::Rgb(red, green, blue),
    }
}

fn apply_status_template_style(style_tag: rcode_protocol::StatusTemplateStyle, style: &mut Style) {
    match style_tag {
        rcode_protocol::StatusTemplateStyle::Bold => {
            *style = style.add_modifier(Modifier::BOLD)
        }
        rcode_protocol::StatusTemplateStyle::Italic => {
            *style = style.add_modifier(Modifier::ITALIC)
        }
        rcode_protocol::StatusTemplateStyle::Dim => *style = style.add_modifier(Modifier::DIM),
        rcode_protocol::StatusTemplateStyle::Underline => {
            *style = style.add_modifier(Modifier::UNDERLINED)
        }
        rcode_protocol::StatusTemplateStyle::Rust => {
            *style = style.fg(ratatui_color(TuiColor::Rust))
        }
        rcode_protocol::StatusTemplateStyle::ForegroundRgb(red, green, blue) => {
            *style = style.fg(Color::Rgb(red, green, blue))
        }
        rcode_protocol::StatusTemplateStyle::BackgroundRgb(red, green, blue) => {
            *style = style.bg(Color::Rgb(red, green, blue))
        }
        rcode_protocol::StatusTemplateStyle::Reset => *style = Style::default(),
    }
}

const COMPLETION_SELECTION_BACKGROUND: Color = Color::Rgb(0x33, 0x33, 0x4A);
const USER_MESSAGE_BG: Color = Color::Rgb(0x2A, 0x2A, 0x2A);

fn user_message_padding_row() -> Line<'static> {
    let mut line = Line::raw("");
    line.style.bg = Some(USER_MESSAGE_BG);
    line
}

fn style_user_message_row<'a>(mut line: Line<'a>) -> Line<'a> {
    line.style.bg = Some(USER_MESSAGE_BG);
    line
}

fn command_syntax_style(role: rcode_protocol::CommandSyntaxRole) -> Style {
    match role {
        rcode_protocol::CommandSyntaxRole::Command => Style::default()
            .fg(Color::Rgb(0xC4, 0xA7, 0xFF))
            .add_modifier(Modifier::BOLD),
        rcode_protocol::CommandSyntaxRole::Fixed => {
            Style::default().fg(Color::Rgb(0x6F, 0xCF, 0x97))
        }
        rcode_protocol::CommandSyntaxRole::Parameter => {
            Style::default().fg(Color::Rgb(0xFF, 0xB8, 0x6C))
        }
        rcode_protocol::CommandSyntaxRole::Option => {
            Style::default().fg(Color::Rgb(0x58, 0xA6, 0xFF))
        }
        rcode_protocol::CommandSyntaxRole::Punctuation => {
            Style::default().fg(Color::Rgb(0x80, 0x80, 0x80))
        }
    }
}

fn command_syntax_spans_valid(syntax: &rcode_protocol::CommandSyntax) -> bool {
    let text = syntax.text.as_str();
    let mut cursor = 0usize;
    for span in &syntax.spans {
        if span.range.start < cursor
            || span.range.end > text.len()
            || span.range.start > span.range.end
            || !text.is_char_boundary(span.range.start)
            || !text.is_char_boundary(span.range.end)
        {
            return false;
        }
        cursor = span.range.end;
    }
    true
}

fn push_command_syntax(
    rendered: &mut StyledText,
    syntax: &rcode_protocol::CommandSyntax,
    base_style: Style,
) {
    let text = syntax.text.as_str();
    if !command_syntax_spans_valid(syntax) {
        rendered.push(text, base_style);
        return;
    }
    let mut cursor = 0usize;
    for span in &syntax.spans {
        if cursor < span.range.start {
            rendered.push(&text[cursor..span.range.start], base_style);
        }
        if span.range.start < span.range.end {
            rendered.push(
                &text[span.range.start..span.range.end],
                base_style.patch(command_syntax_style(span.role)),
            );
        }
        cursor = span.range.end;
    }
    if cursor < text.len() {
        rendered.push(&text[cursor..], base_style);
    }
}

fn command_syntax_styled(
    syntax: &rcode_protocol::CommandSyntax,
    base_style: Style,
) -> StyledText {
    let mut rendered = StyledText::default();
    push_command_syntax(&mut rendered, syntax, base_style);
    rendered.width = str_display_width(&rendered.text);
    rendered
}

fn plain_styled_text(text: &str, style: Style) -> StyledText {
    let mut rendered = StyledText::default();
    rendered.push(text, style);
    rendered.width = str_display_width(&rendered.text);
    rendered
}

fn wrap_styled_ranges(styled: &StyledText, width: usize) -> Vec<Range<usize>> {
    if styled.text.is_empty() {
        return vec![0..0];
    }
    wrap_str_words(&styled.text, width)
        .into_iter()
        .map(|text| {
            let start = text.as_ptr() as usize - styled.text.as_ptr() as usize;
            start..start + text.len()
        })
        .collect()
}

fn safe_status_value(value: &str) -> Cow<'_, str> {
    if value.chars().any(|character| character.is_control()) {
        Cow::Owned(
            value
                .chars()
                .map(|character| {
                    if character.is_control() {
                        ' '
                    } else {
                        character
                    }
                })
                .collect(),
        )
    } else {
        Cow::Borrowed(value)
    }
}

fn is_builtin_status_key(key: &str) -> bool {
    rcode_protocol::status_value_demand(key).is_some()
        || rcode_protocol::turn_status_value_needs_metrics(key)
}

#[derive(Default)]
struct StatusTemplateParse {
    rendered: StyledText,
    has_placeholders: bool,
    has_value: bool,
}

fn push_status_literal<'a>(
    parsed: &mut StatusTemplateParse,
    style: Style,
    mut text: &'a str,
    tokens: &mut std::iter::Peekable<rcode_protocol::StatusTemplateScanner<'a>>,
    substitutions: &BTreeMap<String, String>,
) {
    loop {
        if text.ends_with('(') {
            if let Some(rcode_protocol::StatusTemplateToken::Placeholder(expression)) =
                tokens.peek().copied()
            {
                let base = rcode_protocol::status_placeholder_key(expression);
                if is_builtin_status_key(base) && !substitutions.contains_key(base) {
                    parsed.has_placeholders = true;
                    tokens.next();
                    if let Some(rcode_protocol::StatusTemplateToken::Literal(closing)) =
                        tokens.peek().copied()
                    {
                        if let Some(remainder) = closing.strip_prefix(')') {
                            let without_paren = &text[..text.len() - 1];
                            let prefix = without_paren.strip_suffix(' ').unwrap_or(without_paren);
                            parsed.rendered.push(prefix, style);
                            tokens.next();
                            text = remainder;
                            continue;
                        }
                    }
                    parsed.rendered.push(text, style);
                    return;
                }
            }
        }
        parsed.rendered.push(text, style);
        return;
    }
}

fn parse_status_template(
    template: &str,
    substitutions: Option<&BTreeMap<String, String>>,
    initial_style: Style,
) -> StatusTemplateParse {
    let mut parsed = StatusTemplateParse::default();
    let mut style = initial_style;
    let mut tokens = rcode_protocol::scan_status_template(template).peekable();
    while let Some(token) = tokens.next() {
        match token {
            rcode_protocol::StatusTemplateToken::Literal(text) => {
                if let Some(substitutions) = substitutions {
                    push_status_literal(&mut parsed, style, text, &mut tokens, substitutions);
                } else {
                    parsed.rendered.push(text, style);
                }
            }
            rcode_protocol::StatusTemplateToken::EscapedBrace(brace) => {
                let mut encoded = [0; 4];
                parsed
                    .rendered
                    .push(brace.encode_utf8(&mut encoded), style);
            }
            rcode_protocol::StatusTemplateToken::Placeholder(expression) => {
                parsed.has_placeholders = true;
                if let Some(substitutions) = substitutions {
                    let base = rcode_protocol::status_placeholder_key(expression);
                    if let Some(value) = substitutions.get(base) {
                        let formatted = status_format::format_value(base, expression, value);
                        let safe = safe_status_value(formatted.as_ref());
                        if !safe.is_empty() {
                            parsed.has_value = true;
                        }
                        parsed.rendered.push(safe.as_ref(), style);
                    }
                } else {
                    parsed.rendered.push("{", style);
                    parsed.rendered.push(expression, style);
                    parsed.rendered.push("}", style);
                }
            }
            rcode_protocol::StatusTemplateToken::Style(style_tag) => {
                apply_status_template_style(style_tag, &mut style);
            }
        }
    }
    parsed.rendered.width = str_display_width(&parsed.rendered.text);
    parsed
}

fn parse_styled_text(
    template: &str,
    substitutions: Option<&BTreeMap<String, String>>,
    initial_style: Style,
) -> StyledText {
    parse_status_template(template, substitutions, initial_style).rendered
}

fn parse_status_item(
    template: &str,
    substitutions: &BTreeMap<String, String>,
    initial_style: Style,
) -> Option<StyledText> {
    let parsed = parse_status_template(template, Some(substitutions), initial_style);
    if parsed.rendered.text.is_empty() || (parsed.has_placeholders && !parsed.has_value) {
        return None;
    }
    Some(parsed.rendered)
}

fn push_safe_presentation_text(rendered: &mut StyledText, text: &str, style: Style) {
    let mut start = 0;
    for (index, character) in text.char_indices() {
        if character == '\n'
            || (!character.is_control() && !matches!(character, '\u{2028}' | '\u{2029}'))
        {
            continue;
        }
        if start < index {
            rendered.push(&text[start..index], style);
        }
        let escaped = format!("\\u{{{:X}}}", character as u32);
        rendered.push(&escaped, style);
        start = index + character.len_utf8();
    }
    if start < text.len() {
        rendered.push(&text[start..], style);
    }
}

fn parse_presentation(template: &str) -> StyledText {
    let mut rendered = StyledText::default();
    let mut style = Style::default();
    for token in rcode_protocol::scan_status_template(template) {
        match token {
            rcode_protocol::StatusTemplateToken::Literal(text) => {
                push_safe_presentation_text(&mut rendered, text, style)
            }
            rcode_protocol::StatusTemplateToken::EscapedBrace(brace) => {
                let mut encoded = [0; 4];
                rendered.push(brace.encode_utf8(&mut encoded), style);
            }
            rcode_protocol::StatusTemplateToken::Placeholder(key) => {
                rendered.push("{", style);
                push_safe_presentation_text(&mut rendered, key, style);
                rendered.push("}", style);
            }
            rcode_protocol::StatusTemplateToken::Style(style_tag) => {
                apply_status_template_style(style_tag, &mut style);
            }
        }
    }
    rendered.width = str_display_width(&rendered.text);
    rendered
}

fn styled_plain_text(text: &str, style: Style) -> StyledText {
    let mut rendered = StyledText::default();
    push_safe_presentation_text(&mut rendered, text, style);
    rendered.width = str_display_width(&rendered.text);
    rendered
}

fn styled_text_range_line<'a>(styled: &'a StyledText, range: &Range<usize>) -> Line<'a> {
    let start = range.start.min(styled.text.len());
    let end = range.end.min(styled.text.len());
    let spans = styled
        .spans
        .iter()
        .filter_map(|span| {
            let start = span.start.max(start);
            let end = span.end.min(end);
            (start < end).then(|| Span::styled(&styled.text[start..end], span.style))
        })
        .collect::<Vec<_>>();
    Line::from(spans)
}


fn format_status_templates(
    templates: &[String],
    status_items: &BTreeMap<String, String>,
    rendered: &mut Vec<StyledText>,
) {
    let base_style = Style::default().fg(Color::DarkGray);
    rendered.clear();
    for template in templates {
        if let Some(item) = parse_status_item(template, status_items, base_style) {
            rendered.push(item);
        }
    }
}

fn append_styled_text(target: &mut StyledText, source: &StyledText) {
    for span in &source.spans {
        target.push(&source.text[span.start..span.end], span.style);
    }
}

fn format_turn_footer(
    metrics: &TurnMetricsView,
    templates: &[String],
) -> Option<StyledText> {
    if templates.is_empty() {
        return None;
    }
    let base_style = Style::default().fg(Color::Indexed(103));
    let mut needs_metrics = Vec::with_capacity(templates.len());
    let mut has_known = Vec::with_capacity(templates.len());
    let mut raw_values: BTreeMap<String, Option<String>> = BTreeMap::new();
    let mut has_metric = false;
    for template in templates {
        let mut item_needs_metrics = false;
        let mut item_has_known = false;
        for token in rcode_protocol::scan_status_template(template) {
            if let rcode_protocol::StatusTemplateToken::Placeholder(expression) = token {
                let key = rcode_protocol::status_placeholder_key(expression);
                if rcode_protocol::turn_status_value_needs_metrics(key) {
                    item_needs_metrics = true;
                    let value = raw_values
                        .entry(key.to_string())
                        .or_insert_with(|| rcode_protocol::project_turn_status_value(metrics, key));
                    if value.is_some() {
                        item_has_known = true;
                        has_metric = true;
                    }
                }
            }
        }
        needs_metrics.push(item_needs_metrics);
        has_known.push(item_has_known);
    }
    if !has_metric {
        return None;
    }
    let substitutions = raw_values
        .into_iter()
        .filter_map(|(key, value)| value.map(|value| (key, value)))
        .collect::<BTreeMap<_, _>>();
    let mut items = Vec::new();
    for ((template, needs_metrics), has_known) in
        templates.iter().zip(needs_metrics).zip(has_known)
    {
        if needs_metrics && !has_known {
            continue;
        }
        if let Some(item) = parse_status_item(template, &substitutions, base_style) {
            items.push(item);
        }
    }
    if items.is_empty() {
        return None;
    }

    let mut rendered = StyledText::default();
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            rendered.push(" · ", base_style);
        }
        append_styled_text(&mut rendered, item);
    }
    rendered.width = str_display_width(&rendered.text);
    if !rendered.text.chars().any(char::is_control) {
        return Some(rendered);
    }
    let mut sanitized = StyledText::default();
    for span in &rendered.spans {
        for character in rendered.text[span.start..span.end].chars() {
            let mut encoded = [0; 4];
            let displayed = if character.is_control() {
                " "
            } else {
                character.encode_utf8(&mut encoded)
            };
            sanitized.push(displayed, span.style);
        }
    }
    sanitized.width = str_display_width(&sanitized.text);
    Some(sanitized)
}

fn format_answer_footer(
    metrics: &TurnMetricsView,
    templates: &[String],
) -> Option<StyledText> {
    if metrics.record.intervals.is_empty() {
        return format_turn_footer(metrics, templates);
    }
    if metrics.record.validate_intervals().is_err() {
        return None;
    }
    let last = metrics.record.intervals.last()?;
    if last.tool_execution_id.is_some() {
        return None;
    }
    let interval = metrics.select_interval(Some(last.index))?;
    format_turn_footer(&interval, templates)
}

fn live_tool_interval_metrics(presentation: &ToolPresentation) -> Option<TurnMetricsView> {
    let interval = presentation.turn_interval.as_ref()?;
    if presentation.status == ToolPresentationStatus::Running
        || presentation.execution_id.is_empty()
        || interval.record_id.is_empty()
        || interval.tool_execution_id.as_deref()
            != Some(presentation.execution_id.as_str())
    {
        return None;
    }
    Some(interval.to_view(&presentation.agent_id, &presentation.turn_id, None))
}

enum ToolIntervalMetrics {
    Matched(TurnMetricsView),
    Invalid,
    Absent,
}

fn supplemental_tool_interval_metrics(
    existing: &ToolPresentation,
    incoming: &ToolPresentation,
) -> Option<TurnMetricsView> {
    if existing.status == ToolPresentationStatus::Running
        || existing.status != incoming.status
        || incoming.revision < existing.revision
        || existing.session_id != incoming.session_id
        || existing.agent_id != incoming.agent_id
        || existing.turn_id != incoming.turn_id
        || existing.execution_id != incoming.execution_id
        || existing.call_id != incoming.call_id
        || existing.name != incoming.name
        || existing.is_root != incoming.is_root
        || existing.parent_execution_id != incoming.parent_execution_id
    {
        return None;
    }
    if incoming.execution_id.is_empty() || incoming.call_id.is_empty() || incoming.name.is_empty() {
        return None;
    }
    if incoming.is_root {
        if incoming.parent_execution_id.is_some() {
            return None;
        }
    } else if let Some(parent) = incoming.parent_execution_id.as_deref() {
        if parent.is_empty() || parent == incoming.execution_id {
            return None;
        }
    }
    live_tool_interval_metrics(incoming)
}

fn interval_metrics_for_tool(
    metrics: &[TurnMetricsView],
    session_id: &SessionId,
    presentation: &ToolPresentation,
) -> ToolIntervalMetrics {
    if presentation.execution_id.is_empty() || presentation.session_id != *session_id {
        return ToolIntervalMetrics::Absent;
    }
    let mut matched = None;
    let mut invalid = false;
    for metric in metrics {
        let record = &metric.record;
        if record.agent_id != presentation.agent_id
            || record.turn_id != presentation.turn_id
            || record.parent_record_id.is_some() != !presentation.is_root
        {
            continue;
        }
        let mentions_tool = record.intervals.iter().any(|interval| {
            interval.tool_execution_id.as_deref() == Some(presentation.execution_id.as_str())
        });
        if !mentions_tool {
            continue;
        }
        if record.record_id.is_empty() || record.validate_intervals().is_err() {
            invalid = true;
            continue;
        }
        let Some(interval) = record.intervals.iter().find(|interval| {
            interval.tool_execution_id.as_deref() == Some(presentation.execution_id.as_str())
        }) else {
            continue;
        };
        let Some(view) = metric.select_interval(Some(interval.index)) else {
            invalid = true;
            continue;
        };
        if matched.is_some() {
            return ToolIntervalMetrics::Invalid;
        }
        matched = Some(view);
    }
    match matched {
        Some(view) if !invalid => ToolIntervalMetrics::Matched(view),
        Some(_) => ToolIntervalMetrics::Invalid,
        None if invalid => ToolIntervalMetrics::Invalid,
        None => ToolIntervalMetrics::Absent,
    }
}

fn reproject_turn_footers(streams: &mut TranscriptStreams, templates: &[String]) {
    for answer in streams.answer_blocks.values_mut() {
        answer.footer = answer
            .metrics
            .as_ref()
            .and_then(|metrics| format_answer_footer(metrics, templates));
    }
    for state in streams.tool_executions.values_mut() {
        state.footer = state
            .metrics
            .as_ref()
            .and_then(|metrics| format_turn_footer(metrics, templates));
    }
}

fn emit_footer(
    visual_lines: &mut VisualBuffer,
    footer: &StyledText,
    block: u64,
    source_line: usize,
    width: usize,
    last_is_layout: &mut bool,
) {
    let wrapped = wrap_str_words(&footer.text, width);
    if wrapped.is_empty() {
        return;
    }
    visual_lines.emit_layout_blank(last_is_layout);
    for text in wrapped {
        visual_lines.push_source(block, source_line, || styled_text_line(footer, text));
        *last_is_layout = false;
    }
    visual_lines.emit_layout_blank(last_is_layout);
}

fn append_turn_footer(
    visual_lines: &mut VisualBuffer,
    streams: &TranscriptStreams,
    block: u64,
    source_line: usize,
    width: usize,
    last_is_layout: &mut bool,
) {
    let Some(footer) = streams
        .answer_blocks
        .get(&block)
        .and_then(|answer| answer.footer.as_ref())
    else {
        return;
    };
    emit_footer(
        visual_lines,
        footer,
        block,
        source_line,
        width,
        last_is_layout,
    );
}

fn valid_final_anchor_shape(anchor: &TurnDisplayAnchor) -> bool {
    anchor.kind == TurnDisplayAnchorKind::FinalReply
        && match (
            anchor.parent_record_id.as_ref(),
            anchor.parent_agent_id.as_ref(),
        ) {
            (None, None) => {
                anchor.record_id == anchor.root_record_id
                    && anchor.root_reply_ordinal.is_none()
            }
            (Some(_), Some(_)) => {
                anchor.record_id != anchor.root_record_id
                    && anchor.root_reply_ordinal.is_some_and(|ordinal| ordinal > 0)
            }
            _ => false,
        }
}

fn answer_source_matches(
    lines: &[TuiLine],
    block: u64,
    answer: &AnswerBlock,
    accepted_content: &str,
) -> bool {
    if !answer.source_complete {
        return false;
    }
    let expected = accepted_content.as_bytes();
    let mut offset = 0;
    let mut source_count = 0;
    for line in lines.iter().filter(|line| line.block == Some(block)) {
        let Some(source) = line.text.get(line.prefix_len..) else {
            return false;
        };
        if source_count > 0 {
            if expected.get(offset) != Some(&b'\n') {
                return false;
            }
            offset += 1;
        }
        let source = source.as_bytes();
        if expected.get(offset..offset.saturating_add(source.len())) != Some(source) {
            return false;
        }
        offset += source.len();
        source_count += 1;
    }
    if source_count == 0 {
        return false;
    }
    if answer.source_ends_with_newline {
        if expected.get(offset) != Some(&b'\n') {
            return false;
        }
        offset += 1;
    }
    offset == expected.len()
}

fn mark_final_reply_in(
    lines: &[TuiLine],
    streams: &mut TranscriptStreams,
    session_id: &SessionId,
    block: u64,
    anchor: TurnDisplayAnchor,
    accepted_content: &str,
    templates: &[String],
) -> bool {
    if !valid_final_anchor_shape(&anchor)
        || anchor.session_id != *session_id
        || !lines.iter().any(|line| line.block == Some(block))
    {
        return false;
    }
    let Some(answer) = streams.answer_blocks.get_mut(&block) else {
        return false;
    };
    let Some(origin) = answer.origin.as_ref() else {
        return false;
    };
    if let Some(llm_call_id) = origin.llm_call_id {
        let key = AnswerStreamKey {
            agent_id: Some(origin.agent_id.clone()),
            turn_scope: Some(origin.turn_scope),
            turn_id: origin.turn_id.clone(),
            llm_call_id: Some(llm_call_id),
        };
        if streams
            .answers
            .get(&key)
            .is_some_and(|cursor| cursor.block != block)
        {
            return false;
        }
    }
    if origin.session_id != anchor.session_id
        || origin.agent_id != anchor.agent_id
        || origin.turn_id != anchor.turn_id
        || !answer_source_matches(lines, block, answer, accepted_content)
    {
        return false;
    }
    if let Some(existing) = answer.anchor.as_ref() {
        return existing == &anchor;
    }
    answer.anchor = Some(anchor);
    answer.footer = answer
        .metrics
        .as_ref()
        .and_then(|metrics| format_answer_footer(metrics, templates));
    true
}

fn metric_matches_anchor(
    session_id: &SessionId,
    anchor: &TurnDisplayAnchor,
    metrics: &TurnMetricsView,
) -> bool {
    valid_final_anchor_shape(anchor)
        && anchor.session_id == *session_id
        && metrics.record.record_id == anchor.record_id
        && metrics.record.parent_record_id == anchor.parent_record_id
        && metrics.record.agent_id == anchor.agent_id
        && metrics.record.turn_id == anchor.turn_id
}

fn hydrate_metrics_in(
    lines: &[TuiLine],
    streams: &mut TranscriptStreams,
    session_id: &SessionId,
    metrics: &[TurnMetricsView],
    templates: &[String],
) -> bool {
    let retained_blocks = lines
        .iter()
        .filter_map(|line| line.block)
        .collect::<HashSet<_>>();
    let mut changed = false;
    for (block, answer) in &mut streams.answer_blocks {
        if !retained_blocks.contains(block) || !answer.source_complete {
            if answer.source_complete
                || answer.anchor.is_some()
                || answer.metrics.is_some()
                || answer.footer.is_some()
            {
                answer.source_complete = false;
                answer.anchor = None;
                answer.metrics = None;
                answer.footer = None;
                changed = true;
            }
            continue;
        }
        if let Some(anchor) = answer.anchor.as_ref() {
            if let Some(metric) = metrics
                .iter()
                .find(|metric| metric_matches_anchor(session_id, anchor, metric))
            {
                if answer.metrics.as_ref() != Some(metric) {
                    answer.metrics = Some(metric.clone());
                    answer.footer = answer
                        .metrics
                        .as_ref()
                        .and_then(|metric| format_answer_footer(metric, templates));
                    changed = true;
                }
            }
        }
    }
    for state in streams.tool_executions.values_mut() {
        if !retained_blocks.contains(&state.block) {
            continue;
        }
        match interval_metrics_for_tool(metrics, session_id, &state.presentation) {
            ToolIntervalMetrics::Matched(metric) => {
                if state.metrics.as_ref() != Some(&metric) {
                    state.metrics = Some(metric);
                    state.footer = state
                        .metrics
                        .as_ref()
                        .and_then(|metric| format_turn_footer(metric, templates));
                    changed = true;
                }
            }
            ToolIntervalMetrics::Invalid => {
                if state.metrics.is_some() || state.footer.is_some() {
                    state.metrics = None;
                    state.footer = None;
                    changed = true;
                }
            }
            ToolIntervalMetrics::Absent => {}
        }
    }
    changed
}

fn hydrate_tool_intervals_in(
    lines: &[TuiLine],
    streams: &mut TranscriptStreams,
    session_id: &SessionId,
    presentations: &[ToolPresentation],
    templates: &[String],
) -> bool {
    let retained_blocks = lines
        .iter()
        .filter_map(|line| line.block)
        .collect::<HashSet<_>>();
    let mut changed = false;
    for presentation in presentations {
        if presentation.session_id != *session_id || presentation.turn_interval.is_none() {
            continue;
        }
        let Some(state) = streams.tool_executions.get_mut(&presentation.execution_id) else {
            continue;
        };
        if !retained_blocks.contains(&state.block) || state.metrics.is_some() {
            continue;
        }
        let Some(metrics) = supplemental_tool_interval_metrics(&state.presentation, presentation)
        else {
            continue;
        };
        state.metrics = Some(metrics);
        state.footer = state
            .metrics
            .as_ref()
            .and_then(|metrics| format_turn_footer(metrics, templates));
        changed = true;
    }
    changed
}

fn retained_replay_record_ids(
    lines: &[TuiLine],
    streams: &TranscriptStreams,
    session_id: &SessionId,
    messages: &[rcode_protocol::DialogMessage],
    root_retries: &[rcode_protocol::SessionReplayRootRetry],
) -> Vec<String> {
    let roots = root_input_anchors(session_id, messages);
    let mut tool_records_by_turn: HashMap<(String, String), Vec<String>> = HashMap::new();
    for (attempt_record_id, target) in validated_root_retries(session_id, &roots, root_retries) {
        let record_ids = tool_records_by_turn
            .entry((
                target.root.agent_id.0.clone(),
                target.attempt_turn_id.0.clone(),
            ))
            .or_default();
        if !record_ids.contains(&attempt_record_id) {
            record_ids.push(attempt_record_id);
        }
    }
    for message in messages {
        if message.role != rcode_protocol::Role::User {
            continue;
        }
        let Some(anchor) = message.turn_display_anchor() else {
            continue;
        };
        if roots.get(&anchor.record_id) != Some(&anchor)
            || !valid_root_input_anchor(&anchor, session_id)
        {
            continue;
        }
        let record_ids = tool_records_by_turn
            .entry((anchor.agent_id.0.clone(), anchor.turn_id.0.clone()))
            .or_insert_with(Vec::new);
        if !record_ids.contains(&anchor.record_id) {
            record_ids.push(anchor.record_id.clone());
        }
    }
    let tool_by_block = streams
        .tool_executions
        .values()
        .map(|state| (state.block, state))
        .collect::<HashMap<_, _>>();
    let ordered = streams.display_order.get_or_init(|| {
        if lines.windows(2).all(|pair| pair[0].display_order <= pair[1].display_order) {
            Vec::new()
        } else {
            let mut indices = (0..lines.len()).collect::<Vec<_>>();
            indices.sort_unstable_by_key(|&index| (lines[index].display_order, index));
            indices
        }
    });
    let mut seen_blocks = HashSet::new();
    let mut seen_records: HashSet<String> = HashSet::new();
    let mut record_ids = Vec::new();
    for position in 0..lines.len() {
        let line = &lines[ordered.get(position).copied().unwrap_or(position)];
        let Some(block) = line.block else {
            continue;
        };
        if !seen_blocks.insert(block) {
            continue;
        }
        if let Some(anchor) = streams
            .answer_blocks
            .get(&block)
            .and_then(|answer| answer.anchor.as_ref())
        {
            if valid_final_anchor_shape(anchor)
                && anchor.session_id == *session_id
                && seen_records.insert(anchor.record_id.clone())
            {
                record_ids.push(anchor.record_id.clone());
            }
            continue;
        }
        let Some(state) = tool_by_block.get(&block) else {
            continue;
        };
        let presentation = &state.presentation;
        if !presentation.is_root || presentation.session_id != *session_id {
            continue;
        }
        let Some(candidates) = tool_records_by_turn.get(&(
            presentation.agent_id.0.clone(),
            presentation.turn_id.0.clone(),
        )) else {
            continue;
        };
        for record_id in candidates {
            let record_id = record_id.as_str().to_string();
            if seen_records.insert(record_id.clone()) {
                record_ids.push(record_id);
            }
        }
    }
    record_ids
}

fn parse_prompt(prompt: &str, prompt_explicit: bool) -> StyledText {
    let mut style = Style::default().add_modifier(Modifier::BOLD);
    if !prompt_explicit && prompt == DEFAULT_PROMPT {
        style = style.fg(ratatui_color(TuiColor::Rust));
    }
    parse_styled_text(prompt, None, style)
}


fn validated_divider_color(config: &CliConfig) -> Color {
    ratatui_color(
        parse_tui_color(&config.divider_color)
            .expect("divider color must pass CliConfig::validate before TUI rendering"),
    )
}

fn wrap_str_words(text: &str, max_width: usize) -> Vec<&str> {
    if max_width == 0 {
        return Vec::new();
    }
    if text.is_empty() {
        return vec![text];
    }

    let mut lines = Vec::new();
    let mut line_start = 0;
    let mut current_width: usize = 0;
    let mut has_non_whitespace = false;
    let mut last_ws: Option<(usize, usize, usize)> = None;

    for (index, ch) in text.char_indices() {
        let char_end = index + ch.len_utf8();
        let ch_width = char_display_width(ch);
        let mut consume = true;

        loop {
            if ch_width == 0 || current_width.saturating_add(ch_width) <= max_width {
                break;
            }
            if ch.is_whitespace() {
                lines.push(&text[line_start..index]);
                line_start = char_end;
                current_width = 0;
                has_non_whitespace = false;
                last_ws = None;
                consume = false;
                break;
            }
            if let Some((ws_start, ws_end, width_after_ws)) = last_ws.take() {
                lines.push(&text[line_start..ws_start]);
                line_start = ws_end;
                current_width = width_after_ws;
                has_non_whitespace = index > ws_end;
                continue;
            }
            if index > line_start {
                lines.push(&text[line_start..index]);
                line_start = index;
                current_width = 0;
                has_non_whitespace = false;
                last_ws = None;
            }
            break;
        }

        if !consume {
            continue;
        }

        current_width = current_width.saturating_add(ch_width);
        if ch.is_whitespace() {
            if has_non_whitespace {
                last_ws = Some((index, char_end, 0));
            }
        } else {
            has_non_whitespace = true;
            if let Some((_, _, width_after_ws)) = &mut last_ws {
                *width_after_ws = width_after_ws.saturating_add(ch_width);
            }
        }
    }

    if line_start < text.len() || lines.is_empty() {
        lines.push(&text[line_start..]);
    }
    lines
}

fn wrap_str_verbatim(text: &str, max_width: usize) -> Vec<&str> {
    if max_width == 0 {
        return Vec::new();
    }
    let mut lines = Vec::new();
    let mut start = 0;
    let mut width: usize = 0;
    let mut offset = 0;
    let line = Line::raw(text);
    for grapheme in line.styled_graphemes(Style::default()) {
        let grapheme_width = str_display_width(grapheme.symbol);
        if offset > start && width.saturating_add(grapheme_width) > max_width {
            lines.push(&text[start..offset]);
            start = offset;
            width = 0;
        }
        width = width.saturating_add(grapheme_width);
        offset += grapheme.symbol.len();
    }
    lines.push(&text[start..]);
    lines
}

const THINKING_HINT: &str = "Thinking... (enter `/thinking` to show content)";

fn thinking_hint_line(text: &str) -> Line<'_> {
    Line::from(Span::styled(
        text,
        Style::default()
            .fg(Color::DarkGray)
            .add_modifier(Modifier::DIM),
    ))
}

/// Whether both process stdin and stdout are attached to an interactive terminal.
pub(crate) fn terminal_available() -> bool {
    std::io::stdin().is_terminal() && std::io::stdout().is_terminal()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LineKind {
    Text,
    Notice,
    Error,
    Thinking,
}

impl LineKind {
    fn style(self) -> Style {
        match self {
            Self::Text => Style::default(),
            Self::Notice => Style::default().fg(Color::Yellow),
            Self::Error => Style::default().fg(Color::Red),
            Self::Thinking => Style::default().fg(Color::DarkGray),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OperationMeta {
    status: ActivityStatus,
    prefix_len: usize,
}

fn operation_body_style(status: ActivityStatus) -> Style {
    let index = match status {
        ActivityStatus::Succeeded => 108,
        ActivityStatus::NoOp => 248,
        ActivityStatus::Partial => 179,
        ActivityStatus::Failed => 210,
        ActivityStatus::Cancelled => 139,
    };
    Style::default().fg(Color::Indexed(index))
}

fn transcript_line_style(line: &TuiLine) -> Style {
    line.operation.map_or_else(
        || line.kind.style(),
        |operation| operation_body_style(operation.status),
    )
}

fn session_notice_label(origin: SessionNoticeOrigin) -> &'static str {
    match origin.source() {
        SessionNoticeSource::Llm => "[session · llm]",
        SessionNoticeSource::Turn => "[session · turn]",
    }
}

fn session_notice_projection(
    origin: SessionNoticeOrigin,
    standard: bool,
    content: &str,
) -> (String, usize) {
    let label = session_notice_label(origin);
    let body = if standard {
        match origin {
            SessionNoticeOrigin::Llm => content
                .strip_prefix(crate::display::LLM_ERROR_PREFIX)
                .unwrap_or(content),
            SessionNoticeOrigin::TurnFailed => content
                .strip_prefix(crate::display::TURN_FAILED_PREFIX)
                .unwrap_or(content),
            SessionNoticeOrigin::TurnCancelled
            | SessionNoticeOrigin::TurnMaxIterations
            | SessionNoticeOrigin::TurnShortCircuited => content,
        }
    } else {
        content
    };
    (format!("{label} {body}"), label.len())
}

struct TuiLine {
    // The original transcript line is retained independently of its display projection.
    text: String,
    kind: LineKind,
    prompt: Option<Arc<StyledText>>,
    turn: Option<Arc<TurnId>>,
    block: Option<u64>,
    source_line: usize,
    // Paired thinking and answer blocks share a key only in the display projection.
    display_order: (u64, u8),
    prefix_len: usize,
    answer: bool,
    user: bool,
    rows: Option<Vec<markdown::Item>>,
    carry: markdown::Carry,
    hidden: bool,
    notification_kind: Option<&'static str>,
    operation: Option<OperationMeta>,
    formatted: Option<Arc<StyledText>>,
    formatted_range: Option<Range<usize>>,

}
impl TuiLine {
    fn source(
        text: String,
        kind: LineKind,
        turn: Option<Arc<TurnId>>,
        block: u64,
        source_line: usize,
        display_order: (u64, u8),
        answer: bool,
    ) -> Self {
        Self {
            text,
            kind,
            prompt: None,
            turn,
            block: Some(block),
            source_line,
            display_order,
            prefix_len: 0,
            answer,
            user: false,
            rows: None,
            carry: markdown::Carry::default(),
            hidden: false,
            notification_kind: None,
            operation: None,
            formatted: None,
            formatted_range: None,
        }
    }

    fn layout_blank(after_block: u64) -> Self {
        Self {
            text: String::new(),
            kind: LineKind::Text,
            prompt: None,
            turn: None,
            block: None,
            source_line: 0,
            display_order: (after_block, 2),
            prefix_len: 0,
            answer: false,
            user: false,
            rows: None,
            carry: markdown::Carry::default(),
            hidden: false,
            notification_kind: None,
            operation: None,
            formatted: None,
            formatted_range: None,
        }
    }
}

fn row_range_matches_style(row: &markdown::Row, start: usize, end: usize, style: Style) -> bool {
    let mut cursor = start;
    for span in &row.spans {
        if span.end <= start || span.start >= end {
            continue;
        }
        let span_start = span.start.max(start);
        let span_end = span.end.min(end);
        if span_start > cursor {
            return false;
        }
        if span.base != style || span.highlighted.is_some() {
            return false;
        }
        cursor = cursor.max(span_end);
        if cursor >= end {
            break;
        }
    }
    cursor == end
}

fn locate_quote_prefix(row: &markdown::Row) -> Option<(usize, usize)> {
    if row.quote_prefix.is_empty() {
        return None;
    }
    let mut expected = String::new();
    for segment in &row.quote_prefix {
        expected.push_str(segment.text);
    }
    if expected.is_empty() {
        return None;
    }
    for (start, _) in row.text.match_indices(&expected) {
        let mut cursor = start;
        let mut matched = true;
        for segment in &row.quote_prefix {
            let next = cursor + segment.text.len();
            if !row_range_matches_style(row, cursor, next, segment.style) {
                matched = false;
                break;
            }
            cursor = next;
        }
        if matched {
            return Some((start, cursor));
        }
    }
    None
}

fn quote_segment_spans(segments: &[markdown::QuotePrefix]) -> Vec<Span<'static>> {
    let mut spans = Vec::new();
    let mut current: Option<(String, Style)> = None;
    for segment in segments {
        let same_style = current
            .as_ref()
            .is_some_and(|(_, style)| *style == segment.style);
        if same_style {
            if let Some((text, _)) = current.as_mut() {
                text.push_str(segment.text);
            }
        } else {
            if let Some((text, style)) = current.take() {
                spans.push(Span::styled(text, style));
            }
            current = Some((segment.text.to_string(), segment.style));
        }
    }
    if let Some((text, style)) = current {
        spans.push(Span::styled(text, style));
    }
    spans
}

fn quote_prefix_spans(
    segments: &[markdown::QuotePrefix],
    max_width: usize,
) -> (Vec<Span<'static>>, usize) {
    let mut spans: Vec<Span<'static>> = Vec::with_capacity(segments.len());
    if max_width == 0 {
        return (spans, 0);
    }
    let mut width = 0usize;
    let mut current: Option<(String, Style)> = None;
    for segment in segments {
        let mut text = String::new();
        let mut complete = true;
        for grapheme in Line::raw(segment.text).styled_graphemes(Style::default()) {
            let grapheme_width = str_display_width(grapheme.symbol);
            if width.saturating_add(grapheme_width) > max_width {
                complete = false;
                break;
            }
            text.push_str(grapheme.symbol);
            width = width.saturating_add(grapheme_width);
        }
        if !text.is_empty() {
            let same_style = current
                .as_ref()
                .is_some_and(|(_, style)| *style == segment.style);
            if same_style {
                if let Some((existing, _)) = current.as_mut() {
                    existing.push_str(&text);
                }
            } else {
                if let Some((existing, style)) = current.take() {
                    spans.push(Span::styled(existing, style));
                }
                current = Some((text, segment.style));
            }
        }
        if !complete || width >= max_width {
            break;
        }
    }
    if let Some((existing, style)) = current {
        spans.push(Span::styled(existing, style));
    }
    (spans, width)
}

fn wrap_row_text<'a>(row: &markdown::Row, text: &'a str, width: usize) -> Vec<&'a str> {
    if row.preserve_whitespace {
        wrap_str_verbatim(text, width)
    } else {
        wrap_str_words(text, width)
    }
}

fn wrap_row_visual_lines(
    row: &markdown::Row,
    width: usize,
    highlight: bool,
) -> Vec<Vec<Span<'static>>> {
    if width == 0 {
        return Vec::new();
    }
    let Some((quote_start, quote_end)) = locate_quote_prefix(row) else {
        return wrap_row_text(row, &row.text, width)
            .into_iter()
            .map(|text| owned_row_spans(row, text, highlight))
            .collect();
    };
    let quote_width = row
        .quote_prefix
        .iter()
        .map(|segment| str_display_width(segment.text))
        .sum::<usize>();
    let lead = &row.text[..quote_start];
    let body = &row.text[quote_end..];
    let lead_width = str_display_width(lead);
    let body_min_width = if body.chars().any(|ch| char_display_width(ch) > 1) {
        2
    } else {
        1
    };
    if lead_width
        .saturating_add(quote_width)
        .saturating_add(body_min_width)
        <= width
    {
        let budget = width - lead_width - quote_width;
        let mut lines = Vec::new();
        let mut first_prefix = Some(owned_row_spans(row, &row.text[..quote_end], highlight));
        let indent = " ".repeat(lead_width);
        for text in wrap_row_text(row, body, budget) {
            let mut spans = match first_prefix.take() {
                Some(prefix) => prefix,
                None => {
                    let mut spans =
                        Vec::with_capacity(row.quote_prefix.len() + usize::from(lead_width > 0));
                    if lead_width > 0 {
                        spans.push(Span::raw(indent.clone()));
                    }
                    spans.extend(quote_segment_spans(&row.quote_prefix));
                    spans
                }
            };
            spans.extend(owned_row_spans(row, text, highlight));
            lines.push(spans);
        }
        return lines;
    }
    let mut lines = Vec::new();
    if !lead.is_empty() {
        for text in wrap_row_text(row, lead, width) {
            lines.push(owned_row_spans(row, text, highlight));
        }
    }
    let max_prefix = width.saturating_sub(body_min_width);
    let (quote_spans, clamped) = quote_prefix_spans(&row.quote_prefix, max_prefix);
    let budget = width.saturating_sub(clamped).max(1);
    for text in wrap_row_text(row, body, budget) {
        let mut spans = Vec::with_capacity(quote_spans.len() + 1);
        spans.extend(
            quote_spans
                .iter()
                .map(|span| Span::styled(span.content.as_ref().to_string(), span.style)),
        );
        spans.extend(owned_row_spans(row, text, highlight));
        lines.push(spans);
    }
    lines
}

fn owned_row_spans<'a>(row: &markdown::Row, text: &str, highlight: bool) -> Vec<Span<'a>> {
    let text_start = text.as_ptr() as usize - row.text.as_ptr() as usize;
    let text_end = text_start + text.len();
    let mut spans = Vec::new();
    for span in &row.spans {
        let start = span.start.max(text_start);
        let end = span.end.min(text_end);
        if start < end {
            let style = if highlight {
                span.highlighted.unwrap_or(span.base)
            } else {
                span.base
            };
            spans.push(Span::styled(row.text[start..end].to_string(), style));
        }
    }
    spans
}

fn styled_text_line<'a>(styled: &'a StyledText, text: &'a str) -> Line<'a> {
    let text_start = text.as_ptr() as usize - styled.text.as_ptr() as usize;
    styled_text_range_line(styled, &(text_start..text_start + text.len()))
}

fn own_visual_line(line: Line<'_>) -> Line<'static> {
    let Line {
        spans,
        style,
        alignment,
    } = line;
    Line {
        spans: spans
            .into_iter()
            .map(|span| Span::styled(span.content.into_owned(), span.style))
            .collect(),
        style,
        alignment,
    }
}

struct ProjectedVisualRow {
    index: usize,
    anchor: Option<transcript_reading::TranscriptAnchor>,
    full_width: bool,
    line: Line<'static>,
}

struct VisualBuffer {
    rows: VecDeque<ProjectedVisualRow>,
    limit: Option<usize>,
    total: usize,
    target: Option<transcript_reading::TranscriptAnchor>,
    window_start: Option<usize>,
    matched_anchor: Option<usize>,
    same_source_fallback: Option<(usize, usize)>,
    same_block_fallback: Option<(usize, (usize, usize))>,
    successor_fallback: Option<usize>,
    predecessor_fallback: Option<usize>,
    last_anchor: Option<transcript_reading::TranscriptAnchor>,
}

impl VisualBuffer {
    fn for_projection(
        limit: Option<usize>,
        target: Option<transcript_reading::TranscriptAnchor>,
        window_start: Option<usize>,
    ) -> Self {
        Self {
            rows: VecDeque::new(),
            limit,
            total: 0,
            target,
            window_start,
            matched_anchor: None,
            same_source_fallback: None,
            same_block_fallback: None,
            successor_fallback: None,
            predecessor_fallback: None,
            last_anchor: None,
        }
    }

    fn push<'a>(
        &mut self,
        anchor: Option<transcript_reading::TranscriptAnchor>,
        full_width: bool,
        build: impl FnOnce() -> Line<'a>,
    ) {
        let index = self.total;
        self.total = self.total.saturating_add(1);
        if let Some(anchor) = anchor {
            self.last_anchor = Some(anchor);
            if let Some(target) = self.target {
                if anchor == target {
                    self.matched_anchor.get_or_insert(index);
                }
                if anchor.block == target.block && anchor.source_line == target.source_line {
                    let distance = anchor.visual_row.abs_diff(target.visual_row);
                    if self.same_source_fallback.is_none_or(|(_, best)| distance < best) {
                        self.same_source_fallback = Some((index, distance));
                    }
                } else if anchor.block == target.block {
                    let distance = (
                        anchor.source_line.abs_diff(target.source_line),
                        anchor.visual_row.abs_diff(target.visual_row),
                    );
                    if self.same_block_fallback.is_none_or(|(_, best)| distance < best) {
                        self.same_block_fallback = Some((index, distance));
                    }
                } else if (anchor.block, anchor.source_line) > (target.block, target.source_line) {
                    self.successor_fallback.get_or_insert(index);
                } else if (anchor.block, anchor.source_line) < (target.block, target.source_line) {
                    self.predecessor_fallback = Some(index);
                }
            }
        }

        let Some(limit) = self.limit else {
            self.rows.push_back(ProjectedVisualRow {
                index,
                anchor,
                full_width,
                line: own_visual_line(build()),
            });
            return;
        };
        if limit == 0 {
            return;
        }
        let keep = if let Some(window_start) = self.window_start {
            index >= window_start && index < window_start.saturating_add(limit)
        } else if let Some(target_index) = self.matched_anchor {
            let start = target_index.saturating_sub(limit / 2);
            while self.rows.front().is_some_and(|row| row.index < start) {
                self.rows.pop_front();
            }
            index >= start && index < start.saturating_add(limit)
        } else {
            true
        };
        if keep {
            if self.window_start.is_none()
                && self.matched_anchor.is_none()
                && self.rows.len() == limit
            {
                self.rows.pop_front();
            }
            self.rows.push_back(ProjectedVisualRow {
                index,
                anchor,
                full_width,
                line: own_visual_line(build()),
            });
        }
    }

    fn push_source<'a>(
        &mut self,
        block: u64,
        source_line: usize,
        build: impl FnOnce() -> Line<'a>,
    ) {
        let visual_row = self
            .last_anchor
            .filter(|anchor| anchor.block == block && anchor.source_line == source_line)
            .map_or(0, |anchor| anchor.visual_row.saturating_add(1));
        self.push(
            Some(transcript_reading::TranscriptAnchor {
                block,
                source_line,
                visual_row,
            }),
            false,
            build,
        );
    }

    fn emit_layout_blank(&mut self, last_is_layout: &mut bool) {
        if !*last_is_layout {
            let anchor = self.last_anchor.map(|mut anchor| {
                anchor.visual_row = anchor.visual_row.saturating_add(1);
                anchor
            });
            self.push(anchor, false, || Line::raw(""));
            *last_is_layout = true;
        }
    }

    fn into_projected_parts(
        self,
    ) -> (
        usize,
        usize,
        Vec<ProjectedVisualRow>,
        Option<usize>,
        Option<usize>,
    ) {
        let start = self.rows.front().map_or(self.total, |row| row.index);
        let fallback = self
            .same_source_fallback
            .map(|(index, _)| index)
            .or_else(|| self.same_block_fallback.map(|(index, _)| index))
            .or(self.successor_fallback)
            .or(self.predecessor_fallback)
            .or_else(|| (self.total > 0).then(|| self.total - 1));
        (
            self.total,
            start,
            self.rows.into_iter().collect(),
            self.matched_anchor,
            fallback,
        )
    }
}
fn open_user_visual_block(
    visual_lines: &mut VisualBuffer,
    active_user: &mut Option<(u64, usize)>,
    block: u64,
    source_line: usize,
    last_is_layout: &mut bool,
) {
    if active_user.is_none() {
        visual_lines.push_source(block, source_line, user_message_padding_row);
        *last_is_layout = false;
    }
    *active_user = Some((block, source_line));
}

fn close_user_visual_block(
    visual_lines: &mut VisualBuffer,
    active_user: &mut Option<(u64, usize)>,
    last_is_layout: &mut bool,
) {
    if let Some((block, source_line)) = active_user.take() {
        visual_lines.push_source(block, source_line, user_message_padding_row);
        *last_is_layout = false;
    }
}

fn push_projected_transcript_row<'a>(
    visual_lines: &mut VisualBuffer,
    active_user: &mut Option<(u64, usize)>,
    last_is_layout: &mut bool,
    block: u64,
    source_line: usize,
    user: bool,
    build: impl FnOnce() -> Line<'a>,
) {
    if user {
        open_user_visual_block(
            visual_lines,
            active_user,
            block,
            source_line,
            last_is_layout,
        );
    }
    visual_lines.push_source(block, source_line, move || {
        let row = build();
        if user {
            style_user_message_row(row)
        } else {
            row
        }
    });
    *last_is_layout = false;
}

fn visual_scroll_max(total: usize, height: usize) -> usize {
    total.saturating_sub(height)
}

fn clamp_visual_scroll(offset: usize, total: usize, height: usize) -> usize {
    offset.min(visual_scroll_max(total, height))
}

fn visual_row_range(total: usize, height: usize, start: usize) -> Range<usize> {
    let start = clamp_visual_scroll(start, total, height);
    start..start.saturating_add(height).min(total)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScrollMotion {
    LineUp,
    LineDown,
    PageUp,
    PageDown,
    First,
    Last,
}

impl ScrollMotion {
    fn apply(self, start: usize, total: usize, height: usize) -> usize {
        let start = clamp_visual_scroll(start, total, height);
        let max = visual_scroll_max(total, height);
        let page = height.saturating_sub(1).max(1);
        match self {
            Self::LineUp => start.saturating_sub(1),
            Self::LineDown => start.saturating_add(1).min(max),
            Self::PageUp => start.saturating_sub(page),
            Self::PageDown => start.saturating_add(page).min(max),
            Self::First => 0,
            Self::Last => max,
        }
        .min(max)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrivateFeedbackSource {
    Result,
    Notice(usize),
}

struct PrivateFeedbackRow {
    source: PrivateFeedbackSource,
    range: Range<usize>,
    quote_prefix_width: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PrivateFeedbackAnchor {
    source: PrivateFeedbackSource,
    byte: usize,
}

struct PrivateNotice {
    kind: crate::surface::PrivateNoticeKind,
    output: StyledText,
    separated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OverlayDismiss {
    OtherInput,
    Key(KeyCode, KeyModifiers),
}
impl Default for OverlayDismiss {
    fn default() -> Self {
        Self::Key(KeyCode::Esc, KeyModifiers::NONE)
    }
}


type OverlayInputHandler = Box<dyn FnMut(Event) + Send + 'static>;

struct OverlayPolicy {
    dismiss: Option<OverlayDismiss>,
    handler: Option<OverlayInputHandler>,
}

impl OverlayPolicy {
    fn new(
        dismiss: Option<OverlayDismiss>,
        handler: Option<OverlayInputHandler>,
    ) -> Self {
        let handler = if matches!(dismiss, Some(OverlayDismiss::OtherInput)) {
            assert!(
                handler.is_none(),
                "other-input overlays forward events through normal input handling"
            );
            None
        } else {
            Some(handler.expect("routed overlays require an input handler"))
        };
        Self { dismiss, handler }
    }

    fn other_input() -> Self {
        Self::new(Some(OverlayDismiss::OtherInput), None)
    }

    fn closes_on_key(&self, key: &KeyEvent) -> bool {
        matches!(
            self.dismiss,
            Some(OverlayDismiss::Key(code, modifiers))
                if code == key.code && modifiers == key.modifiers
        )
    }

    fn is_other_input(&self) -> bool {
        matches!(self.dismiss, Some(OverlayDismiss::OtherInput))
    }

    fn route(&mut self, event: Event) {
        self.handler
            .as_mut()
            .expect("routed overlays require an input handler")(event);
    }

    fn hint(&self) -> String {
        match self.dismiss {
            Some(OverlayDismiss::OtherInput) => String::from("Any other input closes"),
            Some(OverlayDismiss::Key(code, modifiers)) => {
                let mut chord = Vec::with_capacity(4);
                if modifiers.contains(KeyModifiers::CONTROL) {
                    chord.push(String::from("Ctrl"));
                }
                if modifiers.contains(KeyModifiers::ALT) {
                    chord.push(String::from("Alt"));
                }
                if modifiers.contains(KeyModifiers::SHIFT) {
                    chord.push(String::from("Shift"));
                }
                chord.push(match code {
                    KeyCode::Char(' ') => String::from("Space"),
                    KeyCode::Char(character) => character.to_string(),
                    KeyCode::Esc => String::from("Esc"),
                    other => format!("{other:?}"),
                });
                format!("Press {} to close", chord.join("+"))
            }
            None => String::from("No interactive close"),
        }
    }
}

fn overlay_motion_for_key(key: &KeyEvent) -> Option<ScrollMotion> {
    if key.modifiers != KeyModifiers::NONE {
        return None;
    }
    match key.code {
        KeyCode::Up => Some(ScrollMotion::LineUp),
        KeyCode::Down => Some(ScrollMotion::LineDown),
        KeyCode::PageUp => Some(ScrollMotion::PageUp),
        KeyCode::PageDown => Some(ScrollMotion::PageDown),
        KeyCode::Home => Some(ScrollMotion::First),
        KeyCode::End => Some(ScrollMotion::Last),
        _ => None,
    }
}

fn is_standalone_modifier(key: &KeyEvent) -> bool {
    matches!(key.code, KeyCode::Modifier(_))
}

struct PrivateFeedback {
    header: Option<StyledText>,
    output: StyledText,
    notices: Vec<PrivateNotice>,
    rows: Vec<PrivateFeedbackRow>,
    width: usize,
    height: usize,
    scroll: usize,
    policy: OverlayPolicy,
    layout_dirty: bool,
    pending_anchor: Option<PrivateFeedbackAnchor>,
    quote_blocks: bool,
}

impl PrivateFeedback {
    fn new(
        output: StyledText,
        policy: OverlayPolicy,
    ) -> Self {
        Self {
            header: None,
            output,
            notices: Vec::new(),
            rows: Vec::new(),
            width: 0,
            height: 0,
            scroll: 0,
            policy,
            layout_dirty: false,
            pending_anchor: None,
            quote_blocks: false,
        }
    }

    fn push_notice(&mut self, kind: crate::surface::PrivateNoticeKind, text: &str) {
        let existing = self.notices.iter().position(|notice| notice.kind == kind);
        let separated = existing.map_or_else(
            || !self.output.text.is_empty() || !self.notices.is_empty(),
            |index| self.notices[index].separated,
        );
        if self.pending_anchor.is_none() {
            self.pending_anchor = self.current_anchor();
        }
        let output = private_notice_output(text, separated);
        if let Some(index) = existing {
            self.notices[index].output = output;
        } else {
            self.notices.push(PrivateNotice {
                kind,
                output,
                separated,
            });
        }
        self.layout_dirty = true;
    }

    fn current_anchor(&self) -> Option<PrivateFeedbackAnchor> {
        self.rows.get(self.scroll).map(|row| PrivateFeedbackAnchor {
            source: row.source,
            byte: row.range.start,
        })
    }

    fn anchor_row(&self, anchor: PrivateFeedbackAnchor) -> Option<usize> {
        let target_order = private_feedback_source_order(anchor.source);
        let mut same_source = None;
        let mut successor = None;
        let mut predecessor = None;
        for (index, row) in self.rows.iter().enumerate() {
            if row.source == anchor.source {
                same_source = Some(index);
                if row.range.contains(&anchor.byte) || row.range.start == anchor.byte {
                    return Some(index);
                }
                continue;
            }
            if private_feedback_source_order(row.source) > target_order {
                successor.get_or_insert(index);
            } else {
                predecessor = Some(index);
            }
        }
        same_source.or(successor).or(predecessor)
    }

    fn ensure_layout(&mut self, width: usize, height: usize) {
        let width_changed = self.width != width;
        let viewport_changed = self.width > 0
            && self.height > 0
            && (self.width != width || self.height != height);
        if viewport_changed {
            self.pending_anchor = None;
        }
        let mut requested_anchor = None;
        if width_changed || self.layout_dirty {
            let anchor = self.pending_anchor.or_else(|| self.current_anchor());
            requested_anchor = anchor;
            self.rows.clear();
            if !self.output.text.is_empty() {
                let quote_blocks = self.quote_blocks;
                self.rows.extend(
                    wrap_private_text_rows(&self.output.text, width, quote_blocks)
                        .into_iter()
                        .map(|row| PrivateFeedbackRow {
                            source: PrivateFeedbackSource::Result,
                            range: row.range,
                            quote_prefix_width: row.quote_prefix_width,
                        }),
                );
            }
            for (index, notice) in self.notices.iter().enumerate() {
                self.rows.extend(
                    wrap_private_text(&notice.output.text, width)
                        .into_iter()
                        .map(|range| PrivateFeedbackRow {
                            source: PrivateFeedbackSource::Notice(index),
                            range,
                            quote_prefix_width: 0,
                        }),
                );
            }
            self.width = width;
            self.layout_dirty = false;
            if let Some(anchor) = anchor {
                if let Some(row) = self.anchor_row(anchor) {
                    self.scroll = row;
                }
            }
        }
        self.height = height;
        self.scroll = clamp_visual_scroll(self.scroll, self.rows.len(), height);
        if !viewport_changed {
            if let Some(anchor) = requested_anchor {
                if self.current_anchor() == Some(anchor) {
                    self.pending_anchor = None;
                } else {
                    self.pending_anchor = Some(anchor);
                }
            }
        }
    }

    fn navigate(&mut self, motion: ScrollMotion) -> bool {
        if self.height == 0 {
            return false;
        }
        let next = motion.apply(self.scroll, self.rows.len(), self.height);
        if next == self.scroll {
            self.pending_anchor = None;
            return false;
        }
        self.scroll = next;
        self.pending_anchor = None;
        true
    }
}
fn private_feedback_source_order(source: PrivateFeedbackSource) -> (u8, usize) {
    match source {
        PrivateFeedbackSource::Result => (0, 0),
        PrivateFeedbackSource::Notice(index) => (1, index),
    }
}

fn notification_is_hidden(patterns: &[String], kind: &str) -> bool {
    patterns.iter().any(|pattern| {
        pattern
            .strip_suffix('*')
            .map_or(kind == pattern, |prefix| kind.starts_with(prefix))
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NotificationCategory {
    Global,
    Normal,
}

fn notification_category(line: &TuiLine) -> Option<NotificationCategory> {
    if line.notification_kind.is_some() {
        Some(NotificationCategory::Global)
    } else if matches!(line.kind, LineKind::Notice | LineKind::Error) {
        Some(NotificationCategory::Normal)
    } else {
        None
    }
}

fn notification_groups_together(
    grouping: NotificationGrouping,
    left: NotificationCategory,
    right: NotificationCategory,
) -> bool {
    match grouping {
        NotificationGrouping::Global => {
            left == NotificationCategory::Global && right == NotificationCategory::Global
        }
        NotificationGrouping::Normal => {
            left == NotificationCategory::Normal && right == NotificationCategory::Normal
        }
        NotificationGrouping::All => true,
        NotificationGrouping::None => false,
    }
}

fn private_notice_output(text: &str, separated: bool) -> StyledText {
    let style = Style::default()
        .fg(Color::Red)
        .add_modifier(Modifier::BOLD);
    let mut output = StyledText::default();
    if separated {
        push_safe_presentation_text(&mut output, "\n", style);
    }
    push_safe_presentation_text(&mut output, text, style);
    output.width = str_display_width(&output.text);
    output
}


#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct PopupVerticalLayout {
    header_height: usize,
    top_separator_height: usize,
    body_height: usize,
    bottom_separator_height: usize,
    footer_height: usize,
}

/// Allocate a popup's header, body, and footer plus one-row separators where both
/// sides are actually present and the body keeps at least one usable row.
fn popup_vertical_layout(height: usize, header_rows: usize, footer_rows: usize) -> PopupVerticalLayout {
    if height == 0 {
        return PopupVerticalLayout::default();
    }
    let footer_height = footer_rows.min(height.saturating_sub(1));
    let after_footer = height - footer_height;
    let bottom_separator_height = usize::from(footer_height > 0 && after_footer >= 2);
    let remaining = after_footer - bottom_separator_height;
    let header_height = if header_rows == 0 || remaining <= 1 {
        0
    } else if remaining >= 3 {
        header_rows.min(remaining - 2)
    } else {
        header_rows.min(remaining - 1)
    };
    let top_separator_height =
        usize::from(header_height > 0 && remaining >= header_height + 2);
    let body_height = remaining
        .saturating_sub(header_height)
        .saturating_sub(top_separator_height);
    PopupVerticalLayout {
        header_height,
        top_separator_height,
        body_height,
        bottom_separator_height,
        footer_height,
    }
}

struct WrappedPrivateTextRow {
    range: Range<usize>,
    quote_prefix_width: usize,
}

fn wrap_private_text(text: &str, max_width: usize) -> Vec<Range<usize>> {
    wrap_private_text_rows(text, max_width, false)
        .into_iter()
        .map(|row| row.range)
        .collect()
}

fn leading_presentation_quote_markers(line: &str) -> (usize, usize) {
    let bytes = line.as_bytes();
    let mut depth = 0usize;
    let mut offset = 0usize;
    while bytes.get(offset) == Some(&b'>') && bytes.get(offset + 1) == Some(&b' ') {
        depth += 1;
        offset += 2;
    }
    (depth, offset)
}

fn private_quote_prefix_layout(depth: usize, body: &str, max_width: usize) -> (usize, usize) {
    if depth == 0 {
        return (0, max_width);
    }
    let body_min_width = if body.is_empty() {
        0
    } else if body.chars().any(|character| char_display_width(character) > 1) {
        2
    } else {
        1
    };
    let max_prefix_width = max_width.saturating_sub(body_min_width);
    let quote_prefix_width = depth.saturating_mul(2).min(max_prefix_width);
    let content_width = max_width.saturating_sub(quote_prefix_width).max(1);
    (quote_prefix_width, content_width)
}

fn wrap_private_text_rows(
    text: &str,
    max_width: usize,
    quote_blocks: bool,
) -> Vec<WrappedPrivateTextRow> {
    let max_width = max_width.max(1);
    let mut rows = Vec::new();
    let mut line_start = 0;

    for line in text.split('\n') {
        let (quote_depth, body_start) = if quote_blocks {
            leading_presentation_quote_markers(line)
        } else {
            (0, 0)
        };
        let body = &line[body_start..];
        let (quote_prefix_width, content_width) =
            private_quote_prefix_layout(quote_depth, body, max_width);
        let mut row_start = 0;
        let mut offset = 0;
        let mut width = 0usize;
        for grapheme in Line::raw(body).styled_graphemes(Style::default()) {
            let grapheme_width = str_display_width(grapheme.symbol);
            if offset > row_start && width.saturating_add(grapheme_width) > content_width {
                rows.push(WrappedPrivateTextRow {
                    range: line_start + body_start + row_start
                        ..line_start + body_start + offset,
                    quote_prefix_width,
                });
                row_start = offset;
                width = 0;
            }
            width = width.saturating_add(grapheme_width);
            offset += grapheme.symbol.len();
        }
        rows.push(WrappedPrivateTextRow {
            range: line_start + body_start + row_start..line_start + line.len(),
            quote_prefix_width,
        });
        line_start += line.len() + 1;
    }

    rows
}


fn private_feedback_line<'a>(output: &'a StyledText, range: &Range<usize>) -> Line<'a> {
    styled_text_range_line(output, range)
}

fn private_feedback_row_line<'a>(output: &'a StyledText, row: &PrivateFeedbackRow) -> Line<'a> {
    let mut line = private_feedback_line(output, &row.range);
    if row.quote_prefix_width > 0 {
        let mut prefix = "│ ".repeat(row.quote_prefix_width / 2);
        if row.quote_prefix_width % 2 == 1 {
            prefix.push('│');
        }
        line.spans.insert(
            0,
            Span::styled(prefix, Style::default().add_modifier(Modifier::DIM)),
        );
    }
    line
}


fn refresh_markdown_block(lines: &mut [TuiLine], block: u64, highlight: bool) {
    let indices = lines
        .iter()
        .enumerate()
        .filter(|(_, line)| {
            line.block == Some(block) && line.formatted.is_none()
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    let Some(&first_index) = indices.first() else {
        return;
    };
    for &index in &indices {
        lines[index].rows = None;
        lines[index].hidden = false;
    }
    let first = &lines[first_index];
    let base = transcript_line_style(first);
    let prompt = first.prompt.clone();
    let operation_prefix = first
        .operation
        .filter(|operation| operation.prefix_len > 0)
        .map(|operation| (operation.prefix_len, first.kind.style().fg));
    let sources = indices
        .iter()
        .map(|&index| &lines[index].text[lines[index].prefix_len..])
        .collect::<Vec<_>>();
    let rendered = markdown::render_block(&sources, base, &first.carry, highlight);
    let mut items = rendered.rows;
    if let Some((prefix_len, Some(source_color))) = operation_prefix {
        if let Some(item) = items.first_mut() {
            match item {
                markdown::Item::Line(row) => row.recolor_prefix(prefix_len, source_color),
                markdown::Item::Table(table) => table.recolor_prefix(prefix_len, source_color),
            }
        }
    }
    if let Some(prompt) = prompt {
        if items.is_empty() {
            items.push(markdown::Item::Line(markdown::Row::blank()));
        }
        let continuation = " ".repeat(prompt.display_width());
        for (position, item) in items.iter_mut().enumerate() {
            let markdown::Item::Line(row) = item else {
                continue;
            };
            if position == 0 {
                for span in prompt.spans.iter().rev() {
                    row.prepend_span(&prompt.text[span.start..span.end], span.style, None);
                }
            } else {
                row.prepend_span(&continuation, Style::default(), None);
            }
        }
    }
    let carrier_hidden = items.is_empty();
    let mut rows = Some(items);
    for (position, &index) in indices.iter().enumerate() {
        let line = &mut lines[index];
        if position == 0 {
            line.rows = rows.take();
            line.hidden = carrier_hidden;
        } else {
            line.rows = None;
            line.hidden = true;
        }
    }
}

fn seal_pending_code(lines: &mut [TuiLine], block: u64) -> bool {
    let Some(first_index) = lines.iter().position(|line| line.block == Some(block)) else {
        return false;
    };
    let first = &lines[first_index];
    if !first.carry.has_pending_code() {
        return false;
    }
    let sources = lines
        .iter()
        .filter(|line| line.block == Some(block))
        .map(|line| &line.text[line.prefix_len..])
        .collect::<Vec<_>>();
    let carry = markdown::seal_carry(&sources, transcript_line_style(first), &first.carry);
    lines[first_index].carry = carry;
    true
}

fn finish_stream_block(lines: &mut [TuiLine], block: u64, highlight: bool) {
    if seal_pending_code(lines, block) {
        refresh_markdown_block(lines, block, highlight);
    }
}

fn refresh_all_markdown_blocks(lines: &mut [TuiLine], highlight: bool) {
    let blocks = lines
        .iter()
        .filter_map(|line| line.block)
        .collect::<HashSet<_>>();
    for block in blocks {
        refresh_markdown_block(lines, block, highlight);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AnswerStreamKey {
    agent_id: Option<AgentId>,
    turn_scope: Option<ScopeId>,
    turn_id: TurnId,
    llm_call_id: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AnswerIdentity {
    session_id: SessionId,
    agent_id: AgentId,
    turn_scope: ScopeId,
    turn_id: TurnId,
    llm_call_id: Option<u64>,
}

struct AnswerBlock {
    origin: Option<AnswerIdentity>,
    anchor: Option<TurnDisplayAnchor>,
    metrics: Option<TurnMetricsView>,
    footer: Option<StyledText>,
    source_complete: bool,
    source_ends_with_newline: bool,
}

fn answer_identity_can_correspond(source: &AnswerIdentity, target: &AnswerIdentity) -> bool {
    source.session_id == target.session_id
        && source.agent_id == target.agent_id
        && source.turn_scope == target.turn_scope
        && source.turn_id == target.turn_id
        && source
            .llm_call_id
            .map_or(true, |call_id| Some(call_id) == target.llm_call_id)
}

fn answer_stream_key_can_correspond(key: &AnswerStreamKey, target: &AnswerIdentity) -> bool {
    key.turn_id == target.turn_id
        && key
            .agent_id
            .as_ref()
            .map_or(true, |agent_id| agent_id == &target.agent_id)
        && key
            .turn_scope
            .map_or(true, |turn_scope| turn_scope == target.turn_scope)
        && key
            .llm_call_id
            .map_or(true, |call_id| Some(call_id) == target.llm_call_id)
}

fn answer_block_may_correspond(
    streams: &TranscriptStreams,
    block: u64,
    target: &AnswerIdentity,
) -> bool {
    let mut known_unrelated = false;
    if let Some(answer) = streams.answer_blocks.get(&block) {
        if let Some(origin) = answer.origin.as_ref() {
            if answer_identity_can_correspond(origin, target) {
                return true;
            }
            known_unrelated = true;
        } else if let Some(anchor) = answer.anchor.as_ref() {
            if anchor.session_id == target.session_id
                && anchor.agent_id == target.agent_id
                && anchor.turn_id == target.turn_id
            {
                return true;
            }
            known_unrelated = true;
        }
    }

    let mut has_cursor_identity = false;
    for (key, cursor) in &streams.answers {
        if cursor.block == block {
            has_cursor_identity = true;
            if answer_stream_key_can_correspond(key, target) {
                return true;
            }
        }
    }
    !known_unrelated && !has_cursor_identity
}

fn has_ambiguous_answer_source(
    lines: &[TuiLine],
    streams: &TranscriptStreams,
    target_block: u64,
    target_key: &AnswerStreamKey,
    target: &AnswerIdentity,
) -> bool {
    for line in lines
        .iter()
        .filter(|line| line.answer && line.turn.as_deref() == Some(&target.turn_id))
    {
        let Some(block) = line.block else {
            return true;
        };
        if block != target_block && answer_block_may_correspond(streams, block, target) {
            return true;
        }
    }

    streams.answers.iter().any(|(key, cursor)| {
        if key == target_key && cursor.block == target_block {
            return false;
        }
        cursor.block == target_block
            || (key.turn_id == target.turn_id && answer_stream_key_can_correspond(key, target))
    })
}

#[derive(Clone)]
struct StreamCursor {
    block: u64,
    display_order: (u64, u8),
    kind: LineKind,
    turn: Option<Arc<TurnId>>,
    open_line: bool,
    carry: markdown::Carry,
    source_complete: bool,
    source_ends_with_newline: bool,
    next_source_line: usize,
}

struct ToolResultCache {
    source: String,
    highlight: bool,
    rendered: markdown::RenderedBlock,
}

#[derive(Clone, PartialEq, Eq)]
struct ToolLayoutKey {
    content_width: usize,
    frame_width: usize,
    highlight: bool,
    show_tool_output: bool,
    show_thinking: bool,
    tool_result_mode: ToolResultMode,
    result_max_lines: Option<u16>,
    settled: bool,
    rewritten: bool,
    epoch: u64,
}

#[derive(Clone)]
struct CachedToolVisualRow {
    line: Line<'static>,
    source_line: usize,
    visual_row: usize,
    full_width: bool,
}

struct ToolLayoutCache {
    key: ToolLayoutKey,
    rows: Vec<CachedToolVisualRow>,
}

struct ToolExecutionState {
    presentation: ToolPresentation,
    block: u64,
    live: bool,
    metrics: Option<TurnMetricsView>,
    footer: Option<StyledText>,
    result: Option<ToolResultCache>,
    trimmed: bool,
    layout_epoch: u64,
    layout: RefCell<Option<ToolLayoutCache>>,
}

fn invalidate_tool_layout(state: &mut ToolExecutionState) {
    state.layout_epoch = state.layout_epoch.wrapping_add(1);
    state.layout.borrow_mut().take();
}

fn strip_tool_display_payloads(presentation: &mut ToolPresentation) {
    presentation.content = None;
    presentation.preview = None;
    presentation.result_markdown = None;
    presentation.result_max_lines = None;
    presentation.result_header_suffix = None;
}

fn release_trimmed_tool_payloads(state: &mut ToolExecutionState) {
    strip_tool_display_payloads(&mut state.presentation);
    state.result = None;
    state.live = false;
    state.metrics = None;
    state.footer = None;
    state.trimmed = true;
    invalidate_tool_layout(state);
}

fn refresh_tool_result_cache(state: &mut ToolExecutionState, highlight: bool) -> bool {
    let source = (state.presentation.mode != ToolPresentationMode::Reference)
        .then_some(state.presentation.result_markdown.as_deref())
        .flatten()
        .filter(|source| !source.trim().is_empty());
    let Some(source) = source else {
        let changed = state.result.take().is_some();
        if changed {
            invalidate_tool_layout(state);
        }
        return changed;
    };
    if let Some(cache) = &state.result {
        if cache.highlight == highlight && cache.source == source {
            return false;
        }
    }
    let lines = source.lines().collect::<Vec<_>>();
    let rendered = markdown::render_block(
        &lines,
        LineKind::Text.style(),
        &markdown::Carry::default(),
        highlight,
    );
    let changed = if rendered.rows.is_empty() {
        state.result.take().is_some()
    } else {
        state.result = Some(ToolResultCache {
            source: source.to_string(),
            highlight,
            rendered,
        });
        true
    };
    if changed {
        invalidate_tool_layout(state);
    }
    changed
}

fn refresh_streams_tool_highlight(streams: &mut TranscriptStreams, highlight: bool) {
    for state in streams.tool_executions.values_mut() {
        if !state.trimmed {
            refresh_tool_result_cache(state, highlight);
        }
    }
}

fn invalidate_streams_tool_layouts(streams: &mut TranscriptStreams) {
    for state in streams.tool_executions.values_mut() {
        invalidate_tool_layout(state);
    }
}

#[derive(Default)]
struct TranscriptStreams {
    next_block: u64,
    display_order: OnceCell<Vec<usize>>,
    generic: Option<StreamCursor>,
    answers: HashMap<AnswerStreamKey, StreamCursor>,
    answer_blocks: HashMap<u64, AnswerBlock>,
    thinking: HashMap<TurnId, StreamCursor>,
    inspector_tools: HashMap<(TurnId, String), StreamCursor>,
    tool_executions: HashMap<String, ToolExecutionState>,
    last_finished_order: Option<u64>,
    #[cfg(test)]
    tool_layout_render_count: Cell<usize>,
}

impl TranscriptStreams {
    fn new_cursor(&mut self, kind: LineKind, turn: Option<&TurnId>) -> StreamCursor {
        self.next_block += 1;
        StreamCursor {
            block: self.next_block,
            display_order: (self.next_block, 0),
            kind,
            turn: turn.map(|turn| Arc::new(turn.clone())),
            open_line: false,
            carry: markdown::Carry::default(),
            source_complete: true,
            source_ends_with_newline: false,
            next_source_line: 0,
        }
    }

    fn cursor_mut(&mut self, block: u64) -> Option<&mut StreamCursor> {
        if let Some(cursor) = self.generic.as_mut() {
            if cursor.block == block {
                return Some(cursor);
            }
        }
        if let Some(cursor) = self.answers.values_mut().find(|cursor| cursor.block == block) {
            return Some(cursor);
        }
        if let Some(cursor) = self.thinking.values_mut().find(|cursor| cursor.block == block) {
            return Some(cursor);
        }
        if let Some(cursor) = self
            .inspector_tools
            .values_mut()
            .find(|cursor| cursor.block == block)
        {
            return Some(cursor);
        }
        None
    }

    fn cursor_for_block(&self, block: u64) -> Option<&StreamCursor> {
        self.generic
            .as_ref()
            .filter(|cursor| cursor.block == block)
            .or_else(|| self.answers.values().find(|cursor| cursor.block == block))
            .or_else(|| self.thinking.values().find(|cursor| cursor.block == block))
            .or_else(|| {
                self.inspector_tools
                    .values()
                    .find(|cursor| cursor.block == block)
            })
    }

    fn set_carry(&mut self, block: u64, carry: markdown::Carry) {
        if let Some(cursor) = self.cursor_mut(block) {
            cursor.carry = carry;
        }
    }

    fn finish_answer(
        &mut self,
        lines: &mut [TuiLine],
        key: &AnswerStreamKey,
        highlight: bool,
    ) {
        if let Some(cursor) = self.answers.remove(key) {
            finish_stream_block(lines, cursor.block, highlight);
        }
    }

    fn finish_turn(&mut self, lines: &mut [TuiLine], turn: &TurnId, highlight: bool) {
        self.answers.retain(|key, cursor| {
            if &key.turn_id == turn {
                finish_stream_block(lines, cursor.block, highlight);
                false
            } else {
                true
            }
        });
        if let Some(cursor) = self.thinking.remove(turn) {
            finish_stream_block(lines, cursor.block, highlight);
        }
        self.inspector_tools.retain(|(active_turn, _), cursor| {
            if active_turn == turn {
                finish_stream_block(lines, cursor.block, highlight);
                false
            } else {
                true
            }
        });
    }
}

struct SessionTranscript {
    generation: u64,
    lines: Vec<TuiLine>,
    stream_open: bool,
    streams: TranscriptStreams,
    reading: transcript_reading::TranscriptReading,
    history_seeded: bool,
}

impl Default for SessionTranscript {
    fn default() -> Self {
        Self {
            generation: next_transcript_generation(),
            lines: Vec::new(),
            stream_open: false,
            streams: TranscriptStreams::default(),
            reading: transcript_reading::TranscriptReading::FollowTail,
            history_seeded: false,
        }
    }
}

struct TrimmedSources {
    dirty: Vec<u64>,
    evicted: Vec<(u64, markdown::Carry)>,
}
fn mark_answer_source_incomplete(streams: &mut TranscriptStreams, block: u64) {
    if let Some(answer) = streams.answer_blocks.get_mut(&block) {
        answer.source_complete = false;
        answer.anchor = None;
        answer.metrics = None;
        answer.footer = None;
    }
    if let Some(cursor) = streams.cursor_mut(block) {
        cursor.source_complete = false;
    }
}

fn trim_transcript_lines(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    current_cursor: Option<&StreamCursor>,
) -> TrimmedSources {
    if lines.len() <= MAX_TRANSCRIPT_LINES {
        return TrimmedSources {
            dirty: Vec::new(),
            evicted: Vec::new(),
        };
    }
    let excess = lines.len() - MAX_TRANSCRIPT_LINES;
    let surviving_blocks = lines
        .iter()
        .skip(excess)
        .filter_map(|line| line.block)
        .collect::<HashSet<_>>();
    let evicted_tool_blocks = lines
        .iter()
        .take(excess)
        .filter_map(|line| line.block)
        .filter(|block| !surviving_blocks.contains(block))
        .filter(|block| {
            streams
                .tool_executions
                .values()
                .any(|state| state.block == *block)
        })
        .collect::<HashSet<_>>();
    let mut advanced = Vec::new();
    {
        let mut starts = HashMap::new();
        let mut groups: HashMap<u64, Vec<&str>> = HashMap::new();
        for line in lines.iter().take(excess) {
            if line.formatted.is_some() {
                continue;
            }
            let Some(block) = line.block else {
                continue;
            };
            starts.entry(block).or_insert(&line.carry);
            groups
                .entry(block)
                .or_default()
                .push(&line.text[line.prefix_len..]);
        }
        for (block, sources) in groups {
            let carry = starts
                .remove(&block)
                .expect("trimmed block has a start carry");
            let cursor = current_cursor
                .filter(|cursor| cursor.block == block)
                .or_else(|| streams.cursor_for_block(block));
            let last_line_open = !surviving_blocks.contains(&block)
                && cursor.is_some_and(|cursor| cursor.open_line);
            advanced.push((
                block,
                markdown::advance_carry(&sources, carry, last_line_open),
            ));
        }
    }
    lines.drain(0..excess);
    let mut trimmed = TrimmedSources {
        dirty: Vec::new(),
        evicted: Vec::new(),
    };
    for (block, carry) in advanced {
        if let Some(index) = lines.iter().position(|line| line.block == Some(block)) {
            lines[index].carry = carry;
            trimmed.dirty.push(block);
        } else {
            trimmed.evicted.push((block, carry));
        }
    }
    for block in evicted_tool_blocks {
        if let Some(state) = streams
            .tool_executions
            .values_mut()
            .find(|state| state.block == block)
        {
            release_trimmed_tool_payloads(state);
        }
    }
    trimmed
}

fn retire_evicted_stream_block(
    streams: &mut TranscriptStreams,
    block: u64,
    carry: markdown::Carry,
) {
    let scoped_answer = streams
        .answer_blocks
        .remove(&block)
        .is_some_and(|answer| answer.origin.is_some());
    if scoped_answer && streams.cursor_for_block(block).is_some() {
        streams.next_block += 1;
        let replacement = streams.next_block;
        if let Some(cursor) = streams.cursor_mut(block) {
            cursor.block = replacement;
            cursor.carry = carry;
            cursor.source_complete = false;
        }
        streams.display_order.take();
    } else {
        streams.set_carry(block, carry);
    }
}
fn apply_trim(
    lines: &mut [TuiLine],
    streams: &mut TranscriptStreams,
    trimmed: TrimmedSources,
    highlight: bool,
    skip_refresh: Option<u64>,
) {
    for block in &trimmed.dirty {
        mark_answer_source_incomplete(streams, *block);
    }
    for (block, carry) in trimmed.evicted {
        retire_evicted_stream_block(streams, block, carry);
    }
    for block in trimmed.dirty {
        if Some(block) != skip_refresh {
            refresh_markdown_block(lines, block, highlight);
        }
    }
}

fn stream_source_segments<'a>(content: &'a str) -> impl Iterator<Item = (&'a str, bool)> + 'a {
    content.split_inclusive('\n').map(|segment| match segment.strip_suffix('\n') {
        Some(text) => (text, true),
        None => (segment, false),
    })
}

fn append_stream_block(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    cursor: &mut StreamCursor,
    content: &str,
    answer: bool,
    highlight: bool,
    operation: Option<OperationMeta>,
) -> bool {
    if content.is_empty() {
        return false;
    }
    let original_len = lines.len();
    let mut inserted = false;
    let mut block = cursor.block;
    let mut last = lines.iter().rposition(|line| line.block == Some(block));
    let mut pending_carry = if last.is_none() {
        Some(std::mem::take(&mut cursor.carry))
    } else {
        None
    };
    let mut dirty = HashSet::new();
    let mut segments = stream_source_segments(content).peekable();
    let mut first = true;
    while let Some((segment, ends_with_newline)) = segments.next() {
        if first && cursor.open_line && last.is_some() {
            lines[last.expect("open line exists")].text.push_str(segment);
        } else {
            let source_line = cursor.next_source_line;
            cursor.next_source_line += 1;
            let mut line = TuiLine::source(
                segment.to_string(),
                cursor.kind,
                cursor.turn.as_ref().map(Arc::clone),
                block,
                source_line,
                cursor.display_order,
                answer,
            );
            if let Some(operation) = operation {
                line.operation = Some(OperationMeta {
                    status: operation.status,
                    prefix_len: if source_line == 0 {
                        operation.prefix_len
                    } else {
                        0
                    },
                });
            }
            if let Some(carry) = pending_carry.take() {
                line.carry = carry;
            }
            lines.push(line);
            inserted = true;
        }
        let was_open_line = cursor.open_line;
        cursor.open_line = segments.peek().is_none() && !ends_with_newline;
        if first && was_open_line && ends_with_newline && seal_pending_code(lines, block) {
            cursor.carry = markdown::Carry::default();
        }
        if lines.len() > MAX_TRANSCRIPT_LINES + TRIM_BATCH_LINES {
            let trimmed = trim_transcript_lines(lines, streams, Some(&*cursor));
            for dirty_block in &trimmed.dirty {
                mark_answer_source_incomplete(streams, *dirty_block);
                if *dirty_block == block {
                    cursor.source_complete = false;
                }
            }
            for (evicted, carry) in trimmed.evicted {
                if evicted == block {
                    streams.answer_blocks.remove(&evicted);
                    streams.next_block += 1;
                    block = streams.next_block;
                    cursor.block = block;
                    cursor.carry = carry;
                    cursor.source_complete = false;
                    cursor.open_line = false;
                    pending_carry = Some(std::mem::take(&mut cursor.carry));
                    streams.display_order.take();
                } else {
                    retire_evicted_stream_block(streams, evicted, carry);
                }
            }
            last = lines.iter().rposition(|line| line.block == Some(block));
            dirty.extend(trimmed.dirty);
        }
        first = false;
    }
    if lines.len() > MAX_TRANSCRIPT_LINES {
        let trimmed = trim_transcript_lines(lines, streams, Some(&*cursor));
        for dirty_block in &trimmed.dirty {
            mark_answer_source_incomplete(streams, *dirty_block);
            if *dirty_block == block {
                cursor.source_complete = false;
            }
        }
        for (evicted, carry) in trimmed.evicted {
            if evicted == block {
                streams.answer_blocks.remove(&evicted);
                streams.next_block += 1;
                block = streams.next_block;
                cursor.block = block;
                cursor.carry = carry;
                cursor.source_complete = false;
                cursor.open_line = false;
                streams.display_order.take();
            } else {
                retire_evicted_stream_block(streams, evicted, carry);
            }
        }
        dirty.extend(trimmed.dirty);
    }
    if let Some(carry) = pending_carry.take() {
        cursor.carry = carry;
    }
    cursor.open_line = !content.ends_with('\n');
    cursor.source_ends_with_newline = content.ends_with('\n');
    dirty.remove(&block);
    for dirty_block in dirty {
        refresh_markdown_block(lines, dirty_block, highlight);
    }
    refresh_markdown_block(lines, block, highlight);
    lines.len() != original_len || inserted
}

fn reconcile_answer_stream_in(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    origin: &AnswerOrigin,
    handle: &AnswerOutputHandle,
    content: &str,
    highlight: bool,
) -> bool {
    if content.is_empty() || handle.session_id != origin.session_id {
        return false;
    }

    let key = AnswerStreamKey {
        agent_id: Some(origin.agent_id.clone()),
        turn_scope: Some(origin.turn_scope),
        turn_id: origin.turn_id.clone(),
        llm_call_id: origin.llm_call_id,
    };
    let Some(cursor) = streams.answers.get(&key) else {
        return false;
    };
    let Some(answer) = streams.answer_blocks.get(&handle.block_id) else {
        return false;
    };
    let Some(identity) = answer.origin.as_ref() else {
        return false;
    };
    if cursor.block != handle.block_id
        || cursor.kind != LineKind::Text
        || cursor.turn.as_deref() != Some(&origin.turn_id)
        || !cursor.source_complete
        || !answer.source_complete
        || answer.anchor.is_some()
        || identity.session_id != origin.session_id
        || identity.agent_id != origin.agent_id
        || identity.turn_scope != origin.turn_scope
        || identity.turn_id != origin.turn_id
        || identity.llm_call_id != origin.llm_call_id
        || cursor.source_ends_with_newline != answer.source_ends_with_newline
        || cursor.open_line == cursor.source_ends_with_newline
    {
        return false;
    }

    let block = handle.block_id;
    let mut source_count = 0;
    for line in lines.iter().filter(|line| line.block == Some(block)) {
        if !line.answer
            || line.kind != cursor.kind
            || line.turn.as_deref() != Some(&origin.turn_id)
            || line.display_order != cursor.display_order
            || line.prefix_len != 0
        {
            return false;
        }
        source_count += 1;
    }
    if source_count == 0 {
        return false;
    }
    if answer_source_matches(lines, block, answer, content) {
        return true;
    }
    if origin.llm_call_id.is_none()
        || has_ambiguous_answer_source(lines, streams, block, &key, identity)
    {
        return false;
    }

    let replacement_count = stream_source_segments(content).count();
    let Some(replacement_len) = lines
        .len()
        .checked_sub(source_count)
        .and_then(|retained| retained.checked_add(replacement_count))
    else {
        return false;
    };
    if replacement_len > MAX_TRANSCRIPT_LINES {
        return false;
    }

    let display_order = cursor.display_order;
    let kind = cursor.kind;
    let turn = cursor.turn.clone();
    let source_ends_with_newline = content.ends_with('\n');
    let mut replacement = Vec::with_capacity(replacement_count);
    for (source_line, (segment, _)) in stream_source_segments(content).enumerate() {
        replacement.push(TuiLine::source(
            segment.to_string(),
            kind,
            turn.as_ref().map(Arc::clone),
            block,
            source_line,
            display_order,
            true,
        ));

    }
    let mut final_replacement = Some(replacement.pop().expect("nonempty content has a source row"));
    let mut replacement = replacement.into_iter();
    let old_lines = std::mem::take(lines);
    let mut reconciled = Vec::with_capacity(replacement_len);
    let mut source_slot = 0;
    for line in old_lines {
        if line.block == Some(block) {
            source_slot += 1;
            if source_slot == source_count {
                reconciled.extend(replacement.by_ref());
                reconciled.push(final_replacement.take().expect("target source has a last slot"));
            } else if let Some(replacement_line) = replacement.next() {
                reconciled.push(replacement_line);
            }
        } else {
            reconciled.push(line);
        }
    }
    debug_assert_eq!(source_slot, source_count);
    *lines = reconciled;

    streams.display_order.take();
    if let Some(answer) = streams.answer_blocks.get_mut(&block) {
        answer.source_ends_with_newline = source_ends_with_newline;
    }
    if let Some(cursor) = streams.answers.get_mut(&key) {
        cursor.open_line = !source_ends_with_newline;
        cursor.carry = markdown::Carry::default();
        cursor.source_ends_with_newline = source_ends_with_newline;
        cursor.next_source_line = replacement_count;
    }
    refresh_markdown_block(lines, block, highlight);
    true
}

fn push_thinking_transcript(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    turn: &TurnId,
    content: &str,
    highlight: bool,
) {
    if content.is_empty() {
        return;
    }
    let before = streams
        .answers
        .iter()
        .filter_map(|(key, cursor)| {
            (&key.turn_id == turn).then_some(cursor.display_order.0)
        })
        .min();
    if !streams.thinking.contains_key(turn) {
        let mut cursor = streams.new_cursor(LineKind::Thinking, Some(turn));
        cursor.display_order = (before.unwrap_or(cursor.block), 0);
        streams.thinking.insert(turn.clone(), cursor);
    }
    let mut cursor = streams
        .thinking
        .remove(turn)
        .expect("thinking cursor exists");
    let appended = append_stream_block(lines, streams, &mut cursor, content, false, highlight, None);
    streams.thinking.insert(turn.clone(), cursor);
    if appended {
        streams.display_order.take();
    }
}

fn push_answer_transcript(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    turn: &TurnId,
    content: &str,
    stream_chunk: bool,
    highlight: bool,
    origin: Option<AnswerIdentity>,
    anchor: Option<TurnDisplayAnchor>,
) -> Option<u64> {
    if content.is_empty() {
        return None;
    }
    let after = streams.thinking.get(turn).map(|cursor| cursor.display_order.0);
    let agent_id = origin
        .as_ref()
        .map(|origin| origin.agent_id.clone())
        .or_else(|| anchor.as_ref().map(|anchor| anchor.agent_id.clone()));
    let turn_scope = origin.as_ref().map(|origin| origin.turn_scope);
    let key = AnswerStreamKey {
        agent_id,
        turn_scope,
        turn_id: turn.clone(),
        llm_call_id: origin.as_ref().and_then(|origin| origin.llm_call_id),
    };
    let (block, source_complete, source_ends_with_newline) = if stream_chunk {
        if !streams.answers.contains_key(&key) {
            let mut cursor = streams.new_cursor(LineKind::Text, Some(turn));
            cursor.display_order = (after.unwrap_or(cursor.block), 1);
            streams.answers.insert(key.clone(), cursor);
        }
        let mut cursor = streams
            .answers
            .remove(&key)
            .expect("answer cursor exists");
        let appended = append_stream_block(lines, streams, &mut cursor, content, true, highlight, None);
        let block = cursor.block;
        let source_complete = cursor.source_complete;
        let source_ends_with_newline = cursor.source_ends_with_newline;
        streams.answers.insert(key, cursor);
        if appended {
            streams.display_order.take();
        }
        (block, source_complete, source_ends_with_newline)
    } else {
        if let Some(cursor) = streams.answers.remove(&key) {
            finish_stream_block(lines, cursor.block, highlight);
        }
        let mut cursor = streams.new_cursor(LineKind::Text, Some(turn));
        cursor.display_order = (after.unwrap_or(cursor.block), 1);
        let appended = append_stream_block(lines, streams, &mut cursor, content, true, highlight, None);
        let block = cursor.block;
        if appended {
            streams.display_order.take();
        }
        (
            block,
            cursor.source_complete,
            cursor.source_ends_with_newline,
        )
    };
    if origin.is_some() || anchor.is_some() {
        let answer_block = streams.answer_blocks.entry(block).or_insert_with(|| AnswerBlock {
            origin: None,
            anchor: None,
            metrics: None,
            footer: None,
            source_complete,
            source_ends_with_newline,
        });
        answer_block.origin = origin;
        answer_block.anchor = anchor;
        answer_block.metrics = None;
        answer_block.footer = None;
        answer_block.source_complete = source_complete;
        answer_block.source_ends_with_newline = source_ends_with_newline;
    }
    lines
        .iter()
        .any(|line| line.block == Some(block))
        .then_some(block)
}


fn finish_generic_transcript(
    lines: &mut [TuiLine],
    streams: &mut TranscriptStreams,
    highlight: bool,
) {
    if let Some(cursor) = streams.generic.take() {
        finish_stream_block(lines, cursor.block, highlight);
    }
}


fn finish_transcript_block(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    highlight: bool,
) {
    let after_block = streams.next_block;
    finish_transcript_block_at(lines, streams, after_block, highlight);
}

fn finish_transcript_block_at(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    after_block: u64,
    highlight: bool,
) {
    if lines.is_empty()
        || lines.last().is_some_and(|line| {
            line.block.is_none() && line.display_order == (after_block, 2)
        })
    {
        return;
    }
    lines.push(TuiLine::layout_blank(after_block));
    streams.display_order.take();
    let trimmed = trim_transcript_lines(lines, streams, None);
    apply_trim(lines, streams, trimmed, highlight, None);
}

fn finish_turn_transcript(
    lines: &mut [TuiLine],
    streams: &mut TranscriptStreams,
    turn: &TurnId,
    highlight: bool,
) {
    streams.last_finished_order = lines.iter().rposition(|line| line.turn.as_deref() == Some(turn))
        .map(|last| {
            lines[last + 1..].iter()
                .filter(|line| line.turn.is_none() && line.block.is_some())
                .map(|line| line.display_order.0)
                .fold(lines[last].display_order.0, u64::max)
        });
    streams.finish_turn(lines, turn, highlight);
}

fn tool_state_style(status: ToolPresentationStatus) -> Style {
    let color = match status {
        ToolPresentationStatus::Running => Color::Cyan,
        ToolPresentationStatus::Succeeded => Color::Green,
        ToolPresentationStatus::Failed => Color::Red,
        ToolPresentationStatus::Cancelled => Color::Gray,
        ToolPresentationStatus::OutcomeUnknown => Color::Yellow,
        ToolPresentationStatus::Backgrounded => Color::Blue,
    };
    Style::default().fg(color)
}

fn tool_status_marker(status: ToolPresentationStatus, frame: usize) -> &'static str {
    match status {
        ToolPresentationStatus::Running => {
            TOOL_SPINNER_FRAMES[frame % TOOL_SPINNER_FRAMES.len()]
        }
        ToolPresentationStatus::Succeeded => "✓",
        ToolPresentationStatus::Failed => "✗",
        ToolPresentationStatus::Cancelled => "⊘",
        ToolPresentationStatus::OutcomeUnknown => "?",
        ToolPresentationStatus::Backgrounded => "↪",
    }
}

fn tool_duration_seconds(duration_ms: u64) -> String {
    format!("{} s", status_format::seconds(duration_ms))
}

fn tool_header_styled(presentation: &ToolPresentation, frame: usize) -> StyledText {
    let state_style = tool_state_style(presentation.status);
    let separator_style = Style::default().fg(Color::DarkGray);
    let subdued_style = Style::default()
        .fg(Color::DarkGray)
        .add_modifier(Modifier::DIM);
    let mut rendered = StyledText::default();
    let (title, name) = crate::display::tool_header_names(presentation);
    let identity_style = state_style.add_modifier(Modifier::BOLD);
    rendered.push(
        tool_status_marker(presentation.status, frame),
        state_style,
    );
    rendered.push(" ", Style::default());
    rendered.push(&title, identity_style);
    if let Some(name) = name.as_deref() {
        rendered.push(" · ", separator_style);
        rendered.push(name, identity_style);
    }
    rendered.push(" · ", separator_style);
    rendered.push(
        crate::display::tool_status_label(presentation.status),
        identity_style,
    );
    if let Some(summary) = crate::display::tool_display_summary(presentation) {
        rendered.push(" · ", separator_style);
        rendered.push(&summary, Style::default());
    }
    if let Some(duration_ms) = presentation.duration_ms {
        rendered.push(" · ", separator_style);
        rendered.push(&tool_duration_seconds(duration_ms), subdued_style);
    }
    if presentation.truncated && presentation.mode != ToolPresentationMode::Reference {
        rendered.push(" · ", separator_style);
        rendered.push("truncated", subdued_style);
    }
    if let Some(suffix) = crate::display::tool_header_suffix(presentation) {
        rendered.push(" · ", separator_style);
        rendered.push(&suffix, Style::default());
    }
    rendered.width = str_display_width(&rendered.text);
    rendered
}

fn paint_live_tool_spinner(line: &mut Line<'static>, frame: &str) -> bool {
    let Some(first) = line.spans.first_mut() else {
        return false;
    };
    let mut chars = first.content.chars();
    let Some(glyph) = chars.next() else {
        return false;
    };
    if !TOOL_SPINNER_FRAMES
        .iter()
        .any(|frame| frame.chars().next() == Some(glyph))
    {
        return false;
    }
    let rest = chars.as_str().to_string();
    first.content = format!("{frame}{rest}").into();
    true
}

fn make_tool_block_line(
    presentation: &ToolPresentation,
    block: u64,
    display_order: (u64, u8),
) -> TuiLine {
    let turn = Some(Arc::new(presentation.turn_id.clone()));
    let header_kind = if presentation.status == ToolPresentationStatus::Failed {
        LineKind::Error
    } else {
        LineKind::Text
    };
    let header = tool_header_styled(presentation, 0);
    make_formatted_tool_line(header, header_kind, turn, block, 0, display_order)
}

fn make_formatted_tool_line(
    styled: StyledText,
    kind: LineKind,
    turn: Option<Arc<TurnId>>,
    block: u64,
    source_line: usize,
    display_order: (u64, u8),
) -> TuiLine {
    let line_text = styled.text.clone();
    let mut line = TuiLine::source(
        line_text.clone(),
        kind,
        turn,
        block,
        source_line,
        display_order,
        false,
    );
    line.formatted_range = Some(0..line_text.len());
    line.formatted = Some(Arc::new(styled));
    line
}

fn replace_tool_block_line(lines: &mut Vec<TuiLine>, block: u64, replacement: TuiLine) -> bool {
    let Some(first) = lines.iter().position(|line| line.block == Some(block)) else {
        return false;
    };
    lines.retain(|line| line.block != Some(block));
    lines.insert(first, replacement);
    true
}

fn tool_block_display_order(lines: &[TuiLine], block: u64) -> (u64, u8) {
    lines
        .iter()
        .find(|line| line.block == Some(block))
        .map(|line| line.display_order)
        .unwrap_or((block, 0))
}

fn append_new_tool_block(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    presentation: &ToolPresentation,
) -> u64 {
    streams.next_block += 1;
    let block = streams.next_block;
    lines.push(make_tool_block_line(presentation, block, (block, 0)));
    finish_transcript_block_at(lines, streams, block, false);
    streams.display_order.take();
    block
}

fn merge_tool_presentation_in(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    presentation: &ToolPresentation,
    root_only: bool,
    live: bool,
    highlight: bool,
    templates: &[String],
) -> bool {
    if presentation.execution_id.is_empty() || (root_only && !presentation.is_root) {
        return false;
    }
    if let Some(state) = streams.tool_executions.get_mut(&presentation.execution_id) {
        if state.trimmed {
            if state.presentation.accepts(presentation) {
                let mut identity = presentation.clone();
                strip_tool_display_payloads(&mut identity);
                state.presentation = identity;
            }
            return false;
        }
        if !state.presentation.accepts(presentation) {
            if state.metrics.is_none() {
                if let Some(metrics) =
                    supplemental_tool_interval_metrics(&state.presentation, presentation)
                {
                    state.metrics = Some(metrics);
                    state.footer = state
                        .metrics
                        .as_ref()
                        .and_then(|metrics| format_turn_footer(metrics, templates));
                    return true;
                }
            }
            return false;
        }
        state.presentation = presentation.clone();
        state.live |= live;
        if let Some(metrics) = live_tool_interval_metrics(presentation) {
            state.metrics = Some(metrics);
        }
        state.footer = state
            .metrics
            .as_ref()
            .and_then(|metrics| format_turn_footer(metrics, templates));
        invalidate_tool_layout(state);
        refresh_tool_result_cache(state, highlight);
        let block = state.block;
        let display_order = tool_block_display_order(lines, block);
        let replacement = make_tool_block_line(presentation, block, display_order);
        if replace_tool_block_line(lines, block, replacement) {
            streams.display_order.take();
            return true;
        }
        if let Some(state) = streams.tool_executions.get_mut(&presentation.execution_id) {
            release_trimmed_tool_payloads(state);
        }
        return false;
    }
    let metrics = live_tool_interval_metrics(presentation);
    let footer = metrics
        .as_ref()
        .and_then(|metrics| format_turn_footer(metrics, templates));
    let block = append_new_tool_block(lines, streams, presentation);
    let mut state = ToolExecutionState {
        presentation: presentation.clone(),
        block,
        live,
        metrics,
        footer,
        result: None,
        trimmed: false,
        layout_epoch: 0,
        layout: RefCell::new(None),
    };
    refresh_tool_result_cache(&mut state, highlight);
    streams
        .tool_executions
        .insert(presentation.execution_id.clone(), state);
    true
}

fn push_transcript(
    lines: &mut Vec<TuiLine>,
    stream_open: &mut bool,
    streams: &mut TranscriptStreams,
    kind: OutputKind,
    content: &str,
    stream_chunk: bool,
    highlight: bool,
) {
    push_transcript_with_answer(
        lines,
        stream_open,
        streams,
        kind,
        content,
        stream_chunk,
        highlight,
        false,
        None,
    );
}

fn push_transcript_with_answer(
    lines: &mut Vec<TuiLine>,
    stream_open: &mut bool,
    streams: &mut TranscriptStreams,
    kind: OutputKind,
    content: &str,
    stream_chunk: bool,
    highlight: bool,
    answer: bool,
    operation: Option<OperationMeta>,
) {
    if content.is_empty() {
        return;
    }
    let kind = match kind {
        OutputKind::Content => LineKind::Text,
        OutputKind::Notice => LineKind::Notice,
        OutputKind::Error => LineKind::Error,
    };
    let mut cursor = match streams.generic.take() {
        Some(cursor) if stream_chunk && cursor.kind == kind => cursor,
        previous => {
            if let Some(cursor) = previous {
                finish_stream_block(lines, cursor.block, highlight);
            }
            streams.new_cursor(kind, None)
        }
    };
    if append_stream_block(lines, streams, &mut cursor, content, answer, highlight, operation) {
        streams.display_order.take();
    }
    *stream_open = stream_chunk && cursor.open_line;
    if stream_chunk {
        streams.generic = Some(cursor);
    }
}

fn push_syntax_notice_lines(
    lines: &mut Vec<TuiLine>,
    stream_open: &mut bool,
    streams: &mut TranscriptStreams,
    line_kind: LineKind,
    content: &str,
    formatted: Arc<StyledText>,
    highlight: bool,
) {
    if content.is_empty() {
        return;
    }
    if let Some(previous) = streams.generic.take() {
        finish_stream_block(lines, previous.block, highlight);
    }
    let cursor = streams.new_cursor(line_kind, None);
    let mut start = 0usize;
    for (source_line, segment) in content
        .split_inclusive('\n')
        .map(|segment| segment.strip_suffix('\n').unwrap_or(segment))
        .enumerate()
    {
        let end = start + segment.len();
        let mut line = TuiLine::source(
            segment.to_string(),
            line_kind,
            None,
            cursor.block,
            source_line,
            cursor.display_order,
            false,
        );
        line.formatted = Some(Arc::clone(&formatted));
        line.formatted_range = Some(start..end);
        lines.push(line);
        start = end + 1;
    }
    streams.display_order.take();
    *stream_open = false;
    if lines.len() > MAX_TRANSCRIPT_LINES + TRIM_BATCH_LINES {
        let trimmed = trim_transcript_lines(lines, streams, None);
        apply_trim(lines, streams, trimmed, highlight, None);
    }
    finish_transcript_block(lines, streams, highlight);
}

fn append_formatted_message(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    formatted: Arc<StyledText>,
    highlight: bool,
) {
    finish_generic_transcript(lines, streams, highlight);
    finish_transcript_block(lines, streams, highlight);
    let cursor = streams.new_cursor(LineKind::Text, None);
    let mut start = 0;
    for (source_line, text) in formatted.text.split('\n').enumerate() {
        let end = start + text.len();
        let mut line = TuiLine::source(
            text.to_string(),
            LineKind::Text,
            None,
            cursor.block,
            source_line,
            cursor.display_order,
            false,
        );
        line.formatted = Some(Arc::clone(&formatted));
        line.formatted_range = Some(start..end);
        lines.push(line);
        if lines.len() > MAX_TRANSCRIPT_LINES + TRIM_BATCH_LINES {
            let trimmed = trim_transcript_lines(lines, streams, None);
            for (block, carry) in trimmed.evicted {
                retire_evicted_stream_block(streams, block, carry);
            }
        }
        start = end + 1;
    }
    streams.display_order.take();
    finish_transcript_block(lines, streams, highlight);
}
fn push_user_transcript(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    prompt: Option<&Arc<StyledText>>,
    content: &str,
    highlight: bool,
) {
    let cursor = streams.new_cursor(LineKind::Text, None);
    let user_message = prompt.is_none();
    let continuation_prefix = " ".repeat(prompt.map_or(0, |prompt| prompt.display_width()));
    let mut dirty = HashSet::new();
    for (index, text) in content.split('\n').enumerate() {
        let prefix = match prompt {
            Some(prompt) if index == 0 => prompt.text.as_str(),
            Some(_) => continuation_prefix.as_str(),
            None => "",
        };
        let mut line = TuiLine::source(
            if prefix.is_empty() {
                text.to_string()
            } else {
                format!("{prefix}{text}")
            },
            LineKind::Text,
            None,
            cursor.block,
            index,
            cursor.display_order,
            false,
        );
        line.prefix_len = prefix.len();
        line.prompt = prompt.filter(|_| index == 0).map(Arc::clone);
        line.user = user_message;
        lines.push(line);
        if lines.len() > MAX_TRANSCRIPT_LINES + TRIM_BATCH_LINES {
            let trimmed = trim_transcript_lines(lines, streams, None);
            for (block, carry) in trimmed.evicted {
                retire_evicted_stream_block(streams, block, carry);
            }
            dirty.extend(trimmed.dirty);
        }
    }
    let trimmed = trim_transcript_lines(lines, streams, None);
    for (block, carry) in trimmed.evicted {
        retire_evicted_stream_block(streams, block, carry);
    }
    dirty.extend(trimmed.dirty);
    dirty.remove(&cursor.block);
    for block in dirty {
        refresh_markdown_block(lines, block, highlight);
    }
    refresh_markdown_block(lines, cursor.block, highlight);
    streams.display_order.take();
}

fn valid_root_input_anchor(anchor: &TurnDisplayAnchor, session_id: &SessionId) -> bool {
    anchor.session_id == *session_id
        && anchor.kind == TurnDisplayAnchorKind::ExecutionInput
        && anchor.record_id == anchor.root_record_id
        && anchor.parent_record_id.is_none()
        && anchor.parent_agent_id.is_none()
        && anchor.root_reply_ordinal.is_none()
}

fn valid_root_final_anchor(anchor: &TurnDisplayAnchor, session_id: &SessionId) -> bool {
    anchor.session_id == *session_id
        && anchor.kind == TurnDisplayAnchorKind::FinalReply
        && anchor.record_id == anchor.root_record_id
        && anchor.parent_record_id.is_none()
        && anchor.parent_agent_id.is_none()
        && anchor.root_reply_ordinal.is_none()
}

fn valid_child_final_anchor(anchor: &TurnDisplayAnchor, session_id: &SessionId) -> bool {
    anchor.session_id == *session_id
        && anchor.kind == TurnDisplayAnchorKind::FinalReply
        && anchor.record_id != anchor.root_record_id
        && anchor.parent_record_id.is_some()
        && anchor.parent_agent_id.is_some()
        && anchor.root_reply_ordinal.is_some_and(|ordinal| ordinal > 0)
}

fn root_input_anchors(
    session_id: &SessionId,
    messages: &[rcode_protocol::DialogMessage],
) -> HashMap<String, TurnDisplayAnchor> {
    let mut anchors = HashMap::new();
    let mut counts = HashMap::<String, usize>::new();
    for message in messages {
        let Some(anchor) = message.turn_display_anchor() else {
            continue;
        };
        if message.role == rcode_protocol::Role::User
            && valid_root_input_anchor(&anchor, session_id)
        {
            *counts.entry(anchor.record_id.clone()).or_default() += 1;
            anchors.entry(anchor.record_id.clone()).or_insert(anchor);
        }
    }
    anchors.retain(|record_id, _| counts.get(record_id) == Some(&1));
    anchors
}

struct RootRetryTarget {
    root: TurnDisplayAnchor,
    attempt_turn_id: TurnId,
}

fn validated_root_retries(
    session_id: &SessionId,
    roots: &HashMap<String, TurnDisplayAnchor>,
    root_retries: &[rcode_protocol::SessionReplayRootRetry],
) -> HashMap<String, RootRetryTarget> {
    let mut proposed = Vec::new();
    for link in root_retries {
        if link.original_record_id.is_empty()
            || link.attempt_record_id.is_empty()
            || link.attempt_turn_id.0.is_empty()
        {
            continue;
        }
        let Some(root) = roots.get(&link.original_record_id) else {
            continue;
        };
        if !valid_root_input_anchor(root, session_id)
            || link.attempt_record_id == link.original_record_id
            || roots.contains_key(&link.attempt_record_id)
        {
            continue;
        }
        if roots.values().any(|existing| {
            existing.agent_id == root.agent_id && existing.turn_id == link.attempt_turn_id
        }) {
            continue;
        }
        proposed.push((link, root.clone()));
    }
    let mut record_counts = HashMap::<String, usize>::new();
    let mut turn_counts = HashMap::<(String, String), usize>::new();
    for (link, root) in &proposed {
        *record_counts
            .entry(link.attempt_record_id.clone())
            .or_default() += 1;
        *turn_counts
            .entry((root.agent_id.0.clone(), link.attempt_turn_id.0.clone()))
            .or_default() += 1;
    }
    proposed
        .into_iter()
        .filter_map(|(link, root)| {
            if record_counts.get(&link.attempt_record_id) != Some(&1)
                || turn_counts.get(&(root.agent_id.0.clone(), link.attempt_turn_id.0.clone()))
                    != Some(&1)
            {
                return None;
            }
            Some((
                link.attempt_record_id.clone(),
                RootRetryTarget {
                    root,
                    attempt_turn_id: link.attempt_turn_id.clone(),
                },
            ))
        })
        .collect()
}

fn unique_root_final_anchors(
    session_id: &SessionId,
    messages: &[rcode_protocol::DialogMessage],
    roots: &HashMap<String, TurnDisplayAnchor>,
    root_retries: &[rcode_protocol::SessionReplayRootRetry],
) -> HashMap<usize, TurnDisplayAnchor> {
    let mut input_positions = HashMap::new();
    for (index, message) in messages.iter().enumerate() {
        if message.role != rcode_protocol::Role::User {
            continue;
        }
        let Some(anchor) = message.turn_display_anchor() else {
            continue;
        };
        if roots.get(&anchor.record_id) == Some(&anchor)
            && valid_root_input_anchor(&anchor, session_id)
        {
            input_positions.entry(anchor.record_id).or_insert(index);
        }
    }
    let retry_targets = validated_root_retries(session_id, roots, root_retries);

    let mut candidates = Vec::new();
    let mut counts = HashMap::<String, usize>::new();
    for (index, message) in messages.iter().enumerate() {
        if message.role != rcode_protocol::Role::Assistant
            || !message.tool_calls.is_empty()
            || message.content.is_empty()
        {
            continue;
        }
        let Some(anchor) = message.turn_display_anchor() else {
            continue;
        };
        let (input_index, root, expected_turn) =
            if let Some(target) = retry_targets.get(&anchor.record_id) {
                let Some(&input_index) = input_positions.get(&target.root.record_id) else {
                    continue;
                };
                (input_index, &target.root, &target.attempt_turn_id)
            } else if let Some(root) = roots.get(&anchor.record_id) {
                let Some(&input_index) = input_positions.get(&anchor.record_id) else {
                    continue;
                };
                (input_index, root, &root.turn_id)
            } else {
                continue;
            };
        if !valid_root_final_anchor(&anchor, session_id) {
            continue;
        }
        *counts.entry(anchor.record_id.clone()).or_default() += 1;
        if input_index < index
            && anchor.agent_id == root.agent_id
            && anchor.turn_id == *expected_turn
        {
            candidates.push((index, anchor));
        }
    }
    candidates
        .into_iter()
        .filter(|(_, anchor)| counts.get(&anchor.record_id) == Some(&1))
        .collect()
}

fn append_dialog_message(
    lines: &mut Vec<TuiLine>,
    stream_open: &mut bool,
    streams: &mut TranscriptStreams,
    message: &rcode_protocol::DialogMessage,
    final_anchor: Option<TurnDisplayAnchor>,
    highlight: bool,
    tool_presentation: Option<ToolPresentation>,
    root_only_tools: bool,
    templates: &[String],
) {
    match message.role {
        rcode_protocol::Role::User => {
            finish_transcript_block(lines, streams, highlight);
            push_user_transcript(lines, streams, None, &message.content, highlight);
            finish_transcript_block(lines, streams, highlight);
        }
        rcode_protocol::Role::Assistant => {
            let thinking = message
                .extra
                .get(THINKING_DISPLAY_KEY)
                .and_then(|value| serde_json::from_value::<ThinkingDisplay>(value.clone()).ok())
                .filter(|display| !display.text.is_empty());
            if let Some(display) = &thinking {
                streams.finish_turn(lines, &display.turn_id, highlight);
                push_thinking_transcript(
                    lines,
                    streams,
                    &display.turn_id,
                    &display.text,
                    highlight,
                );
                if let Some(block) = push_answer_transcript(
                    lines,
                    streams,
                    &display.turn_id,
                    &message.content,
                    false,
                    highlight,
                    None,
                    final_anchor,
                ) {
                    finish_stream_block(lines, block, highlight);
                }
                streams.finish_turn(lines, &display.turn_id, highlight);
            } else if let Some(anchor) = final_anchor {
                let turn_id = anchor.turn_id.clone();
                if let Some(block) = push_answer_transcript(
                    lines,
                    streams,
                    &turn_id,
                    &message.content,
                    false,
                    highlight,
                    None,
                    Some(anchor),
                ) {
                    finish_stream_block(lines, block, highlight);
                }
            } else {
                push_transcript_with_answer(
                    lines,
                    stream_open,
                    streams,
                    OutputKind::Content,
                    &message.content,
                    false,
                    highlight,
                    true,
                    None,
                );
            }
        }
        rcode_protocol::Role::Tool => {
            if let Some(presentation) = tool_presentation {
                if merge_tool_presentation_in(
                    lines,
                    streams,
                    &presentation,
                    root_only_tools,
                    false,
                    highlight,
                    templates,
                ) {
                    finish_transcript_block(lines, streams, highlight);
                }
            }
        }
        rcode_protocol::Role::System => {
            if let Some(presentation) = tool_presentation {
                if merge_tool_presentation_in(
                    lines,
                    streams,
                    &presentation,
                    root_only_tools,
                    false,
                    highlight,
                    templates,
                ) {
                    finish_transcript_block(lines, streams, highlight);
                }
            } else if !message.extra.contains_key(rcode_protocol::BGTASK_REPORT_KEY)
                && !message.extra.contains_key(rcode_protocol::TOOL_PRESENTATION_KEY)
                && !message.content.is_empty()
            {
                let notice = format!("[system] {}", message.content);
                push_transcript(
                    lines,
                    stream_open,
                    streams,
                    OutputKind::Notice,
                    &notice,
                    false,
                    highlight,
                );
                finish_transcript_block(lines, streams, highlight);
            }
        }
    }
}

fn remove_tail_block(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    block: u64,
    blank_display_order: Option<(u64, u8)>,
) {
    lines.retain(|line| {
        line.block != Some(block)
            && !(line.block.is_none()
                && blank_display_order.is_some_and(|order| line.display_order == order))
    });
    streams.display_order.take();
    streams.answer_blocks.remove(&block);
    streams
        .answers
        .retain(|_, cursor| cursor.block != block);
    streams
        .thinking
        .retain(|_, cursor| cursor.block != block);
    streams
        .inspector_tools
        .retain(|_, cursor| cursor.block != block);
    if streams
        .generic
        .as_ref()
        .is_some_and(|cursor| cursor.block == block)
    {
        streams.generic = None;
    }
    streams
        .tool_executions
        .retain(|_, state| state.block != block);
}

fn merge_transcript_prefix(
    lines: &mut Vec<TuiLine>,
    streams: &mut TranscriptStreams,
    mut prefix_lines: Vec<TuiLine>,
    mut prefix_streams: TranscriptStreams,
    highlight: bool,
    templates: &[String],
) {
    if prefix_lines.is_empty() {
        return;
    }
    let prefix_next_block = prefix_streams.next_block;
    let tail_block_offset = streams
        .next_block
        .max(lines.iter().filter_map(|line| line.block).max().unwrap_or(0));
    let display_offset = prefix_next_block;

    for line in &mut prefix_lines {
        if let Some(block) = line.block.as_mut() {
            *block += tail_block_offset;
        }
    }
    if let Some(cursor) = prefix_streams.generic.as_mut() {
        cursor.block += tail_block_offset;
    }
    for cursor in prefix_streams.answers.values_mut() {
        cursor.block += tail_block_offset;
    }
    for cursor in prefix_streams.thinking.values_mut() {
        cursor.block += tail_block_offset;
    }
    for cursor in prefix_streams.inspector_tools.values_mut() {
        cursor.block += tail_block_offset;
    }
    let answer_blocks = std::mem::take(&mut prefix_streams.answer_blocks);
    prefix_streams.answer_blocks = answer_blocks
        .into_iter()
        .map(|(block, answer)| (block + tail_block_offset, answer))
        .collect();
    for state in prefix_streams.tool_executions.values_mut() {
        state.block += tail_block_offset;
        invalidate_tool_layout(state);
    }

    for line in lines.iter_mut() {
        line.display_order.0 += display_offset;
    }
    if let Some(cursor) = streams.generic.as_mut() {
        cursor.display_order.0 += display_offset;
    }
    for cursor in streams.answers.values_mut() {
        cursor.display_order.0 += display_offset;
    }
    for cursor in streams.thinking.values_mut() {
        cursor.display_order.0 += display_offset;
    }
    for cursor in streams.inspector_tools.values_mut() {
        cursor.display_order.0 += display_offset;
    }
    if let Some(order) = streams.last_finished_order.as_mut() {
        *order += display_offset;
    }
    streams.display_order.take();

    let tail_tools = streams
        .tool_executions
        .iter()
        .map(|(execution_id, state)| {
            (
                execution_id.clone(),
                state.block,
                state.presentation.clone(),
                state.live,
                state.metrics.clone(),
                state.trimmed,
            )
        })
        .collect::<Vec<_>>();
    for (
        execution_id,
        tail_block,
        tail_presentation,
        tail_live,
        tail_metrics,
        tail_trimmed,
    ) in tail_tools
    {
        let Some(mut prefix_state) = prefix_streams.tool_executions.remove(&execution_id) else {
            continue;
        };
        if tail_trimmed {
            let prefix_block = prefix_state.block;
            remove_tail_block(&mut prefix_lines, &mut prefix_streams, prefix_block, None);
            if let Some(tail_state) = streams.tool_executions.get_mut(&execution_id) {
                if tail_state.trimmed && tail_state.presentation.accepts(&prefix_state.presentation) {
                    let mut identity = prefix_state.presentation;
                    strip_tool_display_payloads(&mut identity);
                    tail_state.presentation = identity;
                }
            }
            continue;
        }
        if prefix_state.trimmed {
            continue;
        }
        if prefix_state.metrics.is_none() && tail_metrics.is_some() {
            prefix_state.metrics = tail_metrics.clone();
        }
        if prefix_state.presentation.accepts(&tail_presentation) {
            prefix_state.presentation = tail_presentation;
            prefix_state.live |= tail_live;
            if tail_metrics.is_some() {
                prefix_state.metrics = tail_metrics;
            }
            invalidate_tool_layout(&mut prefix_state);
            refresh_tool_result_cache(&mut prefix_state, highlight);
            let block = prefix_state.block;
            let display_order = tool_block_display_order(&prefix_lines, block);
            let replacement =
                make_tool_block_line(&prefix_state.presentation, block, display_order);
            replace_tool_block_line(&mut prefix_lines, block, replacement);
        }
        prefix_state.footer = prefix_state
            .metrics
            .as_ref()
            .and_then(|metrics| format_turn_footer(metrics, templates));
        prefix_streams.tool_executions.insert(execution_id, prefix_state);
        remove_tail_block(
            lines,
            streams,
            tail_block,
            Some((tail_block + display_offset, 2)),
        );
    }

    let prefix_anchors = prefix_streams
        .answer_blocks
        .values()
        .filter_map(|answer| answer.anchor.as_ref())
        .cloned()
        .collect::<Vec<_>>();
    if !prefix_anchors.is_empty() {
        let duplicates = streams
            .answer_blocks
            .iter()
            .filter_map(|(block, answer)| {
                let anchor = answer.anchor.as_ref()?;
                prefix_anchors
                    .iter()
                    .any(|prefix_anchor| prefix_anchor == anchor)
                    .then_some(*block)
            })
            .collect::<Vec<_>>();
        for block in duplicates {
            remove_tail_block(lines, streams, block, None);
        }
    }

    if streams.generic.is_none() {
        streams.generic = prefix_streams.generic.take();
    }
    for (key, cursor) in prefix_streams.answers {
        streams.answers.entry(key).or_insert(cursor);
    }
    for (key, cursor) in prefix_streams.thinking {
        streams.thinking.entry(key).or_insert(cursor);
    }
    for (key, cursor) in prefix_streams.inspector_tools {
        streams.inspector_tools.entry(key).or_insert(cursor);
    }
    for (block, answer) in prefix_streams.answer_blocks {
        streams.answer_blocks.insert(block, answer);
    }
    for (execution_id, state) in prefix_streams.tool_executions {
        streams.tool_executions.insert(execution_id, state);
    }
    let prefix_finished = prefix_streams.last_finished_order;
    streams.last_finished_order = match (streams.last_finished_order, prefix_finished) {
        (Some(tail), Some(prefix)) => Some(tail.max(prefix)),
        (Some(tail), None) => Some(tail),
        (None, Some(prefix)) => Some(prefix),
        (None, None) => None,
    };
    streams.next_block = tail_block_offset + prefix_next_block;

    let mut merged = prefix_lines;
    merged.append(lines);
    *lines = merged;
    streams.display_order.take();
}

fn seed_transcript_history(
    lines: &mut Vec<TuiLine>,
    stream_open: &mut bool,
    streams: &mut TranscriptStreams,
    history_seeded: &mut bool,
    session_id: &SessionId,
    messages: &[rcode_protocol::DialogMessage],
    root_retries: &[rcode_protocol::SessionReplayRootRetry],
    highlight: bool,
    tool_results: &BTreeMap<usize, rcode_protocol::ToolResultDisplay>,
    templates: &[String],
) {
    seed_transcript_history_with_child_agent(
        lines,
        stream_open,
        streams,
        history_seeded,
        session_id,
        messages,
        root_retries,
        highlight,
        None,
        tool_results,
        templates,
    );
}

fn seed_transcript_history_with_child_agent(
    lines: &mut Vec<TuiLine>,
    stream_open: &mut bool,
    streams: &mut TranscriptStreams,
    history_seeded: &mut bool,
    session_id: &SessionId,
    messages: &[rcode_protocol::DialogMessage],
    root_retries: &[rcode_protocol::SessionReplayRootRetry],
    highlight: bool,
    child_agent_id: Option<&AgentId>,
    tool_results: &BTreeMap<usize, rcode_protocol::ToolResultDisplay>,
    templates: &[String],
) {
    if *history_seeded {
        return;
    }
    *history_seeded = true;
    if lines.is_empty() {
        let roots = root_input_anchors(session_id, messages);
        let root_finals = unique_root_final_anchors(session_id, messages, &roots, root_retries);
        let mut tool_presentations = ToolPresentation::history_indexed(session_id, messages);
        for (message_index, message) in messages.iter().enumerate() {
            let final_anchor = root_finals.get(&message_index).cloned().or_else(|| {
                child_agent_id.and_then(|child_agent_id| {
                    (message.role == rcode_protocol::Role::Assistant
                        && message.tool_calls.is_empty()
                        && !message.content.is_empty())
                    .then(|| message.turn_display_anchor())
                    .flatten()
                    .filter(|anchor| {
                        anchor.agent_id == *child_agent_id
                            && valid_child_final_anchor(anchor, session_id)
                    })
                })
            });
            let tool_presentation = tool_presentations.remove(&message_index).map(
                |mut presentation| {
                    if let Some(display) = tool_results.get(&message_index) {
                        presentation.set_result_display(Some(display.clone()));
                    }
                    presentation
                },
            );
            append_dialog_message(
                lines,
                stream_open,
                streams,
                message,
                final_anchor,
                highlight,
                tool_presentation,
                child_agent_id.is_none(),
                templates,
            );
        }
        finish_transcript_block(lines, streams, highlight);
    } else {
        let mut prefix_lines = Vec::new();
        let mut prefix_stream_open = false;
        let mut prefix_streams = TranscriptStreams::default();
        let mut prefix_seeded = false;
        seed_transcript_history_with_child_agent(
            &mut prefix_lines,
            &mut prefix_stream_open,
            &mut prefix_streams,
            &mut prefix_seeded,
            session_id,
            messages,
            root_retries,
            highlight,
            child_agent_id,
            tool_results,
            templates,
        );
        merge_transcript_prefix(
            lines,
            streams,
            prefix_lines,
            prefix_streams,
            highlight,
            templates,
        );
    }
    let trimmed = trim_transcript_lines(lines, streams, None);
    apply_trim(lines, streams, trimmed, highlight, None);
}

struct VisualInputRow<'a> {
    text: &'a str,
    char_start: usize,
    char_end: usize,
    indent_width: usize,
    display_width: usize,
}

type CompletionCandidate = rcode_protocol::CompletionCandidate;

fn apply_completion_insertion(
    input: &mut String,
    start: usize,
    end: usize,
    candidate: &CompletionCandidate,
) -> Option<(usize, bool)> {
    if input.get(start..end).is_none() {
        return None;
    }
    let insert_text = candidate.insert_text.as_str();
    let insert_end = start.checked_add(insert_text.len())?;
    let cursor_offset = match candidate.cursor_offset {
        Some(offset) if offset <= insert_text.len() => Some(offset),
        Some(_) => return None,
        None => None,
    };
    let mut input_changed = input.get(start..end) != Some(insert_text);
    input.replace_range(start..end, insert_text);
    let followed_by_whitespace = input
        .get(insert_end..)
        .and_then(|suffix| suffix.chars().next())
        .is_some_and(char::is_whitespace);
    let insert_space =
        cursor_offset.is_none() && candidate.trailing_space && !followed_by_whitespace;
    if insert_space {
        input.insert_str(insert_end, " ");
        input_changed = true;
    }
    let cursor_byte = if let Some(offset) = cursor_offset {
        let mut byte = start + offset;
        while byte > start && !input.is_char_boundary(byte) {
            byte -= 1;
        }
        byte
    } else {
        insert_end + usize::from(insert_space)
    };
    Some((cursor_byte, input_changed))
}

struct CompletionPopup {
    candidates: Vec<CompletionCandidate>,
    candidate_syntax: Vec<Option<rcode_protocol::CommandSyntax>>,
    hint: String,
    hint_syntax: Option<rcode_protocol::CommandSyntax>,
    replace_range: Option<(usize, usize)>,
}

enum ToolOverlay {
    List {
        rows: Vec<ToolPresentation>,
        selected: usize,
    },
    Detail {
        presentation: ToolPresentation,
        content: Option<String>,
        expanded: bool,
        selected_reference: usize,
    },
}

fn tool_overlay_references(presentation: &ToolPresentation) -> Vec<AgentId> {
    presentation
        .references
        .iter()
        .map(|reference| {
            let ToolReference::Subagent { child_agent_id } = reference;
            child_agent_id.clone()
        })
        .collect()
}

fn tool_overlay_hint(overlay: &ToolOverlay) -> String {
    match overlay {
        ToolOverlay::List { .. } => {
            "Tab/Shift+Tab select · Enter inspect".to_string()
        }
        ToolOverlay::Detail {
            presentation, .. 
        } => {
            if presentation.references.is_empty() {
                "Enter/Space expand/collapse".to_string()
            } else {
                "Tab/Shift+Tab references · Enter follow child · Space expand/collapse".to_string()
            }
        }
    }
}

fn styled_overlay_lines(lines: Vec<(String, Style)>) -> StyledText {
    let mut rendered = StyledText::default();
    for (index, (text, style)) in lines.into_iter().enumerate() {
        if index > 0 {
            rendered.push("\n", Style::default());
        }
        push_safe_presentation_text(&mut rendered, &text, style);
    }
    rendered.width = str_display_width(&rendered.text);
    rendered
}

fn tool_overlay_header(overlay: &ToolOverlay) -> Option<StyledText> {
    match overlay {
        ToolOverlay::List { .. } => None,
        ToolOverlay::Detail { presentation, .. } => {
            let header = tool_header_styled(presentation, 0);
            (!header.text.is_empty()).then_some(header)
        }
    }
}

fn push_tool_overlay_content(
    lines: &mut Vec<(String, Style)>,
    content: Option<&str>,
    label_style: Style,
) {
    match content {
        Some(text) if !text.is_empty() => {
            lines.push(("content:".to_string(), label_style));
            for line in text.split('\n') {
                lines.push((line.to_string(), Style::default()));
            }
        }
        _ => lines.push(("(no content)".to_string(), Style::default())),
    }
}

fn render_tool_overlay(overlay: &ToolOverlay) -> StyledText {
    match overlay {
        ToolOverlay::List { rows, selected } => {
            let lines = rows
                .iter()
                .enumerate()
                .map(|(index, row)| {
                    let marker = if index == *selected { "> " } else { "  " };
                    let style = if index == *selected {
                        Style::default()
                            .fg(Color::Yellow)
                            .add_modifier(Modifier::BOLD)
                    } else {
                        Style::default()
                    };
                    (
                        format!(
                            "{marker}{}",
                            crate::display::tool_presentation_list_line_with_duration(
                                row,
                                tool_duration_seconds,
                            )
                        ),
                        style,
                    )
                })
                .collect::<Vec<_>>();
            styled_overlay_lines(lines)
        }
        ToolOverlay::Detail {
            presentation,
            content,
            expanded,
            selected_reference,
        } => {
            let label_style = Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD);
            let selected_style = Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD | Modifier::REVERSED);
            let mut lines = vec![(
                format!(
                    "execution: {}",
                    crate::display::single_line_display_text(&presentation.execution_id)
                        .unwrap_or_else(|| presentation.execution_id.clone())
                ),
                Style::default(),
            )];
            if presentation.hook_rewritten {
                lines.push((
                    crate::display::TOOL_REWRITE_NOTICE.to_string(),
                    label_style,
                ));
            }
            if !*expanded {
                lines.push((
                    "(collapsed; press Enter or Space to expand)".to_string(),
                    Style::default(),
                ));
                return styled_overlay_lines(lines);
            }
            let references = tool_overlay_references(presentation);
            if presentation.mode == ToolPresentationMode::Reference {
                lines.push(("references:".to_string(), label_style));
                if references.is_empty() {
                    lines.push(("  (no child references)".to_string(), Style::default()));
                } else {
                    for (index, child) in references.iter().enumerate() {
                        let child_label = crate::display::single_line_display_text(&child.0)
                            .unwrap_or_else(|| child.0.clone());
                        let selected = index == *selected_reference;
                        let marker = if references.len() > 1 {
                            if selected { "> " } else { "  " }
                        } else {
                            "> "
                        };
                        lines.push((
                            format!(
                                "{marker}child {child_label} · inspect with /subagent {child_label}"
                            ),
                            if selected {
                                selected_style
                            } else {
                                Style::default()
                            },
                        ));
                    }
                }
                if crate::display::tool_detail_reveals_content(presentation) {
                    push_tool_overlay_content(&mut lines, content.as_deref(), label_style);
                }
                return styled_overlay_lines(lines);
            }
            if !references.is_empty() {
                lines.push(("references:".to_string(), label_style));
                for (index, child) in references.iter().enumerate() {
                    let child_label = crate::display::single_line_display_text(&child.0)
                        .unwrap_or_else(|| child.0.clone());
                    let selected = index == *selected_reference;
                    let marker = if references.len() > 1 {
                        if selected { "> " } else { "  " }
                    } else {
                        "> "
                    };
                    lines.push((
                        format!(
                            "{marker}child {child_label} · inspect with /subagent {child_label}"
                        ),
                        if selected {
                            selected_style
                        } else {
                            Style::default()
                        },
                    ));
                }
            }
            push_tool_overlay_content(&mut lines, content.as_deref(), label_style);
            styled_overlay_lines(lines)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ModelKeyOutcome {
    Consumed,
    NoRedraw,
    Input(InputEvent),
    Ignored,
}

enum TerminalInput {
    Key(KeyEvent),
    KeyReceived {
        key: KeyEvent,
        preview_generation: Option<u64>,
    },
    Paste(String),
    ApprovalKey { key: KeyEvent, generation: u64 },
    ApprovalPaste { text: String, generation: u64 },
    MouseScroll(bool),
    MouseDown(MouseEvent),
    Resize { _width: u16, _height: u16 },
}

struct TuiApproval {
    request: rcode_protocol::ShellApprovalRequest,
    advice: Option<String>,
    scroll: u16,
    detail_viewport: u16,
    max_scroll: u16,
    reviewed: bool,
    layout: Option<(u16, u16)>,
}

fn wrapped_approval_lines(text: &str, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    for line in text.split('\n') {
        for wrapped in wrap_str_verbatim(line, width) {
            lines.push(wrapped.to_string());
        }
    }
    lines
}

fn approval_footer(approval: &TuiApproval) -> String {
    match &approval.advice {
        Some(advice) => format!(
            "What to do instead? {}\nEnter: deny with feedback  Esc: deny",
            crate::approval::quoted(advice)
        ),
        None => "[a] Allow once  [d] Deny  [f] Deny with feedback  [Esc] Deny\nUp/Down scroll · Allow requires reviewing all details".to_string(),
    }
}


struct TuiModel {
    lines: Vec<TuiLine>,
    stream_open: bool,
    streams: TranscriptStreams,
    transcript_generation: u64,
    show_thinking: bool,
    show_tool_output: bool,
    tool_result_mode: ToolResultMode,
    config_tool_result_mode: ToolResultMode,
    input: String,
    cursor: usize,
    input_revision: u64,
    reading: transcript_reading::TranscriptReading,
    projection: transcript_reading::TranscriptProjection,
    current_history_seeded: bool,
    focused_session_id: Option<String>,
    global_transcript: SessionTranscript,
    session_transcripts: HashMap<String, SessionTranscript>,
    viewport_height: usize,
    viewport_width: usize,
    transcript_viewport_width: usize,
    prompt: String,
    prompt_text: Arc<StyledText>,
    prompt_explicit: bool,
    highlight: bool,
    bindings: ParsedKeybindings,
    bindings_source: Option<TuiKeybindings>,
    command_inputs: Arc<CommandInputs>,
    model_catalog: Arc<rcode_protocol::ModelCatalogCompletionCandidates>,
    completion_context: CommandCompletionContext,
    completion_specs: Vec<rcode_protocol::CommandSpec>,
    registered_caller_spellings: HashSet<String>,
    input_is_caller: bool,
    input_refresh_pending: bool,
    history: Vec<Arc<str>>,
    history_index: Option<usize>,
    history_draft: Option<String>,
    history_file: Option<PathBuf>,
    top_status_bar: Vec<String>,
    status_bar: Vec<String>,
    turn_footer: Vec<String>,
    status_items: BTreeMap<String, String>,
    rendered_top_status: Vec<StyledText>,
    rendered_status: Vec<StyledText>,
    divider_color: Color,
    focused_busy: bool,
    injection_session_id: Option<String>,
    injection_targets: Vec<InjectionTarget>,
    pending_injection_users: Vec<PendingInjection>,
    mouse_scroll_enabled: bool,
    selected_index: usize,
    popup_dismissed: bool,
    private_feedback: Option<PrivateFeedback>,
    approval: Option<TuiApproval>,
    approval_receipt: Arc<Mutex<Option<u64>>>,
    next_approval_generation: u64,
    approval_deferred: VecDeque<TerminalInput>,
    tool_overlay: Option<ToolOverlay>,
    subagent_inspection: Option<subagent_inspection::SubagentInspection>,
    subagent_summaries: Vec<SubagentSummary>,
    tool_summaries: Vec<ToolPresentation>,
    hidden_notifications: Vec<String>,
    notification_grouping: NotificationGrouping,
    filter_anchor: Option<transcript_reading::TranscriptAnchor>,
    tool_spinner_frame: usize,
    tool_spinner_visible: bool,
    has_rendered: bool,
    #[cfg(test)]
    render_count: usize,
}

impl TuiModel {
    #[cfg(test)]
    fn new(config: &CliConfig) -> Self {
        Self::new_with_templates(config, &SharedFrontendTemplates::default())
    }

    fn new_with_templates(
        config: &CliConfig,
        shared: &SharedFrontendTemplates,
    ) -> Self {
        let mut model = Self {
            lines: Vec::new(),
            stream_open: false,
            streams: TranscriptStreams::default(),
            transcript_generation: next_transcript_generation(),
            show_thinking: config.show_thinking,
            show_tool_output: config.show_tool_output,
            tool_result_mode: config.tool_result_mode,
            config_tool_result_mode: config.tool_result_mode,
            input: String::new(),
            cursor: 0,
            input_revision: 0,
            reading: transcript_reading::TranscriptReading::FollowTail,
            projection: transcript_reading::TranscriptProjection::default(),
            current_history_seeded: false,
            focused_session_id: None,
            global_transcript: SessionTranscript::default(),
            session_transcripts: HashMap::new(),
            viewport_height: 0,
            viewport_width: 0,
            transcript_viewport_width: 0,
            prompt: String::new(),
            prompt_text: Arc::default(),
            prompt_explicit: false,
            highlight: false,
            bindings: ParsedKeybindings::default(),
            bindings_source: None,
            command_inputs: Arc::new(CommandInputs::default()),
            model_catalog: Arc::new(Default::default()),
            completion_context: CommandCompletionContext::default(),
            completion_specs: crate::commands::completion_specs(None, true),
            registered_caller_spellings: HashSet::new(),
            input_is_caller: false,
            input_refresh_pending: false,
            history: Vec::new(),
            history_index: None,
            history_draft: None,
            history_file: config.history_file.clone(),
            top_status_bar: Vec::new(),
            status_bar: Vec::new(),
            turn_footer: shared.turn_footer.clone(),
            status_items: BTreeMap::new(),
            rendered_top_status: Vec::new(),
            rendered_status: Vec::new(),
            divider_color: validated_divider_color(config),
            focused_busy: false,
            injection_session_id: None,
            injection_targets: Vec::new(),
            pending_injection_users: Vec::new(),
            mouse_scroll_enabled: config.enable_mouse_scroll,
            selected_index: 0,
            popup_dismissed: false,
            private_feedback: None,
            approval: None,
            approval_receipt: Arc::new(Mutex::new(None)),
            next_approval_generation: 1,
            approval_deferred: VecDeque::new(),
            tool_overlay: None,
            subagent_inspection: None,
            subagent_summaries: Vec::new(),
            tool_summaries: Vec::new(),
            hidden_notifications: config.hidden_notifications.clone(),
            notification_grouping: config.notification_grouping,
            filter_anchor: None,
            tool_spinner_frame: 0,
            tool_spinner_visible: false,
            has_rendered: false,
            #[cfg(test)]
            render_count: 0,
        };
        model.set_config(config, shared, false);
        model.refresh_status_bars();
        model
    }
    fn set_config(
        &mut self,
        config: &CliConfig,
        shared: &SharedFrontendTemplates,
        prompt_explicit: bool,
    ) -> (bool, bool) {
        let transcript_hidden_by_overlay =
            self.private_feedback.is_some() && self.subagent_inspection.is_none();
        let mut visual_changed = false;
        let prompt_changed = self.prompt != config.prompt || self.prompt_explicit != prompt_explicit;
        self.set_prompt(&config.prompt, prompt_explicit);
        visual_changed |= prompt_changed;
        let hidden_notifications_changed = self.hidden_notifications != config.hidden_notifications;
        let notification_grouping_changed =
            self.notification_grouping != config.notification_grouping;
        if hidden_notifications_changed || notification_grouping_changed {
            if self.filter_anchor.is_none() {
                self.filter_anchor = match self.reading {
                    transcript_reading::TranscriptReading::Manual(anchor) => Some(anchor),
                    transcript_reading::TranscriptReading::FollowTail => None,
                };
            }
        }
        if hidden_notifications_changed {
            self.hidden_notifications
                .clone_from(&config.hidden_notifications);
        }
        if notification_grouping_changed {
            self.notification_grouping = config.notification_grouping;
        }
        if hidden_notifications_changed || notification_grouping_changed {
            self.projection.invalidate();
            visual_changed |= !transcript_hidden_by_overlay;
        }
        let highlight_changed = self.highlight != config.enable_syntax_highlighting;
        self.highlight = config.enable_syntax_highlighting;
        self.mouse_scroll_enabled = config.enable_mouse_scroll;
        let show_tool_output_changed = self.show_tool_output != config.show_tool_output;
        self.show_tool_output = config.show_tool_output;
        if show_tool_output_changed {
            self.refresh_tool_output_blocks();
            visual_changed |= !transcript_hidden_by_overlay;
        }
        if self.config_tool_result_mode != config.tool_result_mode {
            self.config_tool_result_mode = config.tool_result_mode;
            self.set_tool_result_mode(config.tool_result_mode);
            visual_changed |= !transcript_hidden_by_overlay;
        }
        let top_status_bar_changed = self.top_status_bar != shared.top_status_bar;
        if top_status_bar_changed {
            self.top_status_bar.clone_from(&shared.top_status_bar);
        }
        let status_bar_changed = self.status_bar != shared.status_bar;
        if status_bar_changed {
            self.status_bar.clone_from(&shared.status_bar);
        }
        let turn_footer_changed = self.turn_footer != shared.turn_footer;
        if turn_footer_changed {
            self.turn_footer.clone_from(&shared.turn_footer);
            self.refresh_all_turn_footers();
            visual_changed |= !transcript_hidden_by_overlay;
        }
        let divider_color = validated_divider_color(config);
        if self.divider_color != divider_color {
            self.divider_color = divider_color;
            visual_changed = true;
        }
        if self.bindings_source.as_ref() != Some(&config.keybindings) {
            self.bindings_source = Some(config.keybindings.clone());
            self.bindings = ParsedKeybindings::parse(&config.keybindings).unwrap_or_default();
            visual_changed = true;
        }
        if highlight_changed {
            self.refresh_projection_highlight();
            visual_changed |= !transcript_hidden_by_overlay;
        }
        let status_bars_changed = top_status_bar_changed || status_bar_changed;
        visual_changed |= status_bars_changed;
        (status_bars_changed, visual_changed)
    }


    fn refresh_projection_highlight(&mut self) {
        let highlight = self.highlight;
        refresh_all_markdown_blocks(&mut self.lines, highlight);
        refresh_all_markdown_blocks(&mut self.global_transcript.lines, highlight);
        refresh_streams_tool_highlight(&mut self.streams, highlight);
        refresh_streams_tool_highlight(&mut self.global_transcript.streams, highlight);
        for transcript in self.session_transcripts.values_mut() {
            refresh_all_markdown_blocks(&mut transcript.lines, highlight);
            refresh_streams_tool_highlight(&mut transcript.streams, highlight);
        }
        if let Some(inspection) = self.subagent_inspection.as_mut() {
            refresh_all_markdown_blocks(&mut inspection.transcript.lines, highlight);
            refresh_streams_tool_highlight(&mut inspection.transcript.streams, highlight);
        }
        self.projection.invalidate();
    }

    fn refresh_all_turn_footers(&mut self) {
        reproject_turn_footers(&mut self.streams, &self.turn_footer);
        reproject_turn_footers(&mut self.global_transcript.streams, &self.turn_footer);
        for transcript in self.session_transcripts.values_mut() {
            reproject_turn_footers(&mut transcript.streams, &self.turn_footer);
        }
        if let Some(inspection) = self.subagent_inspection.as_mut() {
            reproject_turn_footers(&mut inspection.transcript.streams, &self.turn_footer);
        }
        self.projection.invalidate();
    }

    fn refresh_tool_output_blocks(&mut self) {
        self.projection.invalidate();
    }

    /// Changes the delegated tool-result projection mode and reflows every retained
    /// transcript (focused, parked, global and child inspector) in place
    /// (`CLI-API-02`, `CLI-API-10`).
    fn set_tool_result_mode(&mut self, mode: ToolResultMode) -> bool {
        if self.tool_result_mode == mode {
            return false;
        }
        self.tool_result_mode = mode;
        invalidate_streams_tool_layouts(&mut self.streams);
        invalidate_streams_tool_layouts(&mut self.global_transcript.streams);
        for transcript in self.session_transcripts.values_mut() {
            invalidate_streams_tool_layouts(&mut transcript.streams);
        }
        if let Some(inspection) = self.subagent_inspection.as_mut() {
            inspection.transcript.set_tool_result_mode(mode);
        }
        self.projection.invalidate();
        true
    }

    fn refresh_status_bars(&mut self) {
        format_status_templates(
            &self.top_status_bar,
            &self.status_items,
            &mut self.rendered_top_status,
        );
        format_status_templates(
            &self.status_bar,
            &self.status_items,
            &mut self.rendered_status,
        );
    }

    fn set_prompt(&mut self, prompt: &str, prompt_explicit: bool) {
        if self.prompt != prompt || self.prompt_explicit != prompt_explicit {
            self.prompt.clear();
            self.prompt.push_str(prompt);
            self.prompt_explicit = prompt_explicit;
            self.prompt_text = Arc::new(parse_prompt(prompt, prompt_explicit));
        }
    }

    fn apply_view(&mut self, view: &UiView<'_>) -> bool {
        let mut changed = false;
        let history_file_changed = self.history_file != view.config.cli.history_file;
        let mut history = view.history.iter();
        let history_prefix_matches = history
            .by_ref()
            .take(self.history.len())
            .eq(self.history.iter());
        let history_replaced = !history_prefix_matches;
        let history_changed = history_replaced || history.next().is_some();
        if history_changed {
            self.history.clear();
            self.history.extend(view.history.iter().cloned());
        }
        self.history_file.clone_from(&view.config.cli.history_file);
        if history_file_changed
            || history_replaced
            || self.history.is_empty()
            || self
                .history_index
                .is_some_and(|index| index >= self.history.len())
        {
            let had_history_navigation = self.history_index.is_some();
            self.reset_history_navigation();
            changed |= had_history_navigation;
        }
        if self.completion_specs.as_slice() != view.command_specs {
            self.completion_specs.clear();
            self.completion_specs.extend_from_slice(view.command_specs);
            changed = true;
        }
        if !Arc::ptr_eq(&self.command_inputs, &view.command_inputs) {
            self.command_inputs = Arc::clone(&view.command_inputs);
            changed = true;
        }
        if !self
            .registered_caller_spellings
            .eq(view.registered_caller_spellings)
        {
            self.registered_caller_spellings
                .clone_from(view.registered_caller_spellings);
            self.input_is_caller = self.current_input_is_registered_caller();
            changed = true;
        }
        if self.completion_context.session_id.as_ref() != view.focused {
            self.completion_context.session_id = view.focused.cloned();
            changed = true;
        }
        let mut completion_sessions = Vec::with_capacity(view.sessions.len());
        for meta in view.sessions {
            let focused = view.focused == Some(&meta.session_id);
            let busy = view.busy.contains(&meta.session_id)
                || view.active_turns.contains_key(&meta.session_id);
            completion_sessions.push(CompletionSession {
                id: meta.session_id.clone(),
                title: meta.title.clone(),
                directory: meta.directory.clone(),
                focused,
                busy,
            });
        }
        let preferred_directory = view.preferred_session_directory;
        completion_sessions.sort_by(|left, right| {
            let priority = |session: &CompletionSession| match session.directory.as_deref() {
                Some(directory) if Some(directory) == preferred_directory => 0,
                Some(_) => 1,
                None => 2,
            };
            priority(left)
                .cmp(&priority(right))
                .then_with(|| left.id.0.cmp(&right.id.0))
        });
        if self.completion_context.sessions != completion_sessions {
            self.completion_context.sessions = completion_sessions;
            changed = true;
        }
        let status_items_changed = self.status_items != *view.status_items;
        if status_items_changed {
            self.status_items.clone_from(view.status_items);
        }
        if self.show_thinking != view.show_thinking {
            self.show_thinking = view.show_thinking;
            self.projection.invalidate();
            changed = true;
        }
        let (status_bars_changed, config_changed) =
            self.set_config(&view.config.cli, &view.config.shared, view.prompt_explicit);
        changed |= config_changed;
        if self.tool_result_mode != view.tool_result_mode {
            self.set_tool_result_mode(view.tool_result_mode);
            changed = true;
        }
        if status_items_changed || status_bars_changed {
            self.refresh_status_bars();
            changed = true;
        }
        if self.focused_session_id.as_deref()
            != view.focused.map(|session_id| session_id.0.as_str())
        {
            self.focus_session(view.focused);
            changed = true;
        }
        let focused_busy = view.focused.is_some_and(|focused| {
            view.busy.contains(focused) || view.active_turns.contains_key(focused)
        });
        if self.focused_busy != focused_busy {
            self.focused_busy = focused_busy;
            changed = true;
        }
        let model_provider_key = "model.providers";
        let provider_candidates = &view.model_catalog.providers;
        if !provider_candidates.is_empty() {
            if self.completion_context.contextual_candidates.get(model_provider_key)
                != Some(provider_candidates)
            {
                self.completion_context.contextual_candidates.insert(
                    model_provider_key.to_string(),
                    provider_candidates.clone(),
                );
                changed = true;
            }
        } else if !self.model_catalog.providers.is_empty()
            && self
                .completion_context
                .contextual_candidates
                .remove(model_provider_key)
                .is_some()
        {
            changed = true;
        }
        if !Arc::ptr_eq(&self.model_catalog, &view.model_catalog) {
            self.model_catalog = Arc::clone(&view.model_catalog);
            changed = true;
        }
        changed |= self.set_tool_summaries(view.tool_summaries);
        if let Some(inspection) = self.subagent_inspection.as_mut() {
            changed |= inspection.sync_display_options(
                self.highlight,
                self.show_thinking,
                self.show_tool_output,
                self.tool_result_mode,
                self.notification_grouping,
                &self.hidden_notifications,
                &self.turn_footer,
            );
        }
        changed
    }
    fn set_subagents(&mut self, summaries: &[SubagentSummary]) -> bool {
        let summaries_changed = self.subagent_summaries.as_slice() != summaries;
        let inspector_summary_changed = self
            .subagent_inspection
            .as_mut()
            .and_then(|inspection| {
                summaries
                    .iter()
                    .find(|summary| &summary.child_agent_id == inspection.child_agent_id())
                    .map(|summary| inspection.sync_summary(summary))
            })
            .unwrap_or(false);
        if !summaries_changed {
            return inspector_summary_changed;
        }
        let selected = self
            .is_subagent_completion_input()
            .then(|| self.completion_popup())
            .flatten()
            .and_then(|popup| {
                popup
                    .candidates
                    .get(self.selected_index)
                    .map(|candidate| candidate.insert_text.clone())
            });
        self.subagent_summaries.clear();
        self.subagent_summaries.extend_from_slice(summaries);
        let candidates = summaries
            .iter()
            .map(|summary| {
                let title = summary
                    .title
                    .as_deref()
                    .and_then(crate::display::single_line_display_text)
                    .or_else(|| {
                        summary
                            .task_summary
                            .as_deref()
                            .and_then(crate::display::single_line_display_text)
                    });
                let role = summary
                    .role
                    .as_deref()
                    .and_then(crate::display::single_line_display_text)
                    .unwrap_or_else(|| "subagent".to_string());
                let status = crate::display::subagent_status_with_retry(summary);
                let label = rcode_protocol::completion_id_label(
                    &summary.child_agent_id.0,
                    title.as_deref(),
                );
                let description = format!("{role} · {status}");
                rcode_protocol::CommandCandidateValue {
                    value: summary.child_agent_id.0.clone(),
                    label,
                    description,
                }
            })
            .collect::<Vec<_>>();
        if self
            .completion_context
            .contextual_candidates
            .get(SUBAGENT_COMPLETION_KEY)
            == Some(&candidates)
        {
            return inspector_summary_changed;
        }
        if candidates.is_empty() {
            self.completion_context
                .contextual_candidates
                .remove(SUBAGENT_COMPLETION_KEY);
        } else {
            self.completion_context
                .contextual_candidates
                .insert(SUBAGENT_COMPLETION_KEY.to_string(), candidates);
        }
        if !self.popup_dismissed && self.is_subagent_completion_input() {
            self.selected_index = selected
                .and_then(|selected| {
                    self.completion_popup().and_then(|popup| {
                        popup
                            .candidates
                            .iter()
                            .position(|candidate| candidate.insert_text == selected)
                    })
                })
                .unwrap_or(0);
        }
        true
    }

    fn is_subagent_completion_input(&self) -> bool {
        let input = self.input.trim_start();
        input == "/subagent"
            || input.starts_with("/subagent ")
            || input.starts_with("/subagent\t")
    }

    fn set_tool_summaries(&mut self, summaries: &[ToolPresentation]) -> bool {
        if self.tool_summaries.as_slice() == summaries {
            return false;
        }
        let selected = self
            .is_tool_completion_input()
            .then(|| self.completion_popup())
            .flatten()
            .and_then(|popup| {
                popup
                    .candidates
                    .get(self.selected_index)
                    .map(|candidate| candidate.insert_text.clone())
            });
        self.tool_summaries.clear();
        self.tool_summaries.extend_from_slice(summaries);
        let candidates = summaries
            .iter()
            .map(|presentation| {
                let title = crate::display::tool_display_title(presentation);
                let label = rcode_protocol::completion_id_label(
                    &presentation.execution_id,
                    Some(&title),
                );
                let mut description = format!(
                    "{} · {}",
                    crate::display::tool_status_label(presentation.status),
                    crate::display::tool_mode_label(presentation.mode)
                );
                if let Some(summary) = crate::display::tool_display_summary(presentation) {
                    description.push_str(" · ");
                    description.push_str(&summary);
                }
                rcode_protocol::CommandCandidateValue {
                    value: presentation.execution_id.clone(),
                    label,
                    description,
                }
            })
            .collect::<Vec<_>>();
        let key = crate::commands::TOOL_EXECUTION_COMPLETION_KEY;
        if candidates.is_empty() {
            self.completion_context.contextual_candidates.remove(key);
        } else {
            self.completion_context
                .contextual_candidates
                .insert(key.to_string(), candidates);
        }
        if !self.popup_dismissed && self.is_tool_completion_input() {
            self.selected_index = selected
                .and_then(|selected| {
                    self.completion_popup().and_then(|popup| {
                        popup
                            .candidates
                            .iter()
                            .position(|candidate| candidate.insert_text == selected)
                    })
                })
                .unwrap_or(0);
        }
        true
    }

    fn is_tool_completion_input(&self) -> bool {
        let input = self.input.trim_start();
        input == "/tools"
            || input.starts_with("/tools ")
            || input.starts_with("/tools\t")
    }

    fn injection_view_matches_focus(&self) -> bool {
        self.injection_session_id.as_deref().is_some_and(|session_id| {
            Some(session_id) == self.focused_session_id.as_deref()
        })
    }

    fn focused_session_busy(&self) -> bool {
        self.focused_busy
    }

    fn focused_injection_target(&self) -> Option<InjectionTarget> {
        let focused = self.focused_session_id.as_deref()?;
        if self.injection_session_id.as_deref() != Some(focused) {
            return None;
        }
        let root_agent = format!("{focused}.agent-0");
        self.injection_targets
            .iter()
            .find(|target| target.session_id.0 == focused && target.agent_id.0 == root_agent)
            .cloned()
    }

    fn refresh_injection_completion(&mut self) -> bool {
        let candidates = if self.injection_view_matches_focus() {
            self.injection_targets
                .iter()
                .map(|target| {
                    let role =
                        if target.agent_id.0 == format!("{}.agent-0", target.session_id.0) {
                            "root"
                        } else {
                            "child"
                        };
                    CommandCandidateValue {
                        value: target.execution_id.clone(),
                        label: rcode_protocol::completion_id_label(&target.execution_id, None),
                        description: format!(
                            "{role} agent {}",
                            rcode_protocol::completion_id_label(&target.agent_id.0, None)
                        ),
                    }
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let key = INJECTION_TARGETS_COMPLETION_KEY;
        if candidates.is_empty() {
            self.completion_context
                .contextual_candidates
                .remove(key)
                .is_some()
        } else if self.completion_context.contextual_candidates.get(key) == Some(&candidates) {
            false
        } else {
            self.completion_context
                .contextual_candidates
                .insert(key.to_string(), candidates);
            true
        }
    }

    fn set_injection_view(
        &mut self,
        session_id: &SessionId,
        targets: &[InjectionTarget],
        pending_users: &[PendingInjection],
    ) -> bool {
        let mut changed = false;
        if self.injection_session_id.as_deref() != Some(session_id.0.as_str()) {
            self.injection_session_id = Some(session_id.0.clone());
            changed = true;
        }
        let targets = targets
            .iter()
            .filter(|target| target.session_id == *session_id)
            .cloned()
            .collect::<Vec<_>>();
        if self.injection_targets != targets {
            self.injection_targets = targets;
            changed = true;
        }
        let pending_users = pending_users
            .iter()
            .filter(|entry| entry.role == InjectionRole::User)
            .cloned()
            .collect::<Vec<_>>();
        if self.pending_injection_users != pending_users {
            self.pending_injection_users = pending_users;
            changed = true;
        }
        changed |= self.refresh_injection_completion();
        changed
    }

    fn pending_injection_lines(&self, width: usize, max_rows: usize) -> Vec<Line<'static>> {
        if max_rows == 0 || !self.injection_view_matches_focus() {
            return Vec::new();
        }
        let total = self.pending_injection_users.len();
        if total == 0 {
            return Vec::new();
        }
        let total_text =
            pending_injection_preview(&format!("Pending user messages: {total}"), width);
        let mut rows = Vec::with_capacity(max_rows.min(4));
        rows.push(Line::from(Span::styled(
            total_text,
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        )));
        let remaining = max_rows.saturating_sub(1);
        if remaining == 0 {
            return rows;
        }
        let latest_start = total.saturating_sub(3);
        let latest = &self.pending_injection_users[latest_start..];
        let take = remaining.min(latest.len());
        let start = latest.len().saturating_sub(take);
        let prefix = if width >= 4 { "  " } else { "" };
        let content_width = width.saturating_sub(prefix.len());
        for entry in &latest[start..] {
            let preview = pending_injection_preview(&entry.content, content_width);
            rows.push(Line::from(Span::styled(
                format!("{prefix}{preview}"),
                Style::default().fg(Color::Gray),
            )));
        }
        rows
    }

    fn preserve_bare_subagent_completion_input(&mut self) -> bool {
        if self.input.contains('\n') || self.input.trim() != "/subagent" {
            return false;
        }
        let appended_space = !self.input.chars().last().is_some_and(char::is_whitespace);
        if appended_space {
            self.input.push(' ');
        }
        self.cursor = self.input.chars().count();
        self.clear_history_navigation();
        self.popup_dismissed = false;
        self.selected_index = 0;
        if appended_space {
            self.note_input_change();
        }
        true
    }
    fn ensure_subagent_feedback(&mut self) {
        self.tool_overlay = None;
        if self.subagent_inspection.is_some() && self.private_feedback.is_some() {
            return;
        }
        let policy = || {
            OverlayPolicy::new(
                Some(OverlayDismiss::default()),
                Some(Box::new(|_| {})),
            )
        };
        let feedback = match self.private_feedback.take() {
            Some(mut feedback) => {
                feedback.output = StyledText::default();
                feedback.rows.clear();
                feedback.width = 0;
                feedback.height = 0;
                feedback.scroll = 0;
                feedback.layout_dirty = true;
                feedback.pending_anchor = None;
                feedback.policy = policy();
                feedback
            }
            None => PrivateFeedback::new(StyledText::default(), policy()),
        };
        self.private_feedback = Some(feedback);
    }

    fn begin_subagent(&mut self, child_agent_id: &AgentId) -> bool {
        self.tool_overlay = None;
        if self
            .subagent_inspection
            .as_ref()
            .is_some_and(|inspection| inspection.child_agent_id() == child_agent_id)
        {
            self.ensure_subagent_feedback();
            return false;
        }
        self.ensure_subagent_feedback();
        let summary = self
            .subagent_summaries
            .iter()
            .find(|summary| &summary.child_agent_id == child_agent_id)
            .cloned();
        let inspection = subagent_inspection::SubagentInspection::pending(
            self,
            child_agent_id.clone(),
            summary,
        );
        self.subagent_inspection = Some(inspection);
        true
    }


    fn show_subagent(&mut self, view: &SubagentView) -> bool {
        let Some(selected) = self.subagent_inspection.as_ref() else {
            return false;
        };
        if selected.child_agent_id() != &view.summary.child_agent_id
            || selected.matches_view(view)
        {
            return false;
        }
        if selected.has_same_view_content(view) {
            self.ensure_subagent_feedback();
            return self
                .subagent_inspection
                .as_mut()
                .is_some_and(|selected| selected.sync_view_summary(view));
        }
        let inspection =
            subagent_inspection::SubagentInspection::new(self, view, self.subagent_inspection.as_ref());
        self.ensure_subagent_feedback();
        self.subagent_inspection = Some(inspection);
        true
    }

    fn close_subagent(&mut self) -> bool {
        if self.subagent_inspection.take().is_none() {
            return false;
        }
        self.private_feedback = None;
        self.tool_overlay = None;
        true
    }


    fn write_answer(
        &mut self,
        origin: &AnswerOrigin,
        destination: Option<&SessionId>,
        content: &str,
        stream_chunk: bool,
    ) -> Option<(u64, u64)> {
        if destination != Some(&origin.session_id) {
            self.push_turn_for_session(
                destination,
                &origin.turn_id,
                OutputKind::Content,
                content,
                stream_chunk,
            );
            return None;
        }
        let answer_origin = AnswerIdentity {
            session_id: origin.session_id.clone(),
            agent_id: origin.agent_id.clone(),
            turn_scope: origin.turn_scope,
            turn_id: origin.turn_id.clone(),
            llm_call_id: origin.llm_call_id,
        };
        if self.focused_session_id.as_deref() == Some(origin.session_id.0.as_str()) {
            let block = push_answer_transcript(
                &mut self.lines,
                &mut self.streams,
                &origin.turn_id,
                content,
                stream_chunk,
                self.highlight,
                Some(answer_origin),
                None,
            );
            if !content.is_empty() {
                self.projection.invalidate();
            }
            block.map(|block| (self.transcript_generation, block))
        } else {
            let transcript = self
                .session_transcripts
                .entry(origin.session_id.0.clone())
                .or_default();
            let block = push_answer_transcript(
                &mut transcript.lines,
                &mut transcript.streams,
                &origin.turn_id,
                content,
                stream_chunk,
                self.highlight,
                Some(answer_origin),
                None,
            );
            block.map(|block| (transcript.generation, block))
        }
    }
    fn reconcile_answer_stream(
        &mut self,
        origin: &AnswerOrigin,
        handle: &AnswerOutputHandle,
        content: &str,
    ) -> bool {
        if handle.session_id != origin.session_id {
            return false;
        }
        if self.focused_session_id.as_deref() == Some(origin.session_id.0.as_str()) {
            if self.transcript_generation != handle.transcript_id {
                return false;
            }
            let reconciled = reconcile_answer_stream_in(
                &mut self.lines,
                &mut self.streams,
                origin,
                handle,
                content,
                self.highlight,
            );
            if reconciled {
                self.projection.invalidate();
            }
            reconciled
        } else {
            let Some(transcript) = self.session_transcripts.get_mut(&origin.session_id.0) else {
                return false;
            };
            if transcript.generation != handle.transcript_id {
                return false;
            }
            reconcile_answer_stream_in(
                &mut transcript.lines,
                &mut transcript.streams,
                origin,
                handle,
                content,
                self.highlight,
            )
        }
    }

    fn push(&mut self, kind: OutputKind, content: &str, stream_chunk: bool) {
        self.push_with_operation(kind, content, stream_chunk, None);
    }

    fn push_with_operation(
        &mut self,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
        operation: Option<OperationMeta>,
    ) {
        push_transcript_with_answer(
            &mut self.lines,
            &mut self.stream_open,
            &mut self.streams,
            kind,
            content,
            stream_chunk,
            self.highlight,
            false,
            operation,
        );
        if kind == OutputKind::Notice && !stream_chunk && !content.is_empty() {
            finish_transcript_block(&mut self.lines, &mut self.streams, self.highlight);
        }
        if !content.is_empty() {
            self.projection.invalidate();
        }
    }
    fn push_syntax_notice(
        &mut self,
        kind: OutputKind,
        content: &str,
        syntax: &rcode_protocol::CommandSyntax,
    ) {
        if content.is_empty() {
            return;
        }
        let line_kind = match kind {
            OutputKind::Content => LineKind::Text,
            OutputKind::Notice => LineKind::Notice,
            OutputKind::Error => LineKind::Error,
        };
        let base_style = line_kind.style();
        let styled = command_syntax_styled(syntax, base_style);
        if styled.text != content {
            self.push(kind, content, false);
            return;
        }
        push_syntax_notice_lines(
            &mut self.lines,
            &mut self.stream_open,
            &mut self.streams,
            line_kind,
            content,
            Arc::new(styled),
            self.highlight,
        );
        self.projection.invalidate();
    }
    fn push_operation(
        &mut self,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
        notification_kind: &'static str,
        status: ActivityStatus,
        prefix_len: usize,
    ) -> bool {
        if content.is_empty() {
            return false;
        }
        let line_kind = match kind {
            OutputKind::Content => LineKind::Text,
            OutputKind::Notice => LineKind::Notice,
            OutputKind::Error => LineKind::Error,
        };
        let existing_block = stream_chunk
            .then(|| self.streams.generic.as_ref())
            .flatten()
            .filter(|cursor| cursor.kind == line_kind)
            .map(|cursor| cursor.block);
        let first_block = existing_block.unwrap_or(self.streams.next_block + 1);
        self.push_with_operation(
            kind,
            content,
            stream_chunk,
            Some(OperationMeta { status, prefix_len }),
        );
        let last_block = self.streams.next_block;
        for line in &mut self.lines {
            if line.block.is_some_and(|block| (first_block..=last_block).contains(&block))
                || (line.block.is_none()
                    && line.display_order.1 == 2
                    && (first_block..=last_block).contains(&line.display_order.0))
            {
                line.notification_kind = Some(notification_kind);
            }
        }
        true
    }

    fn push_session_notice(
        &mut self,
        session_id: Option<&SessionId>,
        kind: OutputKind,
        content: &str,
        origin: SessionNoticeOrigin,
        standard: bool,
        stream_chunk: bool,
    ) {
        let (text, prefix_len) = session_notice_projection(origin, standard, content);
        let metadata = Some(OperationMeta {
            status: origin.activity_status(),
            prefix_len,
        });
        if session_id.is_none()
            || session_id.map(|id| id.0.as_str()) == self.focused_session_id.as_deref()
        {
            self.push_with_operation(kind, &text, stream_chunk, metadata);
        } else if let Some(session_id) = session_id {
            let transcript = self.session_transcripts.entry(session_id.0.clone()).or_default();
            push_transcript_with_answer(
                &mut transcript.lines,
                &mut transcript.stream_open,
                &mut transcript.streams,
                kind,
                &text,
                stream_chunk,
                self.highlight,
                false,
                metadata,
            );
            if kind == OutputKind::Notice && !stream_chunk {
                finish_transcript_block(
                    &mut transcript.lines,
                    &mut transcript.streams,
                    self.highlight,
                );
            }
        }
    }

    fn finish_stream(&mut self) {
        self.stream_open = false;
        finish_generic_transcript(&mut self.lines, &mut self.streams, self.highlight);
        self.projection.invalidate();
    }

    fn push_for_session(
        &mut self,
        session_id: Option<&SessionId>,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
    ) {
        if session_id.is_none()
            || session_id.map(|id| id.0.as_str()) == self.focused_session_id.as_deref()
        {
            self.push(kind, content, stream_chunk);
        } else if let Some(session_id) = session_id {
            let transcript = self.session_transcripts.entry(session_id.0.clone()).or_default();
            push_transcript(
                &mut transcript.lines,
                &mut transcript.stream_open,
                &mut transcript.streams,
                kind,
                content,
                stream_chunk,
                self.highlight,
            );
            if kind == OutputKind::Notice && !stream_chunk && !content.is_empty() {
                finish_transcript_block(
                    &mut transcript.lines,
                    &mut transcript.streams,
                    self.highlight,
                );
            }
        }
    }

    fn push_turn_for_session(
        &mut self,
        session_id: Option<&SessionId>,
        turn_id: &TurnId,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
    ) {
        if kind != OutputKind::Content {
            self.push_for_session(session_id, kind, content, stream_chunk);
        } else if session_id.is_none()
            || session_id.map(|id| id.0.as_str()) == self.focused_session_id.as_deref()
        {
            let _ = push_answer_transcript(
                &mut self.lines,
                &mut self.streams,
                turn_id,
                content,
                stream_chunk,
                self.highlight,
                None,
                None,
            );
            if !content.is_empty() {
                self.projection.invalidate();
            }
        } else if let Some(session_id) = session_id {
            let transcript = self.session_transcripts.entry(session_id.0.clone()).or_default();
            let _ = push_answer_transcript(
                &mut transcript.lines,
                &mut transcript.streams,
                turn_id,
                content,
                stream_chunk,
                self.highlight,
                None,
                None,
            );
        }
    }

    fn write_tool_presentation(
        &mut self,
        session_id: Option<&SessionId>,
        presentation: &ToolPresentation,
        _show_tool_output: bool,
    ) -> bool {
        let focused_route = session_id.is_none()
            || session_id.map(|id| id.0.as_str()) == self.focused_session_id.as_deref();
        if focused_route && presentation.is_root {
            let mut rows = self.tool_summaries.clone();
            let mut summary = presentation.clone();
            summary.content = None;
            summary.preview = None;
            summary.result_markdown = None;
            summary.result_max_lines = None;
            summary.result_header_suffix = None;
            if let Some(existing) = rows
                .iter_mut()
                .find(|row| row.execution_id == summary.execution_id)
            {
                if existing.accepts(&summary) {
                    *existing = summary;
                }
            } else {
                rows.push(summary);
            }
            self.set_tool_summaries(&rows);
        }
        if focused_route {
            let changed = merge_tool_presentation_in(
                &mut self.lines,
                &mut self.streams,
                presentation,
                true,
                true,
                self.highlight,
                &self.turn_footer,
            );
            if changed {
                self.projection.invalidate();
            }
            changed
        } else if let Some(session_id) = session_id {
            let transcript = self
                .session_transcripts
                .entry(session_id.0.clone())
                .or_default();
            merge_tool_presentation_in(
                &mut transcript.lines,
                &mut transcript.streams,
                presentation,
                true,
                true,
                self.highlight,
                &self.turn_footer,
            )
        } else {
            false
        }
    }

    fn push_thinking_for_session(
        &mut self,
        session_id: &SessionId,
        turn_id: &TurnId,
        content: &str,
    ) {
        if content.is_empty() {
            return;
        }
        if self.focused_session_id.as_deref() == Some(session_id.0.as_str()) {
            push_thinking_transcript(
                &mut self.lines,
                &mut self.streams,
                turn_id,
                content,
                self.highlight,
            );
            self.projection.invalidate();
        } else {
            let transcript = self.session_transcripts.entry(session_id.0.clone()).or_default();
            push_thinking_transcript(
                &mut transcript.lines,
                &mut transcript.streams,
                turn_id,
                content,
                self.highlight,
            );
        }
    }

    fn finish_stream_for_session(&mut self, session_id: Option<&SessionId>) {
        if session_id.is_none()
            || session_id.map(|id| id.0.as_str()) == self.focused_session_id.as_deref()
        {
            self.finish_stream();
        } else if let Some(transcript) = session_id.and_then(|id| self.session_transcripts.get_mut(&id.0)) {
            transcript.stream_open = false;
            finish_generic_transcript(&mut transcript.lines, &mut transcript.streams, self.highlight);
        }
    }

    fn finish_answer_stream_in(
        &mut self,
        session_id: Option<&SessionId>,
        key: &AnswerStreamKey,
    ) {
        match session_id {
            Some(id) if self.focused_session_id.as_deref() == Some(id.0.as_str()) => {
                self.streams
                    .finish_answer(&mut self.lines, key, self.highlight);
                self.projection.invalidate();
            }
            Some(id) => {
                if let Some(transcript) = self.session_transcripts.get_mut(&id.0) {
                    transcript
                        .streams
                        .finish_answer(&mut transcript.lines, key, self.highlight);
                }
            }
            None => {
                self.streams
                    .finish_answer(&mut self.lines, key, self.highlight);
                self.projection.invalidate();
            }
        }
    }

    fn finish_answer_stream(
        &mut self,
        origin: &AnswerOrigin,
        destination: Option<&SessionId>,
    ) {
        let scoped_key = AnswerStreamKey {
            agent_id: Some(origin.agent_id.clone()),
            turn_scope: Some(origin.turn_scope),
            turn_id: origin.turn_id.clone(),
            llm_call_id: origin.llm_call_id,
        };
        self.finish_answer_stream_in(Some(&origin.session_id), &scoped_key);
        if destination != Some(&origin.session_id) {
            let legacy_key = AnswerStreamKey {
                agent_id: None,
                turn_scope: None,
                turn_id: origin.turn_id.clone(),
                llm_call_id: None,
            };
            self.finish_answer_stream_in(destination, &legacy_key);
        }
    }

    fn finish_turn_stream_for_session(&mut self, session_id: Option<&SessionId>, turn: &TurnId) {
        match session_id {
            Some(id) if self.focused_session_id.as_deref() == Some(id.0.as_str()) => {
                finish_turn_transcript(&mut self.lines, &mut self.streams, turn, self.highlight);
                self.projection.invalidate();
            }
            Some(id) => {
                if let Some(transcript) = self.session_transcripts.get_mut(&id.0) {
                    finish_turn_transcript(
                        &mut transcript.lines,
                        &mut transcript.streams,
                        turn,
                        self.highlight,
                    );
                }
            }
            None if self.focused_session_id.is_none() => {
                finish_turn_transcript(&mut self.lines, &mut self.streams, turn, self.highlight);
                self.projection.invalidate();
            }
            None => {
                finish_turn_transcript(
                    &mut self.global_transcript.lines,
                    &mut self.global_transcript.streams,
                    turn,
                    self.highlight,
                );
            }
        }
    }
    fn finish_session_block(&mut self, session_id: Option<&SessionId>) {
        if session_id.is_none()
            || session_id.map(|id| id.0.as_str()) == self.focused_session_id.as_deref()
        {
            self.finish_stream();
            let after = self.streams.last_finished_order.take().unwrap_or(self.streams.next_block);
            finish_transcript_block_at(&mut self.lines, &mut self.streams, after, self.highlight);
            self.projection.invalidate();
        } else if let Some(transcript) = session_id.and_then(|id| self.session_transcripts.get_mut(&id.0)) {
            transcript.stream_open = false;
            finish_generic_transcript(&mut transcript.lines, &mut transcript.streams, self.highlight);
            let after = transcript.streams.last_finished_order.take().unwrap_or(transcript.streams.next_block);
            finish_transcript_block_at(
                &mut transcript.lines,
                &mut transcript.streams,
                after,
                self.highlight,
            );
        }
    }

    fn focus_session(&mut self, session_id: Option<&SessionId>) {
        if session_id.map(|id| id.0.as_str()) == self.focused_session_id.as_deref() {
            return;
        }
        if (self.filter_anchor.is_some() || self.projection.deferred_anchor().is_some())
            && self.transcript_viewport_width > 0
            && self.viewport_height > 0
        {
            let layout = transcript_reading::TranscriptLayout::from_surface_width(
                self.transcript_viewport_width,
            );
            let start = self.ensure_transcript_projection(layout, self.viewport_height);
            let anchor = self
                .projection
                .row_anchor(start)
                .or_else(|| self.projection.fallback_anchor());
            self.reading = anchor.map_or(
                transcript_reading::TranscriptReading::FollowTail,
                transcript_reading::TranscriptReading::Manual,
            );
        }
        self.filter_anchor = None;
        self.projection.clear_deferred_anchor();
        self.private_feedback = None;
        self.tool_overlay = None;

        let current = SessionTranscript {
            generation: self.transcript_generation,
            lines: std::mem::take(&mut self.lines),
            stream_open: self.stream_open,
            streams: std::mem::take(&mut self.streams),
            reading: self.reading,
            history_seeded: self.current_history_seeded,
        };
        if let Some(focused_session_id) = self.focused_session_id.take() {
            self.session_transcripts.insert(focused_session_id, current);
        } else {
            self.global_transcript = current;
        }

        let transcript = match session_id {
            Some(session_id) => self.session_transcripts.remove(&session_id.0).unwrap_or_default(),
            None => std::mem::take(&mut self.global_transcript),
        };
        self.transcript_generation = transcript.generation;
        self.lines = transcript.lines;
        self.stream_open = transcript.stream_open;
        self.streams = transcript.streams;
        self.reading = transcript.reading;
        self.projection.invalidate();
        self.current_history_seeded = transcript.history_seeded;
        self.focused_session_id = session_id.map(|session_id| session_id.0.clone());
        self.focused_busy = self.focused_session_id.as_deref().is_some_and(|focused| {
            self.completion_context
                .sessions
                .iter()
                .any(|session| session.id.0 == focused && session.busy)
        });
        if self.injection_session_id.as_deref() != self.focused_session_id.as_deref() {
            self.injection_session_id = None;
            self.injection_targets.clear();
            self.pending_injection_users.clear();
        }
        self.refresh_injection_completion();
    }

    fn forget_session(&mut self, session_id: &SessionId) {
        if self.focused_session_id.as_deref() == Some(session_id.0.as_str()) {
            self.focus_session(None);
        }
        if self.injection_session_id.as_deref() == Some(session_id.0.as_str()) {
            self.injection_session_id = None;
            self.injection_targets.clear();
            self.pending_injection_users.clear();
            self.refresh_injection_completion();
        }
        self.session_transcripts.remove(&session_id.0);
    }

    fn seed_session_history(
        &mut self,
        session_id: &SessionId,
        messages: &[rcode_protocol::DialogMessage],
    ) -> bool {
        let tool_results = BTreeMap::new();
        if self.focused_session_id.as_deref() == Some(session_id.0.as_str()) {
            let previous_len = self.lines.len();
            let was_seeded = self.current_history_seeded;
            seed_transcript_history(
                &mut self.lines,
                &mut self.stream_open,
                &mut self.streams,
                &mut self.current_history_seeded,
                session_id,
                messages,
                &[],
                self.highlight,
                &tool_results,
                &self.turn_footer,
            );
            let changed = !was_seeded || self.lines.len() != previous_len;
            if changed {
                self.projection.invalidate();
            }
            changed
        } else {
            let transcript = self.session_transcripts.entry(session_id.0.clone()).or_default();
            let previous_len = transcript.lines.len();
            let was_seeded = transcript.history_seeded;
            seed_transcript_history(
                &mut transcript.lines,
                &mut transcript.stream_open,
                &mut transcript.streams,
                &mut transcript.history_seeded,
                session_id,
                messages,
                &[],
                self.highlight,
                &tool_results,
                &self.turn_footer,
            );
            !was_seeded || transcript.lines.len() != previous_len
        }
    }

    fn seed_session_replay(
        &mut self,
        session_id: &SessionId,
        replay: SessionReplay,
    ) -> Vec<String> {
        let root_messages = &replay.root_messages;
        if self.focused_session_id.as_deref() == Some(session_id.0.as_str()) {
            let previous_len = self.lines.len();
            let was_seeded = self.current_history_seeded;
            seed_transcript_history(
                &mut self.lines,
                &mut self.stream_open,
                &mut self.streams,
                &mut self.current_history_seeded,
                session_id,
                root_messages,
                &replay.root_retries,
                self.highlight,
                &replay.tool_results,
                &self.turn_footer,
            );
            if !was_seeded || self.lines.len() != previous_len {
                self.projection.invalidate();
            }
            retained_replay_record_ids(
                &self.lines,
                &self.streams,
                session_id,
                root_messages,
                &replay.root_retries,
            )
        } else {
            let transcript = self.session_transcripts.entry(session_id.0.clone()).or_default();
            seed_transcript_history(
                &mut transcript.lines,
                &mut transcript.stream_open,
                &mut transcript.streams,
                &mut transcript.history_seeded,
                session_id,
                root_messages,
                &replay.root_retries,
                self.highlight,
                &replay.tool_results,
                &self.turn_footer,
            );
            retained_replay_record_ids(
                &transcript.lines,
                &transcript.streams,
                session_id,
                root_messages,
                &replay.root_retries,
            )
        }
    }

    fn mark_final_reply(
        &mut self,
        session_id: &SessionId,
        transcript_generation: u64,
        block: u64,
        anchor: TurnDisplayAnchor,
        accepted_content: &str,
    ) -> bool {
        if !valid_final_anchor_shape(&anchor) || anchor.session_id != *session_id {
            return false;
        }
        if self.focused_session_id.as_deref() == Some(session_id.0.as_str()) {
            let changed = self.transcript_generation == transcript_generation
                && mark_final_reply_in(
                    &self.lines,
                    &mut self.streams,
                    session_id,
                    block,
                    anchor,
                    accepted_content,
                    &self.turn_footer,
                );
            if changed {
                self.projection.invalidate();
            }
            changed
        } else {
            self.session_transcripts
                .get_mut(&session_id.0)
                .filter(|transcript| transcript.generation == transcript_generation)
                .is_some_and(|transcript| {
                    mark_final_reply_in(
                        &transcript.lines,
                        &mut transcript.streams,
                        session_id,
                        block,
                        anchor,
                        accepted_content,
                        &self.turn_footer,
                    )
                })
        }
    }

    fn hydrate_turn_footer_metrics(
        &mut self,
        session_id: &SessionId,
        metrics: Vec<TurnMetricsView>,
    ) -> bool {
        if self.focused_session_id.as_deref() == Some(session_id.0.as_str()) {
            let changed = hydrate_metrics_in(
                &self.lines,
                &mut self.streams,
                session_id,
                &metrics,
                &self.turn_footer,
            );
            if changed {
                self.projection.invalidate();
            }
            changed
        } else if let Some(transcript) = self.session_transcripts.get_mut(&session_id.0) {
            hydrate_metrics_in(
                &transcript.lines,
                &mut transcript.streams,
                session_id,
                &metrics,
                &self.turn_footer,
            )
        } else {
            false
        }
    }

    fn hydrate_tool_interval_presentations(
        &mut self,
        session_id: &SessionId,
        presentations: &[ToolPresentation],
    ) -> bool {
        if self.focused_session_id.as_deref() == Some(session_id.0.as_str()) {
            let changed = hydrate_tool_intervals_in(
                &self.lines,
                &mut self.streams,
                session_id,
                presentations,
                &self.turn_footer,
            );
            if changed {
                self.projection.invalidate();
            }
            changed
        } else if let Some(transcript) = self.session_transcripts.get_mut(&session_id.0) {
            hydrate_tool_intervals_in(
                &transcript.lines,
                &mut transcript.streams,
                session_id,
                presentations,
                &self.turn_footer,
            )
        } else {
            false
        }
    }

    fn action(&self, key: &KeyEvent) -> Option<KeyAction> {
        self.bindings.action(key)
    }

    fn completion_navigation_hint(&self) -> String {
        let mut hints = Vec::with_capacity(3);
        if self
            .action(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE))
            .is_none()
        {
            hints.push("Tab complete");
        }
        let up_available = self
            .action(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE))
            .is_none();
        let down_available = self
            .action(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE))
            .is_none();
        match (up_available, down_available) {
            (true, true) => hints.push("Up/Down select"),
            (true, false) => hints.push("Up select"),
            (false, true) => hints.push("Down select"),
            (false, false) => {}
        }
        if self
            .action(&KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE))
            .is_none()
        {
            hints.push("Esc dismiss");
        }
        if hints.is_empty() {
            "Command completion".to_string()
        } else {
            hints.join(" · ")
        }
    }

    fn history_hint(&self, index: usize) -> String {
        let mut hint = format!(
            "history {}/{}",
            index.saturating_add(1),
            self.history.len()
        );
        let up_available = self
            .action(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE))
            .is_none();
        let down_available = self
            .action(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE))
            .is_none();
        match (up_available, down_available) {
            (true, true) => hint.push_str(" · Up/Down navigate"),
            (true, false) => hint.push_str(" · Up navigate"),
            (false, true) => hint.push_str(" · Down navigate"),
            (false, false) => {}
        }
        if self
            .action(&KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE))
            .is_none()
        {
            hint.push_str(" · Esc restore draft");
        }
        hint
    }
    fn history_up(&mut self) -> bool {
        let mut changed = self.popup_dismissed || self.selected_index != 0;
        self.popup_dismissed = false;
        self.selected_index = 0;
        if self.history.is_empty() {
            if self.history_index.is_some() {
                self.reset_history_navigation();
                changed = true;
            }
            return changed;
        }
        match self.history_index {
            None => {
                self.history_draft = Some(self.input.clone());
                let index = self.history.len() - 1;
                self.history_index = Some(index);
                let history = self.history[index].as_ref();
                if self.input.as_str() != history {
                    self.input.clear();
                    self.input.push_str(history);
                    self.note_input_change();
                }
                self.cursor = self.input.chars().count();
                true
            }
            Some(index) if index >= self.history.len() => {
                self.reset_history_navigation();
                true
            }
            Some(index) if index > 0 => {
                let index = index - 1;
                self.history_index = Some(index);
                let history = self.history[index].as_ref();
                if self.input.as_str() != history {
                    self.input.clear();
                    self.input.push_str(history);
                    self.note_input_change();
                }
                self.cursor = self.input.chars().count();
                true
            }
            Some(_) => changed,
        }
    }

    fn history_down(&mut self) -> bool {
        let mut changed = self.popup_dismissed || self.selected_index != 0;
        self.popup_dismissed = false;
        self.selected_index = 0;
        let Some(index) = self.history_index else {
            return changed;
        };
        if index >= self.history.len() {
            self.reset_history_navigation();
            return true;
        }
        if index + 1 < self.history.len() {
            let index = index + 1;
            self.history_index = Some(index);
            let history = self.history[index].as_ref();
            if self.input.as_str() != history {
                self.input.clear();
                self.input.push_str(history);
                self.note_input_change();
            }
            self.cursor = self.input.chars().count();
            true
        } else {
            self.history_index = None;
            let draft = self.history_draft.take().unwrap_or_default();
            let input_changed = self.input != draft;
            self.input = draft;
            if input_changed {
                self.note_input_change();
            }
            self.cursor = self.input.chars().count();
            changed = true;
            changed
        }
    }

    fn clear_history_navigation(&mut self) {
        self.history_index = None;
        self.history_draft = None;
    }

    fn reset_history_navigation(&mut self) {
        if self.history_index.is_some() {
            let draft = self.history_draft.take().unwrap_or_default();
            let input_changed = self.input != draft;
            self.input = draft;
            if input_changed {
                self.note_input_change();
            }
            self.cursor = self.input.chars().count();
        } else {
            self.history_draft = None;
        }
        self.history_index = None;
    }

    fn input_edited(&mut self) {
        self.note_input_change();
        self.clear_history_navigation();
        self.popup_dismissed = false;
        self.selected_index = 0;
    }

    fn current_input_is_registered_caller(&self) -> bool {
        rcode_protocol::classify_command_name(&self.input).is_some_and(|classification| {
            !classification.ambiguous
                && self
                    .registered_caller_spellings
                    .contains(&classification.decoded_name)
        })
    }

    fn take_input_refresh_pending(&mut self) -> bool {
        std::mem::take(&mut self.input_refresh_pending)
    }

    fn note_input_change(&mut self) {
        let input_is_caller = self.current_input_is_registered_caller();
        self.input_refresh_pending |= self.input_is_caller || input_is_caller;
        self.input_is_caller = input_is_caller;
        self.input_revision = self.input_revision.wrapping_add(1);
    }

    fn handle_mouse_scroll(&mut self, scroll_up: bool) -> bool {
        if !self.mouse_scroll_enabled {
            return false;
        }
        self.navigate(if scroll_up {
            ScrollMotion::LineUp
        } else {
            ScrollMotion::LineDown
        })
    }

    fn handle_mouse_down(&mut self, mouse: MouseEvent) -> bool {
        let other_input = self
            .private_feedback
            .as_ref()
            .is_some_and(|feedback| feedback.policy.is_other_input());
        if other_input {
            self.private_feedback = None;
            self.tool_overlay = None;
            return true;
        }
        let Some(feedback) = self.private_feedback.as_mut() else {
            return false;
        };
        feedback.policy.route(Event::Mouse(mouse));
        true
    }

    fn handle_paste(&mut self, text: String) -> bool {
        let other_input = self
            .private_feedback
            .as_ref()
            .is_some_and(|feedback| feedback.policy.is_other_input());
        if other_input {
            self.private_feedback = None;
            self.tool_overlay = None;
            let _ = self.insert_paste(&text);
            return true;
        }
        let Some(feedback) = self.private_feedback.as_mut() else {
            return self.insert_paste(&text);
        };
        feedback.policy.route(Event::Paste(text));
        true
    }


    fn completion_popup(&self) -> Option<CompletionPopup> {
        if let Some(index) = self.history_index {
            return Some(CompletionPopup {
                candidates: Vec::new(),
                candidate_syntax: Vec::new(),
                hint: self.history_hint(index),
                hint_syntax: None,
                replace_range: None,
            });
        }

        let cursor = self.byte_index(self.cursor);
        let input_sources = self.command_inputs.completion_sources(&self.input);
        let raw_syntax = self
            .command_inputs
            .raw_syntax_sources(&self.input)
            .collect::<Vec<_>>();
        let (result, syntax) =
            rcode_protocol::complete_input_with_syntax_spans(
                &self.input,
                cursor,
                &self.completion_specs,
                &self.completion_context,
                &input_sources,
                &raw_syntax,
                self.model_catalog.as_ref(),
            )?;
        let (hint, hint_syntax) = if result.hint == "Command completion" {
            (self.completion_navigation_hint(), None)
        } else {
            let hint = result.hint;
            let hint_syntax =
                (syntax.hint.text == hint && !syntax.hint.spans.is_empty())
                    .then_some(syntax.hint);
            (hint, hint_syntax)
        };
        let mut candidate_syntax = syntax.candidate_labels;
        candidate_syntax.truncate(result.candidates.len());
        candidate_syntax.resize(result.candidates.len(), None);
        Some(CompletionPopup {
            candidates: result.candidates,
            candidate_syntax,
            hint,
            hint_syntax,
            replace_range: result.replace_range,
        })
    }


    fn popup_is_open(&self) -> bool {
        !self.popup_dismissed && self.completion_popup().is_some()
    }

    fn complete_selected(&mut self) -> bool {
        if self.popup_dismissed {
            return false;
        }
        let Some(popup) = self.completion_popup() else {
            return false;
        };
        let Some((start, end)) = popup.replace_range else {
            return false;
        };
        if self.input.get(start..end).is_none() || popup.candidates.is_empty() {
            return false;
        }
        let index = self.selected_index.min(popup.candidates.len() - 1);
        let candidate = &popup.candidates[index];
        let Some((cursor_byte, input_changed)) =
            apply_completion_insertion(&mut self.input, start, end, candidate)
        else {
            return false;
        };
        self.cursor = self.input[..cursor_byte].chars().count();
        self.clear_history_navigation();
        self.popup_dismissed = false;
        self.selected_index = 0;
        if input_changed {
            self.note_input_change();
        }
        true
    }

    fn handle_key(&mut self, key: &KeyEvent) -> ModelKeyOutcome {
        if key.kind == KeyEventKind::Release || is_standalone_modifier(key) {
            return ModelKeyOutcome::Ignored;
        }
        if key.kind == KeyEventKind::Repeat && !self.is_navigation_repeat(key) {
            return ModelKeyOutcome::NoRedraw;
        }
        if self.private_feedback.is_some() {
            self.handle_overlay_key(key)
        } else {
            self.handle_key_without_overlay(key)
        }
    }

    fn resolved_actions(&self, key: &KeyEvent) -> Vec<KeyAction> {
        let matched = self.bindings.matching_actions(key);
        let mut tier_start = 0;
        while tier_start < matched.len() {
            let priority = matched[tier_start].priority();
            let mut tier_end = tier_start;
            while tier_end < matched.len() && matched[tier_end].priority() == priority {
                tier_end += 1;
            }
            let mut resolved = Vec::with_capacity(tier_end - tier_start);
            for action in &matched[tier_start..tier_end] {
                if *action != KeyAction::ClearInput || !self.input.is_empty() {
                    resolved.push(*action);
                }
            }
            if !resolved.is_empty() {
                return resolved;
            }
            tier_start = tier_end;
        }
        Vec::new()
    }

    fn is_navigation_repeat(&self, key: &KeyEvent) -> bool {
        if self
            .private_feedback
            .as_ref()
            .is_some_and(|feedback| feedback.policy.closes_on_key(key))
        {
            return false;
        }
        let actions = self.resolved_actions(key);
        if actions.is_empty() {
            overlay_motion_for_key(key).is_some()
        } else {
            actions.iter().all(|action| {
                matches!(action, KeyAction::ScrollUp | KeyAction::ScrollDown)
            })
        }
    }

    fn handle_overlay_key(&mut self, key: &KeyEvent) -> ModelKeyOutcome {
        if self.tool_overlay.is_some()
            && self.subagent_inspection.is_none()
            && key.kind == KeyEventKind::Press
        {
            if self
                .private_feedback
                .as_ref()
                .is_some_and(|feedback| feedback.policy.closes_on_key(key))
            {
                self.private_feedback = None;
                self.tool_overlay = None;
                return ModelKeyOutcome::Consumed;
            }
            let backwards = match key.code {
                KeyCode::BackTab => Some(true),
                KeyCode::Tab => Some(key.modifiers.contains(KeyModifiers::SHIFT)),
                _ => None,
            };
            if let Some(backwards) = backwards {
                return if self.cycle_tool_overlay_selection(backwards) {
                    ModelKeyOutcome::Consumed
                } else {
                    ModelKeyOutcome::NoRedraw
                };
            }
            if key.modifiers == KeyModifiers::NONE {
                match key.code {
                    KeyCode::Enter => {
                        if let Some(execution_id) = self.selected_tool_execution_id() {
                            return ModelKeyOutcome::Input(InputEvent::ToolDetail {
                                execution_id,
                            });
                        }
                        if let Some(child_agent_id) = self.selected_tool_reference() {
                            return ModelKeyOutcome::Input(InputEvent::ToolFollowChild {
                                child_agent_id,
                            });
                        }
                        if self.toggle_tool_overlay_expanded(None) {
                            return ModelKeyOutcome::Consumed;
                        }
                        return ModelKeyOutcome::NoRedraw;
                    }
                    KeyCode::Char(' ') => {
                        return if self.toggle_tool_overlay_expanded(None) {
                            ModelKeyOutcome::Consumed
                        } else {
                            ModelKeyOutcome::NoRedraw
                        };
                    }
                    KeyCode::Left => {
                        return if self.toggle_tool_overlay_expanded(Some(false)) {
                            ModelKeyOutcome::Consumed
                        } else {
                            ModelKeyOutcome::NoRedraw
                        };
                    }
                    KeyCode::Right => {
                        return if self.toggle_tool_overlay_expanded(Some(true)) {
                            ModelKeyOutcome::Consumed
                        } else {
                            ModelKeyOutcome::NoRedraw
                        };
                    }
                    _ => {}
                }
            }
        }
        if self.subagent_inspection.is_some() && key.kind == KeyEventKind::Press {
            if self
                .private_feedback
                .as_ref()
                .is_some_and(|feedback| feedback.policy.closes_on_key(key))
            {
                return ModelKeyOutcome::Input(InputEvent::SubagentClose);
            }
            let backwards = match key.code {
                KeyCode::BackTab => Some(true),
                KeyCode::Tab => Some(key.modifiers.contains(KeyModifiers::SHIFT)),
                _ => None,
            };
            if let Some(backwards) = backwards {
                return ModelKeyOutcome::Input(InputEvent::SubagentCycle { backwards });
            }
        }
        if key.kind == KeyEventKind::Press
            && self
                .private_feedback
                .as_ref()
                .is_some_and(|feedback| feedback.policy.closes_on_key(key))
        {
            self.private_feedback = None;
            self.tool_overlay = None;
            return ModelKeyOutcome::Consumed;
        }
        if self.subagent_inspection.is_some() {
            if let Some(motion) = overlay_motion_for_key(key) {
                return if self.navigate(motion) {
                    ModelKeyOutcome::Consumed
                } else {
                    ModelKeyOutcome::NoRedraw
                };
            }
        }

        let actions = self.resolved_actions(key);
        let only_navigation = !actions.is_empty()
            && actions.iter().all(|action| {
                matches!(action, KeyAction::ScrollUp | KeyAction::ScrollDown)
            });
        if only_navigation {
            let motion = match actions[0] {
                KeyAction::ScrollUp => ScrollMotion::PageUp,
                KeyAction::ScrollDown => ScrollMotion::PageDown,
                _ => unreachable!("resolved navigation action"),
            };
            return if self.navigate(motion) {
                ModelKeyOutcome::Consumed
            } else {
                ModelKeyOutcome::NoRedraw
            };
        }
        if actions.is_empty() {
            if let Some(motion) = overlay_motion_for_key(key) {
                return if self.navigate(motion) {
                    ModelKeyOutcome::Consumed
                } else {
                    ModelKeyOutcome::NoRedraw
                };
            }
        }

        let other_input = self
            .private_feedback
            .as_ref()
            .is_some_and(|feedback| feedback.policy.is_other_input());
        if other_input {
            self.private_feedback = None;
            self.tool_overlay = None;
            return self.handle_key_without_overlay(key);
        }

        let quit = actions.contains(&KeyAction::Quit);
        let motion = actions.iter().find_map(|action| match action {
            KeyAction::ScrollUp => Some(ScrollMotion::PageUp),
            KeyAction::ScrollDown => Some(ScrollMotion::PageDown),
            _ => None,
        });
        if let Some(motion) = motion {
            let _ = self.navigate(motion);
        }
        if let Some(feedback) = self.private_feedback.as_mut() {
            feedback.policy.route(Event::Key(key.clone()));
        }
        if quit {
            ModelKeyOutcome::Input(InputEvent::Quit)
        } else {
            ModelKeyOutcome::Consumed
        }
    }

    fn handle_key_without_overlay(&mut self, key: &KeyEvent) -> ModelKeyOutcome {
        // CLI-API-02: configured actions take precedence over built-in key handling.
        let matched = self.bindings.matching_actions(key);
        let mut tier_start = 0;
        let mut pop_injection_hint = None;
        while tier_start < matched.len() {
            let priority = matched[tier_start].priority();
            let mut tier_end = tier_start;
            let mut succeeded = false;
            let mut scroll_action_succeeded = false;
            let mut scroll_action_changed = false;
            let mut input_event = None;
            while tier_end < matched.len() && matched[tier_end].priority() == priority {
                let (action_succeeded, action_event) = match matched[tier_end] {
                    KeyAction::ClearInput => {
                        if self.input.is_empty() {
                            (false, None)
                        } else {
                            let _ = self.take_input();
                            (true, None)
                        }
                    }
                    KeyAction::CancelTurn => (true, Some(InputEvent::Interrupt)),
                    KeyAction::Quit => (true, Some(InputEvent::Quit)),
                    KeyAction::NextSession => (true, Some(InputEvent::NextSession)),
                    KeyAction::ScrollUp => {
                        scroll_action_succeeded = true;
                        scroll_action_changed |= self.navigate(ScrollMotion::PageUp);
                        (true, None)
                    }
                    KeyAction::ScrollDown => {
                        scroll_action_succeeded = true;
                        scroll_action_changed |= self.navigate(ScrollMotion::PageDown);
                        (true, None)
                    }
                    KeyAction::Newline => {
                        self.insert_char('\n');
                        (true, None)
                    }
                    KeyAction::PopInjection => {
                        if self.input.is_empty() {
                            (
                                true,
                                Some(InputEvent::PopInjection(self.focused_injection_target())),
                            )
                        } else {
                            pop_injection_hint =
                                Some("Clear the input before restoring a pending message.");
                            (true, None)
                        }
                    }
                    KeyAction::Submit => {
                        if self.preserve_bare_subagent_completion_input() {
                            (true, None)
                        } else {
                            let line = self.take_input();
                            let event = if self.focused_session_busy()
                                && crate::surface::submitted_line_is_ordinary(&line)
                            {
                                InputEvent::InjectLine {
                                    target: self.focused_injection_target(),
                                    content: line,
                                }
                            } else {
                                InputEvent::Line(line)
                            };
                            (true, Some(event))
                        }
                    }
                };
                succeeded |= action_succeeded;
                if input_event.is_none() {
                    input_event = action_event;
                }
                tier_end += 1;
            }
            if succeeded {
                self.private_feedback = None;
                self.tool_overlay = None;
                if let Some(hint) = pop_injection_hint {
                    self.set_private_feedback(hint);
                    return ModelKeyOutcome::Consumed;
                }
                if let Some(event) = input_event {
                    return ModelKeyOutcome::Input(event);
                }
                if scroll_action_succeeded && !scroll_action_changed {
                    return ModelKeyOutcome::NoRedraw;
                }
                return ModelKeyOutcome::Consumed;
            }
            tier_start = tier_end;
        }

        self.private_feedback = None;
        if key.modifiers == KeyModifiers::NONE {
            match key.code {
                KeyCode::Esc => {
                    if self.history_index.is_some() {
                        self.reset_history_navigation();
                        self.popup_dismissed = true;
                        self.selected_index = 0;
                        return ModelKeyOutcome::Consumed;
                    }
                    if self.popup_is_open() {
                        self.popup_dismissed = true;
                        self.selected_index = 0;
                        return ModelKeyOutcome::Consumed;
                    }
                }
                KeyCode::Tab => {
                    return if self.complete_selected() {
                        ModelKeyOutcome::Consumed
                    } else {
                        ModelKeyOutcome::Ignored
                    };
                }
                KeyCode::Up | KeyCode::Down => {
                    let candidates = if !self.popup_dismissed && self.history_index.is_none() {
                        self.completion_popup()
                            .map_or(0, |popup| popup.candidates.len())
                    } else {
                        0
                    };
                    if candidates > 0 {
                        self.selected_index %= candidates;
                        if key.code == KeyCode::Up {
                            self.selected_index = if self.selected_index == 0 {
                                candidates - 1
                            } else {
                                self.selected_index - 1
                            };
                        } else {
                            self.selected_index = (self.selected_index + 1) % candidates;
                        }
                        return ModelKeyOutcome::Consumed;
                    }
                    // CLI-API-06: vertical movement stays within a draft before history navigation.
                    if self.history_index.is_none()
                        && self.move_cursor_vertically(key.code == KeyCode::Down)
                    {
                        return ModelKeyOutcome::Consumed;
                    }
                    let changed = if key.code == KeyCode::Up {
                        self.history_up()
                    } else {
                        self.history_down()
                    };
                    return if changed {
                        ModelKeyOutcome::Consumed
                    } else {
                        ModelKeyOutcome::Ignored
                    };
                }
                _ => {}
            }
        }

        if self.edit(key) {
            ModelKeyOutcome::Consumed
        } else {
            ModelKeyOutcome::Ignored
        }
    }

    fn move_cursor_vertically(&mut self, down: bool) -> bool {
        let width = if self.viewport_width > 0 {
            self.viewport_width
        } else {
            usize::MAX
        };
        let rows = self.layout_input(width);
        let Some(current_row_index) = rows.iter().rposition(|row| {
            self.cursor >= row.char_start && self.cursor <= row.char_end
        }) else {
            return false;
        };
        let target_row_index = if down {
            current_row_index.checked_add(1).filter(|&index| index < rows.len())
        } else {
            current_row_index.checked_sub(1)
        };
        let Some(target_row_index) = target_row_index else {
            return false;
        };

        let current_row = &rows[current_row_index];
        let target_row = &rows[target_row_index];
        let current_indent = if current_row_index == 0 {
            self.input_prefix_width()
        } else {
            current_row.indent_width
        };
        let target_indent = if target_row_index == 0 {
            self.input_prefix_width()
        } else {
            target_row.indent_width
        };
        let current_char_column = self
            .cursor
            .saturating_sub(current_row.char_start)
            .min(current_row.text.chars().count());
        let current_display_column = current_row
            .text
            .chars()
            .take(current_char_column)
            .map(char_display_width)
            .sum::<usize>();
        let target_display_column = current_indent
            .saturating_add(current_display_column)
            .saturating_sub(target_indent)
            .min(target_row.display_width);

        let mut target_char_column = 0;
        let mut target_width: usize = 0;
        for ch in target_row.text.chars() {
            let next_width = target_width.saturating_add(char_display_width(ch));
            if next_width > target_display_column {
                break;
            }
            target_width = next_width;
            target_char_column += 1;
        }
        self.cursor = target_row.char_start + target_char_column;
        true
    }

    fn navigate(&mut self, motion: ScrollMotion) -> bool {
        if let Some(inspection) = self.subagent_inspection.as_mut() {
            inspection.navigate(motion)
                || self
                    .private_feedback
                    .as_mut()
                    .is_some_and(|feedback| feedback.navigate(motion))
        } else if let Some(feedback) = self.private_feedback.as_mut() {
            feedback.navigate(motion)
        } else {
            self.scroll_transcript(motion)
        }
    }

    fn take_input(&mut self) -> String {
        self.cursor = 0;
        self.clear_history_navigation();
        self.popup_dismissed = false;
        self.selected_index = 0;
        let input = std::mem::take(&mut self.input);
        if !input.is_empty() {
            self.note_input_change();
        }
        input
    }

    fn transcript_overlay_clear(&self) -> bool {
        self.private_feedback.is_none()
            && self.subagent_inspection.is_none()
            && self.tool_overlay.is_none()
    }

    fn route_is_focused(&self, session_id: Option<&SessionId>) -> bool {
        session_id.is_none()
            || session_id.map(|session_id| session_id.0.as_str())
                == self.focused_session_id.as_deref()
    }

    fn echo_submitted(&mut self, line: &str) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return;
        }
        let is_command = rcode_protocol::classify_command_name(trimmed).is_some();
        push_user_transcript(
            &mut self.lines,
            &mut self.streams,
            is_command.then_some(&self.prompt_text),
            trimmed,
            self.highlight,
        );
        finish_transcript_block(&mut self.lines, &mut self.streams, self.highlight);
        self.reading = transcript_reading::TranscriptReading::FollowTail;
        self.filter_anchor = None;
        self.projection.clear_deferred_anchor();
        self.projection.invalidate();
    }

    fn restore_injection_draft(&mut self, content: String) -> bool {
        if !self.input.is_empty() && self.input != content {
            return false;
        }
        let cursor_was = self.cursor;
        let input_changed = self.input != content;
        let history_navigation =
            self.history_index.is_some() || self.popup_dismissed || self.selected_index != 0;
        self.input = content;
        self.cursor = self.input.chars().count();
        self.clear_history_navigation();
        self.popup_dismissed = false;
        self.selected_index = 0;
        if input_changed {
            self.note_input_change();
        }
        input_changed || cursor_was != self.cursor || history_navigation
    }

    fn committed_injection(&mut self, session_id: &SessionId, content: &str) -> bool {
        let trimmed = content.trim();
        if trimmed.is_empty() {
            return false;
        }
        if self.focused_session_id.as_deref() == Some(session_id.0.as_str()) {
            push_user_transcript(
                &mut self.lines,
                &mut self.streams,
                None,
                trimmed,
                self.highlight,
            );
            finish_transcript_block(&mut self.lines, &mut self.streams, self.highlight);
            self.projection.invalidate();
        } else {
            let transcript = self
                .session_transcripts
                .entry(session_id.0.clone())
                .or_default();
            push_user_transcript(
                &mut transcript.lines,
                &mut transcript.streams,
                None,
                trimmed,
                self.highlight,
            );
            finish_transcript_block(
                &mut transcript.lines,
                &mut transcript.streams,
                self.highlight,
            );
        }
        true
    }


    fn set_private_feedback(&mut self, text: &str) {
        self.set_presentation_feedback(styled_plain_text(text, Style::default()));
    }

    fn set_presentation_feedback(&mut self, output: StyledText) {
        self.set_presentation_feedback_with_quote_blocks(output, false);
    }

    fn set_presentation_feedback_with_quote_blocks(
        &mut self,
        output: StyledText,
        quote_blocks: bool,
    ) {
        self.show_overlay(output, OverlayPolicy::other_input());
        if let Some(feedback) = self.private_feedback.as_mut() {
            feedback.quote_blocks = quote_blocks;
        }
    }

    fn show_overlay(&mut self, output: StyledText, policy: OverlayPolicy) {
        self.subagent_inspection = None;
        self.tool_overlay = None;
        self.private_feedback = Some(PrivateFeedback::new(output, policy));
    }

    fn show_overlay_notice(
        &mut self,
        kind: crate::surface::PrivateNoticeKind,
        text: &str,
    ) {
        if self.private_feedback.is_none() {
            self.show_overlay(StyledText::default(), OverlayPolicy::other_input());
        }
        let feedback = self
            .private_feedback
            .as_mut()
            .expect("private notice creates a result view");
        feedback.push_notice(kind, text);
    }

    fn set_tool_overlay_feedback(&mut self, overlay: ToolOverlay) -> bool {
        let output = render_tool_overlay(&overlay);
        let header = tool_overlay_header(&overlay);
        self.subagent_inspection = None;
        self.tool_overlay = Some(overlay);
        let policy = OverlayPolicy::new(
            Some(OverlayDismiss::default()),
            Some(Box::new(|_| {})),
        );
        let mut feedback = PrivateFeedback::new(output, policy);
        feedback.header = header;
        self.private_feedback = Some(feedback);
        true
    }

    fn show_tool_list(&mut self, rows: &[ToolPresentation]) -> bool {
        self.set_tool_overlay_feedback(ToolOverlay::List {
            rows: rows.to_vec(),
            selected: 0,
        })
    }

    fn show_tool_detail(&mut self, detail: &ToolPresentationDetail) -> bool {
        let content = crate::display::tool_detail_reveals_content(&detail.presentation)
            .then(|| detail.presentation.content.clone())
            .flatten();
        let mut presentation = detail.presentation.clone();
        presentation.content = None;
        self.set_tool_overlay_feedback(ToolOverlay::Detail {
            presentation,
            content,
            expanded: true,
            selected_reference: 0,
        })
    }

    fn refresh_tool_overlay_feedback(&mut self) -> bool {
        let Some(overlay) = self.tool_overlay.as_ref() else {
            return false;
        };
        let output = render_tool_overlay(overlay);
        let header = tool_overlay_header(overlay);
        let Some(feedback) = self.private_feedback.as_mut() else {
            return false;
        };
        if feedback.pending_anchor.is_none() {
            feedback.pending_anchor = feedback.current_anchor();
        }
        feedback.header = header;
        feedback.output = output;
        feedback.layout_dirty = true;
        true
    }

    fn cycle_tool_overlay_selection(&mut self, backwards: bool) -> bool {
        let changed = match self.tool_overlay.as_mut() {
            Some(ToolOverlay::List { rows, selected }) => {
                if rows.len() <= 1 {
                    false
                } else if backwards {
                    *selected = (*selected + rows.len() - 1) % rows.len();
                    true
                } else {
                    *selected = (*selected + 1) % rows.len();
                    true
                }
            }
            Some(ToolOverlay::Detail {
                presentation,
                selected_reference,
                ..
            }) => {
                let len = presentation.references.len();
                if len <= 1 {
                    false
                } else if backwards {
                    *selected_reference = (*selected_reference + len - 1) % len;
                    true
                } else {
                    *selected_reference = (*selected_reference + 1) % len;
                    true
                }
            }
            None => false,
        };
        if changed {
            self.refresh_tool_overlay_feedback();
        }
        changed
    }

    fn toggle_tool_overlay_expanded(&mut self, expanded: Option<bool>) -> bool {
        let changed = match self.tool_overlay.as_mut() {
            Some(ToolOverlay::Detail {
                expanded: current, ..
            }) => {
                let next = expanded.unwrap_or(!*current);
                if next == *current {
                    false
                } else {
                    *current = next;
                    true
                }
            }
            _ => false,
        };
        if changed {
            self.refresh_tool_overlay_feedback();
        }
        changed
    }

    fn selected_tool_execution_id(&self) -> Option<String> {
        let Some(ToolOverlay::List { rows, selected }) = self.tool_overlay.as_ref() else {
            return None;
        };
        rows.get(*selected)
            .map(|row| row.execution_id.clone())
    }

    fn selected_tool_reference(&self) -> Option<AgentId> {
        let Some(ToolOverlay::Detail {
            presentation,
            selected_reference,
            ..
        }) = self.tool_overlay.as_ref()
        else {
            return None;
        };
        tool_overlay_references(presentation)
            .get(*selected_reference)
            .cloned()
    }

    fn tool_overlay_hint_text(&self) -> Option<String> {
        self.tool_overlay.as_ref().map(tool_overlay_hint)
    }

    fn push_presentation_message(
        &mut self,
        session_id: Option<&SessionId>,
        formatted: Arc<StyledText>,
    ) {
        if formatted.text.is_empty() {
            return;
        }
        if session_id.is_none()
            || session_id.map(|id| id.0.as_str()) == self.focused_session_id.as_deref()
        {
            self.finish_stream();
            append_formatted_message(
                &mut self.lines,
                &mut self.streams,
                formatted,
                self.highlight,
            );
            self.projection.invalidate();
        } else if let Some(session_id) = session_id {
            let transcript = self
                .session_transcripts
                .entry(session_id.0.clone())
                .or_default();
            transcript.stream_open = false;
            append_formatted_message(
                &mut transcript.lines,
                &mut transcript.streams,
                formatted,
                self.highlight,
            );
        }
    }

    fn insert_char(&mut self, character: char) {
        let byte = self.byte_index(self.cursor);
        self.input.insert(byte, character);
        self.cursor += 1;
        self.input_edited();
    }

    fn insert_paste(&mut self, text: &str) -> bool {
        if text.is_empty() {
            return false;
        }
        let byte = self.byte_index(self.cursor);
        self.input.insert_str(byte, text);
        self.cursor += text.chars().count();
        self.input_edited();
        true
    }

    fn edit(&mut self, key: &KeyEvent) -> bool {
        match key.code {
            KeyCode::Char(character)
                if !key.modifiers.contains(KeyModifiers::CONTROL)
                    && !key.modifiers.contains(KeyModifiers::ALT) =>
            {
                self.insert_char(character);
                true
            }
            KeyCode::Backspace if self.cursor > 0 => {
                let byte = self.byte_index(self.cursor - 1);
                self.input.remove(byte);
                self.cursor -= 1;
                self.input_edited();
                true
            }
            KeyCode::Delete if self.cursor < self.input.chars().count() => {
                let byte = self.byte_index(self.cursor);
                self.input.remove(byte);
                self.input_edited();
                true
            }
            KeyCode::Left if self.cursor > 0 => {
                self.cursor -= 1;
                true
            }
            KeyCode::Right if self.cursor < self.input.chars().count() => {
                self.cursor += 1;
                true
            }
            KeyCode::Home => {
                let (_, line_start, _) = self.cursor_line_bounds();
                self.cursor = line_start;
                true
            }
            KeyCode::End => {
                let (_, _, line_end) = self.cursor_line_bounds();
                self.cursor = line_end;
                true
            }
            _ => false,
        }
    }

    fn byte_index(&self, char_index: usize) -> usize {
        self.input
            .char_indices()
            .nth(char_index)
            .map_or(self.input.len(), |(byte, _)| byte)
    }

    fn cursor_line_bounds(&self) -> (usize, usize, usize) {
        let mut line_index = 0;
        let mut line_start = 0;
        let mut char_count = 0;
        for (index, character) in self.input.chars().enumerate() {
            char_count = index + 1;
            if character == '\n' {
                if index < self.cursor {
                    line_index += 1;
                    line_start = index + 1;
                } else {
                    return (line_index, line_start, index);
                }
            }
        }
        (line_index, line_start, char_count)
    }

    fn render(&mut self, frame: &mut Frame) {
        #[cfg(test)]
        {
            self.render_count += 1;
        }
        let area = frame.area();
        self.tool_spinner_visible = false;
        let content_width = usize::from(transcript_reading::horizontal_content_area(area).width);
        self.viewport_width = content_width;
        if area.width == 0 || area.height == 0 {
            if let Some(approval) = self.approval.as_mut() {
                approval.reviewed = false;
            }
            self.tool_spinner_frame = 0;
            return;
        }
        if let Some(approval) = self.approval.as_mut() {
            let width = usize::from(area.width);
            let footer_text = approval_footer(approval);
            let footer_lines = wrapped_approval_lines(&footer_text, width);
            let max_footer = usize::from(area.height.saturating_sub(1).max(1));
            let footer_height = footer_lines.len().min(max_footer);
            let detail_height = area.height.saturating_sub(footer_height as u16);
            let detail_lines = wrapped_approval_lines(
                &crate::approval::describe(&approval.request),
                width,
            );
            let detail_rows = detail_lines.len();
            let viewport = usize::from(detail_height);
            let max_scroll = detail_rows
                .saturating_sub(viewport)
                .min(u16::MAX as usize) as u16;
            let layout = (area.width, area.height);
            if approval.layout != Some(layout) {
                approval.layout = Some(layout);
                approval.reviewed = false;
                approval.scroll = 0;
            }
            approval.scroll = approval.scroll.min(max_scroll);
            approval.detail_viewport = detail_height;
            approval.max_scroll = max_scroll;
            if viewport > 0 && (detail_rows <= viewport || approval.scroll >= max_scroll) {
                approval.reviewed = true;
            }
            let parts = Layout::vertical([
                Constraint::Min(0),
                Constraint::Length(footer_height as u16),
            ])
            .split(area);
            let detail_lines = detail_lines
                .iter()
                .map(|line| Line::raw(line.as_str()))
                .collect::<Vec<_>>();
            frame.render_widget(
                Paragraph::new(detail_lines).scroll((approval.scroll, 0)),
                parts[0],
            );
            let footer_lines = footer_lines
                .iter()
                .map(|line| Line::raw(line.as_str()))
                .collect::<Vec<_>>();
            frame.render_widget(Paragraph::new(footer_lines), parts[1]);
            return;
        }

        let input_rows = self.layout_input(content_width);
        let desired_input_height = input_rows.len().clamp(1, MAX_INPUT_LINES) as u16;
        let input_height = if area.height >= 5 {
            desired_input_height
                .min(area.height.saturating_sub(4))
                .max(1)
        } else {
            1
        };
        let mut body_height = if area.height >= 5 {
            area.height
                .saturating_sub(input_height)
                .saturating_sub(3)
        } else {
            area.height.saturating_sub(2)
        };
        let mut unallocated_height = area
            .height
            .saturating_sub(body_height)
            .saturating_sub(input_height);
        let status_height = if unallocated_height > 0 { 1 } else { 0 };
        unallocated_height = unallocated_height.saturating_sub(status_height);
        let show_top = !self.top_status_bar.is_empty() && unallocated_height >= 2;
        let header_height = if show_top { 1 } else { 0 };
        let divider_height = if show_top { 1 } else { 0 };
        if show_top {
            unallocated_height = unallocated_height.saturating_sub(2);
        }
        body_height = body_height.saturating_add(unallocated_height);
        let bottom_divider_height = if area.height >= 5 && body_height > 1 {
            1
        } else {
            0
        };
        body_height = body_height.saturating_sub(bottom_divider_height);

        let chunks = Layout::vertical([
            Constraint::Length(header_height),
            Constraint::Length(divider_height),
            Constraint::Length(body_height),
            Constraint::Length(bottom_divider_height),
            Constraint::Length(status_height),
            Constraint::Length(input_height),
        ])
        .split(area);
        let header_area = chunks[0];
        let divider_area = chunks[1];
        let body_area = chunks[2];
        let bottom_divider_area = chunks[3];
        let status_area = chunks[4];
        let input_area = chunks[5];
        let pending_desired = if self.injection_view_matches_focus()
            && !self.pending_injection_users.is_empty()
        {
            1 + self.pending_injection_users.len().min(3)
        } else {
            0
        };
        let pending_height = pending_desired.min(usize::from(body_height).saturating_sub(1));
        let transcript_height = usize::from(body_height).saturating_sub(pending_height);
        let transcript_area = ratatui::layout::Rect::new(
            body_area.x,
            body_area.y,
            body_area.width,
            transcript_height as u16,
        );
        let pending_area = ratatui::layout::Rect::new(
            body_area.x,
            body_area.y.saturating_add(transcript_height as u16),
            body_area.width,
            pending_height as u16,
        );
        self.render_status_items(frame, header_area, &self.rendered_top_status);
        self.render_divider(frame, divider_area);
        self.render_input(frame, input_area, &input_rows);
        drop(input_rows);
        if self.private_feedback.is_some() {
            self.render_private_feedback(frame, transcript_area);
        } else {
            self.render_transcript(frame, transcript_area);
            self.render_popup(frame, transcript_area);
        }
        if pending_height > 0 {
            self.render_pending_injections(frame, pending_area, pending_height);
        }
        self.render_divider(frame, bottom_divider_area);
        self.render_status_items(frame, status_area, &self.rendered_status);
        if !self.tool_spinner_visible {
            self.tool_spinner_frame = 0;
        }
    }

    /// Wrapping and scrolling use the visible projection; retained thinking shares the bound.
    #[cfg(test)]
    fn transcript_visual_lines(&self, width: usize) -> Vec<Line<'_>> {
        self.transcript_visual_lines_limited(width, None).1
    }

    fn transcript_visual_projection(
        &self,
        layout: impl Into<transcript_reading::TranscriptLayout>,
        limit: Option<usize>,
        target: Option<transcript_reading::TranscriptAnchor>,
        window_start: Option<usize>,
    ) -> (
        usize,
        usize,
        Vec<ProjectedVisualRow>,
        Option<usize>,
        Option<usize>,
    ) {
        let layout = layout.into();
        if layout.frame_width == 0 {
            return (0, 0, Vec::new(), None, None);
        }
        let transcript_reading::TranscriptLayout {
            content_width,
            frame_width,
        } = layout;
        let mut visual_lines = VisualBuffer::for_projection(limit, target, window_start);
        let mut hinted_turns: HashSet<&str> = HashSet::new();
        let mut block_prompts: HashMap<u64, Option<&StyledText>> = HashMap::new();
        let mut block_emitted: HashMap<u64, usize> = HashMap::new();
        let mut last_is_layout = false;
        let mut active_notification_group = None;
        let mut active_notification_block = None;
        let mut active_user: Option<(u64, usize)> = None;
        let mut pending_tool_footer: Option<(u64, usize)> = None;
        let mut has_visible_content = false;
        let tool_footers = self
            .streams
            .tool_executions
            .values()
            .filter_map(|state| {
                state
                    .footer
                    .as_ref()
                    .map(|footer| (state.block, footer))
            })
            .collect::<HashMap<u64, &StyledText>>();
        let tool_blocks = self
            .streams
            .tool_executions
            .values()
            .map(|state| (state.block, state))
            .collect::<HashMap<u64, &ToolExecutionState>>();
        let ordered = self.streams.display_order.get_or_init(|| {
            if self.lines.windows(2).all(|pair| pair[0].display_order <= pair[1].display_order) {
                Vec::new()
            } else {
                let mut indices = (0..self.lines.len()).collect::<Vec<_>>();
                indices.sort_unstable_by_key(|&index| (self.lines[index].display_order, index));
                indices
            }
        });
        for index in 0..self.lines.len() {
            let line = &self.lines[ordered.get(index).copied().unwrap_or(index)];
            if active_user.is_some_and(|(active_block, _)| line.block != Some(active_block)) {
                close_user_visual_block(&mut visual_lines, &mut active_user, &mut last_is_layout);
            }
            if let Some((tool_block, source_line)) = pending_tool_footer {
                if line.block != Some(tool_block) {
                    if let Some(footer) = tool_footers.get(&tool_block) {
                        emit_footer(
                            &mut visual_lines,
                            footer,
                            tool_block,
                            source_line,
                            content_width,
                            &mut last_is_layout,
                        );
                    }
                    pending_tool_footer = None;
                }
            }
            if line.notification_kind.is_some_and(|kind| {
                notification_is_hidden(&self.hidden_notifications, kind)
            }) {
                continue;
            }
            if line.block.is_none() {
                if active_notification_group.is_none() {
                    visual_lines.emit_layout_blank(&mut last_is_layout);
                }
                continue;
            }
            let block = line.block.expect("block line");
            let turn_key = line.turn.as_deref().map(|turn| turn.0.as_str());
            if line.kind == LineKind::Thinking && !self.show_thinking {
                let Some(turn) = turn_key else {
                    continue;
                };
                if hinted_turns.insert(turn) {
                    if active_notification_group.take().is_some() {
                        visual_lines.emit_layout_blank(&mut last_is_layout);
                    }
                    active_notification_block = None;
                    has_visible_content = true;
                    for text in wrap_str_words(THINKING_HINT, content_width) {
                        visual_lines.push_source(block, line.source_line, || thinking_hint_line(text));
                    }
                    last_is_layout = false;
                    visual_lines.emit_layout_blank(&mut last_is_layout);
                }
                continue;
            }
            if line.hidden {
                continue;
            }
            let user = line.user;
            let category = notification_category(line);
            if let Some(category) = category {
                if active_notification_block != Some(block) {
                    if let Some(group_category) = active_notification_group {
                        if !notification_groups_together(
                            self.notification_grouping,
                            group_category,
                            category,
                        ) {
                            visual_lines.emit_layout_blank(&mut last_is_layout);
                            active_notification_group = Some(category);
                        }
                    } else {
                        if has_visible_content && !last_is_layout {
                            visual_lines.emit_layout_blank(&mut last_is_layout);
                        }
                        active_notification_group = Some(category);
                    }
                    active_notification_block = Some(block);
                }
            } else {
                if active_notification_group.take().is_some() {
                    visual_lines.emit_layout_blank(&mut last_is_layout);
                }
                active_notification_block = None;
            }
            has_visible_content = true;
            let emitted = block_emitted.entry(block).or_insert(0);
            if let Some(state) = tool_blocks.get(&block) {
                let key = ToolLayoutKey {
                    content_width,
                    frame_width,
                    highlight: self.highlight,
                    show_tool_output: self.show_tool_output,
                    show_thinking: self.show_thinking,
                    tool_result_mode: self.tool_result_mode,
                    result_max_lines: state
                        .presentation
                        .result_max_lines
                        .map(|value| value.get()),
                    settled: state.presentation.status != ToolPresentationStatus::Running,
                    rewritten: state.presentation.hook_rewritten,
                    epoch: state.layout_epoch,
                };
                let cached_rows = {
                    let layout = state.layout.borrow();
                    layout
                        .as_ref()
                        .and_then(|cache| (cache.key == key).then(|| cache.rows.clone()))
                };
                let rows = match cached_rows {
                    Some(rows) => rows,
                    None => {
                        let preview = if self.show_tool_output {
                            state.presentation.preview.as_ref().filter(|preview| {
                                self.show_thinking || preview.kind != ToolPreviewKind::Thinking
                            })
                        } else {
                            None
                        };
                        let result = if self.show_tool_output {
                            state.result.as_ref().map(|cache| &cache.rendered)
                        } else {
                            None
                        };
                        let fallback_header = line
                            .formatted
                            .is_none()
                            .then(|| tool_header_styled(&state.presentation, 0));
                        let header = line
                            .formatted
                            .as_deref()
                            .or(fallback_header.as_ref())
                            .expect("tool block has a header");
                        #[cfg(test)]
                        self.streams.tool_layout_render_count.set(
                            self.streams
                                .tool_layout_render_count
                                .get()
                                .saturating_add(1),
                        );
                        let rows = tool_render::render_tool_layout(
                            header,
                            preview,
                            tool_render::ToolRenderProjection {
                                result,
                                result_mode: self.tool_result_mode,
                                result_max_lines: state
                                    .presentation
                                    .result_max_lines
                                    .map(|value| value.get()),
                                settled: state.presentation.status
                                    != ToolPresentationStatus::Running,
                                rewritten: state.presentation.hook_rewritten,
                            },
                            layout,
                            self.highlight,
                        )
                        .into_iter()
                        .map(|row| CachedToolVisualRow {
                            line: row.line,
                            source_line: row.source_line,
                            visual_row: row.visual_row,
                            full_width: row.full_width,
                        })
                        .collect::<Vec<_>>();
                        *state.layout.borrow_mut() = Some(ToolLayoutCache {
                            key,
                            rows: rows.clone(),
                        });
                        rows
                    }
                };
                let mut last_source_line = 0;
                for CachedToolVisualRow {
                    line,
                    source_line,
                    visual_row,
                    full_width,
                } in rows
                {
                    last_source_line = source_line;
                    *emitted += 1;
                    let anchor = transcript_reading::TranscriptAnchor {
                        block,
                        source_line,
                        visual_row,
                    };
                    visual_lines.push(Some(anchor), full_width, || line);
                }
                last_is_layout = false;
                if tool_footers.contains_key(&block) {
                    pending_tool_footer = Some((block, last_source_line));
                }
                continue;
            }
            let prompt = *block_prompts
                .entry(block)
                .or_insert_with(|| line.prompt.as_deref());
            let mut answer_visible = false;
            let mut visible_text = false;
            if let Some(items) = &line.rows {
                for item in items {
                    match item {
                        markdown::Item::Line(row) => {
                            for spans in wrap_row_visual_lines(row, content_width, self.highlight) {
                                if spans.iter().any(|span| {
                                    span.content.chars().any(|ch| !ch.is_whitespace())
                                }) {
                                    visible_text = true;
                                    if line.answer {
                                        answer_visible = true;
                                    }
                                }
                                push_projected_transcript_row(
                                    &mut visual_lines,
                                    &mut active_user,
                                    &mut last_is_layout,
                                    block,
                                    line.source_line,
                                    user,
                                    || Line::from(spans),
                                );
                                *emitted += 1;
                            }
                        }
                        markdown::Item::Table(table) => {
                            let prefix_width = prompt.map_or(0, StyledText::display_width);
                            let prefix_fits = prompt.is_some()
                                && content_width.saturating_sub(prefix_width) >= 2;
                            let table_width = if prefix_fits {
                                content_width - prefix_width
                            } else {
                                content_width
                            };
                            if *emitted == 0 && prompt.is_some() && !prefix_fits {
                                let prompt = prompt.expect("table prompt exists");
                                for text in wrap_str_words(&prompt.text, content_width) {
                                    if !text.trim().is_empty() {
                                        visible_text = true;
                                    }
                                    push_projected_transcript_row(
                                        &mut visual_lines,
                                        &mut active_user,
                                        &mut last_is_layout,
                                        block,
                                        line.source_line,
                                        user,
                                        || styled_text_line(prompt, text),
                                    );
                                    *emitted += 1;
                                }
                            }
                            for row_index in 0..table.row_count() {
                                for row in table.layout_row(row_index, table_width) {
                                    for text in wrap_str_verbatim(&row.text, table_width) {
                                        if !text.trim().is_empty() {
                                            visible_text = true;
                                            if line.answer {
                                                answer_visible = true;
                                            }
                                        }
                                        let first_visual = *emitted == 0;
                                        push_projected_transcript_row(
                                            &mut visual_lines,
                                            &mut active_user,
                                            &mut last_is_layout,
                                            block,
                                            line.source_line,
                                            user,
                                            || {
                                                let spans =
                                                    owned_row_spans(&row, text, self.highlight);
                                                if let Some(prompt) =
                                                    prompt.filter(|_| prefix_fits)
                                                {
                                                    let mut prefixed = Vec::with_capacity(
                                                        spans.len() + prompt.spans.len() + 1,
                                                    );
                                                    if first_visual {
                                                        prefixed.extend(prompt.spans());
                                                    } else {
                                                        prefixed.push(Span::raw(
                                                            " ".repeat(prefix_width),
                                                        ));
                                                    }
                                                    prefixed.extend(spans);
                                                    Line::from(prefixed)
                                                } else {
                                                    Line::from(spans)
                                                }
                                            },
                                        );
                                        *emitted += 1;
                                    }
                                }
                            }
                        }
                    }
                }
            } else if let (Some(formatted), Some(formatted_range)) =
                (&line.formatted, &line.formatted_range)
            {
                for text in wrap_str_words(line.text.as_str(), content_width) {
                    if !text.trim().is_empty() {
                        visible_text = true;
                    }
                    let offset = text.as_ptr() as usize - line.text.as_ptr() as usize;
                    let range = formatted_range.start + offset
                        ..formatted_range.start + offset + text.len();
                    push_projected_transcript_row(
                        &mut visual_lines,
                        &mut active_user,
                        &mut last_is_layout,
                        block,
                        line.source_line,
                        user,
                        || styled_text_range_line(formatted, &range),
                    );
                    *emitted += 1;
                }
            } else {
                let wrapped = wrap_str_words(line.text.as_str(), content_width);
                for text in wrapped {
                    if !text.trim().is_empty() {
                        visible_text = true;
                        if line.answer {
                            answer_visible = true;
                        }
                    }
                    push_projected_transcript_row(
                        &mut visual_lines,
                        &mut active_user,
                        &mut last_is_layout,
                        block,
                        line.source_line,
                        user,
                        || Line::from(vec![Span::styled(text, transcript_line_style(line))]),
                    );
                    *emitted += 1;
                }
            }
            if line.answer && answer_visible {
                append_turn_footer(
                    &mut visual_lines,
                    &self.streams,
                    block,
                    line.source_line,
                    content_width,
                    &mut last_is_layout,
                );
            }
            if (line.kind == LineKind::Thinking || line.answer) && visible_text {
                visual_lines.emit_layout_blank(&mut last_is_layout);
            }
            if tool_footers.contains_key(&block) {
                pending_tool_footer = Some((block, line.source_line));
            }
        }
        close_user_visual_block(&mut visual_lines, &mut active_user, &mut last_is_layout);
        if let Some((tool_block, source_line)) = pending_tool_footer {
            if let Some(footer) = tool_footers.get(&tool_block) {
                emit_footer(
                    &mut visual_lines,
                    footer,
                    tool_block,
                    source_line,
                    content_width,
                    &mut last_is_layout,
                );
            }
        }
        if active_notification_group.is_some() {
            visual_lines.emit_layout_blank(&mut last_is_layout);
        }
        visual_lines.into_projected_parts()
    }

    #[cfg(test)]
    fn transcript_visual_lines_limited(
        &self,
        width: usize,
        limit: Option<usize>,
    ) -> (usize, Vec<Line<'_>>) {
        let layout = transcript_reading::TranscriptLayout::uniform(width);
        let (total, _, rows, _, _) =
            self.transcript_visual_projection(layout, limit, None, None);
        (total, rows.into_iter().map(|row| row.line).collect())
    }
    fn private_feedback_hint(
        &self,
        width: usize,
        height: usize,
    ) -> Option<(String, Vec<Range<usize>>)> {
        if height <= 1 {
            return None;
        }
        let feedback = self.private_feedback.as_ref()?;
        let (scroll_up, scroll_down) = self
            .bindings_source
            .as_ref()
            .map(|bindings| (bindings.scroll_up.as_str(), bindings.scroll_down.as_str()))
            .unwrap_or(("PageUp", "PageDown"));
        let dismissal = if self.subagent_inspection.is_some() {
            format!("Tab/Shift+Tab cycle children · {}", feedback.policy.hint())
        } else if let Some(tool_hint) = self.tool_overlay_hint_text() {
            format!("{tool_hint} · {}", feedback.policy.hint())
        } else {
            feedback.policy.hint()
        };
        let hints = [
            format!("↑↓ line · {scroll_up}/{scroll_down} page · Home/End · {dismissal}"),
            format!("↑↓ · {scroll_up}/{scroll_down} · {dismissal}"),
            format!("{scroll_up}/{scroll_down} page · {dismissal}"),
            dismissal,
        ];
        let max_rows = height.saturating_sub(1);
        for hint in hints {
            let rows = wrap_private_text(&hint, width);
            if rows.len() <= max_rows {
                return Some((hint, rows));
            }
        }
        None
    }

    fn render_private_feedback(&mut self, frame: &mut Frame, area: ratatui::layout::Rect) {
        if self.subagent_inspection.is_some() {
            self.render_subagent_feedback(frame, area);
            return;
        }
        if area.width == 0 || area.height == 0 {
            if let Some(feedback) = self.private_feedback.as_mut() {
                feedback.height = 0;
            }
            return;
        }
        let content = transcript_reading::horizontal_content_area(area);
        let width = usize::from(content.width);
        let height = usize::from(area.height);
        let hint = self.private_feedback_hint(width, height);
        let footer_height = hint.as_ref().map_or(0, |(_, rows)| rows.len());
        let header_ranges = self
            .private_feedback
            .as_ref()
            .and_then(|feedback| feedback.header.as_ref())
            .map(|header| wrap_private_text(&header.text, width));
        let header_rows = header_ranges.as_ref().map_or(0, Vec::len);
        let layout = popup_vertical_layout(height, header_rows, footer_height);
        frame.render_widget(Clear, area);
        if layout.header_height > 0 {
            if let (Some(header), Some(ranges)) = (
                self.private_feedback
                    .as_ref()
                    .and_then(|feedback| feedback.header.as_ref()),
                header_ranges.as_ref(),
            ) {
                let lines = ranges
                    .iter()
                    .take(layout.header_height)
                    .map(|range| private_feedback_line(header, range))
                    .collect::<Vec<_>>();
                let header_area = ratatui::layout::Rect::new(
                    content.x,
                    area.y,
                    content.width,
                    layout.header_height as u16,
                );
                frame.render_widget(Paragraph::new(lines), header_area);
            }
        }
        if layout.top_separator_height > 0 {
            let separator_y = area.y.saturating_add(layout.header_height as u16);
            self.render_divider(
                frame,
                ratatui::layout::Rect::new(
                    area.x,
                    separator_y,
                    area.width,
                    layout.top_separator_height as u16,
                ),
            );
        }
        let body_y = area
            .y
            .saturating_add((layout.header_height + layout.top_separator_height) as u16);
        if layout.bottom_separator_height > 0 {
            let separator_y = body_y.saturating_add(layout.body_height as u16);
            self.render_divider(
                frame,
                ratatui::layout::Rect::new(
                    area.x,
                    separator_y,
                    area.width,
                    layout.bottom_separator_height as u16,
                ),
            );
        }
        let body_area = ratatui::layout::Rect::new(
            content.x,
            body_y,
            content.width,
            layout.body_height as u16,
        );
        {
            let feedback = self.private_feedback.as_mut().expect("private view is present");
            feedback.ensure_layout(width, layout.body_height);
            if layout.body_height > 0 {
                let range = visual_row_range(
                    feedback.rows.len(),
                    layout.body_height,
                    feedback.scroll,
                );
                let visible = feedback
                    .rows
                    .iter()
                    .skip(range.start)
                    .take(range.end.saturating_sub(range.start))
                    .map(|row| {
                        let output = match row.source {
                            PrivateFeedbackSource::Result => &feedback.output,
                            PrivateFeedbackSource::Notice(index) => {
                                &feedback.notices[index].output
                            }
                        };
                        private_feedback_row_line(output, row)
                    })
                    .collect::<Vec<_>>();
                frame.render_widget(Paragraph::new(visible), body_area);
            }
        }
        if let Some((hint, hint_rows)) = hint {
            let footer_y = area
                .y
                .saturating_add((height - layout.footer_height) as u16);
            let hint_area = ratatui::layout::Rect::new(
                content.x,
                footer_y,
                content.width,
                layout.footer_height as u16,
            );
            let hint_style = Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD);
            let hint_lines = hint_rows
                .iter()
                .map(|row| Line::from(Span::styled(&hint[row.clone()], hint_style)))
                .collect::<Vec<_>>();
            frame.render_widget(Paragraph::new(hint_lines), hint_area);
        }
    }
    fn render_subagent_feedback(&mut self, frame: &mut Frame, area: ratatui::layout::Rect) {
        self.tool_spinner_visible = false;
        if area.width == 0 || area.height == 0 {
            if let Some(feedback) = self.private_feedback.as_mut() {
                feedback.height = 0;
            }
            return;
        }
        let content = transcript_reading::horizontal_content_area(area);
        let width = usize::from(content.width);
        let height = usize::from(area.height);
        let hint = self.private_feedback_hint(width, height);
        let footer_height = hint.as_ref().map_or(0, |(_, rows)| rows.len());
        let header_rows = self
            .subagent_inspection
            .as_ref()
            .expect("subagent inspector is present")
            .header_lines(width);
        let layout = popup_vertical_layout(height, header_rows.len(), footer_height);
        let feedback_rows = {
            let feedback = self
                .private_feedback
                .as_mut()
                .expect("subagent inspector has a private result overlay");
            let current_notice_height = feedback.height;
            feedback.ensure_layout(width, current_notice_height);
            feedback.rows.len()
        };
        let notice_height = feedback_rows
            .min(layout.body_height.saturating_sub(1))
            .min(MAX_SUBAGENT_NOTICE_ROWS);
        let transcript_height = layout.body_height.saturating_sub(notice_height);
        {
            let feedback = self
                .private_feedback
                .as_mut()
                .expect("subagent inspector has a private result overlay");
            feedback.ensure_layout(width, notice_height);
        }
        frame.render_widget(Clear, area);
        if layout.header_height > 0 {
            let header_area = ratatui::layout::Rect::new(
                content.x,
                area.y,
                content.width,
                layout.header_height as u16,
            );
            frame.render_widget(
                Paragraph::new(
                    header_rows
                        .into_iter()
                        .take(layout.header_height)
                        .collect::<Vec<_>>(),
                ),
                header_area,
            );
        }
        let body_y = area
            .y
            .saturating_add((layout.header_height + layout.top_separator_height) as u16);
        if layout.top_separator_height > 0 {
            let separator_y = area.y.saturating_add(layout.header_height as u16);
            self.render_divider(
                frame,
                ratatui::layout::Rect::new(
                    area.x,
                    separator_y,
                    area.width,
                    layout.top_separator_height as u16,
                ),
            );
        }
        if transcript_height > 0 {
            let transcript_area = ratatui::layout::Rect::new(
                area.x,
                body_y,
                area.width,
                transcript_height as u16,
            );
            let spinner_frame = self.tool_spinner_frame;
            let inspector = self
                .subagent_inspection
                .as_mut()
                .expect("subagent inspector is present");
            inspector.transcript.tool_spinner_frame = spinner_frame;
            inspector.render_transcript(frame, transcript_area);
            let visible = inspector.transcript.tool_spinner_visible;
            self.tool_spinner_visible = visible;
        }
        if notice_height > 0 {
            let notice_area = ratatui::layout::Rect::new(
                content.x,
                body_y.saturating_add(transcript_height as u16),
                content.width,
                notice_height as u16,
            );
            let feedback = self
                .private_feedback
                .as_ref()
                .expect("subagent inspector has a private result overlay");
            let range = visual_row_range(feedback.rows.len(), notice_height, feedback.scroll);
            let notice_lines = feedback
                .rows
                .iter()
                .skip(range.start)
                .take(range.end.saturating_sub(range.start))
                .map(|row| {
                    let output = match row.source {
                        PrivateFeedbackSource::Result => &feedback.output,
                        PrivateFeedbackSource::Notice(index) => &feedback.notices[index].output,
                    };
                    private_feedback_line(output, &row.range)
                })
                .collect::<Vec<_>>();
            frame.render_widget(Paragraph::new(notice_lines), notice_area);
        }
        if layout.bottom_separator_height > 0 {
            let separator_y = body_y.saturating_add(layout.body_height as u16);
            self.render_divider(
                frame,
                ratatui::layout::Rect::new(
                    area.x,
                    separator_y,
                    area.width,
                    layout.bottom_separator_height as u16,
                ),
            );
        }
        if let Some((hint, hint_rows)) = hint {
            let footer_y = area
                .y
                .saturating_add((height - layout.footer_height) as u16);
            let hint_area = ratatui::layout::Rect::new(
                content.x,
                footer_y,
                content.width,
                layout.footer_height as u16,
            );
            let hint_style = Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD);
            let hint_lines = hint_rows
                .iter()
                .map(|row| Line::from(Span::styled(&hint[row.clone()], hint_style)))
                .collect::<Vec<_>>();
            frame.render_widget(Paragraph::new(hint_lines), hint_area);
        }
    }



    fn render_divider(&self, frame: &mut Frame, area: ratatui::layout::Rect) {
        if area.width == 0 || area.height == 0 {
            return;
        }
        frame.render_widget(
            Block::new()
                .borders(Borders::TOP)
                .border_style(Style::default().fg(self.divider_color)),
            area,
        );
    }

    fn render_pending_injections(
        &self,
        frame: &mut Frame,
        area: ratatui::layout::Rect,
        max_rows: usize,
    ) {
        if area.width == 0 || area.height == 0 || max_rows == 0 {
            return;
        }
        let content = transcript_reading::horizontal_content_area(area);
        let width = usize::from(content.width);
        if width == 0 {
            return;
        }
        let rows = self.pending_injection_lines(width, max_rows);
        if rows.is_empty() {
            return;
        }
        frame.render_widget(Paragraph::new(rows), content);
    }

    fn render_status_items(
        &self,
        frame: &mut Frame,
        area: ratatui::layout::Rect,
        items: &[StyledText],
    ) {
        if area.width == 0 || area.height == 0 {
            return;
        }
        let content = transcript_reading::horizontal_content_area(area);
        let base_style = Style::default().fg(Color::DarkGray);
        let span_count = items
            .iter()
            .map(|item| item.spans.len())
            .sum::<usize>()
            + items.len().saturating_sub(1);
        let mut spans = Vec::with_capacity(span_count);
        for (index, item) in items.iter().enumerate() {
            if index > 0 {
                spans.push(Span::styled(" · ", base_style));
            }
            spans.extend(item.spans());
        }
        frame.render_widget(Paragraph::new(Line::from(spans)), content);
    }

    fn input_prefix_width(&self) -> usize {
        self.prompt_text.display_width()
    }

    fn layout_input(&self, width: usize) -> Vec<VisualInputRow<'_>> {
        if width == 0 {
            return Vec::new();
        }

        let prefix_width = self.input_prefix_width();
        let row0_avail = width.saturating_sub(prefix_width).max(1);
        let cont_indent = if prefix_width.saturating_add(2) <= width {
            prefix_width
        } else {
            0
        };
        let cont_avail = width.saturating_sub(cont_indent).max(1);
        let mut rows = Vec::new();
        let mut char_offset = 0;
        let mut logical_lines = self.input.split('\n').peekable();

        while let Some(logical_line) = logical_lines.next() {
            let mut row_start_byte = 0;
            let mut row_start_char = char_offset;
            let mut char_index = char_offset;
            let mut display_width: usize = 0;
            let mut row_has_chars = false;
            let mut avail = if rows.is_empty() {
                row0_avail
            } else {
                cont_avail
            };

            for (byte_index, ch) in logical_line.char_indices() {
                let ch_width = char_display_width(ch);
                if row_has_chars
                    && ch_width > 0
                    && display_width.saturating_add(ch_width) > avail
                {
                    rows.push(VisualInputRow {
                        text: &logical_line[row_start_byte..byte_index],
                        char_start: row_start_char,
                        char_end: char_index,
                        indent_width: if rows.is_empty() { 0 } else { cont_indent },
                        display_width,
                    });
                    row_start_byte = byte_index;
                    row_start_char = char_index;
                    display_width = 0;

                    avail = cont_avail;
                }
                display_width = display_width.saturating_add(ch_width);
                char_index += 1;
                row_has_chars = true;
            }

            rows.push(VisualInputRow {
                text: &logical_line[row_start_byte..],
                char_start: row_start_char,
                char_end: char_index,
                indent_width: if rows.is_empty() { 0 } else { cont_indent },
                display_width,
            });
            if self.cursor == char_index && display_width >= avail {
                rows.push(VisualInputRow {
                    text: "",
                    char_start: char_index,
                    char_end: char_index,
                    indent_width: cont_indent,
                    display_width: 0,
                });
            }

            if logical_lines.peek().is_some() {
                char_index += 1;
            }
            char_offset = char_index;
        }

        rows
    }

    fn render_input(
        &self,
        frame: &mut Frame,
        area: ratatui::layout::Rect,
        rows: &[VisualInputRow<'_>],
    ) {
        if area.width == 0 || area.height == 0 {
            return;
        }
        let Some(last_row) = rows.len().checked_sub(1) else {
            return;
        };
        let cursor_row = rows
            .iter()
            .rposition(|row| self.cursor >= row.char_start && self.cursor <= row.char_end)
            .unwrap_or(last_row);
        let visible_lines = usize::from(area.height).min(rows.len());
        let first_visible_line = cursor_row
            .saturating_add(1)
            .saturating_sub(visible_lines)
            .min(rows.len().saturating_sub(visible_lines));
        let cursor_style = Style::default().add_modifier(Modifier::REVERSED);
        let mut lines = Vec::with_capacity(visible_lines);

        for (row_index, row) in rows
            .iter()
            .enumerate()
            .skip(first_visible_line)
            .take(visible_lines)
        {
            let mut spans = Vec::with_capacity(5 + self.prompt_text.spans.len());
            if row_index == 0 {
                spans.extend(self.prompt_text.spans());
            } else {
                let continuation_prefix = " ".repeat(row.indent_width);
                spans.push(Span::raw(continuation_prefix));
            }

            if row_index == cursor_row {
                let cursor_column = self
                    .cursor
                    .saturating_sub(row.char_start)
                    .min(row.text.chars().count());
                let cursor_byte = row
                    .text
                    .char_indices()
                    .nth(cursor_column)
                    .map_or(row.text.len(), |(byte, _)| byte)
                    .min(row.text.len());
                spans.push(Span::raw(&row.text[..cursor_byte]));
                if cursor_byte == row.text.len() {
                    spans.push(Span::styled(" ", cursor_style));
                } else {
                    let cursor_end = cursor_byte
                        + row.text[cursor_byte..]
                            .chars()
                            .next()
                            .expect("cursor byte is inside the input line")
                            .len_utf8();
                    spans.push(Span::styled(
                        &row.text[cursor_byte..cursor_end],
                        cursor_style,
                    ));
                    spans.push(Span::raw(&row.text[cursor_end..]));
                }
            } else {
                spans.push(Span::raw(row.text));
            }
            lines.push(Line::from(spans));
        }
        frame.render_widget(
            Paragraph::new(lines),
            transcript_reading::horizontal_content_area(area),
        );
    }

    fn render_popup(
        &self,
        frame: &mut Frame,
        transcript_area: ratatui::layout::Rect,
    ) {
        if self.popup_dismissed {
            return;
        }
        let Some(popup) = self.completion_popup() else {
            return;
        };
        let available = transcript_area.height;
        if available == 0 || transcript_area.width == 0 {
            return;
        }

        let bordered = available >= 3 && transcript_area.width >= 3;
        let inner_width = if bordered {
            usize::from(transcript_area.width.saturating_sub(2))
        } else {
            usize::from(transcript_area.width)
        };
        let wrap_width = inner_width.max(1);
        let hint_base_style = if popup.candidates.is_empty() {
            Style::default().fg(Color::White)
        } else {
            Style::default().fg(Color::DarkGray)
        };
        let hint_styled = match popup
            .hint_syntax
            .as_ref()
            .filter(|syntax| syntax.text == popup.hint)
        {
            Some(syntax) => command_syntax_styled(syntax, hint_base_style),
            None => plain_styled_text(&popup.hint, hint_base_style),
        };
        let hint_ranges = wrap_styled_ranges(&hint_styled, wrap_width);
        let available_content = usize::from(available).saturating_sub(if bordered { 2 } else { 0 });
        let candidate_limit = if popup.candidates.is_empty() {
            0
        } else {
            let candidate_slots = if available_content > 1 {
                available_content - 1
            } else {
                available_content
            };
            popup
                .candidates
                .len()
                .min(5)
                .min(candidate_slots.max(1))
        };
        let mut candidate_rows: Vec<(StyledText, bool)> = Vec::with_capacity(candidate_limit);
        if candidate_limit > 0 {
            let selected = self.selected_index.min(popup.candidates.len() - 1);
            let first = selected
                .saturating_add(1)
                .saturating_sub(candidate_limit)
                .min(popup.candidates.len() - candidate_limit);
            for (offset, candidate) in popup
                .candidates
                .iter()
                .enumerate()
                .skip(first)
                .take(candidate_limit)
            {
                let is_selected = offset == selected;
                let base_style = if is_selected {
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD)
                        .bg(COMPLETION_SELECTION_BACKGROUND)
                } else {
                    Style::default().fg(Color::White)
                };
                let mut row = StyledText::default();
                row.push(if is_selected { "> " } else { "  " }, base_style);
                match popup
                    .candidate_syntax
                    .get(offset)
                    .and_then(Option::as_ref)
                    .filter(|syntax| syntax.text == candidate.label)
                {
                    Some(syntax) => push_command_syntax(&mut row, syntax, base_style),
                    None => row.push(&candidate.label, base_style),
                }
                if !candidate.description.is_empty() {
                    row.push(" — ", base_style);
                    row.push(&candidate.description, base_style);
                }
                row.width = str_display_width(&row.text);
                candidate_rows.push((row, is_selected));
            }
        }
        let candidate_lines: Vec<Vec<Range<usize>>> = candidate_rows
            .iter()
            .map(|(row, _)| wrap_styled_ranges(row, wrap_width))
            .collect();
        let desired_content = candidate_lines
            .iter()
            .map(Vec::len)
            .sum::<usize>()
            .saturating_add(hint_ranges.len())
            .max(1)
            .min(usize::from(available));
        let desired_height = if bordered {
            desired_content.saturating_add(2)
        } else {
            desired_content
        };
        let height = (desired_height.min(usize::from(available)) as u16).max(1);
        let popup_area = ratatui::layout::Rect::new(
            transcript_area.x,
            transcript_area
                .y
                .saturating_add(transcript_area.height.saturating_sub(height)),
            transcript_area.width,
            height,
        );
        frame.render_widget(Clear, popup_area);

        let inner_height = if bordered {
            usize::from(height.saturating_sub(2))
        } else {
            usize::from(height)
        };
        let mut lines = Vec::with_capacity(inner_height);
        if popup.candidates.is_empty() {
            lines.extend(
                hint_ranges
                    .iter()
                    .take(inner_height)
                    .map(|range| styled_text_range_line(&hint_styled, range)),
            );
        } else {
            let hint_capacity = hint_ranges.len().min(inner_height.saturating_sub(1));
            let mut candidate_capacity = inner_height.saturating_sub(hint_capacity);
            for ((row, is_selected), wrapped) in candidate_rows.iter().zip(&candidate_lines) {
                for range in wrapped.iter().take(candidate_capacity) {
                    let mut line = styled_text_range_line(row, range);
                    if *is_selected {
                        let used_width = str_display_width(&row.text[range.clone()]);
                        let padding = wrap_width.saturating_sub(used_width);
                        if padding > 0 {
                            line.spans.push(Span::styled(
                                " ".repeat(padding),
                                Style::default().bg(COMPLETION_SELECTION_BACKGROUND),
                            ));
                        }
                    }
                    lines.push(line);
                }
                candidate_capacity = candidate_capacity.saturating_sub(wrapped.len());
                if candidate_capacity == 0 {
                    break;
                }
            }
            let shown = lines.len();
            lines.extend(
                hint_ranges
                    .iter()
                    .take(inner_height.saturating_sub(shown))
                    .map(|range| styled_text_range_line(&hint_styled, range)),
            );
        }

        let paragraph = Paragraph::new(lines).style(Style::default().bg(Color::Black));
        if bordered {
            let block = Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::DarkGray))
                .style(Style::default().bg(Color::Black));
            frame.render_widget(paragraph.block(block), popup_area);
        } else {
            frame.render_widget(paragraph, popup_area);
        }
    }

}

pub(crate) struct TuiSurface<B: Backend + Send = CrosstermBackend<std::io::Stdout>> {
    terminal: Terminal<B>,
    model: TuiModel,
    keys: mpsc::UnboundedReceiver<TerminalInput>,
    stop: Arc<AtomicBool>,
    input_preview_generation: Arc<Mutex<Option<u64>>>,
    mouse_capture_enabled: bool,
    _guard: Option<TerminalGuard>,
}

impl TuiSurface<CrosstermBackend<std::io::Stdout>> {
    pub(crate) fn start(config: &ResolvedFrontendConfig) -> CoreResult<Self> {
        if !terminal_available() {
            return Err(CoreError::External {
                extension: crate::EXTENSION_NAME.to_string(),
                message: "the tui feature requires interactive stdin and stdout".to_string(),
            });
        }
        let mut guard = TerminalGuard::enter()?;
        if config.cli.enable_mouse_scroll {
            execute!(std::io::stdout(), EnableMouseCapture)?;
        }
        let terminal = Terminal::new(CrosstermBackend::new(std::io::stdout()))?;
        let (sender, keys) = mpsc::unbounded_channel();
        let stop = Arc::new(AtomicBool::new(false));
        let input_preview_generation = Arc::new(Mutex::new(None));
        let model = TuiModel::new_with_templates(&config.cli, &config.shared);
        let reader = spawn_key_reader(
            sender,
            Arc::clone(&stop),
            Arc::clone(&input_preview_generation),
            Arc::clone(&model.approval_receipt),
        )?;
        guard.reader = Some((Arc::clone(&stop), reader));
        let mut surface = Self {
            terminal,
            model,
            keys,
            stop,
            input_preview_generation,
            mouse_capture_enabled: config.cli.enable_mouse_scroll,
            _guard: Some(guard),
        };
        surface.draw()?;
        Ok(surface)
    }
}

impl<B: Backend + Send> TuiSurface<B> {
    fn arm_approval_input(&mut self) {
        let generation = self.model.next_approval_generation;
        self.model.next_approval_generation = generation.checked_add(1).expect("approval generation exhausted");
        *self.model.approval_receipt.lock().expect("approval receipt lock is not poisoned") = Some(generation);
    }

    fn handle_approval_key(&mut self, key: KeyEvent) -> CoreResult<Option<InputEvent>> {
        if key.kind != KeyEventKind::Press {
            return Ok(None);
        }
        let actions = self.model.bindings.matching_actions(&key);
        if actions.contains(&KeyAction::Quit) {
            return Ok(Some(InputEvent::Quit));
        }
        let approval = self.model.approval.as_mut().expect("approval is visible");
        let interrupts = (key.code == KeyCode::Char('c') && key.modifiers == KeyModifiers::CONTROL)
            || actions.contains(&KeyAction::CancelTurn);
        if interrupts {
            return Ok(Some(InputEvent::ShellApproval {
                request_id: approval.request.request_id.clone(),
                allow: false,
                advice: None,
            }));
        }
        if key.modifiers == KeyModifiers::NONE {
            match key.code {
                KeyCode::Esc => return Ok(Some(InputEvent::ShellApproval {
                    request_id: approval.request.request_id.clone(), allow: false, advice: None,
                })),
                KeyCode::Up => approval.scroll = approval.scroll.saturating_sub(1),
                KeyCode::Down => approval.scroll = approval.scroll.saturating_add(1).min(approval.max_scroll),
                KeyCode::PageUp => approval.scroll = approval.scroll.saturating_sub(approval.detail_viewport),
                KeyCode::PageDown => approval.scroll = approval.scroll.saturating_add(approval.detail_viewport).min(approval.max_scroll),
                KeyCode::Home => approval.scroll = 0,
                KeyCode::End => approval.scroll = approval.max_scroll,
                KeyCode::Enter if approval.advice.as_ref().is_some_and(|advice| !advice.trim().is_empty()) => {
                    return Ok(Some(InputEvent::ShellApproval {
                        request_id: approval.request.request_id.clone(), allow: false,
                        advice: approval.advice.clone(),
                    }));
                }
                KeyCode::Backspace => {
                    if let Some(advice) = approval.advice.as_mut() { advice.pop(); }
                }
                KeyCode::Char('a') if approval.reviewed && approval.advice.is_none() => return Ok(Some(InputEvent::ShellApproval {
                    request_id: approval.request.request_id.clone(), allow: true, advice: None,
                })),
                KeyCode::Char('d') if approval.advice.is_none() => return Ok(Some(InputEvent::ShellApproval {
                    request_id: approval.request.request_id.clone(), allow: false, advice: None,
                })),
                KeyCode::Char('f') if approval.advice.is_none() => {
                    approval.advice = Some(String::new());
                    *self.model.approval_receipt.lock().expect("approval receipt lock is not poisoned") = None;
                    self.draw()?;
                    self.arm_approval_input();
                    return Ok(None);
                }
                KeyCode::Char(ch) => {
                    if let Some(advice) = approval.advice.as_mut() { advice.push(ch); }
                }
                _ => {}
            }
        } else if key.modifiers == KeyModifiers::SHIFT {
            if let (KeyCode::Char(ch), Some(advice)) = (key.code, approval.advice.as_mut()) {
                advice.push(ch);
            }
        }
        self.draw()?;
        Ok(None)
    }

    fn handle_key_input(
        &mut self,
        key: KeyEvent,
        preview_generation: Option<u64>,
    ) -> CoreResult<Option<InputEvent>> {
        let had_private_feedback = self.model.private_feedback.is_some();
        let _ = self.model.take_input_refresh_pending();
        let input_revision = self.model.input_revision;
        match self.model.handle_key(&key) {
            ModelKeyOutcome::Consumed => {
                self.draw()?;
                if self.model.input_revision != input_revision
                    && self.model.take_input_refresh_pending()
                {
                    return Ok(Some(InputEvent::InputChanged(self.model.input.clone())));
                }
            }
            ModelKeyOutcome::NoRedraw => {}
            ModelKeyOutcome::Input(event) => {
                self.draw()?;
                let _ = self.model.take_input_refresh_pending();
                let event = match event {
                    InputEvent::Line(line) => InputEvent::SubmittedLine {
                        line,
                        preview_generation,
                    },
                    event => event,
                };
                return Ok(Some(event));
            }
            ModelKeyOutcome::Ignored
                if had_private_feedback && self.model.private_feedback.is_none() =>
            {
                self.draw()?;
            }
            ModelKeyOutcome::Ignored => {}
        }
        Ok(None)
    }
    fn draw(&mut self) -> CoreResult<()> {
        self.draw_io()?;
        Ok(())
    }

    fn draw_io(&mut self) -> std::io::Result<()> {
        let terminal = &mut self.terminal;
        let model = &mut self.model;
        let result = terminal.draw(|frame| model.render(frame)).map(|_| ());
        if result.is_ok() {
            self.model.has_rendered = true;
        }
        result
    }
}


impl<B: Backend + Send> Drop for TuiSurface<B> {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.terminal.show_cursor();
        // `TerminalGuard` drops after this method, joins the input reader, and restores the
        // screen and raw mode.
    }
}

#[async_trait]
impl<B: Backend + Send> Surface for TuiSurface<B> {
    fn accepts_input_while_busy(&self) -> bool {
        true
    }
    fn interactive_approvals(&self) -> bool {
        true
    }

    async fn set_shell_approval(
        &mut self,
        request: Option<&rcode_protocol::ShellApprovalRequest>,
    ) -> CoreResult<()> {
        *self.model.approval_receipt.lock().expect("approval receipt lock is not poisoned") = None;
        self.model.approval = request.cloned().map(|request| TuiApproval {
            request,
            advice: None,
            scroll: 0,
            detail_viewport: 0,
            max_scroll: 0,
            reviewed: false,
            layout: None,
        });
        self.draw()?;
        if self.model.approval.is_some() {
            self.arm_approval_input();
        }
        Ok(())
    }
    fn echo_submitted(&mut self, input: &str) -> std::io::Result<()> {
        self.model.echo_submitted(input);
        if self.model.transcript_overlay_clear() {
            self.draw_io()
        } else {
            Ok(())
        }
    }
    fn set_injection_view(
        &mut self,
        session_id: &SessionId,
        targets: &[InjectionTarget],
        pending_users: &[PendingInjection],
    ) {
        if self.model.set_injection_view(session_id, targets, pending_users) {
            let _ = self.draw_io();
        }
    }
    fn restore_injection_draft(&mut self, content: String) {
        if self.model.restore_injection_draft(content) {
            let _ = self.draw_io();
        }
    }
    fn committed_injection(&mut self, session_id: &SessionId, content: &str) {
        if self.model.committed_injection(session_id, content)
            && self.model.transcript_overlay_clear()
            && self.model.route_is_focused(Some(session_id))
        {
            let _ = self.draw_io();
        }
    }


    fn supports_status_bar(&self) -> bool {
        true
    }

    fn tool_animation_active(&self) -> bool {
        self.model.tool_spinner_visible
    }

    fn tick_tool_animation(&mut self) -> CoreResult<()> {
        if !self.model.tool_spinner_visible {
            return Ok(());
        }
        self.model.tool_spinner_frame =
            (self.model.tool_spinner_frame + 1) % TOOL_SPINNER_FRAMES.len();
        self.draw()
    }

    fn isolates_session_transcripts(&self) -> bool {
        true
    }
    fn set_subagents(&mut self, children: &[SubagentSummary]) {
        if self.model.set_subagents(children) {
            let _ = self.draw_io();
        }
    }
    fn begin_subagent(&mut self, child_agent_id: &AgentId) {
        if self.model.begin_subagent(child_agent_id) {
            let _ = self.draw_io();
        }
    }

    fn show_subagent(&mut self, view: &SubagentView) {
        if self.model.show_subagent(view) {
            let _ = self.draw_io();
        }
    }

    fn refresh_subagent(&mut self, children: &[SubagentSummary], view: Option<&SubagentView>) {
        let mut changed = self.model.set_subagents(children);
        if let Some(view) = view {
            changed |= self.model.show_subagent(view);
        }
        if changed {
            let _ = self.draw_io();
        }
    }

    fn close_subagent(&mut self) {
        if self.model.close_subagent() {
            let _ = self.draw_io();
        }
    }

    async fn write(
        &mut self,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
    ) -> CoreResult<()> {
        self.model.push(kind, content, stream_chunk);
        if self.model.transcript_overlay_clear() {
            self.draw()?;
        }
        Ok(())
    }

    async fn write_syntax_notice(
        &mut self,
        kind: OutputKind,
        content: &str,
        syntax: Option<&rcode_protocol::CommandSyntax>,
    ) -> CoreResult<()> {
        match syntax {
            Some(syntax)
                if kind == OutputKind::Notice
                    && !content.is_empty()
                    && syntax.text == content
                    && command_syntax_spans_valid(syntax) =>
            {
                self.model.push_syntax_notice(kind, content, syntax);
            }
            _ => self.model.push(kind, content, false),
        }
        if self.model.transcript_overlay_clear() {
            self.draw()?;
        }
        Ok(())
    }

    async fn write_operation(
        &mut self,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
        notification_kind: &'static str,
        status: ActivityStatus,
        prefix_len: usize,
    ) -> CoreResult<()> {
        let pushed = self.model.push_operation(
            kind,
            content,
            stream_chunk,
            notification_kind,
            status,
            prefix_len,
        );
        if pushed && self.model.transcript_overlay_clear() {
            self.draw()?;
        }
        Ok(())
    }

    async fn write_private(&mut self, text: &str) -> CoreResult<()> {
        self.model.set_private_feedback(text);
        self.draw()
    }

    async fn write_private_notice(
        &mut self,
        kind: crate::surface::PrivateNoticeKind,
        text: &str,
    ) -> CoreResult<()> {
        self.model.show_overlay_notice(kind, text);
        self.draw()
    }

    async fn write_presentation(
        &mut self,
        session_id: Option<&SessionId>,
        output: &CommandOutput,
    ) -> CoreResult<()> {
        let Some(presentation) = output.presentation.as_ref() else {
            self.model
                .push_for_session(session_id, OutputKind::Notice, &output.content, false);
            if self.model.transcript_overlay_clear() && self.model.route_is_focused(session_id) {
                self.draw()?;
            }
            return Ok(());
        };
        match &presentation.target {
            PresentationTarget::Message => {
                self.model.push_presentation_message(
                    session_id,
                    Arc::new(parse_presentation(&presentation.template)),
                );
                if self.model.transcript_overlay_clear() && self.model.route_is_focused(session_id) {
                    self.draw()?;
                }
                Ok(())
            }
            PresentationTarget::Popup => {
                if session_id.is_some_and(|session_id| {
                    self.model.focused_session_id.as_deref() != Some(session_id.0.as_str())
                }) {
                    return Ok(());
                }
                self.model.set_presentation_feedback_with_quote_blocks(
                    parse_presentation(&presentation.template),
                    presentation.quote_blocks,
                );
                self.draw()
            }
        }
    }

    async fn write_session_notice(
        &mut self,
        session_id: Option<&SessionId>,
        kind: OutputKind,
        content: &str,
        origin: SessionNoticeOrigin,
        standard: bool,
        stream_chunk: bool,
    ) -> CoreResult<()> {
        self.model.push_session_notice(
            session_id,
            kind,
            content,
            origin,
            standard,
            stream_chunk,
        );
        if self.model.transcript_overlay_clear() && self.model.route_is_focused(session_id) {
            self.draw()?;
        }
        Ok(())
    }

    async fn write_session(
        &mut self,
        session_id: Option<&SessionId>,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
    ) -> CoreResult<()> {
        self.model
            .push_for_session(session_id, kind, content, stream_chunk);
        if self.model.transcript_overlay_clear() && self.model.route_is_focused(session_id) {
            self.draw()?;
        }
        Ok(())
    }

    async fn write_session_turn(
        &mut self,
        session_id: Option<&SessionId>,
        turn_id: &TurnId,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
    ) -> CoreResult<()> {
        self.model.push_turn_for_session(session_id, turn_id, kind, content, stream_chunk);
        if self.model.transcript_overlay_clear() && self.model.route_is_focused(session_id) {
            self.draw()?;
        }
        Ok(())
    }

    async fn write_answer(
        &mut self,
        origin: &AnswerOrigin,
        destination: Option<&SessionId>,
        content: &str,
        stream_chunk: bool,
    ) -> CoreResult<Option<AnswerOutputHandle>> {
        let focused_touched = if destination != Some(&origin.session_id) {
            self.model.route_is_focused(destination)
        } else {
            self.model.focused_session_id.as_deref() == Some(origin.session_id.0.as_str())
        };
        let visible = focused_touched && self.model.transcript_overlay_clear();
        let handle = self
            .model
            .write_answer(origin, destination, content, stream_chunk)
            .map(|(transcript_id, block_id)| AnswerOutputHandle {
                session_id: origin.session_id.clone(),
                transcript_id,
                block_id,
            });
        if visible {
            self.draw()?;
        }
        Ok(handle)
    }
    async fn reconcile_answer_stream(
        &mut self,
        origin: &AnswerOrigin,
        handle: &AnswerOutputHandle,
        content: &str,
    ) -> CoreResult<bool> {
        Ok(self.model.reconcile_answer_stream(origin, handle, content))
    }

    async fn mark_final_reply(
        &mut self,
        handle: &AnswerOutputHandle,
        anchor: TurnDisplayAnchor,
        accepted_content: &str,
    ) -> CoreResult<bool> {
        let marked = self.model.mark_final_reply(
            &handle.session_id,
            handle.transcript_id,
            handle.block_id,
            anchor,
            accepted_content,
        );
        if marked {
            self.draw()?;
        }
        Ok(marked)
    }

    async fn write_tool_presentation(
        &mut self,
        session_id: Option<&SessionId>,
        presentation: &ToolPresentation,
        show_tool_output: bool,
    ) -> CoreResult<()> {
        let changed = self.model.write_tool_presentation(
            session_id,
            presentation,
            show_tool_output,
        );
        if changed
            && self.model.transcript_overlay_clear()
            && self.model.route_is_focused(session_id)
        {
            self.draw()?;
        }
        Ok(())
    }

    async fn show_tool_list(&mut self, rows: &[ToolPresentation]) -> CoreResult<()> {
        self.model.show_tool_list(rows);
        self.draw()
    }

    async fn show_tool_detail(&mut self, detail: &ToolPresentationDetail) -> CoreResult<()> {
        self.model.show_tool_detail(detail);
        self.draw()
    }

    async fn write_thinking(&mut self, event: &LlmThinkingChunkEvent) -> CoreResult<()> {
        let visible = !event.delta.is_empty()
            && self.model.transcript_overlay_clear()
            && self.model.focused_session_id.as_deref() == Some(event.session_id.0.as_str());
        self.model
            .push_thinking_for_session(&event.session_id, &event.turn_id, &event.delta);
        if visible {
            self.draw()?;
        }
        Ok(())
    }

    async fn seed_session_history(
        &mut self,
        session_id: &SessionId,
        messages: &[rcode_protocol::DialogMessage],
    ) -> CoreResult<()> {
        let changed = self.model.seed_session_history(session_id, messages);
        if changed
            && self.model.transcript_overlay_clear()
            && self.model.focused_session_id.as_deref() == Some(session_id.0.as_str())
        {
            self.draw()?;
        }
        Ok(())
    }

    async fn seed_session_replay(
        &mut self,
        session_id: &SessionId,
        replay: SessionReplay,
    ) -> CoreResult<Vec<String>> {
        let record_ids = self.model.seed_session_replay(session_id, replay);
        if self.model.transcript_overlay_clear()
            && self.model.focused_session_id.as_deref() == Some(session_id.0.as_str())
        {
            self.draw()?;
        }
        Ok(record_ids)
    }

    async fn hydrate_turn_footer_metrics(
        &mut self,
        session_id: &SessionId,
        metrics: Vec<TurnMetricsView>,
    ) -> CoreResult<()> {
        let changed = self
            .model
            .hydrate_turn_footer_metrics(session_id, metrics);
        if changed
            && self.model.transcript_overlay_clear()
            && self.model.focused_session_id.as_deref() == Some(session_id.0.as_str())
        {
            self.draw()?;
        }
        Ok(())
    }

    async fn hydrate_tool_interval_presentations(
        &mut self,
        session_id: &SessionId,
        presentations: &[ToolPresentation],
    ) -> CoreResult<()> {
        let changed = self
            .model
            .hydrate_tool_interval_presentations(session_id, presentations);
        if changed
            && self.model.transcript_overlay_clear()
            && self.model.focused_session_id.as_deref() == Some(session_id.0.as_str())
        {
            self.draw()?;
        }
        Ok(())
    }


    async fn forget_session(&mut self, session_id: &SessionId) -> CoreResult<()> {
        self.model.forget_session(session_id);
        self.draw()
    }

    async fn finish_stream(&mut self) -> CoreResult<()> {
        self.model.finish_stream();
        Ok(())
    }

    async fn finish_session_stream(
        &mut self,
        session_id: Option<&SessionId>,
    ) -> CoreResult<()> {
        self.model.finish_stream_for_session(session_id);
        Ok(())
    }

    async fn finish_answer_stream(
        &mut self,
        origin: &AnswerOrigin,
        destination: Option<&SessionId>,
    ) -> CoreResult<()> {
        let focused_touched = self.model.focused_session_id.as_deref()
            == Some(origin.session_id.0.as_str())
            || (destination != Some(&origin.session_id)
                && self.model.route_is_focused(destination));
        let visible = focused_touched && self.model.transcript_overlay_clear();
        self.model.finish_answer_stream(origin, destination);
        if visible {
            self.draw()?;
        }
        Ok(())
    }

    async fn finish_turn_stream(
        &mut self,
        session_id: Option<&SessionId>,
        turn_id: &TurnId,
    ) -> CoreResult<()> {
        self.model.finish_turn_stream_for_session(session_id, turn_id);
        Ok(())
    }

    async fn finish_session_block(
        &mut self,
        session_id: Option<&SessionId>,
    ) -> CoreResult<()> {
        let visible =
            self.model.transcript_overlay_clear() && self.model.route_is_focused(session_id);
        self.model.finish_session_block(session_id);
        if visible {
            self.draw()?;
        }
        Ok(())
    }

    async fn show_prompt(&mut self, prompt: &str) -> CoreResult<()> {
        let prompt_explicit = self.model.prompt_explicit;
        let changed = self.model.prompt != prompt;
        self.model.set_prompt(prompt, prompt_explicit);
        if changed && self.model.transcript_overlay_clear() {
            self.draw()?;
        }
        Ok(())
    }

    fn set_input_preview_generation(&mut self, generation: Option<u64>) {
        *self
            .input_preview_generation
            .lock()
            .expect("input preview generation lock is not poisoned") = generation;
    }

    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> {
        const MAX_COALESCED_WHEEL_SCROLLS: usize = 1_024;
        let mut pending: Option<TerminalInput> = None;
        let mut yield_after_scroll = false;
        loop {
            let input = match pending.take() {
                Some(input) => input,
                None => {
                    let deferred = if self.model.approval.is_none() {
                        self.model.approval_deferred.pop_front()
                    } else {
                        None
                    };
                    match deferred {
                        Some(input) => input,
                        None => match self.keys.recv().await {
                            Some(input) => input,
                            None => return Ok(None),
                        },
                    }
                },
            };
            if self.model.approval.is_some() {
                match input {
                    TerminalInput::ApprovalKey { key, generation } => {
                        let armed = *self.model.approval_receipt.lock().expect("approval receipt lock is not poisoned");
                        if armed == Some(generation) {
                            if let Some(event) = self.handle_approval_key(key)? {
                                return Ok(Some(event));
                            }
                        }
                    }
                    TerminalInput::ApprovalPaste { text, generation } => {
                        let armed = *self.model.approval_receipt.lock().expect("approval receipt lock is not poisoned");
                        if armed == Some(generation) {
                            if let Some(advice) = self.model.approval.as_mut().and_then(|approval| approval.advice.as_mut()) {
                                advice.push_str(&text);
                                self.draw()?;
                            }
                        }
                    }
                    TerminalInput::Key(_) | TerminalInput::KeyReceived { .. } | TerminalInput::Paste(_) => {
                        self.model.approval_deferred.push_back(input);
                    }
                    TerminalInput::Resize { .. } => self.draw()?,
                    TerminalInput::MouseScroll(_) | TerminalInput::MouseDown(_) => {}
                }
                continue;
            }
            match input {
                TerminalInput::MouseScroll(scroll_up) => {
                    yield_after_scroll = true;
                    if self.mouse_capture_enabled {
                        let mut moved = self.model.handle_mouse_scroll(scroll_up);
                        let mut coalesced = 1;
                        let mut channel_closed = false;
                        while coalesced < MAX_COALESCED_WHEEL_SCROLLS {
                            match self.keys.try_recv() {
                                Ok(TerminalInput::MouseScroll(scroll_up)) => {
                                    moved |= self.model.handle_mouse_scroll(scroll_up);
                                    coalesced += 1;
                                }
                                Ok(other) => {
                                    pending = Some(other);
                                    break;
                                }
                                Err(mpsc::error::TryRecvError::Empty) => break,
                                Err(mpsc::error::TryRecvError::Disconnected) => {
                                    channel_closed = true;
                                    break;
                                }
                            }
                        }
                        if moved {
                            self.draw()?;
                        }
                        if channel_closed {
                            return Ok(None);
                        }
                    }
                }
                TerminalInput::MouseDown(mouse) => {
                    if self.mouse_capture_enabled && self.model.handle_mouse_down(mouse) {
                        self.draw()?;
                    }
                }
                TerminalInput::Key(key) => {
                    if let Some(event) = self.handle_key_input(key, None)? {
                        return Ok(Some(event));
                    }
                }
                TerminalInput::KeyReceived {
                    key,
                    preview_generation,
                } => {
                    if let Some(event) = self.handle_key_input(key, preview_generation)? {
                        return Ok(Some(event));
                    }
                }
                TerminalInput::ApprovalKey { .. } | TerminalInput::ApprovalPaste { .. } => {}
                TerminalInput::Paste(text) => {
                    let input_revision = self.model.input_revision;
                    let _ = self.model.take_input_refresh_pending();
                    if self.model.handle_paste(text) {
                        self.draw()?;
                        if self.model.input_revision != input_revision
                            && self.model.take_input_refresh_pending()
                        {
                            return Ok(Some(InputEvent::InputChanged(
                                self.model.input.clone(),
                            )));
                        }
                    }
                }
                TerminalInput::Resize { .. } => self.draw()?,
            }
            // Yield only while no prefetched event is held, so cancelling this future at the
            // yield cannot drop a key or other event already removed from the channel.
            if yield_after_scroll && pending.is_none() {
                yield_after_scroll = false;
                tokio::task::yield_now().await;
            }
        }
    }

    fn prepare_prompt(&mut self, view: &UiView<'_>) -> CoreResult<()> {
        self.model
            .set_prompt(&view.config.cli.prompt, view.prompt_explicit);
        Ok(())
    }
    fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()> {
        let mouse_capture_enabled = view.config.cli.enable_mouse_scroll;
        if mouse_capture_enabled != self.mouse_capture_enabled {
            if !cfg!(test) {
                if mouse_capture_enabled {
                    execute!(std::io::stdout(), EnableMouseCapture)?;
                } else {
                    execute!(std::io::stdout(), DisableMouseCapture)?;
                }
            }
            self.mouse_capture_enabled = mouse_capture_enabled;
        }
        let changed = self.model.apply_view(view) || !self.model.has_rendered;
        if changed {
            self.draw()?;
        }
        Ok(())
    }
}

fn spawn_key_reader(
    sender: mpsc::UnboundedSender<TerminalInput>,
    stop: Arc<AtomicBool>,
    input_preview_generation: Arc<Mutex<Option<u64>>>,
    approval_receipt: Arc<Mutex<Option<u64>>>,
) -> CoreResult<std::thread::JoinHandle<()>> {
    // The join handle is owned by `TerminalGuard`, which stops and joins this thread before
    // restoring the terminal; `TuiSurface::drop` flips the stop flag first.
    const POLL_TIMEOUT: Duration = Duration::from_millis(50);
    let handle = std::thread::Builder::new()
        .name("rcode-frontend-cli-tui-input".to_string())
        .spawn(move || loop {
            if stop.load(Ordering::Relaxed) {
                break;
            }
            let ready = match crossterm::event::poll(POLL_TIMEOUT) {
                Ok(ready) => ready,
                Err(_) => break,
            };
            if stop.load(Ordering::Relaxed) {
                break;
            }
            if !ready {
                continue;
            }
            let generation = input_preview_generation
                .lock()
                .expect("input preview generation lock is not poisoned");
            let approval = approval_receipt.lock().expect("approval receipt lock is not poisoned");
            if stop.load(Ordering::Relaxed) {
                break;
            }
            let event = match crossterm::event::read() {
                Ok(event) => event,
                Err(_) => break,
            };
            let preview_generation = *generation;
            let approval_generation = *approval;
            drop(approval);
            drop(generation);
            let input = match (event, approval_generation) {
                (Event::Key(key), Some(generation)) => Some(TerminalInput::ApprovalKey { key, generation }),
                (Event::Paste(text), Some(generation)) => Some(TerminalInput::ApprovalPaste { text, generation }),
                (event, _) => terminal_input_from_event_with_generation(event, preview_generation),
            };
            if let Some(input) = input {
                if sender.send(input).is_err() {
                    break;
                }
            }
        })?;
    Ok(handle)
}

fn terminal_input_from_event(event: Event) -> Option<TerminalInput> {
    match event {
        Event::Key(key) => Some(TerminalInput::Key(key)),
        Event::Paste(text) => Some(TerminalInput::Paste(text)),
        Event::Mouse(mouse) => mouse_scroll_input(mouse),
        Event::Resize(width, height) => Some(TerminalInput::Resize {
            _width: width,
            _height: height,
        }),
        _ => None,
    }
}

fn terminal_input_from_event_with_generation(
    event: Event,
    preview_generation: Option<u64>,
) -> Option<TerminalInput> {
    match event {
        Event::Key(key) => Some(TerminalInput::KeyReceived {
            key,
            preview_generation,
        }),
        event => terminal_input_from_event(event),
    }
}

fn mouse_scroll_input(mouse: MouseEvent) -> Option<TerminalInput> {
    match mouse.kind {
        MouseEventKind::ScrollUp => Some(TerminalInput::MouseScroll(true)),
        MouseEventKind::Down(_) => Some(TerminalInput::MouseDown(mouse)),
        MouseEventKind::ScrollDown => Some(TerminalInput::MouseScroll(false)),
        _ => None,
    }
}

/// RAII terminal state guard; stops and joins the input reader, then restores raw mode and the
/// alternate screen on every exit path including panics (`CLI-EXC-04`).
struct TerminalGuard {
    active: bool,
    keyboard_enhancement: bool,
    bracketed_paste: bool,
    reader: Option<(Arc<AtomicBool>, std::thread::JoinHandle<()>)>,
}

impl TerminalGuard {
    fn enter() -> std::io::Result<Self> {
        crossterm::terminal::enable_raw_mode()?;
        let mut guard = Self {
            active: true,
            keyboard_enhancement: false,
            bracketed_paste: false,
            reader: None,
        };
        let mut stdout = std::io::stdout();
        if let Err(error) = execute!(stdout, EnterAlternateScreen, Hide) {
            guard.restore();
            return Err(error);
        }
        guard.bracketed_paste = true;
        let _ = execute!(stdout, EnableBracketedPaste);
        guard.keyboard_enhancement = execute!(
            stdout,
            PushKeyboardEnhancementFlags(KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES)
        )
        .is_ok();
        Ok(guard)
    }

    fn restore(&mut self) {
        if let Some((stop, reader)) = self.reader.take() {
            stop.store(true, Ordering::Relaxed);
            let _ = reader.join();
        }
        if !self.active {
            return;
        }
        self.active = false;
        let mut stdout = std::io::stdout();
        if self.bracketed_paste {
            self.bracketed_paste = false;
            let _ = execute!(stdout, DisableBracketedPaste);
        }
        if self.keyboard_enhancement {
            self.keyboard_enhancement = false;
            let _ = execute!(stdout, PopKeyboardEnhancementFlags);
        }
        let _ = execute!(
            stdout,
            DisableMouseCapture,
            crossterm::cursor::Show,
            LeaveAlternateScreen
        );
        let _ = crossterm::terminal::disable_raw_mode();
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        self.restore();
    }
}

#[cfg(test)]
mod private_view_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use super::transcript_reading::TranscriptReading;
    use ratatui::backend::TestBackend;
    use ratatui::buffer::Buffer;
    use rcode_protocol::{SessionMeta, SessionReplayChildReply};
    use std::collections::{BTreeMap, HashMap, HashSet};
    #[cfg(unix)]
    use std::process::{Command, Stdio};
    #[cfg(unix)]
    use tokio::sync::oneshot;
    #[cfg(unix)]
    use tokio::task::LocalSet;

    fn session(id: &str, title: Option<&str>) -> SessionMeta {
        SessionMeta {
            session_id: rcode_protocol::SessionId::new(id),
            title: title.map(str::to_string),
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
            directory: None,
        }
    }

    fn session_in_directory(id: &str, title: Option<&str>, directory: &str) -> SessionMeta {
        let mut session = session(id, title);
        session.directory = Some(std::path::PathBuf::from(directory));
        session
    }

    fn scope_id() -> ScopeId {
        rcode_core::Scope::new_root(rcode_core::ConfigDocument::new()).id()
    }

    fn answer_origin(
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        turn_scope: ScopeId,
    ) -> AnswerOrigin {
        AnswerOrigin {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_scope,
            turn_id: turn_id.clone(),
            llm_call_id: None,
        }
    }

    fn identified_answer_origin(
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        turn_scope: ScopeId,
        llm_call_id: u64,
    ) -> AnswerOrigin {
        AnswerOrigin {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_scope,
            turn_id: turn_id.clone(),
            llm_call_id: Some(llm_call_id),
        }
    }

    fn root_anchor(
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        record_id: &str,
        kind: TurnDisplayAnchorKind,
    ) -> TurnDisplayAnchor {
        TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            record_id: record_id.to_string(),
            root_record_id: record_id.to_string(),
            parent_record_id: None,
            parent_agent_id: None,
            kind,
            root_reply_ordinal: None,
        }
    }

    fn child_anchor(
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        record_id: &str,
        root_record_id: &str,
        parent_agent_id: &AgentId,
        ordinal: u64,
    ) -> TurnDisplayAnchor {
        TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            record_id: record_id.to_string(),
            root_record_id: root_record_id.to_string(),
            parent_record_id: Some(root_record_id.to_string()),
            parent_agent_id: Some(parent_agent_id.clone()),
            kind: TurnDisplayAnchorKind::FinalReply,
            root_reply_ordinal: Some(ordinal),
        }
    }

    fn replay_message(
        role: rcode_protocol::Role,
        content: &str,
        anchor: Option<TurnDisplayAnchor>,
    ) -> rcode_protocol::DialogMessage {
        let mut extra = serde_json::Map::new();
        if let Some(anchor) = anchor {
            extra.insert(
                rcode_protocol::TURN_DISPLAY_ANCHOR_KEY.to_string(),
                serde_json::to_value(anchor).expect("serializes display anchor"),
            );
        }
        rcode_protocol::DialogMessage {
            role,
            content: content.to_string(),
            tool_calls: Vec::new(),
            tool_call_id: None,
            timestamp_ms: 1,
            extra,
        }
    }

    fn footer_metrics(anchor: &TurnDisplayAnchor, output_tokens: u64) -> TurnMetricsView {
        let mut totals = rcode_protocol::TurnMetricsTotals {
            completed_responses: 1,
            ..Default::default()
        };
        totals.output_tokens = rcode_protocol::TurnMetricCount {
            known_sum: output_tokens,
            reported_responses: 1,
            overflowed: false,
        };
        TurnMetricsView {
            record: rcode_protocol::TurnMetricsRecord {
                record_id: anchor.record_id.clone(),
                parent_record_id: anchor.parent_record_id.clone(),
                agent_id: anchor.agent_id.clone(),
                turn_id: anchor.turn_id.clone(),
                status: rcode_protocol::TurnCompletionStatus::Completed,
                completed_at_ms: 1_700_000_000_000,
                duration_ms: 1_000,
                totals,
                intervals: Vec::new(),
            },
            total_tokens: None,
        }
    }

    fn measured_footer_metrics(
        anchor: &TurnDisplayAnchor,
        output_tokens: u64,
        request_duration_ns: u64,
    ) -> TurnMetricsView {
        let mut metrics = footer_metrics(anchor, output_tokens);
        metrics.record.totals.request_output = Some(rcode_protocol::TurnRequestOutputMetrics {
            output_tokens,
            duration_ns: request_duration_ns,
            reported_responses: 1,
            overflowed: false,
        });
        metrics
    }

    fn interval_totals(output_tokens: u64) -> rcode_protocol::TurnMetricsTotals {
        let mut totals = rcode_protocol::TurnMetricsTotals {
            completed_responses: 1,
            ..Default::default()
        };
        totals.output_tokens = rcode_protocol::TurnMetricCount {
            known_sum: output_tokens,
            reported_responses: 1,
            overflowed: false,
        };
        totals
    }

    fn turn_interval(
        record_id: &str,
        index: u32,
        tool_execution_id: Option<&str>,
        output_tokens: u64,
        duration_ms: u64,
    ) -> rcode_protocol::TurnInterval {
        rcode_protocol::TurnInterval {
            record_id: record_id.to_string(),
            index,
            tool_execution_id: tool_execution_id.map(str::to_string),
            duration_ms,
            completed_at_ms: 1_700_000_000_000 + u64::from(index),
            totals: interval_totals(output_tokens),
        }
    }

    fn interval_metrics(
        record_id: &str,
        parent_record_id: Option<&str>,
        agent_id: &AgentId,
        turn_id: &TurnId,
        intervals: Vec<rcode_protocol::TurnInterval>,
        whole_output_tokens: u64,
    ) -> TurnMetricsView {
        TurnMetricsView {
            record: rcode_protocol::TurnMetricsRecord {
                record_id: record_id.to_string(),
                parent_record_id: parent_record_id.map(str::to_string),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                status: rcode_protocol::TurnCompletionStatus::Completed,
                completed_at_ms: 1_700_000_000_000,
                duration_ms: 1_000,
                totals: interval_totals(whole_output_tokens),
                intervals,
            },
            total_tokens: None,
        }
    }

    fn tool_presentation_snapshot(
        session_id: &SessionId,
        execution_id: &str,
        call_id: &str,
        revision: u64,
        mode: ToolPresentationMode,
        status: ToolPresentationStatus,
        content: Option<&str>,
    ) -> ToolPresentation {
        ToolPresentation {
            session_id: session_id.clone(),
            agent_id: AgentId::new("tool-agent"),
            turn_id: TurnId::new("tool-turn"),
            execution_id: execution_id.to_string(),
            call_id: call_id.to_string(),
            name: "read_file".to_string(),
            title: "Read file".to_string(),
            summary: "read a file".to_string(),
            is_root: true,
            truncated: false,
            revision,
            mode,
            status,
            references: Vec::new(),
            parent_execution_id: None,
            content: content.map(str::to_string),
            preview: None,
            result_markdown: None,
            result_max_lines: None,
            result_header_suffix: None,
            hook_rewritten: false,
            duration_ms: None,
            turn_interval: None,
        }
    }


    fn footer_tool_presentation(
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        execution_id: &str,
        call_id: &str,
        title: &str,
        name: &str,
        status: ToolPresentationStatus,
        revision: u64,
    ) -> ToolPresentation {
        let mut presentation = tool_presentation_snapshot(
            session_id,
            execution_id,
            call_id,
            revision,
            ToolPresentationMode::Collapsible,
            status,
            None,
        );
        presentation.agent_id = agent_id.clone();
        presentation.turn_id = turn_id.clone();
        presentation.title = title.to_string();
        presentation.name = name.to_string();
        presentation.summary = crate::display::tool_status_label(status).to_string();
        presentation
    }

    fn test_surface_with_templates(
        config: &CliConfig,
        shared: &SharedFrontendTemplates,
    ) -> TuiSurface<TestBackend> {
        test_surface_sized(config, shared, 40, 12)
    }
    fn test_surface_sized(
        config: &CliConfig,
        shared: &SharedFrontendTemplates,
        width: u16,
        height: u16,
    ) -> TuiSurface<TestBackend> {
        let terminal = Terminal::new(TestBackend::new(width, height)).expect("test terminal");
        let (_sender, keys) = mpsc::unbounded_channel();
        TuiSurface {
            terminal,
            model: TuiModel::new_with_templates(config, shared),
            keys,
            stop: Arc::new(AtomicBool::new(false)),
            input_preview_generation: Arc::new(Mutex::new(None)),
            mouse_capture_enabled: false,
            _guard: None,
        }
    }
    fn surface_rows(surface: &TuiSurface<TestBackend>) -> Vec<String> {
        let buffer = surface.terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|row| content_row_text(buffer, row))
            .collect()
    }
    fn assert_visible_tail_after(rows: &[String], text: &str) {
        let row = rows
            .iter()
            .position(|row| row == text)
            .unwrap_or_else(|| panic!("missing visible row {text:?}"));
        assert_eq!(
            rows.get(row + 1).map(String::as_str),
            Some(""),
            "visible row {text:?} has one generated trailing blank"
        );
    }

    fn assert_model_tail_after(model: &TuiModel, text: &str, width: usize) {
        assert_visible_tail_after(&transcript_text(model, width), text);
    }

    fn assert_test_backend_tail(surface: &TuiSurface<TestBackend>, text: &str) {
        let buffer = surface.terminal.backend().buffer();
        let rows = (0..buffer.area.height)
            .map(|row| content_row_text(buffer, row))
            .collect::<Vec<_>>();
        assert_visible_tail_after(&rows, text);
    }

    async fn write_partial_surface_turn(
        surface: &mut TuiSurface<TestBackend>,
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        thinking: &str,
        answer: &str,
    ) -> AnswerOrigin {
        surface
            .write_thinking(&LlmThinkingChunkEvent {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                delta: thinking.to_string(),
            })
            .await
            .expect("writes partial thinking");
        let origin = answer_origin(session_id, agent_id, turn_id, scope_id());
        assert!(surface
            .write_answer(&origin, Some(session_id), answer, true)
            .await
            .expect("writes partial answer")
            .is_some());
        origin
    }
    fn shared_test_command_specs() -> Vec<rcode_protocol::CommandSpec> {
        crate::commands::completion_specs(None, true)
    }

    fn apply_test_view(
        model: &mut TuiModel,
        config: &CliConfig,
        sessions: &[SessionMeta],
        history: &[Arc<str>],
    ) {
        let status_items = BTreeMap::new();
        apply_test_view_with_status(
            model,
            config,
            sessions,
            history,
            false,
            &status_items,
        );
    }
    fn apply_test_view_with_model_catalog(
        model: &mut TuiModel,
        config: &CliConfig,
        model_catalog: Arc<rcode_protocol::ModelCatalogCompletionCandidates>,
    ) {
        let resolved = ResolvedFrontendConfig {
            cli: config.clone(),
            shared: SharedFrontendTemplates::default(),
        };
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let status_items = BTreeMap::new();
        let command_specs = shared_test_command_specs();
        let sessions: &[SessionMeta] = &[];
        let view = UiView {
            config: &resolved,
            command_specs: &command_specs,
            command_inputs: Arc::new(Default::default()),
            registered_caller_spellings: &HashSet::new(),
            model_catalog,
            sessions,
            preferred_session_directory: None,
            focused: None,
            history: &[],
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit: false,
            status_items: &status_items,
            tool_summaries: &[],
            show_thinking: false,
            tool_result_mode: resolved.cli.tool_result_mode,
        };
        model.apply_view(&view);
    }


    fn apply_test_view_with_preferred_directory(
        model: &mut TuiModel,
        config: &CliConfig,
        sessions: &[SessionMeta],
        preferred_session_directory: Option<&std::path::Path>,
    ) {
        let resolved = ResolvedFrontendConfig {
            cli: config.clone(),
            shared: SharedFrontendTemplates::default(),
        };
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let status_items = BTreeMap::new();
        let command_specs = shared_test_command_specs();
        let view = UiView {
            config: &resolved,
            command_specs: &command_specs,
            command_inputs: Arc::new(Default::default()),
            model_catalog: Arc::new(Default::default()),
            registered_caller_spellings: &HashSet::new(),
            sessions,
            preferred_session_directory,
            focused: None,
            history: &[],
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit: false,
            status_items: &status_items,
            tool_summaries: &[],
            show_thinking: false,
            tool_result_mode: resolved.cli.tool_result_mode,
        };
        model.apply_view(&view);
    }


    fn apply_test_view_with_status(
        model: &mut TuiModel,
        config: &CliConfig,
        sessions: &[SessionMeta],
        history: &[Arc<str>],
        prompt_explicit: bool,
        status_items: &BTreeMap<String, String>,
    ) {
        apply_test_view_with_shared_status(
            model,
            config,
            &SharedFrontendTemplates::default(),
            sessions,
            history,
            prompt_explicit,
            status_items,
        );
    }

    fn apply_test_view_with_shared_status(
        model: &mut TuiModel,
        config: &CliConfig,
        shared: &SharedFrontendTemplates,
        sessions: &[SessionMeta],
        history: &[Arc<str>],
        prompt_explicit: bool,
        status_items: &BTreeMap<String, String>,
    ) {
        let resolved = ResolvedFrontendConfig {
            cli: config.clone(),
            shared: shared.clone(),
        };
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let command_specs = shared_test_command_specs();
        let view = UiView {
            config: &resolved,
            command_specs: &command_specs,
            command_inputs: Arc::new(Default::default()),
            model_catalog: Arc::new(Default::default()),
            registered_caller_spellings: &HashSet::new(),
            sessions,
            preferred_session_directory: None,
            focused: None,
            history,
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit,
            status_items,
            tool_summaries: &[],
            show_thinking: false,
            tool_result_mode: resolved.cli.tool_result_mode,
        };
        model.apply_view(&view);
    }

    fn apply_thinking_view(
        model: &mut TuiModel,
        config: &CliConfig,
        sessions: &[SessionMeta],
        focused: Option<&SessionId>,
        show_thinking: bool,
    ) {
        apply_thinking_view_with_templates(
            model,
            config,
            &SharedFrontendTemplates::default(),
            sessions,
            focused,
            show_thinking,
        );
    }

    fn apply_thinking_view_with_templates(
        model: &mut TuiModel,
        config: &CliConfig,
        shared: &SharedFrontendTemplates,
        sessions: &[SessionMeta],
        focused: Option<&SessionId>,
        show_thinking: bool,
    ) {
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let status_items = BTreeMap::new();
        let command_specs = shared_test_command_specs();
        let resolved = ResolvedFrontendConfig {
            cli: config.clone(),
            shared: shared.clone(),
        };
        let view = UiView {
            config: &resolved,
            command_specs: &command_specs,
            command_inputs: Arc::new(Default::default()),
            model_catalog: Arc::new(Default::default()),
            registered_caller_spellings: &HashSet::new(),
            sessions,
            focused,
            preferred_session_directory: None,
            history: &[],
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit: false,
            status_items: &status_items,
            tool_summaries: &[],
            show_thinking,
            tool_result_mode: resolved.cli.tool_result_mode,
        };
        model.apply_view(&view);
    }

    fn type_input(model: &mut TuiModel, input: &str) {
        for character in input.chars() {
            assert_eq!(
                model.handle_key(&KeyEvent::new(
                    KeyCode::Char(character),
                    KeyModifiers::NONE
                )),
                ModelKeyOutcome::Consumed
            );
        }
    }


    fn render_buffer(model: &mut TuiModel) -> Buffer {
        render_buffer_at(model, 80, 16)
    }

    fn render_buffer_at(model: &mut TuiModel, width: u16, height: u16) -> Buffer {
        let backend = TestBackend::new(width, height);
        let mut terminal = Terminal::new(backend).expect("test terminal");
        terminal
            .draw(|frame| model.render(frame))
            .expect("renders to the test backend");
        terminal.backend().buffer().clone()
    }
    fn render_transcript_rows(
        model: &mut TuiModel,
        width: u16,
        height: u16,
    ) -> Vec<String> {
        let buffer = render_transcript_buffer(model, width, height);
        (0..buffer.area.height)
            .map(|row| content_row_text(&buffer, row))
            .collect()
    }

    fn render_transcript_buffer(model: &mut TuiModel, width: u16, height: u16) -> Buffer {
        let backend = TestBackend::new(width, height);
        let mut terminal = Terminal::new(backend).expect("transcript test terminal");
        terminal
            .draw(|frame| {
                let area = frame.area();
                model.viewport_width = usize::from(area.width);
                model.render_transcript(frame, area)
            })
            .expect("renders transcript to the test backend");
        terminal.backend().buffer().clone()
    }

    fn manual_transcript_anchor(model: &TuiModel) -> (u64, usize, usize) {
        match &model.reading {
            TranscriptReading::Manual(anchor) => {
                (anchor.block, anchor.source_line, anchor.visual_row)
            }
            TranscriptReading::FollowTail => panic!("transcript follows its tail"),
        }
    }


    fn buffer_has_color(buffer: &Buffer, color: Color) -> bool {
        (0..buffer.area.height)
            .any(|y| (0..buffer.area.width).any(|x| buffer.cell((x, y)).is_some_and(|cell| cell.fg == color)))
    }

    fn render_text(model: &mut TuiModel) -> String {
        let buffer = render_buffer(model);
        let mut text = String::new();
        for y in 0..buffer.area.height {
            for x in 0..buffer.area.width {
                if let Some(cell) = buffer.cell((x, y)) {
                    text.push_str(cell.symbol());
                }
            }
            text.push('\n');

        }
        text
    }

    fn buffer_row_text(buffer: &Buffer, y: u16) -> String {
        let mut text = String::new();
        for x in 0..buffer.area.width {
            if let Some(cell) = buffer.cell((x, y)) {
                text.push_str(cell.symbol());
            }
        }
        text
    }

    fn content_row_text(buffer: &Buffer, y: u16) -> String {
        let row = buffer_row_text(buffer, y);
        row.strip_prefix(' ').unwrap_or(&row).trim_end().to_string()
    }

    fn buffer_row_has_color(buffer: &Buffer, y: u16, color: Color) -> bool {
        (0..buffer.area.width)
            .any(|x| buffer.cell((x, y)).is_some_and(|cell| cell.fg == color))
    }

    fn transcript_text(model: &TuiModel, width: usize) -> Vec<String> {
        model.transcript_visual_lines(width).into_iter().map(|line| {
            line.spans.iter().map(|span| span.content.as_ref()).collect()
        }).collect()
    }

    fn transcript_styles(model: &TuiModel) -> Vec<Vec<(String, Style)>> {
        model.transcript_visual_lines(80).into_iter().map(|line| {
            line.spans.into_iter().map(|span| (span.content.into_owned(), span.style)).collect()
        }).collect()
    }

    #[tokio::test]
    async fn live_turn_footer_uses_exact_answer_handle_and_status_styles() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec!["{bold}output: {turn_output_tokens} tokens{reset}".to_string()];
        let session_id = SessionId::new("footer-live-session");
        let turn_id = TurnId::new("footer-live-turn");
        let agent_id = AgentId::new("footer-live-agent");
        let origin = answer_origin(&session_id, &agent_id, &turn_id, scope_id());
        let anchor = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "footer-live-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let other_agent = AgentId::new("other-agent");
        let other_origin = answer_origin(&session_id, &other_agent, &turn_id, scope_id());
        let other_anchor = root_anchor(
            &session_id,
            &other_agent,
            &turn_id,
            "other-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let reused_origin = answer_origin(&session_id, &agent_id, &turn_id, scope_id());
        let reused_anchor = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "footer-live-reused-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let mut surface = test_surface_with_templates(&config, &shared);
        surface.model.focus_session(Some(&session_id));
        let handle = surface
            .write_answer(&origin, Some(&session_id), "A", true)
            .await
            .expect("writes the first answer")
            .expect("first answer handle");
        let other_handle = surface
            .write_answer(&other_origin, Some(&session_id), "B", true)
            .await
            .expect("writes the colliding turn's other answer")
            .expect("second answer handle");
        let continued_handle = surface
            .write_answer(&origin, Some(&session_id), "1", true)
            .await
            .expect("continues the first answer")
            .expect("first answer handle remains available");
        let other_continued_handle = surface
            .write_answer(&other_origin, Some(&session_id), "2", true)
            .await
            .expect("continues the second answer")
            .expect("second answer handle remains available");
        let reused_handle = surface
            .write_answer(&reused_origin, Some(&session_id), "C", true)
            .await
            .expect("starts a reused turn in a distinct scope")
            .expect("reused turn answer handle");
        assert_eq!(continued_handle.block_id, handle.block_id);
        assert_eq!(other_continued_handle.block_id, other_handle.block_id);
        assert_ne!(handle.block_id, other_handle.block_id);
        assert_ne!(handle.block_id, reused_handle.block_id);

        surface
            .finish_answer_stream(&origin, Some(&session_id))
            .await
            .expect("finishes only the first scoped answer");
        let other_key = AnswerStreamKey {
            agent_id: Some(other_agent.clone()),
            turn_scope: Some(other_origin.turn_scope),
            turn_id: turn_id.clone(),
            llm_call_id: None,
        };
        let reused_key = AnswerStreamKey {
            agent_id: Some(agent_id.clone()),
            turn_scope: Some(reused_origin.turn_scope),
            turn_id: turn_id.clone(),
            llm_call_id: None,
        };
        assert!(!surface.model.streams.answers.contains_key(&AnswerStreamKey {
            agent_id: Some(agent_id.clone()),
            turn_scope: Some(origin.turn_scope),
            turn_id: turn_id.clone(),
            llm_call_id: None,
        }));
        assert!(surface.model.streams.answers.contains_key(&other_key));
        assert!(surface.model.streams.answers.contains_key(&reused_key));
        surface
            .finish_answer_stream(&other_origin, Some(&session_id))
            .await
            .expect("finishes the other agent's scoped answer");
        assert!(surface.model.streams.answers.contains_key(&reused_key));
        surface
            .finish_answer_stream(&reused_origin, Some(&session_id))
            .await
            .expect("finishes the reused turn's distinct scope");

        assert!(!surface
            .mark_final_reply(&handle, other_anchor.clone(), "A1")
            .await
            .expect("rejects another agent's final reply"));
        assert!(!surface
            .mark_final_reply(&other_handle, anchor.clone(), "B2")
            .await
            .expect("rejects another block's final reply"));
        assert!(!surface
            .mark_final_reply(&reused_handle, reused_anchor, "rewritten")
            .await
            .expect("rejects output that differs from the accepted final"));
        assert!(surface
            .mark_final_reply(&handle, anchor.clone(), "A1")
            .await
            .expect("marks the accepted first reply"));
        assert!(surface
            .mark_final_reply(&handle, anchor.clone(), "A1")
            .await
            .expect("repeated completion is idempotent"));
        assert!(surface
            .mark_final_reply(&other_handle, other_anchor.clone(), "B2")
            .await
            .expect("marks the accepted second reply"));
        surface
            .hydrate_turn_footer_metrics(&session_id, vec![footer_metrics(&anchor, 123)])
            .await
            .expect("hydrates the first exact metric");
        let first_projection = transcript_text(&surface.model, 20);
        assert!(first_projection.iter().any(|line| line == "output: 123 tokens"));
        assert!(!first_projection.iter().any(|line| line == "output: 456 tokens"));
        surface
            .hydrate_turn_footer_metrics(
                &session_id,
                vec![footer_metrics(&other_anchor, 456)],
            )
            .await
            .expect("hydrates a disjoint exact metric");
        surface
            .finish_session_block(Some(&session_id))
            .await
            .expect("finishes the transcript block");

        assert_eq!(
            transcript_text(&surface.model, 20),
            vec![
                "A1",
                "",
                "output: 123 tokens",
                "",
                "B2",
                "",
                "output: 456 tokens",
                "",
                "C",
                "",
            ]
        );
        let rendered = surface.model.transcript_visual_lines(20);
        for row in [2, 6] {
            assert!(rendered[row]
                .spans
                .iter()
                .any(|span| span.style.add_modifier.contains(Modifier::BOLD)));
        }
        let buffer = render_buffer_at(&mut surface.model, 20, 13);
        assert_eq!(content_row_text(&buffer, 0), "A1");
        assert_eq!(content_row_text(&buffer, 1), "");
        assert_eq!(content_row_text(&buffer, 2), "output: 123 tokens");
        assert_eq!(content_row_text(&buffer, 3), "");
        assert_eq!(content_row_text(&buffer, 4), "B2");
        assert_eq!(content_row_text(&buffer, 5), "");
        assert_eq!(content_row_text(&buffer, 6), "output: 456 tokens");
        assert_eq!(content_row_text(&buffer, 7), "");
        assert_eq!(content_row_text(&buffer, 8), "C");
        assert_eq!(content_row_text(&buffer, 9), "");
        for row in [2, 6] {
            assert!(buffer
                .cell((1, row))
                .is_some_and(|cell| cell.modifier.contains(Modifier::BOLD)));
        }
    }

    #[test]
    fn interleaved_scoped_answer_footers_follow_projected_rows() {
        let mut config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        config.show_thinking = true;
        shared.turn_footer = vec!["output: {turn_output_tokens} tokens".to_string()];
        let session_id = SessionId::new("footer-interleaved-session");
        let turn_id = TurnId::new("footer-interleaved-turn");
        let agent_a = AgentId::new("footer-interleaved-agent-a");
        let agent_b = AgentId::new("footer-interleaved-agent-b");
        let origin_a = answer_origin(&session_id, &agent_a, &turn_id, scope_id());
        let origin_b = answer_origin(&session_id, &agent_b, &turn_id, scope_id());
        let anchor_a = root_anchor(
            &session_id,
            &agent_a,
            &turn_id,
            "footer-interleaved-record-a",
            TurnDisplayAnchorKind::FinalReply,
        );
        let anchor_b = root_anchor(
            &session_id,
            &agent_b,
            &turn_id,
            "footer-interleaved-record-b",
            TurnDisplayAnchorKind::FinalReply,
        );
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        model.push_thinking_for_session(&session_id, &turn_id, "reason");
        let (generation, block_a) = model
            .write_answer(&origin_a, Some(&session_id), "alpha\n", true)
            .expect("retains the first answer row");
        let (_, block_b) = model
            .write_answer(&origin_b, Some(&session_id), "bravo\n", true)
            .expect("retains the second answer row");
        model
            .write_answer(&origin_a, Some(&session_id), "alpha-tail\n", true)
            .expect("continues the first answer after the second starts");
        model
            .write_answer(&origin_b, Some(&session_id), "bravo-tail\n", true)
            .expect("continues the second answer after the first continues");
        assert_ne!(block_a, block_b);
        assert_eq!(
            transcript_text(&model, 32),
            vec![
                "reason",
                "",
                "alpha",
                "alpha-tail",
                "",
                "bravo",
                "bravo-tail",
                "",
            ]
        );
        assert!(model.mark_final_reply(
            &session_id,
            generation,
            block_a,
            anchor_a.clone(),
            "alpha\nalpha-tail\n",
        ));
        assert!(model.mark_final_reply(
            &session_id,
            generation,
            block_b,
            anchor_b.clone(),
            "bravo\nbravo-tail\n",
        ));
        model.hydrate_turn_footer_metrics(
            &session_id,
            vec![
                footer_metrics(&anchor_a, 11),
                footer_metrics(&anchor_b, 22),
            ],
        );
        assert_eq!(
            transcript_text(&model, 32),
            vec![
                "reason",
                "",
                "alpha",
                "alpha-tail",
                "",
                "output: 11 tokens",
                "",
                "bravo",
                "bravo-tail",
                "",
                "output: 22 tokens",
                "",
            ]
        );
        model.finish_answer_stream(&origin_a, Some(&session_id));
        model.finish_answer_stream(&origin_b, Some(&session_id));
        model.finish_turn_stream_for_session(Some(&session_id), &turn_id);
        model.finish_session_block(Some(&session_id));

        assert_eq!(
            transcript_text(&model, 32),
            vec![
                "reason",
                "",
                "alpha",
                "alpha-tail",
                "",
                "output: 11 tokens",
                "",
                "bravo",
                "bravo-tail",
                "",
                "output: 22 tokens",
                "",
            ]
        );
        let buffer = render_buffer_at(&mut model, 32, 24);
        let rows = (0..buffer.area.height)
            .map(|row| content_row_text(&buffer, row))
            .collect::<Vec<_>>();
        let row = |text: &str| {
            rows.iter()
                .position(|line| line == text)
                .expect("projected TestBackend row")
        };
        let alpha_tail = row("alpha-tail");
        let footer_a = row("output: 11 tokens");
        let bravo = row("bravo");
        let bravo_tail = row("bravo-tail");
        let footer_b = row("output: 22 tokens");
        assert_eq!(rows[alpha_tail + 1], "");
        assert_eq!(footer_a, alpha_tail + 2);
        assert_eq!(rows[footer_a + 1], "");
        assert!(footer_a < bravo);
        assert_eq!(rows[bravo_tail + 1], "");
        assert_eq!(footer_b, bravo_tail + 2);
        assert_eq!(rows[footer_b + 1], "");
    }


    #[tokio::test]
    async fn live_answer_reconciliation_repairs_interleaved_fenced_answer_before_normal_anchor() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer.clear();
        let session_id = SessionId::new("reconcile-live-session");
        let turn_id = TurnId::new("reconcile-live-turn");
        let agent_a = AgentId::new("reconcile-live-agent-a");
        let agent_b = AgentId::new("reconcile-live-agent-b");
        let scope = scope_id();
        let origin_a = identified_answer_origin(&session_id, &agent_a, &turn_id, scope, 1);
        let origin_b = identified_answer_origin(&session_id, &agent_b, &turn_id, scope, 2);
        let accepted = "```rust\nfn main() {}\n```\nDone\n";
        let mut surface = test_surface_with_templates(&config, &shared);
        surface.model.focus_session(Some(&session_id));

        let handle = surface
            .write_answer(&origin_a, Some(&session_id), "```rust\n", true)
            .await
            .expect("writes the first answer fragment")
            .expect("retains the first answer handle");
        surface
            .write_answer(&origin_b, Some(&session_id), "sibling\n", true)
            .await
            .expect("writes the interleaved sibling");
        surface
            .write_answer(&origin_a, Some(&session_id), "fn main() {}", true)
            .await
            .expect("continues the first answer without its closing fence");

        let old_source = surface
            .model
            .lines
            .iter()
            .filter(|line| line.block == Some(handle.block_id))
            .map(|line| line.text.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            old_source,
            vec!["```rust".to_string(), "fn main() {}".to_string()]
        );
        assert!(!surface.model.streams.answer_blocks[&handle.block_id]
            .source_ends_with_newline);
        let key = AnswerStreamKey {
            agent_id: Some(agent_a.clone()),
            turn_scope: Some(scope),
            turn_id: turn_id.clone(),
            llm_call_id: Some(1),
        };
        let original_order = surface.model.streams.answers[&key].display_order;
        let backend_before = {
            let buffer = surface.terminal.backend().buffer();
            (0..buffer.area.height)
                .map(|row| buffer_row_text(buffer, row).trim_end().to_string())
                .collect::<Vec<_>>()
        };

        assert!(surface
            .reconcile_answer_stream(&origin_a, &handle, accepted)
            .await
            .expect("repairs the retained answer"));
        assert_eq!(surface.model.streams.answers[&key].block, handle.block_id);
        assert_eq!(
            surface.model.streams.answers[&key].display_order,
            original_order
        );
        let repaired_source = surface
            .model
            .lines
            .iter()
            .filter(|line| line.block == Some(handle.block_id))
            .map(|line| line.text.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            repaired_source,
            vec![
                "```rust".to_string(),
                "fn main() {}".to_string(),
                "```".to_string(),
                "Done".to_string(),
            ]
        );
        let answer = &surface.model.streams.answer_blocks[&handle.block_id];
        assert!(answer_source_matches(
            &surface.model.lines,
            handle.block_id,
            answer,
            accepted
        ));
        assert!(answer.source_ends_with_newline);
        assert!(!surface.model.streams.answers[&key].open_line);
        let projection = transcript_text(&surface.model, 80);
        let code_row = projection
            .iter()
            .position(|row| row.contains("fn main() {}"))
            .expect("projects the completed code block");
        let done_row = projection
            .iter()
            .position(|row| row == "Done")
            .expect("projects the accepted post-fence text");
        let sibling_row = projection
            .iter()
            .position(|row| row == "sibling")
            .expect("keeps the neighboring answer");
        assert_eq!(
            projection
                .iter()
                .filter(|row| row.contains("fn main() {}"))
                .count(),
            1
        );
        assert!(code_row < done_row && done_row < sibling_row);
        let backend_after_reconcile = {
            let buffer = surface.terminal.backend().buffer();
            (0..buffer.area.height)
                .map(|row| buffer_row_text(buffer, row).trim_end().to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(backend_after_reconcile, backend_before);

        let lines_ptr = surface.model.lines.as_ptr();
        assert!(surface
            .reconcile_answer_stream(&origin_a, &handle, accepted)
            .await
            .expect("accepts already-matching content without rebuilding it"));
        assert_eq!(surface.model.lines.as_ptr(), lines_ptr);

        let anchor = root_anchor(
            &session_id,
            &agent_a,
            &turn_id,
            "reconcile-live-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        assert!(surface
            .mark_final_reply(&handle, anchor.clone(), accepted)
            .await
            .expect("marks the exact repaired final reply"));
        assert!(!surface
            .reconcile_answer_stream(&origin_a, &handle, "overwritten\n")
            .await
            .expect("does not rewrite an already anchored answer"));
        assert_eq!(
            surface.model.streams.answer_blocks[&handle.block_id].anchor.as_ref(),
            Some(&anchor)
        );
        surface
            .finish_answer_stream(&origin_a, Some(&session_id))
            .await
            .expect("closes and draws the repaired answer");

        let buffer = surface.terminal.backend().buffer();
        let rows = (0..buffer.area.height)
            .map(|row| content_row_text(buffer, row))
            .collect::<Vec<_>>();
        let row = |text: &str| {
            rows.iter()
                .position(|line| line == text)
                .expect("rendered TestBackend row")
        };
        assert!(row("fn main() {}") < row("Done"));
        assert!(row("Done") < row("sibling"));
    }

    #[test]
    fn answer_reconciliation_uses_only_exact_parked_origin_and_generation() {
        let config = CliConfig::default();
        let session_id = SessionId::new("reconcile-parked-session");
        let other_session = SessionId::new("reconcile-parked-other");
        let agent_id = AgentId::new("reconcile-parked-agent");
        let turn_id = TurnId::new("reconcile-parked-turn");
        let origin = identified_answer_origin(&session_id, &agent_id, &turn_id, scope_id(), 7);
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session_id));
        let (generation, block_id) = model
            .write_answer(&origin, Some(&session_id), "partial", true)
            .expect("retains the live answer");
        let handle = AnswerOutputHandle {
            session_id: session_id.clone(),
            transcript_id: generation,
            block_id,
        };
        model.focus_session(Some(&other_session));

        let wrong_agent = identified_answer_origin(
            &session_id,
            &AgentId::new("reconcile-wrong-agent"),
            &turn_id,
            origin.turn_scope,
            7,
        );
        let wrong_turn = identified_answer_origin(
            &session_id,
            &agent_id,
            &TurnId::new("reconcile-wrong-turn"),
            origin.turn_scope,
            7,
        );
        let wrong_scope = identified_answer_origin(&session_id, &agent_id, &turn_id, scope_id(), 7);
        let wrong_session = identified_answer_origin(
            &SessionId::new("reconcile-wrong-session"),
            &agent_id,
            &turn_id,
            origin.turn_scope,
            7,
        );
        for wrong_origin in [&wrong_agent, &wrong_turn, &wrong_scope, &wrong_session] {
            assert!(!model.reconcile_answer_stream(wrong_origin, &handle, "complete"));
        }
        assert!(!model
            .session_transcripts
            .contains_key(&wrong_session.session_id.0));
        let parked = model
            .session_transcripts
            .get(&session_id.0)
            .expect("the target transcript remains parked");
        assert!(answer_source_matches(
            &parked.lines,
            block_id,
            &parked.streams.answer_blocks[&block_id],
            "partial"
        ));
        assert!(model.reconcile_answer_stream(&origin, &handle, "complete\n"));
        let parked = model
            .session_transcripts
            .get(&session_id.0)
            .expect("reconciles the existing parked transcript");
        assert!(answer_source_matches(
            &parked.lines,
            block_id,
            &parked.streams.answer_blocks[&block_id],
            "complete\n"
        ));

        model.focus_session(Some(&session_id));
        assert_eq!(transcript_text(&model, 40), vec!["complete", ""]);
        model.focus_session(Some(&other_session));
        model.forget_session(&session_id);
        assert!(!model.session_transcripts.contains_key(&session_id.0));
        assert!(!model.reconcile_answer_stream(&origin, &handle, "stale"));
        assert!(!model.session_transcripts.contains_key(&session_id.0));
        model.focus_session(Some(&session_id));
        assert_ne!(model.transcript_generation, generation);
        assert!(!model.reconcile_answer_stream(&origin, &handle, "stale"));
        assert!(model.lines.is_empty());
    }

    #[test]
    fn answer_reconciliation_rejects_partial_and_over_budget_sources() {
        let config = CliConfig::default();
        let session_id = SessionId::new("reconcile-retention-session");
        let agent_id = AgentId::new("reconcile-retention-agent");
        let turn_id = TurnId::new("reconcile-retention-turn");
        let origin = identified_answer_origin(&session_id, &agent_id, &turn_id, scope_id(), 8);
        let mut partial = TuiModel::new(&config);
        partial.focus_session(Some(&session_id));
        let (generation, block_id) = partial
            .write_answer(&origin, Some(&session_id), "one\ntwo\nthree\n", true)
            .expect("retains the complete initial source");
        let handle = AnswerOutputHandle {
            session_id: session_id.clone(),
            transcript_id: generation,
            block_id,
        };
        let filler = vec!["filler"; MAX_TRANSCRIPT_LINES - 2].join("\n");
        partial.push_for_session(Some(&session_id), OutputKind::Notice, &filler, true);
        assert!(!partial.streams.answer_blocks[&block_id].source_complete);
        let retained_before = partial
            .lines
            .iter()
            .filter(|line| line.block == Some(block_id))
            .map(|line| line.text.clone())
            .collect::<Vec<_>>();
        assert_eq!(retained_before.len(), 2);
        assert!(!partial.reconcile_answer_stream(&origin, &handle, "reconstructed\n"));
        assert_eq!(
            partial
                .lines
                .iter()
                .filter(|line| line.block == Some(block_id))
                .map(|line| line.text.clone())
                .collect::<Vec<_>>(),
            retained_before
        );

        let over_budget_session = SessionId::new("reconcile-over-budget-session");
        let over_budget_origin = identified_answer_origin(
            &over_budget_session,
            &agent_id,
            &turn_id,
            scope_id(),
            9,
        );
        let mut over_budget = TuiModel::new(&config);
        over_budget.focus_session(Some(&over_budget_session));
        let (generation, block_id) = over_budget
            .write_answer(
                &over_budget_origin,
                Some(&over_budget_session),
                "keep",
                true,
            )
            .expect("retains the small live source");
        let handle = AnswerOutputHandle {
            session_id: over_budget_session.clone(),
            transcript_id: generation,
            block_id,
        };
        let too_many_lines = "x\n".repeat(MAX_TRANSCRIPT_LINES + 1);
        assert!(!over_budget.reconcile_answer_stream(
            &over_budget_origin,
            &handle,
            &too_many_lines
        ));
        assert!(!over_budget.reconcile_answer_stream(&over_budget_origin, &handle, ""));
        assert_eq!(over_budget.lines.len(), 1);
        assert!(answer_source_matches(
            &over_budget.lines,
            block_id,
            &over_budget.streams.answer_blocks[&block_id],
            "keep"
        ));
    }

    #[test]
    fn answer_reconciliation_keeps_turn_spacer_after_interleaved_generic_output() {
        let config = CliConfig::default();
        let session_id = SessionId::new("reconcile-spacer-session");
        let agent_id = AgentId::new("reconcile-spacer-agent");
        let turn_id = TurnId::new("reconcile-spacer-turn");
        let origin = identified_answer_origin(&session_id, &agent_id, &turn_id, scope_id(), 10);
        let make_model = |final_fragment: &str| {
            let mut model = TuiModel::new(&config);
            model.focus_session(Some(&session_id));
            let (generation, block_id) = model
                .write_answer(&origin, Some(&session_id), "first\n", true)
                .expect("retains the first answer row");
            model.push_for_session(
                Some(&session_id),
                OutputKind::Notice,
                "generic output\n",
                false,
            );
            model
                .write_answer(&origin, Some(&session_id), final_fragment, true)
                .expect("retains the later answer rows");
            (
                model,
                AnswerOutputHandle {
                    session_id: session_id.clone(),
                    transcript_id: generation,
                    block_id,
                },
            )
        };

        for (partial_tail, complete_tail, accepted) in [
            ("discarded\nfinal\n", "final\n", "first\nfinal\n"),
            ("final\n", "middle\nfinal\n", "first\nmiddle\nfinal\n"),
        ] {
            let (mut partial, handle) = make_model(partial_tail);
            let (mut complete, _) = make_model(complete_tail);
            assert!(partial.reconcile_answer_stream(&origin, &handle, accepted));

            partial.finish_answer_stream(&origin, Some(&session_id));
            partial.finish_turn_stream_for_session(Some(&session_id), &turn_id);
            partial.finish_session_block(Some(&session_id));
            complete.finish_answer_stream(&origin, Some(&session_id));
            complete.finish_turn_stream_for_session(Some(&session_id), &turn_id);
            complete.finish_session_block(Some(&session_id));

            assert_eq!(
                transcript_text(&partial, 80),
                transcript_text(&complete, 80),
                "spacer projection should match the fully delivered answer"
            );
        }
    }

    #[test]
    fn missing_call_completion_keeps_later_call_repair_separate() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer.clear();
        let session_id = SessionId::new("reconcile-calls-session");
        let agent_id = AgentId::new("reconcile-calls-agent");
        let turn_id = TurnId::new("reconcile-calls-turn");
        let turn_scope = scope_id();
        let origin_a =
            identified_answer_origin(&session_id, &agent_id, &turn_id, turn_scope, 101);
        let origin_b =
            identified_answer_origin(&session_id, &agent_id, &turn_id, turn_scope, 102);
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));

        let (generation, block_a) = model
            .write_answer(&origin_a, Some(&session_id), "A partial", true)
            .expect("retains the first call's partial source");
        assert_eq!(
            model.write_answer(&origin_a, Some(&session_id), " A tail", true),
            Some((generation, block_a)),
            "chunks of one identified call share one block"
        );
        let (_, block_b) = model
            .write_answer(&origin_b, Some(&session_id), "B partial", true)
            .expect("retains the later call's partial source");
        assert_ne!(block_a, block_b);
        assert_eq!(
            model.write_answer(&origin_b, Some(&session_id), " B tail", true),
            Some((generation, block_b)),
            "the later call continues only its own block"
        );
        let handle_b = AnswerOutputHandle {
            session_id: session_id.clone(),
            transcript_id: generation,
            block_id: block_b,
        };

        assert!(model.reconcile_answer_stream(&origin_b, &handle_b, "B corrected\n"));
        let source_a = model
            .lines
            .iter()
            .filter(|line| line.block == Some(block_a))
            .map(|line| line.text.as_str())
            .collect::<Vec<_>>();
        let source_b = model
            .lines
            .iter()
            .filter(|line| line.block == Some(block_b))
            .map(|line| line.text.as_str())
            .collect::<Vec<_>>();
        assert_eq!(source_a, vec!["A partial A tail"]);
        assert_eq!(source_b, vec!["B corrected"]);
        let visible = transcript_text(&model, 80);
        assert!(visible.iter().any(|line| line == "A partial A tail"));
        assert!(visible.iter().any(|line| line == "B corrected"));
        assert!(!visible.iter().any(|line| line.contains("B partial")));
        assert!(!visible.iter().any(|line| line.contains("A partial A tailB")));
    }

    #[test]
    fn fallback_legacy_answer_blocks_scoped_repair_but_keeps_exact_footer() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec!["output: {turn_output_tokens} tokens".to_string()];
        let session_id = SessionId::new("reconcile-legacy-session");
        let agent_id = AgentId::new("reconcile-legacy-agent");
        let turn_id = TurnId::new("reconcile-legacy-turn");
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        model.push_turn_for_session(
            Some(&session_id),
            &turn_id,
            OutputKind::Content,
            "legacy fallback",
            true,
        );
        let legacy_block = model.streams.answers[&AnswerStreamKey {
            agent_id: None,
            turn_scope: None,
            turn_id: turn_id.clone(),
            llm_call_id: None,
        }]
            .block;
        let origin = identified_answer_origin(&session_id, &agent_id, &turn_id, scope_id(), 201);
        let (generation, scoped_block) = model
            .write_answer(&origin, Some(&session_id), "scoped partial", true)
            .expect("starts a scoped call after the legacy fallback");
        let handle = AnswerOutputHandle {
            session_id: session_id.clone(),
            transcript_id: generation,
            block_id: scoped_block,
        };
        let legacy_before = model
            .lines
            .iter()
            .filter(|line| line.block == Some(legacy_block))
            .map(|line| line.text.clone())
            .collect::<Vec<_>>();
        assert!(!model.reconcile_answer_stream(&origin, &handle, "scoped corrected"));
        assert_eq!(
            model
                .lines
                .iter()
                .filter(|line| line.block == Some(legacy_block))
                .map(|line| line.text.clone())
                .collect::<Vec<_>>(),
            legacy_before
        );
        assert!(transcript_text(&model, 80)
            .iter()
            .any(|line| line == "legacy fallback"));

        let footer_turn = TurnId::new("reconcile-legacy-footer-turn");
        let footer_origin = answer_origin(&session_id, &agent_id, &footer_turn, scope_id());
        let footer_anchor = root_anchor(
            &session_id,
            &agent_id,
            &footer_turn,
            "reconcile-legacy-footer-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let (generation, footer_block) = model
            .write_answer(&footer_origin, Some(&session_id), "legacy exact answer", false)
            .expect("retains an ID-less exact answer");
        assert!(model.mark_final_reply(
            &session_id,
            generation,
            footer_block,
            footer_anchor.clone(),
            "legacy exact answer",
        ));
        model.hydrate_turn_footer_metrics(
            &session_id,
            vec![footer_metrics(&footer_anchor, 23)],
        );
        assert!(transcript_text(&model, 80)
            .iter()
            .any(|line| line == "output: 23 tokens"));
    }

    #[test]
    fn answer_reconciliation_preserves_carriage_returns_and_terminal_newline() {
        let config = CliConfig::default();
        let session_id = SessionId::new("reconcile-cr-session");
        let agent_id = AgentId::new("reconcile-cr-agent");
        let turn_id = TurnId::new("reconcile-cr-turn");
        let origin = identified_answer_origin(&session_id, &agent_id, &turn_id, scope_id(), 11);
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session_id));
        let (generation, block_id) = model
            .write_answer(&origin, Some(&session_id), "old", true)
            .expect("retains the live answer");
        let handle = AnswerOutputHandle {
            session_id,
            transcript_id: generation,
            block_id,
        };
        let accepted = "first\r\nsecond\r\n";

        assert!(model.reconcile_answer_stream(&origin, &handle, accepted));
        assert_eq!(
            model
                .lines
                .iter()
                .filter(|line| line.block == Some(block_id))
                .map(|line| line.text.as_str())
                .collect::<Vec<_>>(),
            vec!["first\r", "second\r"]
        );
        let answer = &model.streams.answer_blocks[&block_id];
        assert!(answer_source_matches(
            &model.lines,
            block_id,
            answer,
            accepted
        ));
        assert!(answer.source_ends_with_newline);
        assert!(!model.streams.answers[&AnswerStreamKey {
            agent_id: Some(agent_id),
            turn_scope: Some(origin.turn_scope),
            turn_id,
            llm_call_id: Some(11),
        }]
            .open_line);
    }

    #[tokio::test]
    async fn redirected_answer_output_never_receives_a_turn_footer_handle() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.turn_footer = vec!["{turn_output_tokens}".to_string()];
        let origin_session = SessionId::new("footer-origin-session");
        let foreign_session = SessionId::new("footer-foreign-session");
        let agent_id = AgentId::new("footer-redirect-agent");
        let turn_id = TurnId::new("footer-redirect-turn");
        let origin = answer_origin(&origin_session, &agent_id, &turn_id, scope_id());
        let mut surface = test_surface_with_templates(&config, &shared);
        surface.model.focus_session(Some(&origin_session));

        assert!(surface
            .write_answer(
                &origin,
                Some(&foreign_session),
                "foreign transcript answer",
                false,
            )
            .await
            .expect("routes to the foreign session")
            .is_none());
        surface.model.focus_session(Some(&foreign_session));
        assert!(surface
            .write_answer(&origin, None, "global transcript answer", false)
            .await
            .expect("routes without an originating session")
            .is_none());
        let rendered = transcript_text(&surface.model, 80);
        assert!(rendered
            .iter()
            .any(|line| line.contains("foreign transcript answer")));
        assert!(rendered
            .iter()
            .any(|line| line.contains("global transcript answer")));
        assert!(!rendered.iter().any(|line| line.contains("tokens")));
    }

    #[test]
    fn turn_footer_hot_reload_reprojects_parked_data_with_wrapping() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec!["output: {turn_output_tokens} tokens".to_string()];
        let session_id = SessionId::new("footer-parked-session");
        let other_session = SessionId::new("footer-other-session");
        let turn_id = TurnId::new("footer-parked-turn");
        let agent_id = AgentId::new("footer-parked-agent");
        let origin = answer_origin(&session_id, &agent_id, &turn_id, scope_id());
        let anchor = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "footer-parked-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        let (generation, block) = model
            .write_answer(&origin, Some(&session_id), "A", true)
            .expect("retains the visible answer block");
        assert!(model.mark_final_reply(
            &session_id,
            generation,
            block,
            anchor.clone(),
            "A",
        ));
        model.hydrate_turn_footer_metrics(&session_id, vec![footer_metrics(&anchor, 123456789)]);
        model.finish_session_block(Some(&session_id));
        assert_eq!(
            transcript_text(&model, 80),
            vec!["A", "", "output: 123456789 tokens", ""]
        );
        model.focus_session(Some(&other_session));

        let reloaded = config.clone();
        let mut reloaded_shared = shared.clone();
        reloaded_shared.turn_footer = vec![
            "{bold}界 output: {turn_output_tokens} tokens{reset}".to_string(),
        ];
        apply_thinking_view_with_templates(
            &mut model,
            &reloaded,
            &reloaded_shared,
            &[session("footer-parked-session", None), session("footer-other-session", None)],
            Some(&other_session),
            false,
        );
        model.focus_session(Some(&session_id));

        assert_eq!(
            transcript_text(&model, 15),
            vec!["A", "", "界 output:", "123456789", "tokens", ""]
        );
        let buffer = render_buffer_at(&mut model, 15, 9);
        assert_eq!(content_row_text(&buffer, 0), "A");
        assert_eq!(content_row_text(&buffer, 1), "");
        assert_eq!(content_row_text(&buffer, 2), "界  output:");
        assert_eq!(content_row_text(&buffer, 3), "123456789");
        assert_eq!(content_row_text(&buffer, 4), "tokens");
        assert_eq!(content_row_text(&buffer, 5), "");
        for row in [2, 3, 4] {
            assert!(buffer
                .cell((1, row))
                .is_some_and(|cell| cell.modifier.contains(Modifier::BOLD)));
        }
        let disabled = reloaded.clone();
        let mut disabled_shared = reloaded_shared.clone();
        disabled_shared.turn_footer.clear();
        apply_thinking_view_with_templates(
            &mut model,
            &disabled,
            &disabled_shared,
            &[session("footer-parked-session", None), session("footer-other-session", None)],
            Some(&other_session),
            false,
        );
        model.focus_session(Some(&session_id));
        assert_eq!(transcript_text(&model, 7), vec!["A", ""]);
    }

    #[test]
    fn typed_replay_orders_child_replies_and_preserves_legacy_without_metrics() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.turn_footer = vec![
            "Stats".to_string(),
            "output: {turn_output_tokens} tokens".to_string(),
        ];
        let session_id = SessionId::new("footer-replay-session");
        let root_agent = AgentId::new("footer-replay-root");
        let root_turn = TurnId::new("footer-replay-root-turn");
        let second_root_turn = TurnId::new("footer-replay-second-root-turn");
        let root_input = root_anchor(
            &session_id,
            &root_agent,
            &root_turn,
            "root-record",
            TurnDisplayAnchorKind::ExecutionInput,
        );
        let root_final = root_anchor(
            &session_id,
            &root_agent,
            &root_turn,
            "root-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let second_root_input = root_anchor(
            &session_id,
            &root_agent,
            &second_root_turn,
            "second-root-record",
            TurnDisplayAnchorKind::ExecutionInput,
        );
        let child_late = child_anchor(
            &session_id,
            &AgentId::new("child-late-agent"),
            &TurnId::new("child-late-turn"),
            "child-late-record",
            "root-record",
            &root_agent,
            2,
        );
        let child_early = child_anchor(
            &session_id,
            &AgentId::new("child-early-agent"),
            &TurnId::new("child-early-turn"),
            "child-early-record",
            "root-record",
            &root_agent,
            1,
        );
        let child_without_root_final = child_anchor(
            &session_id,
            &AgentId::new("child-end-agent"),
            &TurnId::new("child-end-turn"),
            "child-end-record",
            "second-root-record",
            &root_agent,
            1,
        );
        let mut nested_child = child_anchor(
            &session_id,
            &AgentId::new("nested-child-agent"),
            &TurnId::new("nested-child-turn"),
            "nested-child-record",
            "root-record",
            &AgentId::new("intermediate-agent"),
            3,
        );
        nested_child.parent_record_id = Some("intermediate-record".to_string());
        let replay = SessionReplay {
            root_messages: vec![
                replay_message(rcode_protocol::Role::User, "root prompt", Some(root_input)),
                replay_message(
                    rcode_protocol::Role::Assistant,
                    "root final",
                    Some(root_final.clone()),
                ),
                replay_message(rcode_protocol::Role::User, "legacy prompt", None),
                replay_message(rcode_protocol::Role::Assistant, "legacy answer", None),
                replay_message(
                    rcode_protocol::Role::User,
                    "second root prompt",
                    Some(second_root_input),
                ),
            ],
            child_replies: vec![
                SessionReplayChildReply {
                    content: "child late".to_string(),
                    anchor: child_late.clone(),
                },
                SessionReplayChildReply {
                    content: "child early".to_string(),
                    anchor: child_early.clone(),
                },
                SessionReplayChildReply {
                    content: "child without root final".to_string(),
                    anchor: child_without_root_final.clone(),
                },
                SessionReplayChildReply {
                    content: "nested child".to_string(),
                    anchor: nested_child.clone(),
                },
            ],
            root_retries: Vec::new(),
            tool_results: BTreeMap::new(),
        };
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        let retained_ids = model.seed_session_replay(&session_id, replay);
        assert_eq!(retained_ids, vec!["root-record"]);
        let source = transcript_text(&model, 80);
        let position = |text: &str| {
            source
                .iter()
                .position(|line| line.contains(text))
                .expect("replayed transcript line")
        };
        assert!(position("root prompt") < position("root final"));
        assert!(position("root final") < position("legacy prompt"));
        assert!(position("legacy prompt") < position("legacy answer"));
        assert!(position("legacy answer") < position("second root prompt"));
        for child in [
            "child early",
            "child late",
            "nested child",
            "child without root final",
        ] {
            assert!(
                !source.iter().any(|line| line.contains(child)),
                "child reply body {child:?} must not enter the root transcript"
            );
        }
        for reply in ["root final", "legacy answer"] {
            assert_model_tail_after(&model, reply, 80);
        }

        model.hydrate_turn_footer_metrics(&session_id, Vec::new());
        let without_metrics = transcript_text(&model, 80);
        assert!(without_metrics.iter().any(|line| line.contains("root final")));
        assert!(without_metrics.iter().any(|line| line.contains("legacy answer")));
        assert!(!without_metrics.iter().any(|line| line.contains("tokens")));
        assert!(!without_metrics.iter().any(|line| line.contains("Stats")));
        for child in [
            "child early",
            "child late",
            "nested child",
            "child without root final",
        ] {
            assert!(!without_metrics.iter().any(|line| line.contains(child)));
        }
        for reply in ["root final", "legacy answer"] {
            assert_visible_tail_after(&without_metrics, reply);
        }
        let mut mismatched_metrics = footer_metrics(&child_early, 111);
        mismatched_metrics.record.parent_record_id = Some("wrong-parent-record".to_string());
        model.hydrate_turn_footer_metrics(&session_id, vec![mismatched_metrics]);
        assert!(!transcript_text(&model, 80)
            .iter()
            .any(|line| line.contains("111 tokens")));

        model.hydrate_turn_footer_metrics(&session_id, vec![footer_metrics(&root_final, 222)]);
        let projected = transcript_text(&model, 80);
        let root_final_row = projected
            .iter()
            .position(|line| line.contains("root final"))
            .expect("root final remains visible");
        let footer = projected
            .iter()
            .position(|line| line == "Stats · output: 222 tokens")
            .expect("only the exact root metric is projected");
        assert!(root_final_row < footer);
        assert!(projected.iter().any(|line| line.contains("legacy answer")));
        for child in [
            "child early",
            "child late",
            "nested child",
            "child without root final",
        ] {
            assert!(!projected.iter().any(|line| line.contains(child)));
        }
        for reply in ["root final", "legacy answer"] {
            assert_visible_tail_after(&projected, reply);
        }
    }

    #[test]
    fn replay_badges_require_unique_root_pairs_and_accept_nested_children() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec![
            "Stats".to_string(),
            "output: {turn_output_tokens} tokens".to_string(),
        ];
        let session_id = SessionId::new("footer-replay-pair-session");
        let root_agent = AgentId::new("footer-replay-pair-root");
        let duplicate_turn = TurnId::new("footer-replay-duplicate-turn");
        let mismatch_turn = TurnId::new("footer-replay-mismatch-turn");
        let duplicate_input_turn = TurnId::new("footer-replay-duplicate-input-turn");
        let nested_turn = TurnId::new("footer-replay-nested-turn");
        let duplicate_input = root_anchor(
            &session_id,
            &root_agent,
            &duplicate_turn,
            "duplicate-final-record",
            TurnDisplayAnchorKind::ExecutionInput,
        );
        let duplicate_final = root_anchor(
            &session_id,
            &root_agent,
            &duplicate_turn,
            "duplicate-final-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let mismatch_input = root_anchor(
            &session_id,
            &root_agent,
            &mismatch_turn,
            "mismatch-record",
            TurnDisplayAnchorKind::ExecutionInput,
        );
        let mismatch_final = root_anchor(
            &session_id,
            &AgentId::new("wrong-root-agent"),
            &mismatch_turn,
            "mismatch-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let duplicate_input_pair = root_anchor(
            &session_id,
            &root_agent,
            &duplicate_input_turn,
            "duplicate-input-record",
            TurnDisplayAnchorKind::ExecutionInput,
        );
        let duplicate_input_final = root_anchor(
            &session_id,
            &root_agent,
            &duplicate_input_turn,
            "duplicate-input-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let nested_input = root_anchor(
            &session_id,
            &root_agent,
            &nested_turn,
            "nested-root-record",
            TurnDisplayAnchorKind::ExecutionInput,
        );
        let nested_final = root_anchor(
            &session_id,
            &root_agent,
            &nested_turn,
            "nested-root-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let mut nested_child = child_anchor(
            &session_id,
            &AgentId::new("nested-reply-agent"),
            &TurnId::new("nested-reply-turn"),
            "nested-child-record",
            "nested-root-record",
            &AgentId::new("intermediate-agent"),
            1,
        );
        nested_child.parent_record_id = Some("intermediate-record".to_string());
        let replay = SessionReplay {
            root_messages: vec![
                replay_message(
                    rcode_protocol::Role::User,
                    "duplicate final prompt",
                    Some(duplicate_input),
                ),
                replay_message(
                    rcode_protocol::Role::Assistant,
                    "duplicate final one",
                    Some(duplicate_final.clone()),
                ),
                replay_message(
                    rcode_protocol::Role::Assistant,
                    "duplicate final two",
                    Some(duplicate_final.clone()),
                ),
                replay_message(
                    rcode_protocol::Role::User,
                    "mismatch prompt",
                    Some(mismatch_input),
                ),
                replay_message(
                    rcode_protocol::Role::Assistant,
                    "mismatched root final",
                    Some(mismatch_final.clone()),
                ),
                replay_message(
                    rcode_protocol::Role::User,
                    "duplicate input first",
                    Some(duplicate_input_pair.clone()),
                ),
                replay_message(
                    rcode_protocol::Role::User,
                    "duplicate input second",
                    Some(duplicate_input_pair),
                ),
                replay_message(
                    rcode_protocol::Role::Assistant,
                    "duplicate input final",
                    Some(duplicate_input_final.clone()),
                ),
                replay_message(
                    rcode_protocol::Role::User,
                    "nested prompt",
                    Some(nested_input),
                ),
                replay_message(
                    rcode_protocol::Role::Assistant,
                    "nested root final",
                    Some(nested_final.clone()),
                ),
                replay_message(rcode_protocol::Role::User, "legacy prompt", None),
                replay_message(rcode_protocol::Role::Assistant, "legacy answer", None),
            ],
            child_replies: vec![SessionReplayChildReply {
                content: "nested child reply".to_string(),
                anchor: nested_child.clone(),
            }],
            root_retries: Vec::new(),
            tool_results: BTreeMap::new(),
        };
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        let retained_ids = model.seed_session_replay(&session_id, replay);
        assert_eq!(retained_ids, vec!["nested-root-record"]);
        model.hydrate_turn_footer_metrics(
            &session_id,
            vec![
                footer_metrics(&duplicate_final, 101),
                footer_metrics(&mismatch_final, 202),
                footer_metrics(&duplicate_input_final, 303),
                footer_metrics(&nested_child, 404),
                footer_metrics(&nested_final, 505),
            ],
        );
        let source = transcript_text(&model, 32);
        for ordinary in [
            "duplicate final one",
            "duplicate final two",
            "mismatched root final",
            "duplicate input final",
            "legacy answer",
        ] {
            assert!(source.iter().any(|line| line.contains(ordinary)));
        }
        for invalid in [
            "101 tokens",
            "202 tokens",
            "303 tokens",
            "404 tokens",
        ] {
            assert!(!source.iter().any(|line| line.contains(invalid)));
        }
        assert!(source.iter().any(|line| line == "Stats · output: 505 tokens"));
        assert!(!source
            .iter()
            .any(|line| line.contains("nested child reply")));
        let root_final = source
            .iter()
            .position(|line| line.contains("nested root final"))
            .expect("nested root final remains visible");
        let root_footer = source
            .iter()
            .position(|line| line == "Stats · output: 505 tokens")
            .expect("root final receives its exact footer");
        assert!(root_final < root_footer);

        let buffer = render_buffer_at(&mut model, 32, 40);
        let rows = (0..buffer.area.height)
            .map(|row| content_row_text(&buffer, row))
            .collect::<Vec<_>>();
        assert!(rows.iter().any(|line| line == "duplicate final one"));
        assert!(rows.iter().any(|line| line == "mismatched root final"));
        assert!(rows.iter().any(|line| line == "Stats · output: 505 tokens"));
        assert!(!rows
            .iter()
            .any(|line| line.contains("nested child reply")));
        assert!(!rows.iter().any(|line| line.contains("101 tokens")));
        assert!(!rows.iter().any(|line| line.contains("202 tokens")));
        assert!(!rows.iter().any(|line| line.contains("303 tokens")));
        assert!(!rows.iter().any(|line| line.contains("404 tokens")));
    }

    #[test]
    fn turn_footer_requires_visible_rows_and_keeps_literal_items_in_test_backend() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec![
            "Stats".to_string(),
            "output: {turn_output_tokens} tokens".to_string(),
            "cached {turn_cache_read_input_tokens}".to_string(),
        ];
        let hidden_session = SessionId::new("footer-hidden-session");
        let hidden_agent = AgentId::new("footer-hidden-agent");
        let hidden_turn = TurnId::new("footer-hidden-turn");
        let hidden_anchor = root_anchor(
            &hidden_session,
            &hidden_agent,
            &hidden_turn,
            "footer-hidden-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let hidden_origin =
            answer_origin(&hidden_session, &hidden_agent, &hidden_turn, scope_id());
        let mut hidden_model = TuiModel::new_with_templates(&config, &shared);
        hidden_model.focus_session(Some(&hidden_session));
        let (generation, block) = hidden_model
            .write_answer(&hidden_origin, Some(&hidden_session), "```", false)
            .expect("retains the hidden answer source");
        assert!(hidden_model.mark_final_reply(
            &hidden_session,
            generation,
            block,
            hidden_anchor.clone(),
            "```",
        ));
        hidden_model.hydrate_turn_footer_metrics(
            &hidden_session,
            vec![footer_metrics(&hidden_anchor, 99)],
        );
        assert!(transcript_text(&hidden_model, 18).is_empty());
        let hidden_buffer = render_buffer_at(&mut hidden_model, 18, 12);
        for row in 0..hidden_buffer.area.height {
            let text = buffer_row_text(&hidden_buffer, row);
            assert!(!text.contains("Stats"));
            assert!(!text.contains("99 tokens"));
        }

        let visible_session = SessionId::new("footer-visible-session");
        let visible_agent = AgentId::new("footer-visible-agent");
        let visible_turn = TurnId::new("footer-visible-turn");
        let visible_anchor = root_anchor(
            &visible_session,
            &visible_agent,
            &visible_turn,
            "footer-visible-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let visible_origin =
            answer_origin(&visible_session, &visible_agent, &visible_turn, scope_id());
        let mut visible_model = TuiModel::new_with_templates(&config, &shared);
        visible_model.focus_session(Some(&visible_session));
        let (generation, block) = visible_model
            .write_answer(&visible_origin, Some(&visible_session), "answer", false)
            .expect("retains the visible answer source");
        assert!(visible_model.mark_final_reply(
            &visible_session,
            generation,
            block,
            visible_anchor.clone(),
            "answer",
        ));
        visible_model.finish_session_block(Some(&visible_session));
        assert_eq!(transcript_text(&visible_model, 32), vec!["answer", ""]);
        visible_model.hydrate_turn_footer_metrics(
            &visible_session,
            vec![footer_metrics(&visible_anchor, 7)],
        );
        assert_eq!(
            transcript_text(&visible_model, 32),
            vec!["answer", "", "Stats · output: 7 tokens", ""]
        );
        let default_templates = SharedFrontendTemplates::default().turn_footer;
        let default_footer = format_turn_footer(
            &measured_footer_metrics(&visible_anchor, 7, 500_000_000),
            &default_templates,
        )
        .expect("default items include available metrics");
        assert_eq!(default_footer.text, "out 7 · 1.000 s · ~14.0 tps");
        let buffer = render_buffer_at(&mut visible_model, 20, 12);
        let rows = (0..buffer.area.height)
            .map(|row| content_row_text(&buffer, row))
            .collect::<Vec<_>>();
        let answer_row = rows
            .iter()
            .position(|line| line == "answer")
            .expect("answer row is rendered");
        let footer_row = rows
            .iter()
            .position(|line| line == "Stats · output: 7")
            .expect("footer wraps using the ordinary word wrapper");
        assert_eq!(footer_row, answer_row + 2);
        assert_eq!(rows[footer_row + 1], "tokens");
        assert_eq!(rows[footer_row + 2], "");
    }

    #[test]
    fn turn_footer_applies_protocol_display_formats_per_occurrence() {
        let session_id = SessionId::new("footer-format-session");
        let agent_id = AgentId::new("footer-format-agent");
        let turn_id = TurnId::new("footer-format-turn");
        let anchor = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "footer-format-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let mut metrics = footer_metrics(&anchor, 1500);
        metrics.record.duration_ms = 42;
        metrics.record.completed_at_ms = 1_700_000_000_000;
        metrics.record.totals.uncached_input_tokens = rcode_protocol::TurnMetricCount {
            known_sum: 12_345,
            reported_responses: 1,
            overflowed: false,
        };
        metrics.record.totals.cache_read_input_tokens = rcode_protocol::TurnMetricCount {
            known_sum: 7_654,
            reported_responses: 1,
            overflowed: false,
        };
        let templates = vec![
            "{turn_uncached_input_tokens|grouped}".to_string(),
            "out {turn_output_tokens|compact}".to_string(),
            "{turn_output_tokens|raw}".to_string(),
            "cached {turn_cache_read_input_tokens|compact}".to_string(),
            "{turn_duration_seconds} s".to_string(),
            "{turn_duration_ms} s".to_string(),
            "{turn_duration_ms|ms} ms".to_string(),
            "{turn_duration_ms|raw} ms".to_string(),
            "{turn_completed_at_ms|yyyy/MM/dd HH:mm:ss.SSS|UTC}".to_string(),
            "{turn_duration_ms|bogus}".to_string(),
            "{turn_total_tokens}".to_string(),
        ];
        let footer = format_turn_footer(&metrics, &templates)
            .expect("known metrics render with client-side formats");
        assert_eq!(
            footer.text,
            "12,345 · out 1.5K · 1500 · cached 7.7K · 0.042 s · 0.042 s · 42 ms · 42 ms · 2023/11/14 22:13:20.000 · 42"
        );
    }

    #[test]
    fn default_turn_footer_omits_unmeasured_rate_and_wraps_measured_rate_in_test_backend() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        let session_id = SessionId::new("footer-default-session");
        let agent_id = AgentId::new("footer-default-agent");
        let turn_id = TurnId::new("footer-default-turn");
        let origin = answer_origin(&session_id, &agent_id, &turn_id, scope_id());
        let anchor = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "footer-default-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        let (generation, block) = model
            .write_answer(&origin, Some(&session_id), "answer", false)
            .expect("retains the visible answer block");
        assert!(model.mark_final_reply(
            &session_id,
            generation,
            block,
            anchor.clone(),
            "answer",
        ));
        model.finish_session_block(Some(&session_id));
        let mut unmeasured_metrics = footer_metrics(&anchor, 7);
        unmeasured_metrics.record.totals.stream_output =
            Some(rcode_protocol::TurnStreamOutputMetrics {
                output_tokens: 7,
                duration_ns: 1,
                reported_responses: 1,
                overflowed: false,
            });
        model.hydrate_turn_footer_metrics(&session_id, vec![unmeasured_metrics]);

        assert_eq!(
            transcript_text(&model, 18),
            vec!["answer", "", "out 7 · 1.000 s", ""]
        );
        let styles = transcript_styles(&model);
        let footer_styles = styles
            .iter()
            .find(|row| {
                row.iter().map(|(text, _)| text.as_str()).collect::<String>().starts_with("out 7")
            })
            .expect("unstyled footer style row is projected");
        assert!(
            footer_styles
                .iter()
                .all(|(_, style)| style.fg == Some(Color::Indexed(103))),
            "unstyled footer spans use ANSI index 103: {footer_styles:?}"
        );
        let explicit_footer = format_turn_footer(
            &footer_metrics(&anchor, 7),
            &["{#FF0000}explicit {turn_output_tokens}{reset} plain".to_string()],
        )
        .expect("explicit footer template renders");
        let spans = explicit_footer.spans().collect::<Vec<_>>();
        assert!(
            spans.iter().any(|span| {
                span.content.as_ref().contains("explicit")
                    && span.style.fg == Some(Color::Rgb(255, 0, 0))
            }),
            "explicit footer style is preserved: {spans:?}"
        );
        assert!(
            spans.iter().any(|span| {
                span.content.as_ref().contains("plain") && span.style.fg.is_none()
            }),
            "explicit reset clears the base footer color: {spans:?}"
        );
        let unmeasured_buffer = render_buffer_at(&mut model, 18, 12);
        for (row, expected) in ["answer", "", "out 7 · 1.000 s", ""].into_iter().enumerate() {
            assert_eq!(
                content_row_text(&unmeasured_buffer, row as u16),
                expected
            );
        }

        // The recorded turn duration is one second; the paired request timing is half a second.
        model.hydrate_turn_footer_metrics(
            &session_id,
            vec![measured_footer_metrics(&anchor, 7, 500_000_000)],
        );
        assert_eq!(
            transcript_text(&model, 18),
            vec!["answer", "", "out 7 · 1.000 s ·", "~14.0 tps", ""]
        );
        let measured_buffer = render_buffer_at(&mut model, 18, 12);
        for (row, expected) in [
            "answer",
            "",
            "out 7 · 1.000 s",
            "· ~14.0 tps",
            "",
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(
                content_row_text(&measured_buffer, row as u16),
                expected
            );
        }
    }

    #[test]
    fn trimmed_answer_handles_are_invalidated_and_repeated_marks_are_idempotent() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.turn_footer = vec!["{turn_output_tokens}".to_string()];
        let session_id = SessionId::new("footer-retention-session");
        let agent_id = AgentId::new("footer-retention-agent");
        let turn_id = TurnId::new("footer-retention-turn");
        let origin = answer_origin(&session_id, &agent_id, &turn_id, scope_id());
        let anchor = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "footer-retention-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        let (generation, block) = model
            .write_answer(&origin, Some(&session_id), "old answer", true)
            .expect("retains the initial answer");
        for _ in 0..(MAX_TRANSCRIPT_LINES / 2 + 2) {
            model.push_for_session(
                Some(&session_id),
                OutputKind::Notice,
                "recent output",
                false,
            );
        }
        assert!(!model.mark_final_reply(
            &session_id,
            generation,
            block,
            anchor.clone(),
            "old answer",
        ));

        let (continued_generation, continued_block) = model
            .write_answer(&origin, Some(&session_id), "new answer", true)
            .expect("returns the retained replacement block");
        assert_eq!(continued_generation, generation);
        assert_ne!(continued_block, block);
        assert!(!model.mark_final_reply(
            &session_id,
            continued_generation,
            continued_block,
            anchor.clone(),
            "new answer",
        ));
        model.finish_answer_stream(&origin, Some(&session_id));

        let fresh_origin = answer_origin(&session_id, &agent_id, &turn_id, scope_id());
        let (new_generation, new_block) = model
            .write_answer(&fresh_origin, Some(&session_id), "new answer", true)
            .expect("retains a complete answer in the new scope");
        assert_eq!(new_generation, generation);
        assert_ne!(new_block, block);
        assert!(model.mark_final_reply(
            &session_id,
            new_generation,
            new_block,
            anchor.clone(),
            "new answer",
        ));
        assert!(model.mark_final_reply(
            &session_id,
            new_generation,
            new_block,
            anchor.clone(),
            "new answer",
        ));
        let other_session = SessionId::new("footer-retention-other-session");
        model.focus_session(Some(&other_session));
        model.forget_session(&session_id);
        model.focus_session(Some(&session_id));
        assert_ne!(model.transcript_generation, generation);
        assert!(!model.mark_final_reply(
            &session_id,
            generation,
            new_block,
            anchor,
            "new answer",
        ));
    }

    #[test]
    fn replay_returns_only_anchors_whose_answer_sources_survive_retention() {
        let config = CliConfig::default();
        let session_id = SessionId::new("footer-replay-retention-session");
        let root_agent = AgentId::new("footer-replay-retention-root");
        let mut root_messages = Vec::with_capacity(1_400);
        for index in 0..700 {
            let turn_id = TurnId::new(format!("retention-turn-{index}"));
            let record_id = format!("retention-record-{index}");
            let input = root_anchor(
                &session_id,
                &root_agent,
                &turn_id,
                &record_id,
                TurnDisplayAnchorKind::ExecutionInput,
            );
            let final_reply = root_anchor(
                &session_id,
                &root_agent,
                &turn_id,
                &record_id,
                TurnDisplayAnchorKind::FinalReply,
            );
            root_messages.push(replay_message(
                rcode_protocol::Role::User,
                &format!("prompt {index}"),
                Some(input),
            ));
            root_messages.push(replay_message(
                rcode_protocol::Role::Assistant,
                &format!("answer {index}"),
                Some(final_reply),
            ));
        }

        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session_id));
        let retained_ids = model.seed_session_replay(
            &session_id,
            SessionReplay {
                root_messages,
                child_replies: Vec::new(),
                root_retries: Vec::new(),
                tool_results: BTreeMap::new(),
            },
        );
        assert!(retained_ids.len() < 700);
        assert!(!retained_ids
            .iter()
            .any(|record_id| record_id == "retention-record-0"));
        assert_eq!(
            retained_ids.last().map(String::as_str),
            Some("retention-record-699")
        );
    }

    #[test]
    fn batch_and_final_interval_footers_render_once_in_request_order() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec!["out {turn_output_tokens}".to_string()];
        let session_id = SessionId::new("batch-footer-session");
        let agent_id = AgentId::new("batch-footer-agent");
        let turn_id = TurnId::new("batch-footer-turn");
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        let checking_origin =
            identified_answer_origin(&session_id, &agent_id, &turn_id, scope_id(), 1);
        model
            .write_answer(
                &checking_origin,
                Some(&session_id),
                "text before calls",
                true,
            )
            .expect("retains the intermediate assistant text");
        model.finish_answer_stream(&checking_origin, Some(&session_id));

        let first = footer_tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-1",
            "call-1",
            "Tool one",
            "tool-one",
            ToolPresentationStatus::Running,
            1,
        );
        let second = footer_tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-2",
            "call-2",
            "Tool two",
            "tool-two",
            ToolPresentationStatus::Running,
            1,
        );
        assert!(model.write_tool_presentation(Some(&session_id), &first, true));
        assert!(model.write_tool_presentation(Some(&session_id), &second, true));

        let mut second_done = second.clone();
        second_done.revision = 2;
        second_done.status = ToolPresentationStatus::Succeeded;
        second_done.summary = "succeeded".to_string();
        second_done.turn_interval = Some(turn_interval(
            "root-record",
            0,
            Some("exec-2"),
            11,
            500,
        ));
        assert!(model.write_tool_presentation(Some(&session_id), &second_done, true));
        let mut first_done = first.clone();
        first_done.revision = 2;
        first_done.status = ToolPresentationStatus::Succeeded;
        first_done.summary = "succeeded".to_string();
        assert!(model.write_tool_presentation(Some(&session_id), &first_done, true));

        let third = footer_tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-3",
            "call-3",
            "Tool three",
            "tool-three",
            ToolPresentationStatus::Running,
            1,
        );
        let fourth = footer_tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-4",
            "call-4",
            "Tool four",
            "tool-four",
            ToolPresentationStatus::Running,
            1,
        );
        assert!(model.write_tool_presentation(Some(&session_id), &third, true));
        assert!(model.write_tool_presentation(Some(&session_id), &fourth, true));
        let mut fourth_done = fourth.clone();
        fourth_done.revision = 2;
        fourth_done.status = ToolPresentationStatus::Succeeded;
        fourth_done.summary = "succeeded".to_string();
        fourth_done.turn_interval = Some(turn_interval(
            "root-record",
            1,
            Some("exec-4"),
            22,
            600,
        ));
        assert!(model.write_tool_presentation(Some(&session_id), &fourth_done, true));
        let mut third_done = third.clone();
        third_done.revision = 2;
        third_done.status = ToolPresentationStatus::Succeeded;
        third_done.summary = "succeeded".to_string();
        assert!(model.write_tool_presentation(Some(&session_id), &third_done, true));

        let origin = answer_origin(&session_id, &agent_id, &turn_id, scope_id());
        let (generation, block) = model
            .write_answer(&origin, Some(&session_id), "final answer", false)
            .expect("retains the final answer block");
        let anchor = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "root-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        assert!(model.mark_final_reply(
            &session_id,
            generation,
            block,
            anchor,
            "final answer",
        ));
        model.finish_session_block(Some(&session_id));
        model.hydrate_turn_footer_metrics(
            &session_id,
            vec![interval_metrics(
                "root-record",
                None,
                &agent_id,
                &turn_id,
                vec![
                    turn_interval("root-record", 0, Some("exec-2"), 11, 500),
                    turn_interval("root-record", 1, Some("exec-4"), 22, 600),
                    turn_interval("root-record", 2, None, 33, 300),
                ],
                99,
            )],
        );

        assert_eq!(
            transcript_text(&model, 80),
            vec![
                "text before calls",
                "",
                "✓ Tool one · tool-one · succeeded",
                "",
                "✓ Tool two · tool-two · succeeded",
                "",
                "out 11",
                "",
                "✓ Tool three · tool-three · succeeded",
                "",
                "✓ Tool four · tool-four · succeeded",
                "",
                "out 22",
                "",
                "final answer",
                "",
                "out 33",
                "",
            ]
        );
        let mut reloaded_shared = shared.clone();
        reloaded_shared.turn_footer = vec!["Output {turn_output_tokens}".to_string()];
        model.set_config(&config, &reloaded_shared, false);
        let reloaded = transcript_text(&model, 80);
        assert!(reloaded.iter().any(|line| line == "Output 11"));
        assert!(reloaded.iter().any(|line| line == "Output 22"));
        assert!(reloaded.iter().any(|line| line == "Output 33"));
        assert!(!reloaded.iter().any(|line| line == "out 11"));
        reloaded_shared.turn_footer.clear();
        model.set_config(&config, &reloaded_shared, false);
        let disabled = transcript_text(&model, 80);
        assert!(!disabled.iter().any(|line| line.starts_with("Output ")));
        assert!(!disabled.iter().any(|line| line.starts_with("out ")));
    }

    #[test]
    fn failed_resume_subagent_header_is_not_duplicated() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec!["out {turn_output_tokens}".to_string()];
        let session_id = SessionId::new("failed-header-session");
        let agent_id = AgentId::new("failed-header-agent");
        let turn_id = TurnId::new("failed-header-turn");
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        let mut failed = footer_tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-failed",
            "call-failed",
            "resume_subagent",
            "resume_subagent",
            ToolPresentationStatus::Failed,
            1,
        );
        failed.duration_ms = Some(52);
        failed.turn_interval = Some(turn_interval(
            "root-record",
            0,
            Some("exec-failed"),
            7,
            900,
        ));
        assert!(model.write_tool_presentation(Some(&session_id), &failed, true));
        let rows = transcript_text(&model, 80);
        assert_eq!(
            rows.iter()
                .filter(|line| line.as_str() == "✗ resume_subagent · failed · 0.052 s")
                .count(),
            1
        );
        assert!(rows.iter().any(|line| line == "out 7"));
    }

    #[test]
    fn history_first_root_tool_merges_only_exact_supplemental_interval() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec!["out {turn_output_tokens}".to_string()];
        let session_id = SessionId::new("history-tool-session");
        let agent_id = AgentId::new("history-tool-agent");
        let turn_id = TurnId::new("history-tool-turn");
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        let persisted = footer_tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-history",
            "call-history",
            "Persisted tool",
            "tool-history",
            ToolPresentationStatus::Succeeded,
            1,
        );
        let mut message = rcode_protocol::DialogMessage {
            role: rcode_protocol::Role::Tool,
            content: "persisted result".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some("call-history".to_string()),
            timestamp_ms: 1,
            extra: serde_json::Map::new(),
        };
        persisted.write_metadata(&mut message);
        model.seed_session_history(&session_id, &[message]);
        let before = transcript_text(&model, 80);
        assert_eq!(
            before
                .iter()
                .filter(|line| !line.is_empty())
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["✓ Persisted tool · tool-history · succeeded"]
        );

        let mut live = persisted.clone();
        live.title = "Live overwrite".to_string();
        live.duration_ms = Some(9);
        live.turn_interval = Some(turn_interval(
            "root-record",
            0,
            Some("exec-history"),
            17,
            400,
        ));
        let mut wrong_execution = live.clone();
        wrong_execution.turn_interval = Some(turn_interval(
            "root-record",
            0,
            Some("exec-other"),
            99,
            400,
        ));
        assert!(!model.write_tool_presentation(Some(&session_id), &wrong_execution, true));
        let mut wrong_agent = live.clone();
        wrong_agent.agent_id = AgentId::new("other-agent");
        assert!(!model.write_tool_presentation(Some(&session_id), &wrong_agent, true));
        let mut wrong_status = live.clone();
        wrong_status.status = ToolPresentationStatus::Failed;
        wrong_status.summary = "failed".to_string();
        assert!(!model.write_tool_presentation(Some(&session_id), &wrong_status, true));
        let mut stale = live.clone();
        stale.revision = 0;
        assert!(!model.write_tool_presentation(Some(&session_id), &stale, true));
        let mut wrong_parent = live.clone();
        wrong_parent.parent_execution_id = Some("other-parent".to_string());
        assert!(!model.write_tool_presentation(Some(&session_id), &wrong_parent, true));
        assert!(!transcript_text(&model, 80)
            .iter()
            .any(|line| line == "out 17" || line == "out 99"));

        assert!(model.write_tool_presentation(Some(&session_id), &live, true));
        let rows = transcript_text(&model, 80);
        let nonempty = rows
            .iter()
            .filter(|line| !line.is_empty())
            .map(String::as_str)
            .collect::<Vec<_>>();
        assert_eq!(
            nonempty,
            vec!["✓ Persisted tool · tool-history · succeeded", "out 17"]
        );
        assert!(!rows.iter().any(|line| line.contains("Live overwrite")));
        assert_eq!(
            rows.iter()
                .filter(|line| line.as_str() == "✓ Persisted tool · tool-history · succeeded")
                .count(),
            1
        );
        assert_eq!(
            rows.iter().filter(|line| line.as_str() == "out 17").count(),
            1
        );
    }

    #[test]
    fn hydrate_tool_interval_presentations_only_updates_retained_tool_blocks() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec!["out {turn_output_tokens}".to_string()];
        let session_id = SessionId::new("hydrate-active-tool-session");
        let agent_id = AgentId::new("hydrate-active-tool-agent");
        let turn_id = TurnId::new("hydrate-active-tool-turn");
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        let persisted = footer_tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-active",
            "call-active",
            "Persisted tool",
            "tool-active",
            ToolPresentationStatus::Succeeded,
            1,
        );
        let mut message = rcode_protocol::DialogMessage {
            role: rcode_protocol::Role::Tool,
            content: "persisted result".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some("call-active".to_string()),
            timestamp_ms: 1,
            extra: serde_json::Map::new(),
        };
        persisted.write_metadata(&mut message);
        model.seed_session_history(&session_id, &[message]);
        let mut active = persisted.clone();
        active.title = "Active overwrite".to_string();
        active.turn_interval = Some(turn_interval(
            "root-record",
            0,
            Some("exec-active"),
            23,
            400,
        ));
        let mut unretained = footer_tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-unretained",
            "call-unretained",
            "Unretained tool",
            "tool-unretained",
            ToolPresentationStatus::Succeeded,
            1,
        );
        unretained.turn_interval = Some(turn_interval(
            "root-record",
            0,
            Some("exec-unretained"),
            99,
            400,
        ));
        let mut mismatched = persisted.clone();
        mismatched.agent_id = AgentId::new("other-agent");
        mismatched.turn_interval = Some(turn_interval(
            "root-record",
            0,
            Some("exec-active"),
            77,
            400,
        ));
        model.hydrate_tool_interval_presentations(
            &session_id,
            &[active, unretained, mismatched],
        );
        let rows = transcript_text(&model, 80);
        let nonempty = rows
            .iter()
            .filter(|line| !line.is_empty())
            .map(String::as_str)
            .collect::<Vec<_>>();
        assert_eq!(
            nonempty,
            vec!["✓ Persisted tool · tool-active · succeeded", "out 23"]
        );
        assert!(!rows.iter().any(|line| {
            line.contains("Active overwrite")
                || line.contains("Unretained tool")
                || line == "out 99"
                || line == "out 77"
        }));
        assert_eq!(
            rows.iter()
                .filter(|line| line.as_str() == "✓ Persisted tool · tool-active · succeeded")
                .count(),
            1
        );
    }

    #[test]
    fn replay_interval_footers_match_exact_tool_executions_and_skip_tool_call_text() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec!["out {turn_output_tokens}".to_string()];
        let session_id = SessionId::new("replay-interval-session");
        let agent_id = AgentId::new("replay-interval-agent");
        let turn_id = TurnId::new("replay-interval-turn");
        let root_input = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "root-record",
            TurnDisplayAnchorKind::ExecutionInput,
        );
        let root_final = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "root-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let mut checking = replay_message(
            rcode_protocol::Role::Assistant,
            "checking before calls",
            Some(root_final.clone()),
        );
        checking.tool_calls = vec![
            rcode_protocol::ToolCallRequest {
                id: "call-1".to_string(),
                name: "tool-one".to_string(),
                arguments: serde_json::Map::new(),
            },
            rcode_protocol::ToolCallRequest {
                id: "call-2".to_string(),
                name: "tool-two".to_string(),
                arguments: serde_json::Map::new(),
            },
        ];
        let mut tool_one_message = rcode_protocol::DialogMessage {
            role: rcode_protocol::Role::Tool,
            content: "one".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some("call-1".to_string()),
            timestamp_ms: 1,
            extra: serde_json::Map::new(),
        };
        let tool_one = footer_tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-1",
            "call-1",
            "Tool one",
            "tool-one",
            ToolPresentationStatus::Succeeded,
            1,
        );
        tool_one.write_metadata(&mut tool_one_message);
        let mut tool_two_message = rcode_protocol::DialogMessage {
            role: rcode_protocol::Role::Tool,
            content: "two".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some("call-2".to_string()),
            timestamp_ms: 1,
            extra: serde_json::Map::new(),
        };
        let tool_two = footer_tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-2",
            "call-2",
            "Tool two",
            "tool-two",
            ToolPresentationStatus::Succeeded,
            1,
        );
        tool_two.write_metadata(&mut tool_two_message);

        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        let retained_ids = model.seed_session_replay(
            &session_id,
            SessionReplay {
                root_messages: vec![
                    replay_message(rcode_protocol::Role::User, "prompt", Some(root_input)),
                    checking,
                    tool_one_message,
                    tool_two_message,
                    replay_message(
                        rcode_protocol::Role::Assistant,
                        "final answer",
                        Some(root_final),
                    ),
                ],
                child_replies: Vec::new(),
                root_retries: Vec::new(),
                tool_results: BTreeMap::new(),
            },
        );
        assert_eq!(retained_ids, vec!["root-record"]);
        assert!(!transcript_text(&model, 80)
            .iter()
            .any(|line| line == "out 11" || line == "out 22"));

        let mut foreign = interval_metrics(
            "root-record",
            None,
            &AgentId::new("foreign-agent"),
            &turn_id,
            vec![
                turn_interval("root-record", 0, Some("exec-2"), 11, 500),
                turn_interval("root-record", 1, None, 22, 300),
            ],
            99,
        );
        model.hydrate_turn_footer_metrics(&session_id, vec![foreign.clone()]);
        assert!(!transcript_text(&model, 80)
            .iter()
            .any(|line| line == "out 11" || line == "out 22"));

        foreign.record.agent_id = agent_id.clone();
        model.hydrate_turn_footer_metrics(&session_id, vec![foreign.clone()]);
        let projected = transcript_text(&model, 80);
        let nonempty = projected
            .iter()
            .filter(|line| !line.is_empty())
            .cloned()
            .collect::<Vec<_>>();
        let nonempty_rows = nonempty.iter().map(String::as_str).collect::<Vec<_>>();
        assert_eq!(nonempty_rows.len(), 7);
        assert!(nonempty_rows[0].contains("prompt"));
        assert_eq!(
            nonempty_rows[1..].to_vec(),
            vec![
                "checking before calls",
                "✓ Tool one · tool-one · succeeded",
                "✓ Tool two · tool-two · succeeded",
                "out 11",
                "final answer",
                "out 22",
            ]
        );
        assert!(!projected.iter().any(|line| line == "out 99"));
        for footer in ["out 11", "out 22"] {
            let row = projected
                .iter()
                .position(|line| line == footer)
                .expect("projected footer row");
            assert_eq!(projected[row - 1], "");
            assert_eq!(projected[row + 1], "");
        }

        let mut no_final_interval = foreign.clone();
        no_final_interval.record.intervals.pop();
        model.hydrate_turn_footer_metrics(&session_id, vec![no_final_interval]);
        let no_final = transcript_text(&model, 80);
        assert!(no_final.iter().any(|line| line == "final answer"));
        assert!(no_final.iter().any(|line| line == "out 11"));
        assert!(!no_final.iter().any(|line| line == "out 22"));

        model.hydrate_turn_footer_metrics(&session_id, vec![foreign.clone()]);
        let mut malformed = foreign;
        malformed.record.intervals[0].index = 9;
        model.hydrate_turn_footer_metrics(&session_id, vec![malformed]);
        let cleared = transcript_text(&model, 80);
        assert!(cleared.iter().any(|line| line == "final answer"));
        assert!(!cleared.iter().any(|line| {
            line == "out 11" || line == "out 22" || line == "out 99"
        }));
    }

    #[test]
    fn replay_root_retry_uses_attempt_anchor_metrics_and_keeps_child_history_out() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec!["out {turn_output_tokens}".to_string()];
        let session_id = SessionId::new("retry-replay-session");
        let root_agent = AgentId::new("retry-replay-root");
        let root_turn = TurnId::new("retry-replay-root-turn");
        let attempt_turn = TurnId::new("retry-replay-attempt-turn");
        let root_input = root_anchor(
            &session_id,
            &root_agent,
            &root_turn,
            "retry-original-record",
            TurnDisplayAnchorKind::ExecutionInput,
        );
        let retry_final = root_anchor(
            &session_id,
            &root_agent,
            &attempt_turn,
            "retry-attempt-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let retry_tool = footer_tool_presentation(
            &session_id,
            &root_agent,
            &attempt_turn,
            "retry-exec",
            "retry-call",
            "Retry tool",
            "retry-tool",
            ToolPresentationStatus::Succeeded,
            1,
        );
        let mut retry_tool_message = rcode_protocol::DialogMessage {
            role: rcode_protocol::Role::Tool,
            content: "retry tool result".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some("retry-call".to_string()),
            timestamp_ms: 1,
            extra: serde_json::Map::new(),
        };
        retry_tool.write_metadata(&mut retry_tool_message);
        let child_reply = SessionReplayChildReply {
            content: "child retry history must stay out".to_string(),
            anchor: child_anchor(
                &session_id,
                &AgentId::new("retry-child"),
                &TurnId::new("retry-child-turn"),
                "retry-child-record",
                &retry_final.record_id,
                &root_agent,
                1,
            ),
        };
        let replay = SessionReplay {
            root_messages: vec![
                replay_message(
                    rcode_protocol::Role::User,
                    "retry prompt",
                    Some(root_input.clone()),
                ),
                retry_tool_message,
                replay_message(
                    rcode_protocol::Role::Assistant,
                    "retry final answer",
                    Some(retry_final.clone()),
                ),
            ],
            child_replies: vec![child_reply],
            root_retries: vec![rcode_protocol::SessionReplayRootRetry {
                original_record_id: root_input.record_id.clone(),
                attempt_record_id: retry_final.record_id.clone(),
                attempt_turn_id: attempt_turn.clone(),
            }],
            tool_results: BTreeMap::new(),
        };
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        let retained = model.seed_session_replay(&session_id, replay);
        assert_eq!(retained, vec![retry_final.record_id.clone()]);
        let transcript = transcript_text(&model, 80);
        assert!(transcript.iter().any(|line| line.contains("retry final answer")));
        assert!(transcript
            .iter()
            .any(|line| line == "✓ Retry tool · retry-tool · succeeded"));
        assert!(!transcript
            .iter()
            .any(|line| line.contains("child retry history must stay out")));

        model.hydrate_turn_footer_metrics(
            &session_id,
            vec![
                footer_metrics(&retry_final, 77),
                interval_metrics(
                    &retry_final.record_id,
                    None,
                    &root_agent,
                    &attempt_turn,
                    vec![turn_interval(&retry_final.record_id, 0, Some("retry-exec"), 33, 400)],
                    99,
                ),
            ],
        );
        let projected = transcript_text(&model, 80);
        assert!(projected.iter().any(|line| line == "out 77"), "{projected:?}");
        assert!(projected.iter().any(|line| line == "out 33"), "{projected:?}");
        assert!(!projected.iter().any(|line| line == "out 99"), "{projected:?}");
    }

    #[test]
    fn replay_retains_tool_execution_record_ids_without_final_anchor() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec!["out {turn_output_tokens}".to_string()];
        let session_id = SessionId::new("tool-only-replay-session");
        let agent_id = AgentId::new("tool-only-replay-agent");
        let turn_id = TurnId::new("tool-only-replay-turn");
        let input = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "tool-only-record",
            TurnDisplayAnchorKind::ExecutionInput,
        );
        let mut tool_message = rcode_protocol::DialogMessage {
            role: rcode_protocol::Role::Tool,
            content: "result".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some("call-only".to_string()),
            timestamp_ms: 1,
            extra: serde_json::Map::new(),
        };
        let tool = footer_tool_presentation(
            &session_id,
            &agent_id,
            &turn_id,
            "exec-only",
            "call-only",
            "Tool only",
            "tool-only",
            ToolPresentationStatus::Succeeded,
            1,
        );
        tool.write_metadata(&mut tool_message);
        let replay = SessionReplay {
            root_messages: vec![
                replay_message(rcode_protocol::Role::User, "prompt", Some(input)),
                tool_message.clone(),
            ],
            child_replies: Vec::new(),
            root_retries: Vec::new(),
            tool_results: BTreeMap::new(),
        };
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));
        let retained_ids = model.seed_session_replay(&session_id, replay.clone());
        assert_eq!(retained_ids, vec!["tool-only-record"]);
        model.hydrate_turn_footer_metrics(
            &session_id,
            vec![interval_metrics(
                "tool-only-record",
                None,
                &agent_id,
                &turn_id,
                vec![turn_interval(
                    "tool-only-record",
                    0,
                    Some("exec-only"),
                    17,
                    400,
                )],
                99,
            )],
        );
        let projected = transcript_text(&model, 80);
        let nonempty = projected
            .iter()
            .filter(|line| !line.is_empty())
            .map(String::as_str)
            .collect::<Vec<_>>();
        assert_eq!(nonempty.len(), 3);
        assert!(nonempty[0].contains("prompt"));
        assert_eq!(nonempty[1], "✓ Tool only · tool-only · succeeded");
        assert_eq!(nonempty[2], "out 17");
        assert!(!nonempty.contains(&"out 99"));

        let mut without_input = TuiModel::new_with_templates(&config, &shared);
        without_input.focus_session(Some(&session_id));
        let retained_without_anchor = without_input.seed_session_replay(
            &session_id,
            SessionReplay {
                root_messages: vec![tool_message],
                child_replies: Vec::new(),
                root_retries: Vec::new(),
                tool_results: BTreeMap::new(),
            },
        );
        assert!(retained_without_anchor.is_empty());
        assert!(!transcript_text(&without_input, 80)
            .iter()
            .any(|line| line == "out 17"));
    }

    #[test]
    fn visible_answer_tail_persists_after_stream_close_without_source_rows() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer.clear();
        let session_id = SessionId::new("active-answer-tail-session");
        let turn_id = TurnId::new("active-answer-tail-turn");
        let agent_id = AgentId::new("active-answer-tail-agent");
        let origin = answer_origin(&session_id, &agent_id, &turn_id, scope_id());
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session_id));

        assert!(model
            .write_answer(&origin, Some(&session_id), "", true)
            .is_none());
        assert!(model.streams.answers.is_empty());
        assert!(transcript_text(&model, 8).is_empty());

        let (_, block) = model
            .write_answer(&origin, Some(&session_id), "alpha", true)
            .expect("retains the first visible answer fragment");
        assert_eq!(transcript_text(&model, 8), vec!["alpha", ""]);
        model
            .write_answer(&origin, Some(&session_id), " beta\n", true)
            .expect("continues the active answer with a newline-terminated chunk");
        assert!(model
            .streams
            .answers
            .values()
            .any(|cursor| cursor.block == block && !cursor.open_line));
        assert_eq!(transcript_text(&model, 8), vec!["alpha", "beta", ""]);
        model
            .write_answer(&origin, Some(&session_id), " gamma", true)
            .expect("continues the same answer after its newline");
        assert_eq!(
            transcript_text(&model, 8),
            vec!["alpha", "beta", "gamma", ""]
        );

        let source_line_count = model.lines.len();
        let buffer = render_buffer_at(&mut model, 8, 8);
        assert_eq!(content_row_text(&buffer, 0), "alpha");
        assert_eq!(content_row_text(&buffer, 1), "beta");
        assert_eq!(content_row_text(&buffer, 2), "gamma");
        assert_eq!(content_row_text(&buffer, 3), "");

        model.finish_answer_stream(&origin, Some(&session_id));
        assert_eq!(model.lines.len(), source_line_count);
        assert_eq!(
            transcript_text(&model, 8),
            vec!["alpha", "beta", "gamma", ""]
        );
    }
    #[tokio::test]
    async fn llm_error_cleanup_keeps_partial_block_tails_after_completion_and_parking() {
        let mut config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer.clear();
        config.show_thinking = true;
        let session_id = SessionId::new("error-tail-session");
        let other_session = SessionId::new("error-tail-other-session");
        let agent_id = AgentId::new("error-tail-agent");
        let turn_id = TurnId::new("error-tail-turn");
        let mut surface = test_surface_with_templates(&config, &shared);
        surface.model.focus_session(Some(&session_id));
        let origin = write_partial_surface_turn(
            &mut surface,
            &session_id,
            &agent_id,
            &turn_id,
            "reason",
            "partial answer",
        )
        .await;
        assert_eq!(
            transcript_text(&surface.model, 40),
            vec!["reason", "", "partial answer", ""]
        );
        assert_test_backend_tail(&surface, "reason");
        assert_test_backend_tail(&surface, "partial answer");

        // LlmError closes the legacy session stream before its non-streaming error notice,
        // then finish_turn_output closes turn-scoped streams.
        surface
            .finish_session_stream(Some(&session_id))
            .await
            .expect("finishes the session stream before the error");
        surface
            .write_session_notice(
                Some(&session_id),
                OutputKind::Error,
                "llm error: provider failed",
                SessionNoticeOrigin::Llm,
                true,
                false,
            )
            .await
            .expect("writes the LLM error notice");
        surface
            .finish_turn_stream(Some(&session_id), &turn_id)
            .await
            .expect("finishes turn output after the error");
        surface.draw().expect("renders the error cleanup");
        assert_eq!(
            transcript_text(&surface.model, 40),
            vec![
                "reason",
                "",
                "partial answer",
                "",
                "[session · llm] provider failed",
                "",
            ]
        );
        assert_test_backend_tail(&surface, "partial answer");

        // Failed TurnCompleted closes the exact answer stream, suppresses the duplicate error,
        // finishes the session block, and leaves the retained projection unchanged.
        surface
            .finish_answer_stream(&origin, Some(&session_id))
            .await
            .expect("closes the answer stream");
        surface
            .finish_session_stream(Some(&session_id))
            .await
            .expect("finishes the session stream");
        surface
            .finish_turn_stream(Some(&session_id), &turn_id)
            .await
            .expect("finishes turn output");
        surface
            .finish_session_block(Some(&session_id))
            .await
            .expect("finishes the session block");
        assert!(surface.model.streams.answers.is_empty());
        assert!(surface.model.streams.thinking.is_empty());
        assert_eq!(
            transcript_text(&surface.model, 40),
            vec![
                "reason",
                "",
                "partial answer",
                "",
                "[session · llm] provider failed",
                "",
            ]
        );
        assert_test_backend_tail(&surface, "partial answer");
        assert_test_backend_tail(&surface, "[session · llm] provider failed");

        let retained = transcript_text(&surface.model, 40);
        surface.model.focus_session(Some(&other_session));
        surface.model.focus_session(Some(&session_id));
        surface.draw().expect("renders the parked transcript after refocus");
        assert_eq!(transcript_text(&surface.model, 40), retained);
        assert_test_backend_tail(&surface, "partial answer");
    }

    #[tokio::test]
    async fn cancellation_cleanup_keeps_partial_block_tails_and_notice_order() {
        let mut config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer.clear();
        config.show_thinking = true;
        let session_id = SessionId::new("cancel-tail-session");
        let agent_id = AgentId::new("cancel-tail-agent");
        let turn_id = TurnId::new("cancel-tail-turn");
        let mut surface = test_surface_with_templates(&config, &shared);
        surface.model.focus_session(Some(&session_id));
        let origin = write_partial_surface_turn(
            &mut surface,
            &session_id,
            &agent_id,
            &turn_id,
            "reason",
            "partial answer",
        )
        .await;
        assert_test_backend_tail(&surface, "partial answer");

        surface
            .finish_session_stream(Some(&session_id))
            .await
            .expect("finishes the session stream before the error");
        surface
            .write_session_notice(
                Some(&session_id),
                OutputKind::Error,
                "llm error: LLM call cancelled",
                SessionNoticeOrigin::Llm,
                true,
                false,
            )
            .await
            .expect("writes the cancellation error notice");
        surface
            .finish_turn_stream(Some(&session_id), &turn_id)
            .await
            .expect("finishes turn output after the cancellation error");
        surface.draw().expect("renders the cancellation error");
        assert_eq!(
            transcript_text(&surface.model, 40),
            vec![
                "reason",
                "",
                "partial answer",
                "",
                "[session · llm] LLM call cancelled",
                "",
            ]
        );

        // TurnCompleted(Cancelled) closes the answer, then writes its notice before the final
        // turn/session markers.
        surface
            .finish_answer_stream(&origin, Some(&session_id))
            .await
            .expect("closes the answer stream");
        surface
            .finish_session_stream(Some(&session_id))
            .await
            .expect("finishes the session stream");
        surface
            .write_session_notice(
                Some(&session_id),
                OutputKind::Notice,
                "turn cancelled.",
                SessionNoticeOrigin::TurnCancelled,
                true,
                false,
            )
            .await
            .expect("writes the completion cancellation notice");
        surface
            .finish_turn_stream(Some(&session_id), &turn_id)
            .await
            .expect("finishes turn output");
        surface
            .finish_session_block(Some(&session_id))
            .await
            .expect("finishes the session block");
        assert_eq!(
            transcript_text(&surface.model, 40),
            vec![
                "reason",
                "",
                "partial answer",
                "",
                "[session · llm] LLM call cancelled",
                "",
                "[session · turn] turn cancelled.",
                "",
            ]
        );
        assert_test_backend_tail(&surface, "reason");
        assert_test_backend_tail(&surface, "partial answer");
        assert_test_backend_tail(&surface, "[session · turn] turn cancelled.");
    }

    #[test]
    fn session_notices_use_typed_prefix_palette_markdown_and_session_isolation() {
        let mut config = CliConfig::default();
        config.hidden_notifications = vec!["*".to_string()];
        let shared = SharedFrontendTemplates::default();
        let session = SessionId::new("notice-session");
        let other = SessionId::new("notice-other");
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session));

        for (kind, content, origin) in [
            (
                OutputKind::Error,
                "llm error: provider failed",
                SessionNoticeOrigin::Llm,
            ),
            (
                OutputKind::Error,
                "llm error: retryable failure (retryable)",
                SessionNoticeOrigin::Llm,
            ),
            (
                OutputKind::Error,
                "llm error: hook rewrite",
                SessionNoticeOrigin::Llm,
            ),
            (
                OutputKind::Error,
                "turn failed: provider exploded",
                SessionNoticeOrigin::TurnFailed,
            ),
            (
                OutputKind::Notice,
                "turn cancelled.",
                SessionNoticeOrigin::TurnCancelled,
            ),
            (
                OutputKind::Notice,
                "turn stopped after reaching the iteration limit.",
                SessionNoticeOrigin::TurnMaxIterations,
            ),
            (
                OutputKind::Notice,
                "turn short-circuited.",
                SessionNoticeOrigin::TurnShortCircuited,
            ),
            (
                OutputKind::Error,
                "llm error: **markdown** error",
                SessionNoticeOrigin::Llm,
            ),
        ] {
            model.push_session_notice(
                Some(&session),
                kind,
                content,
                origin,
                !content.contains("hook rewrite"),
                false,
            );
        }
        let expected = vec![
            "[session · llm] provider failed",
            "",
            "[session · llm] retryable failure (retryable)",
            "",
            "[session · llm] llm error: hook rewrite",
            "",
            "[session · turn] provider exploded",
            "",
            "[session · turn] turn cancelled.",
            "",
            "[session · turn] turn stopped after reaching the iteration limit.",
            "",
            "[session · turn] turn short-circuited.",
            "",
            "[session · llm] markdown error",
            "",
        ];
        assert_eq!(transcript_text(&model, 120), expected);
        assert!(model
            .lines
            .iter()
            .filter(|line| line.text.contains("[session ·"))
            .all(|line| line.notification_kind.is_none()));
        let styles = transcript_styles(&model);
        let body = |needle: &str| {
            styles
                .iter()
                .flatten()
                .find_map(|(text, style)| text.contains(needle).then_some(style.fg))
                .unwrap_or_else(|| panic!("missing styled body {needle:?}"))
        };
        assert_eq!(body("provider failed"), Some(Color::Indexed(210)));
        assert_eq!(
            body("retryable failure (retryable)"),
            Some(Color::Indexed(210))
        );
        assert_eq!(body("provider exploded"), Some(Color::Indexed(210)));
        assert_eq!(body("turn cancelled."), Some(Color::Indexed(139)));
        assert_eq!(
            body("iteration limit."),
            Some(Color::Indexed(179))
        );
        assert_eq!(body("short-circuited."), Some(Color::Indexed(248)));
        assert!(styles
            .iter()
            .flatten()
            .any(|(text, style)| text.contains("markdown")
                && style.add_modifier.contains(Modifier::BOLD)));

        model.push_session_notice(
            Some(&other),
            OutputKind::Error,
            "llm error: parked failure",
            SessionNoticeOrigin::Llm,
            true,
            false,
        );
        assert!(!transcript_text(&model, 120)
            .iter()
            .any(|line| line.contains("parked failure")));
        model.focus_session(Some(&other));
        assert_eq!(
            transcript_text(&model, 120),
            vec!["[session · llm] parked failure", ""]
        );
        assert_eq!(
            transcript_styles(&model)
                .iter()
                .flatten()
                .find_map(|(text, style)| text
                    .contains("parked failure")
                    .then_some(style.fg)),
            Some(Some(Color::Indexed(210)))
        );
        model.focus_session(Some(&session));
        assert_eq!(transcript_text(&model, 120), expected);
    }

    #[test]
    fn thinking_and_answer_have_one_display_separator() {
        let mut config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer.clear();
        config.show_thinking = true;
        let mut model = TuiModel::new_with_templates(&config, &shared);
        let session = SessionId::new("spacing-session");
        let turn = TurnId::new("spacing-turn");
        model.focus_session(Some(&session));

        model.push_thinking_for_session(&session, &turn, "**reason**");
        assert_eq!(transcript_text(&model, 80), vec!["reason", ""]);
        model.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "", true);
        assert_eq!(transcript_text(&model, 80), vec!["reason", ""]);
        model.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "ans", true);
        assert_eq!(transcript_text(&model, 80), vec!["reason", "", "ans", ""]);
        model.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "wer", true);
        assert_eq!(transcript_text(&model, 80), vec!["reason", "", "answer", ""]);

        model.show_thinking = false;
        assert_eq!(
            transcript_text(&model, 80),
            vec![THINKING_HINT, "", "answer", ""]
        );
        model.show_thinking = true;
        assert_eq!(transcript_text(&model, 80), vec!["reason", "", "answer", ""]);
        let buffer = render_buffer_at(&mut model, 8, 8);
        assert_eq!(content_row_text(&buffer, 0), "reason");
        assert_eq!(content_row_text(&buffer, 1), "");
        assert_eq!(content_row_text(&buffer, 2), "answer");
        assert_eq!(content_row_text(&buffer, 3), "");
        assert!(buffer
            .cell((1, 0))
            .is_some_and(|cell| cell.modifier.contains(Modifier::BOLD)));

        model.finish_turn_stream_for_session(Some(&session), &turn);
        assert_eq!(transcript_text(&model, 80), vec!["reason", "", "answer", ""]);
        model.push_thinking_for_session(&session, &turn, "next thought");
        model.push_turn_for_session(
            Some(&session),
            &turn,
            OutputKind::Content,
            "next answer",
            false,
        );
        assert_eq!(
            transcript_text(&model, 80),
            vec![
                "reason",
                "",
                "answer",
                "",
                "next thought",
                "",
                "next answer",
                "",
            ]
        );
        model.show_thinking = false;
        assert_eq!(
            transcript_text(&model, 80),
            vec![
                THINKING_HINT,
                "",
                "answer",
                "",
                "next answer",
                "",
            ]
        );
    }

    #[test]
    fn visible_block_tails_survive_interleaved_output() {
        let mut config = CliConfig::default();
        config.show_thinking = true;
        let session = SessionId::new("spacing-interleaved");
        let first = TurnId::new("spacing-first");
        let other = TurnId::new("spacing-other");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        model.push_thinking_for_session(&session, &first, "reason");
        model.finish_turn_stream_for_session(Some(&session), &first);
        model.push_turn_for_session(
            Some(&session), &other, OutputKind::Content, "other", false,
        );
        model.push_turn_for_session(
            Some(&session), &first, OutputKind::Content, "answer", false,
        );
        assert_eq!(
            transcript_text(&model, 80),
            vec!["reason", "", "other", "", "answer", ""]
        );

        let mut hidden = TuiModel::new(&config);
        hidden.focus_session(Some(&session));
        hidden.push_thinking_for_session(&session, &first, "reason");
        hidden.finish_turn_stream_for_session(Some(&session), &first);
        hidden.push_thinking_for_session(&session, &other, "```\n");
        hidden.finish_turn_stream_for_session(Some(&session), &other);
        hidden.push_turn_for_session(
            Some(&session), &first, OutputKind::Content, "answer", false,
        );
        assert_eq!(
            transcript_text(&hidden, 80),
            vec!["reason", "", "answer", ""]
        );

        let mut layout = TuiModel::new(&config);
        layout.focus_session(Some(&session));
        layout.push_thinking_for_session(&session, &first, "reason");
        layout.finish_turn_stream_for_session(Some(&session), &first);
        layout.finish_session_block(Some(&session));
        layout.push_turn_for_session(
            Some(&session), &first, OutputKind::Content, "answer", false,
        );
        assert_eq!(
            transcript_text(&layout, 80),
            vec!["reason", "", "answer", ""]
        );
    }

    #[test]
    fn completed_turn_spacing_does_not_interrupt_another_turn() {
        let mut config = CliConfig::default();
        config.show_thinking = true;
        let session = SessionId::new("concurrent-session");
        let first = TurnId::new("first-turn");
        let second = TurnId::new("second-turn");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        model.push_thinking_for_session(&session, &first, "thinking one");
        model.push_turn_for_session(Some(&session), &second, OutputKind::Content, "other", true);
        model.push_turn_for_session(Some(&session), &first, OutputKind::Content, "answer one", true);
        model.finish_turn_stream_for_session(Some(&session), &first);
        model.finish_session_block(Some(&session));
        assert_eq!(
            transcript_text(&model, 80),
            vec!["thinking one", "", "answer one", "", "other", ""]
        );
        model.push_turn_for_session(Some(&session), &second, OutputKind::Content, " reply", true);
        assert_eq!(
            transcript_text(&model, 80),
            vec!["thinking one", "", "answer one", "", "other reply", ""]
        );
    }

    #[test]
    fn thinking_layout_preserves_plain_text_blank_lines() {
        let mut config = CliConfig::default();
        config.show_thinking = true;
        let session = SessionId::new("plain-spacing");
        let turn = TurnId::new("plain-spacing-turn");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        model.push_thinking_for_session(&session, &turn, "<plain-text>idea\n\n\n</plain-text>");
        model.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "answer", true);
        let expanded = vec!["idea", "", "", "", "answer", ""];
        assert_eq!(transcript_text(&model, 80), expanded);
        model.show_thinking = false;
        assert_eq!(
            transcript_text(&model, 80),
            vec![THINKING_HINT, "", "answer", ""]
        );
        model.show_thinking = true;
        assert_eq!(transcript_text(&model, 80), expanded);

        let mut unclosed = TuiModel::new(&config);
        unclosed.focus_session(Some(&session));
        unclosed.push_thinking_for_session(&session, &turn, "<plain-text>idea\n\n");
        unclosed.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "answer", true);
        assert_eq!(
            transcript_text(&unclosed, 80),
            vec!["idea", "", "", "answer", ""]
        );
    }
    #[test]
    fn hidden_thinking_has_no_tail_but_visible_answer_keeps_one() {
        let mut config = CliConfig::default();
        config.show_thinking = true;
        let session = SessionId::new("hidden-thinking");
        let turn = TurnId::new("hidden-thinking-turn");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        model.push_thinking_for_session(&session, &turn, "```\n");
        model.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "answer", true);
        assert_eq!(transcript_text(&model, 80), vec!["answer", ""]);
        model.finish_turn_stream_for_session(Some(&session), &turn);
        assert_eq!(transcript_text(&model, 80), vec!["answer", ""]);
    }

    #[tokio::test]
    async fn newline_terminated_answer_completion_closes_its_parser_block() {
        let config = CliConfig::default();
        let resolved = ResolvedFrontendConfig {
            cli: config,
            shared: SharedFrontendTemplates::default(),
        };
        let focused_session = SessionId::new("completed-stream");
        let turn = TurnId::new("completed-turn");
        let terminal = Terminal::new(TestBackend::new(80, 12)).expect("test terminal");
        let (_sender, keys) = mpsc::unbounded_channel();
        let mut surface = TuiSurface {
            terminal,
            model: TuiModel::new(&resolved.cli),
            keys,
            stop: Arc::new(AtomicBool::new(false)),
            input_preview_generation: Arc::new(Mutex::new(None)),
            mouse_capture_enabled: false,
            _guard: None,
        };
        let sessions = vec![session("completed-stream", None)];
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let status_items = BTreeMap::new();
        let command_specs = shared_test_command_specs();
        let view = UiView {
            config: &resolved,
            command_specs: &command_specs,
            command_inputs: Arc::new(Default::default()),
            model_catalog: Arc::new(Default::default()),
            registered_caller_spellings: &HashSet::new(),
            sessions: &sessions,
            preferred_session_directory: None,
            focused: Some(&focused_session),
            history: &[],
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit: false,
            status_items: &status_items,
            tool_summaries: &[],
            show_thinking: false,
            tool_result_mode: resolved.cli.tool_result_mode,
        };
        surface.sync(&view).unwrap();
        surface.write_session_turn(Some(&focused_session), &turn, OutputKind::Content, "<plain-text>literal\n", true)
            .await.unwrap();
        surface.finish_turn_stream(Some(&focused_session), &turn).await.unwrap();
        surface.write_session_turn(Some(&focused_session), &turn, OutputKind::Content, "**fresh**", true)
            .await.unwrap();
        assert_eq!(
            transcript_text(&surface.model, 80),
            vec!["literal", "", "fresh", ""]
        );
        let lines = surface.model.transcript_visual_lines(80);
        let fresh = lines.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref() == "fresh").unwrap();
        assert!(fresh.style.add_modifier.contains(Modifier::BOLD));
        surface.finish_turn_stream(Some(&focused_session), &turn).await.unwrap();
        surface.write_session_turn(Some(&focused_session), &turn, OutputKind::Content, "```rust\ncode\n", true)
            .await.unwrap();
        surface.finish_turn_stream(Some(&focused_session), &turn).await.unwrap();
        surface.write_session_turn(Some(&focused_session), &turn, OutputKind::Content, "**after fence**", false)
            .await.unwrap();
        assert_eq!(
            transcript_text(&surface.model, 80),
            vec!["literal", "", "fresh", "", "code", "", "after fence", ""]
        );
        let lines = surface.model.transcript_visual_lines(80);
        let code = lines.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref() == "code").unwrap();
        assert!(code.style.fg.is_some());
        assert!(code.style.bg.is_none());
        assert!(!code.style.add_modifier.contains(Modifier::REVERSED));
        let after = lines.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref() == "after fence").unwrap();
        assert!(after.style.add_modifier.contains(Modifier::BOLD));
        assert_ne!(after.style.fg, Some(Color::Cyan));
    }

    #[test]
    fn split_streams_match_replayed_markdown_and_keep_plain_text_literal() {
        let mut config = CliConfig::default();
        config.show_thinking = true;
        config.enable_syntax_highlighting = true;
        let session = SessionId::new("markdown-session");
        let turn = TurnId::new("markdown-turn");
        let thinking = "**想法** <plain-text>_原文_\n\n```</plain-text>";
        let answer = "# 标题\n```rust\nlet 界 = 1;\n```\nDone **ok**";
        let mut live = TuiModel::new(&config);
        live.focus_session(Some(&session));
        live.push_thinking_for_session(&session, &turn, "**想");
        live.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "# 标题\n`", true);
        live.push_thinking_for_session(&session, &turn, "法** <pla");
        live.push_thinking_for_session(&session, &turn, "in-text>_原文_\n\n```</plain-");
        live.push_thinking_for_session(&session, &turn, "text>");
        for chunk in ["``rust\nlet 界 =", " 1;\n`", "``\nDone **", "ok**"] {
            live.push_turn_for_session(Some(&session), &turn, OutputKind::Content, chunk, true);
        }
        live.finish_turn_stream_for_session(Some(&session), &turn);
        live.finish_session_block(Some(&session));
        let heading = live.lines.iter().position(|line| line.text == "# 标题").unwrap();
        let later_thinking = live.lines.iter().position(|line| line.text == "```</plain-text>").unwrap();
        assert!(heading < later_thinking, "raw lines keep their arrival order");

        let mut stored = rcode_protocol::DialogMessage::assistant(answer, Vec::new(), 1);
        stored.extra.insert(
            THINKING_DISPLAY_KEY.to_string(),
            serde_json::to_value(ThinkingDisplay { turn_id: turn.clone(), text: thinking.to_string() })
                .expect("thinking metadata serializes"),
        );
        let continuation = rcode_protocol::ProviderContinuation {
            version: 1,
            provider: "provider".to_string(),
            model: "model".to_string(),
            dialect: rcode_protocol::NativeContinuationDialect::OpenaiResponses,
            scope: "route".to_string(),
            payload: serde_json::json!({"items": [1, 2, 3]}),
            prefix: "0".repeat(64),
        };
        stored.extra.insert(
            "provider_continuation".to_string(),
            serde_json::to_value(continuation).expect("continuation serializes"),
        );
        let original = stored.clone();
        let mut replay = TuiModel::new(&config);
        replay.focus_session(Some(&session));
        replay.seed_session_history(&session, std::slice::from_ref(&stored));
        assert_eq!(transcript_styles(&live), transcript_styles(&replay));
        assert_eq!(stored, original);
        assert_eq!(stored.content, answer);
        assert_eq!(stored.extra[THINKING_DISPLAY_KEY]["text"], thinking);

        let lines = live.transcript_visual_lines(80);
        let plain = lines.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref().contains("_原文_"))
            .expect("plain text remains literal");
        assert!(!plain.style.add_modifier.contains(Modifier::ITALIC));
        let literal_fence = lines.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref() == "```")
            .expect("plain fence remains visible");
        assert_ne!(literal_fence.style.fg, Some(Color::Cyan));
        let code = lines.iter().flat_map(|line| &line.spans)
            .filter(|span| span.content.contains("let") || span.content.contains("界") || span.content.contains('1'))
            .collect::<Vec<_>>();
        assert!(!code.is_empty(), "fenced code tokens are visible");
        assert!(code.iter().any(|span| span.style.fg.is_some()));
        assert!(code.iter().all(|span| span.style.bg.is_none()));
        assert!(code
            .iter()
            .all(|span| !span.style.add_modifier.contains(Modifier::REVERSED)));
        let highlighted_text = transcript_text(&live, 80);
        assert!(highlighted_text.windows(3).any(|rows| rows == ["想法 _原文_", "", "```"]));
        live.highlight = false;
        assert_eq!(transcript_text(&live, 80), highlighted_text);
        let disabled = live.transcript_visual_lines(80);
        let disabled_code = disabled
            .iter()
            .flat_map(|line| &line.spans)
            .filter(|span| {
                span.content.contains("let")
                    || span.content.contains("界")
                    || span.content.contains('1')
            })
            .collect::<Vec<_>>();
        assert!(!disabled_code.is_empty());
        assert!(disabled_code
            .iter()
            .all(|span| span.style.fg == Some(Color::Cyan)));
        assert!(disabled.iter().flat_map(|line| &line.spans).all(|span| {
            span.style.bg.is_none()
                && !span.style.add_modifier.contains(Modifier::REVERSED)
        }));
    }

    #[test]
    fn unclosed_regions_and_interleaved_turns_do_not_share_parser_state() {
        let mut config = CliConfig::default();
        config.enable_syntax_highlighting = true;
        let first_session = SessionId::new("first");
        let second_session = SessionId::new("second");
        let first_turn = TurnId::new("first-turn");
        let second_turn = TurnId::new("second-turn");
        let later_turn = TurnId::new("later-turn");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&first_session));

        model.push_turn_for_session(Some(&first_session), &first_turn, OutputKind::Content, "<pla", true);
        model.push_turn_for_session(Some(&first_session), &second_turn, OutputKind::Content, "**另一**", true);
        model.push_turn_for_session(Some(&second_session), &first_turn, OutputKind::Content, "```\nother", true);
        model.push_turn_for_session(Some(&first_session), &first_turn, OutputKind::Content, "in-text>**原样**", true);
        model.finish_turn_stream_for_session(Some(&first_session), &first_turn);
        model.push_turn_for_session(Some(&first_session), &first_turn, OutputKind::Content, "**同一回合**", true);
        model.push_turn_for_session(Some(&first_session), &later_turn, OutputKind::Content, "**后续**", true);
        assert_eq!(
            transcript_text(&model, 80),
            vec!["**原样**", "", "另一", "", "同一回合", "", "后续", ""]
        );
        let spans = model.transcript_visual_lines(80);
        let literal = spans.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref() == "**原样**").unwrap();
        assert!(!literal.style.add_modifier.contains(Modifier::BOLD));
        for text in ["另一", "同一回合", "后续"] {
            let span = spans.iter().flat_map(|line| &line.spans)
                .find(|span| span.content.as_ref() == text).unwrap();
            assert!(span.style.add_modifier.contains(Modifier::BOLD));
            assert_ne!(span.style.fg, Some(Color::Cyan));
        }

        model.focus_session(Some(&second_session));
        assert_eq!(transcript_text(&model, 80), vec!["other", ""]);
        assert_eq!(model.transcript_visual_lines(80)[0].spans[0].style.fg, Some(Color::Cyan));
        model.finish_turn_stream_for_session(Some(&second_session), &first_turn);
        model.push_turn_for_session(Some(&second_session), &later_turn, OutputKind::Content, "**normal**", false);
        let spans = model.transcript_visual_lines(80);
        let normal = spans.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref() == "normal").unwrap();
        assert!(normal.style.add_modifier.contains(Modifier::BOLD));
        assert_ne!(normal.style.fg, Some(Color::Cyan));
    }

    #[test]
    fn tool_presentation_visibility_reprojects_preview_and_result_but_not_raw_content() {
        let mut config = CliConfig::default();
        config.show_tool_output = false;
        config.show_thinking = true;
        let session = SessionId::new("tool-visibility");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        let mut presentation = tool_presentation_snapshot(
            &session,
            "execution-visibility",
            "call-visibility",
            1,
            ToolPresentationMode::Stream,
            ToolPresentationStatus::Running,
            Some("**raw tool output**"),
        );
        presentation.preview = Some(rcode_protocol::ToolPreview {
            title: "Working".to_string(),
            message: "reading input".to_string(),
            kind: ToolPreviewKind::Status,
            max_lines: 2,
        });

        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        let hidden = transcript_text(&model, 80).join("\n");
        assert!(hidden.contains("⠋ Read file · read_file · running"));
        assert!(!hidden.contains("reading input"));
        assert!(!hidden.contains("raw tool output"));

        config.show_tool_output = true;
        model.set_config(&config, &SharedFrontendTemplates::default(), false);
        let visible_preview = transcript_text(&model, 80).join("\n");
        assert!(visible_preview.contains("reading input"));
        assert!(!visible_preview.contains("raw tool output"));

        presentation.revision = 2;
        presentation.preview = None;
        presentation.result_markdown = Some("**final result** body".to_string());
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        let visible = transcript_text(&model, 80).join("\n");
        assert!(visible.contains("final result body"));
        assert!(!visible.contains("reading input"));
        assert!(!visible.contains("raw tool output"));
        let output = model
            .transcript_visual_lines(80)
            .into_iter()
            .flat_map(|line| line.spans)
            .find(|span| span.content.contains("final"))
            .expect("tool result is visible");
        assert!(output.style.add_modifier.contains(Modifier::BOLD));

        config.show_tool_output = false;
        model.set_config(&config, &SharedFrontendTemplates::default(), false);
        let hidden_result = transcript_text(&model, 80).join("\n");
        assert!(hidden_result.contains("⠋ Read file · read_file · running"));
        assert!(!hidden_result.contains("final result body"));
        assert!(!hidden_result.contains("raw tool output"));
    }

    fn long_code_result_markdown(lines: usize) -> String {
        format!(
            "```\n{}\n```",
            (0..lines)
                .map(|index| format!("line {index:02}"))
                .collect::<Vec<_>>()
                .join("\n")
        )
    }

    #[test]
    fn tool_result_modes_reflow_live_frames_and_honor_provider_hint() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        let session = SessionId::new("tool-modes");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        let mut presentation = tool_presentation_snapshot(
            &session,
            "exec-modes",
            "call-modes",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Running,
            None,
        );
        presentation.result_markdown = Some(long_code_result_markdown(16));
        presentation.result_max_lines = std::num::NonZeroU16::new(2);
        presentation.result_header_suffix = Some("16 lines".to_string());
        presentation.hook_rewritten = true;
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));

        let text_at = |model: &TuiModel, width: usize| transcript_text(model, width).join("\n");
        let notice = crate::display::TOOL_REWRITE_NOTICE;
        let brief = text_at(&model, 80);
        assert!(brief.contains("Read file"), "{brief}");
        assert!(brief.contains("16 lines"), "{brief}");
        assert!(brief.contains("line 00"), "{brief}");
        assert!(brief.contains("..."), "{brief}");
        assert!(!brief.contains("line 01"), "provider hint 2 omits overflow: {brief}");
        assert_eq!(brief.matches(notice).count(), 1, "{brief}");
        let first_render_count = model.streams.tool_layout_render_count.get();
        assert_eq!(text_at(&model, 80), brief, "brief layout stays cached");
        assert_eq!(model.streams.tool_layout_render_count.get(), first_render_count);

        assert!(model.set_tool_result_mode(ToolResultMode::Full));
        let full = text_at(&model, 80);
        assert!(full.contains("line 00") && full.contains("line 15"), "{full}");
        assert!(!full.contains("..."), "{full}");
        assert!(full.contains("16 lines"), "{full}");
        assert_eq!(full.matches(notice).count(), 1, "{full}");
        assert!(model.streams.tool_layout_render_count.get() > first_render_count);

        assert!(model.set_tool_result_mode(ToolResultMode::Hidden));
        let hidden = text_at(&model, 80);
        assert!(hidden.contains("Read file"), "{hidden}");
        assert!(hidden.contains("16 lines"), "{hidden}");
        assert!(hidden.contains(notice), "{hidden}");
        assert!(!hidden.contains("line 00"), "{hidden}");
        assert!(!hidden.contains('┌'), "{hidden}");
        assert!(!hidden.contains("..."), "{hidden}");

        assert!(model.set_tool_result_mode(ToolResultMode::Brief));
        assert_eq!(text_at(&model, 80), brief, "returning to brief reflows stored result");

        config.tool_result_mode = ToolResultMode::Full;
        model.set_config(&config, &SharedFrontendTemplates::default(), false);
        let full_at_narrow_width = text_at(&model, 30);
        assert!(full_at_narrow_width.contains("line 15"), "{full_at_narrow_width}");
        for row in transcript_text(&model, 30) {
            assert!(str_display_width(&row) <= 30, "row exceeds width: {row:?}");
        }

        assert!(model.set_tool_result_mode(ToolResultMode::Brief));
        presentation.revision += 1;
        presentation.status = ToolPresentationStatus::Succeeded;
        presentation.result_max_lines = std::num::NonZeroU16::new(1);
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        let narrow_rows = transcript_text(&model, 12);
        for row in &narrow_rows {
            assert!(str_display_width(row) <= 12, "row exceeds width: {row:?}");
        }
        let cap_one = narrow_rows.join("\n");
        assert!(cap_one.contains("..."), "{cap_one}");
        assert!(!cap_one.contains("line 00"), "cap 1 keeps only the marker: {cap_one}");
        assert_eq!(
            narrow_rows
                .iter()
                .filter(|row| row.contains("rewritten"))
                .count(),
            1,
            "rewrite notice stays one clipped row: {narrow_rows:?}"
        );
        let cap_one_wide = text_at(&model, 80);
        assert!(cap_one_wide.contains("..."), "{cap_one_wide}");
        assert!(!cap_one_wide.contains("line 00"), "{cap_one_wide}");
        assert!(cap_one_wide.contains("16 lines"), "{cap_one_wide}");
    }

    #[test]
    fn hidden_mode_preserves_running_previews_and_never_leaks_settled_previews() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        config.tool_result_mode = ToolResultMode::Hidden;
        let session = SessionId::new("tool-hidden-preview");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        let mut presentation = tool_presentation_snapshot(
            &session,
            "exec-hidden-preview",
            "call-hidden-preview",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Running,
            None,
        );
        presentation.preview = Some(rcode_protocol::ToolPreview {
            title: "Working".to_string(),
            message: "live preview body".to_string(),
            kind: ToolPreviewKind::Tool,
            max_lines: 2,
        });
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        let running = transcript_text(&model, 80).join("\n");
        assert!(running.contains("live preview body"), "{running}");

        presentation.revision = 2;
        presentation.status = ToolPresentationStatus::Succeeded;
        presentation.result_markdown = Some("settled body".to_string());
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        let settled = transcript_text(&model, 80).join("\n");
        assert!(!settled.contains("settled body"), "{settled}");
        assert!(!settled.contains("live preview body"), "{settled}");
        assert!(!settled.contains('┌'), "{settled}");
    }

    #[test]
    fn tool_result_mode_reflows_parked_and_global_transcripts() {
        let config = CliConfig::default();
        let session_a = SessionId::new("mode-parked-a");
        let session_b = SessionId::new("mode-parked-b");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session_a));
        let mut presentation = tool_presentation_snapshot(
            &session_a,
            "exec-parked",
            "call-parked",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            None,
        );
        presentation.result_markdown = Some(long_code_result_markdown(12));
        assert!(model.write_tool_presentation(Some(&session_a), &presentation, true));
        let brief = transcript_text(&model, 80).join("\n");
        assert!(brief.contains("line 00"), "{brief}");
        assert!(brief.contains("..."), "{brief}");
        assert!(!brief.contains("line 11"), "{brief}");

        model.focus_session(Some(&session_b));
        model.set_tool_result_mode(ToolResultMode::Full);
        model.focus_session(Some(&session_a));
        let full = transcript_text(&model, 80).join("\n");
        assert!(full.contains("line 11"), "{full}");
        assert!(!full.contains("..."), "{full}");

        model.focus_session(None);
        model.set_tool_result_mode(ToolResultMode::Brief);
        let mut global = tool_presentation_snapshot(
            &session_a,
            "exec-global",
            "call-global",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            None,
        );
        global.result_markdown = Some(long_code_result_markdown(12));
        assert!(model.write_tool_presentation(None, &global, true));
        let global_brief = transcript_text(&model, 80).join("\n");
        assert!(global_brief.contains("line 00"), "{global_brief}");
        assert!(global_brief.contains("..."), "{global_brief}");
        assert!(!global_brief.contains("line 11"), "{global_brief}");

        model.focus_session(Some(&session_b));
        model.set_tool_result_mode(ToolResultMode::Full);
        model.focus_session(None);
        let global_full = transcript_text(&model, 80).join("\n");
        assert!(global_full.contains("line 11"), "{global_full}");
        assert!(!global_full.contains("..."), "{global_full}");

        model.set_tool_result_mode(ToolResultMode::Brief);
        let global_brief_again = transcript_text(&model, 80).join("\n");
        assert!(global_brief_again.contains("..."), "{global_brief_again}");
        assert!(!global_brief_again.contains("line 11"), "{global_brief_again}");
    }

    #[test]
    fn replayed_tool_display_keeps_provider_hint_suffix_and_rewrite_notice_in_all_modes() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        let session = SessionId::new("tool-replay-display");
        let mut replayed = tool_presentation_snapshot(
            &session,
            "execution-replay-display",
            "call-replay-display",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            Some("raw content hidden in transcript"),
        );
        replayed.hook_rewritten = true;
        let mut tool_message = rcode_protocol::DialogMessage {
            role: rcode_protocol::Role::Tool,
            content: "raw content hidden in transcript".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some("call-replay-display".to_string()),
            timestamp_ms: 2,
            extra: serde_json::Map::new(),
        };
        replayed.write_metadata(&mut tool_message);
        let mut tool_results = BTreeMap::new();
        tool_results.insert(
            2,
            rcode_protocol::ToolResultDisplay {
                markdown: long_code_result_markdown(16),
                max_lines: std::num::NonZeroU16::new(2),
                header_suffix: Some("16 lines".to_string()),
            },
        );
        let root_input = root_anchor(
            &session,
            &AgentId::new("tool-agent"),
            &TurnId::new("tool-turn"),
            "tool-replay-display-record",
            TurnDisplayAnchorKind::ExecutionInput,
        );
        let replay = SessionReplay {
            root_messages: vec![
                replay_message(rcode_protocol::Role::User, "prompt", Some(root_input)),
                replay_message(rcode_protocol::Role::Assistant, "answer", None),
                tool_message,
            ],
            child_replies: Vec::new(),
            root_retries: Vec::new(),
            tool_results,
        };
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        model.seed_session_replay(&session, replay);
        let notice = crate::display::TOOL_REWRITE_NOTICE;
        let brief = transcript_text(&model, 80).join("\n");
        assert!(brief.contains("line 00"), "{brief}");
        assert!(brief.contains("..."), "{brief}");
        assert!(brief.contains("16 lines"), "{brief}");
        assert_eq!(brief.matches(notice).count(), 1, "{brief}");
        assert!(!brief.contains("raw content hidden"), "{brief}");

        assert!(model.set_tool_result_mode(ToolResultMode::Full));
        let full = transcript_text(&model, 80).join("\n");
        assert!(full.contains("line 15"), "{full}");
        assert!(!full.contains("..."), "{full}");
        assert!(full.contains("16 lines"), "{full}");
        assert_eq!(full.matches(notice).count(), 1, "{full}");

        assert!(model.set_tool_result_mode(ToolResultMode::Hidden));
        let hidden = transcript_text(&model, 80).join("\n");
        assert!(hidden.contains("Read file"), "{hidden}");
        assert!(hidden.contains("16 lines"), "{hidden}");
        assert_eq!(hidden.matches(notice).count(), 1, "{hidden}");
        assert!(!hidden.contains("line 00"), "{hidden}");
        assert!(!hidden.contains('┌'), "{hidden}");
        assert!(!hidden.contains("raw content hidden"), "{hidden}");
    }

    #[test]
    fn live_preview_updates_replace_in_place_and_respect_visibility() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        config.show_thinking = true;
        let session = SessionId::new("preview-tui");
        let child = AgentId::new("child-preview-123");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        let mut presentation = tool_presentation_snapshot(
            &session,
            "exec-preview",
            "call-preview",
            0,
            ToolPresentationMode::Reference,
            ToolPresentationStatus::Running,
            None,
        );
        presentation.name = "launch_subagent".to_string();
        presentation.title = "Launch".to_string();
        presentation.references = vec![ToolReference::Subagent {
            child_agent_id: child.clone(),
        }];
        presentation.preview = Some(rcode_protocol::ToolPreview {
            title: "Planning".to_string(),
            message: "plan alpha".to_string(),
            kind: ToolPreviewKind::Thinking,
            max_lines: 2,
        });
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        let transcript = |model: &TuiModel| transcript_text(model, 200).join("\n");
        let output = transcript(&model);
        assert!(output.contains("Planning: plan alpha"), "{output}");
        assert!(!output.contains("child-preview-123"));
        assert!(!output.contains("child: "));
        assert!(model.lines.iter().all(|line| {
            !line.text.contains("plan alpha")
                && !line.text.contains("Planning")
        }));
        let buffer = render_transcript_buffer(&mut model, 80, 12);
        let frame = (0..buffer.area.height)
            .map(|row| content_row_text(&buffer, row))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(frame.contains("plan alpha"), "{frame}");
        assert!(frame.contains("Launch"), "{frame}");
        assert!(!frame.contains("child-preview-123"), "{frame}");

        presentation.revision = 1;
        presentation.preview = Some(rcode_protocol::ToolPreview {
            title: "Planning".to_string(),
            message: "plan beta".to_string(),
            kind: ToolPreviewKind::Thinking,
            max_lines: 2,
        });
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        let output = transcript(&model);
        assert_eq!(output.matches("Planning:").count(), 1, "{output}");
        assert!(output.contains("plan beta"), "{output}");
        assert!(!output.contains("plan alpha"), "{output}");

        presentation.revision = 2;
        presentation.preview = Some(rcode_protocol::ToolPreview {
            title: "Working".to_string(),
            message: "read_file".to_string(),
            kind: ToolPreviewKind::Tool,
            max_lines: 1,
        });
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        let output = transcript(&model);
        assert!(output.contains("Working: read_file"), "{output}");
        assert!(!output.contains("plan beta"), "{output}");

        presentation.revision = 3;
        presentation.preview = Some(rcode_protocol::ToolPreview {
            title: "Planning".to_string(),
            message: "hidden thought".to_string(),
            kind: ToolPreviewKind::Thinking,
            max_lines: 2,
        });
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        model.show_thinking = false;
        model.projection.invalidate();
        let hidden_thinking = transcript(&model);
        assert!(!hidden_thinking.contains("hidden thought"));
        assert!(hidden_thinking.contains("Launch"));

        presentation.revision = 4;
        presentation.preview = Some(rcode_protocol::ToolPreview {
            title: "Working".to_string(),
            message: "tool running".to_string(),
            kind: ToolPreviewKind::Tool,
            max_lines: 1,
        });
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        assert!(transcript(&model).contains("Working: tool running"));

        model.show_thinking = true;
        model.projection.invalidate();
        config.show_tool_output = false;
        model.set_config(&config, &SharedFrontendTemplates::default(), false);
        let hidden_output = transcript(&model);
        assert!(hidden_output.contains("Launch"));
        assert!(!hidden_output.contains("tool running"));

        config.show_tool_output = true;
        model.set_config(&config, &SharedFrontendTemplates::default(), false);
        assert!(transcript(&model).contains("Working: tool running"));

        presentation.revision = 5;
        presentation.status = ToolPresentationStatus::Succeeded;
        presentation.preview = None;
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        let settled = transcript(&model);
        assert!(settled.contains("Launch"));
        assert!(!settled.contains("tool running"));
        assert!(!settled.contains("child-preview-123"));
    }

    #[test]
    fn tool_frames_resize_and_preserve_reading_anchor_and_footer_placement() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar.clear();
        shared.turn_footer = vec!["out {turn_output_tokens}".to_string()];
        let session = SessionId::new("preview-anchor");
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session));
        let mut running = tool_presentation_snapshot(
            &session,
            "exec-anchor",
            "call-anchor",
            0,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Running,
            Some("raw body must stay hidden"),
        );
        running.result_markdown = Some(
            "framed result with a long sentence that wraps across narrow widths cleanly"
                .to_string(),
        );
        assert!(model.write_tool_presentation(Some(&session), &running, true));
        assert!(model.lines.iter().all(|line| {
            !line.text.contains("framed result")
                && !line.text.contains("raw body must stay hidden")
        }));
        let narrow = model.transcript_visual_lines(30);
        assert!(narrow.len() > 1);
        assert!(narrow.iter().any(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
                .contains("framed result")
        }));
        for line in &narrow {
            let width = line.spans.iter().map(|span| str_display_width(&span.content)).sum::<usize>();
            assert!(width <= 30, "visual row exceeds width: {line:?}");
        }
        let frame = render_transcript_buffer(&mut model, 30, 12);
        let frame_text = (0..frame.area.height)
            .map(|row| content_row_text(&frame, row))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(frame_text.contains("framed result"), "{frame_text}");

        let after = tool_presentation_snapshot(
            &session,
            "exec-after",
            "call-after",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            None,
        );
        let mut after = after;
        after.result_markdown = Some("later tool result".to_string());
        assert!(model.write_tool_presentation(Some(&session), &after, true));
        let footer_metrics = interval_metrics(
            "root-record",
            None,
            &AgentId::new("tool-agent"),
            &TurnId::new("tool-turn"),
            vec![turn_interval(
                "root-record",
                0,
                Some("exec-anchor"),
                17,
                400,
            )],
            99,
        );
        assert!(model.hydrate_turn_footer_metrics(&session, vec![footer_metrics]));
        let after_block = model
            .streams
            .tool_executions
            .get("exec-after")
            .expect("second tool block")
            .block;
        let first_block = model
            .streams
            .tool_executions
            .get("exec-anchor")
            .expect("first tool block")
            .block;
        let layout_80 = transcript_reading::TranscriptLayout::from_surface_width(80);
        let (_, _, rows, _, _) = model.transcript_visual_projection(layout_80, None, None, None);
        let target = rows
            .iter()
            .filter_map(|row| row.anchor)
            .find(|anchor| anchor.block == after_block)
            .expect("reading anchor on later tool row");

        running.revision = 1;
        running.result_markdown = Some("updated framing result".to_string());
        assert!(model.write_tool_presentation(Some(&session), &running, true));
        let (_, _, window, matched, _) =
            model.transcript_visual_projection(layout_80, None, Some(target), None);
        assert!(matched.is_some());
        assert!(window.iter().any(|row| row.anchor == Some(target)));

        let layout_30 = transcript_reading::TranscriptLayout::from_surface_width(30);
        let (_, _, window, matched, _) =
            model.transcript_visual_projection(layout_30, None, Some(target), None);
        assert!(matched.is_some());
        assert!(window.iter().any(|row| row.anchor == Some(target)));
        let projected_at_30 = transcript_text(&model, 30);
        let joined = projected_at_30.join("\n");
        let position = |needle: &str| {
            projected_at_30
                .iter()
                .position(|line| line.contains(needle))
                .unwrap_or_else(|| panic!("missing {needle:?} in {projected_at_30:?}"))
        };
        assert!(joined.contains("out 17"));
        assert!(position("updated framing result") < position("out 17"));
        assert!(position("out 17") < position("later tool result"));
        let (_, _, rows, _, _) = model.transcript_visual_projection(layout_30, None, None, None);
        assert!(rows.iter().any(|row| {
            row.anchor.is_some_and(|anchor| anchor.block == first_block)
                && row
                    .line
                    .spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect::<String>()
                    .contains("out 17")
        }));
    }

    #[test]
    fn cleared_tool_body_anchor_falls_back_to_same_tool_header() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        let session = SessionId::new("tool-clear-anchor");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        let mut first = tool_presentation_snapshot(
            &session,
            "exec-clear-first",
            "call-clear-first",
            0,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Running,
            None,
        );
        first.result_markdown = Some("first tool body".to_string());
        assert!(model.write_tool_presentation(Some(&session), &first, true));
        let mut second = tool_presentation_snapshot(
            &session,
            "exec-clear-second",
            "call-clear-second",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            None,
        );
        second.title = "Second tool".to_string();
        second.result_markdown = Some("second tool body".to_string());
        assert!(model.write_tool_presentation(Some(&session), &second, true));
        let first_block = model
            .streams
            .tool_executions
            .get("exec-clear-first")
            .expect("first tool state")
            .block;
        let layout_80 = transcript_reading::TranscriptLayout::from_surface_width(80);
        let (_, _, rows, _, _) = model.transcript_visual_projection(layout_80, None, None, None);
        let body_anchor = rows
            .iter()
            .filter_map(|row| row.anchor)
            .find(|anchor| anchor.block == first_block && anchor.source_line > 0)
            .expect("first tool body anchor");
        assert!(rows.iter().any(|row| {
            row.anchor == Some(body_anchor)
                && row
                    .line
                    .spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect::<String>()
                    .contains("first tool body")
        }));
        model.reading = TranscriptReading::Manual(body_anchor);
        let _ = render_transcript_rows(&mut model, 80, 12);

        first.revision = 1;
        first.status = ToolPresentationStatus::Succeeded;
        first.result_markdown = None;
        assert!(model.write_tool_presentation(Some(&session), &first, true));
        let after_clear = render_transcript_rows(&mut model, 80, 12);
        let header_anchor = transcript_reading::TranscriptAnchor {
            block: first_block,
            source_line: 0,
            visual_row: 0,
        };
        assert_eq!(model.reading, TranscriptReading::Manual(header_anchor));
        assert!(after_clear.iter().any(|row| row.contains("Read file")));
        let resized = render_transcript_rows(&mut model, 30, 12);
        assert_eq!(model.reading, TranscriptReading::Manual(header_anchor));
        assert!(resized.iter().any(|row| row.contains("Read file")));
        let projected = transcript_text(&model, 80);
        assert!(!projected.iter().any(|row| row.contains("first tool body")));
        assert!(projected.iter().any(|row| row.contains("second tool body")));
    }

    #[test]
    fn trim_evicts_tool_payloads_preserves_revision_identity_and_blocks_rehydration() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        let session = SessionId::new("tool-trim-payloads");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        let mut presentation = tool_presentation_snapshot(
            &session,
            "exec-trim",
            "call-trim",
            4,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Running,
            Some("raw trimmed payload"),
        );
        presentation.preview = Some(rcode_protocol::ToolPreview {
            title: "Working".to_string(),
            message: "trimmed preview".to_string(),
            kind: ToolPreviewKind::Tool,
            max_lines: 1,
        });
        presentation.result_markdown = Some("**trimmed** rendered body".to_string());
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        let block = model
            .streams
            .tool_executions
            .get("exec-trim")
            .expect("tool state")
            .block;
        let _ = model.transcript_visual_lines(80);
        {
            let state = model
                .streams
                .tool_executions
                .get("exec-trim")
                .expect("tool state");
            assert!(!state.trimmed);
            assert!(state.result.is_some());
            assert!(state.layout.borrow().is_some());
        }

        let flood = "flood\n".repeat(MAX_TRANSCRIPT_LINES + 5);
        model.push_turn_for_session(
            Some(&session),
            &TurnId::new("trim-flood"),
            OutputKind::Content,
            &flood,
            false,
        );
        assert!(model.lines.iter().all(|line| line.block != Some(block)));
        {
            let state = model
                .streams
                .tool_executions
                .get("exec-trim")
                .expect("trimmed tool keeps revision identity");
            assert!(state.trimmed);
            assert_eq!(state.presentation.execution_id, "exec-trim");
            assert_eq!(state.presentation.revision, 4);
            assert_eq!(state.presentation.status, ToolPresentationStatus::Running);
            assert!(state.presentation.content.is_none());
            assert!(state.presentation.preview.is_none());
            assert!(state.presentation.result_markdown.is_none());
            assert!(state.result.is_none());
            assert!(state.layout.borrow().is_none());
        }

        let stale = tool_presentation_snapshot(
            &session,
            "exec-trim",
            "call-trim",
            4,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Running,
            Some("stale raw body"),
        );
        let mut stale = stale;
        stale.result_markdown = Some("stale trimmed body".to_string());
        assert!(!model.write_tool_presentation(Some(&session), &stale, true));
        {
            let state = model
                .streams
                .tool_executions
                .get("exec-trim")
                .expect("trimmed tool keeps revision identity");
            assert!(state.trimmed);
            assert_eq!(state.presentation.revision, 4);
            assert!(state.presentation.content.is_none());
            assert!(state.presentation.result_markdown.is_none());
            assert!(state.result.is_none());
        }
        assert!(!transcript_text(&model, 80)
            .iter()
            .any(|row| row.contains("stale trimmed body")));

        presentation.revision = 5;
        presentation.status = ToolPresentationStatus::Succeeded;
        presentation.content = Some("rehydrated raw".to_string());
        presentation.preview = Some(rcode_protocol::ToolPreview {
            title: "Working".to_string(),
            message: "rehydrated preview".to_string(),
            kind: ToolPreviewKind::Tool,
            max_lines: 1,
        });
        presentation.result_markdown = Some("rehydrated body".to_string());
        assert!(!model.write_tool_presentation(Some(&session), &presentation, true));
        {
            let state = model
                .streams
                .tool_executions
                .get("exec-trim")
                .expect("trimmed tool keeps revision identity");
            assert!(state.trimmed);
            assert_eq!(state.presentation.revision, 5);
            assert_eq!(state.presentation.status, ToolPresentationStatus::Succeeded);
            assert!(state.presentation.content.is_none());
            assert!(state.presentation.preview.is_none());
            assert!(state.presentation.result_markdown.is_none());
            assert!(state.result.is_none());
            assert!(state.layout.borrow().is_none());
        }
        assert!(model.lines.iter().all(|line| line.block != Some(block)));
        let projected = transcript_text(&model, 80);
        assert!(!projected.iter().any(|row| row.contains("rehydrated")));
        assert!(!projected.iter().any(|row| row.contains("trimmed rendered body")));

        presentation.revision = 6;
        presentation.result_markdown = Some("too late trimmed body".to_string());
        assert!(!model.write_tool_presentation(Some(&session), &presentation, true));
        let state = model
            .streams
            .tool_executions
            .get("exec-trim")
            .expect("trimmed tool keeps revision identity");
        assert_eq!(state.presentation.revision, 5);
        assert!(state.presentation.result_markdown.is_none());
        assert!(state.result.is_none());
        assert!(!transcript_text(&model, 80)
            .iter()
            .any(|row| row.contains("too late trimmed body")));
    }

    #[test]
    fn preview_invalidation_reuses_cached_tool_layouts_across_blocks_and_widths() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        let session = SessionId::new("tool-layout-cache");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        let mut first = tool_presentation_snapshot(
            &session,
            "exec-cache-first",
            "call-cache-first",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            None,
        );
        first.result_markdown = Some("first cached result".to_string());
        assert!(model.write_tool_presentation(Some(&session), &first, true));
        let _ = model.transcript_visual_lines(80);
        assert_eq!(model.streams.tool_layout_render_count.get(), 1);

        let mut second = tool_presentation_snapshot(
            &session,
            "exec-cache-second",
            "call-cache-second",
            0,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Running,
            None,
        );
        second.preview = Some(rcode_protocol::ToolPreview {
            title: "Planning".to_string(),
            message: "step one".to_string(),
            kind: ToolPreviewKind::Tool,
            max_lines: 2,
        });
        assert!(model.write_tool_presentation(Some(&session), &second, true));
        let _ = model.transcript_visual_lines(80);
        assert_eq!(model.streams.tool_layout_render_count.get(), 2);

        second.revision = 1;
        second.preview = Some(rcode_protocol::ToolPreview {
            title: "Planning".to_string(),
            message: "step two".to_string(),
            kind: ToolPreviewKind::Tool,
            max_lines: 2,
        });
        assert!(model.write_tool_presentation(Some(&session), &second, true));
        let _ = model.transcript_visual_lines(80);
        assert_eq!(model.streams.tool_layout_render_count.get(), 3);
        let _ = model.transcript_visual_lines(80);
        assert_eq!(model.streams.tool_layout_render_count.get(), 3);

        let _ = model.transcript_visual_lines(60);
        assert_eq!(model.streams.tool_layout_render_count.get(), 5);
        let _ = model.transcript_visual_lines(60);
        assert_eq!(model.streams.tool_layout_render_count.get(), 5);

        model.highlight = !model.highlight;
        model.refresh_projection_highlight();
        let _ = model.transcript_visual_lines(60);
        assert_eq!(model.streams.tool_layout_render_count.get(), 7);
        let _ = model.transcript_visual_lines(60);
        assert_eq!(model.streams.tool_layout_render_count.get(), 7);
    }

    #[test]
    fn long_title_framed_failure_keeps_explicit_status() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        let session = SessionId::new("tool-long-failure");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        let mut presentation = tool_presentation_snapshot(
            &session,
            "exec-long-failure",
            "call-long-failure",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Failed,
            None,
        );
        presentation.title = "A very long failing tool title ".repeat(8);
        presentation.result_markdown = Some("failure body".to_string());
        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        let projected = transcript_text(&model, 48);
        let header = projected
            .iter()
            .find(|line| line.contains('┌'))
            .expect("framed failure header");
        assert!(header.contains("failed"), "{header}");
        assert!(str_display_width(header) <= 48, "{header:?}");
        assert!(projected.iter().any(|line| line.contains("failure body")));

        let buffer = render_transcript_buffer(&mut model, 48, 12);
        let header_y = (0..buffer.area.height)
            .find(|&y| buffer_row_text(&buffer, y).contains('┌'))
            .expect("framed failure header in surface buffer");
        let header_row = buffer_row_text(&buffer, header_y);
        assert!(header_row.contains("failed"), "{header_row:?}");
        assert_eq!(buffer.cell((0, header_y)).unwrap().symbol(), "┌");
        assert_eq!(buffer.cell((1, header_y)).unwrap().symbol(), "─");
        assert_eq!(buffer.cell((2, header_y)).unwrap().symbol(), " ");
        assert_eq!(buffer.cell((3, header_y)).unwrap().symbol(), "A");
        assert_eq!(buffer.cell((47, header_y)).unwrap().symbol(), "┐");
        for x in [0u16, 1, 47] {
            assert_eq!(
                buffer.cell((x, header_y)).unwrap().fg,
                Color::DarkGray,
                "frame cell {x}"
            );
        }
        assert_eq!(buffer.cell((3, header_y)).unwrap().fg, Color::Red);
        assert!(buffer.cell((3, header_y)).unwrap().modifier.contains(Modifier::BOLD));
        let failed_column = str_display_width(
            &header_row[..header_row.find("failed").expect("explicit failure status")],
        ) as u16;
        assert!(failed_column < 47);
        assert_eq!(buffer.cell((failed_column, header_y)).unwrap().fg, Color::Red);
        assert!(buffer
            .cell((failed_column, header_y))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
    }

    #[test]
    fn live_and_replayed_tool_markdown_frames_render_by_original_message_index() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        let session = SessionId::new("tool-replay-frame");
        let replayed = tool_presentation_snapshot(
            &session,
            "execution-replay",
            "call-replay",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            Some("raw content hidden in transcript"),
        );
        let mut tool_message = rcode_protocol::DialogMessage {
            role: rcode_protocol::Role::Tool,
            content: "raw content hidden in transcript".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some("call-replay".to_string()),
            timestamp_ms: 2,
            extra: serde_json::Map::new(),
        };
        replayed.write_metadata(&mut tool_message);
        let mut tool_results = BTreeMap::new();
        tool_results.insert(
            2,
            rcode_protocol::ToolResultDisplay::markdown("**replayed** result body".to_string()),
        );
        let root_input = root_anchor(
            &session,
            &AgentId::new("tool-agent"),
            &TurnId::new("tool-turn"),
            "tool-replay-record",
            TurnDisplayAnchorKind::ExecutionInput,
        );
        let replay = SessionReplay {
            root_messages: vec![
                replay_message(rcode_protocol::Role::User, "prompt", Some(root_input)),
                replay_message(rcode_protocol::Role::Assistant, "answer", None),
                tool_message,
            ],
            child_replies: Vec::new(),
            root_retries: Vec::new(),
            tool_results,
        };
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        assert!(model.lines.is_empty());
        let retained = model.seed_session_replay(&session, replay);
        assert_eq!(retained, vec!["tool-replay-record"]);
        let frame = render_transcript_buffer(&mut model, 60, 16);
        let frame_text = (0..frame.area.height)
            .map(|row| content_row_text(&frame, row))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(frame_text.contains("replayed result body"), "{frame_text}");
        assert!(!frame_text.contains("raw content hidden in transcript"));
        assert!(model.lines.iter().all(|line| {
            !line.text.contains("replayed result body")
                && !line.text.contains("raw content hidden")
        }));

        let mut live = TuiModel::new(&config);
        live.focus_session(Some(&session));
        let mut live_presentation = replayed.clone();
        live_presentation.revision = 1;
        live_presentation.status = ToolPresentationStatus::Running;
        live_presentation.result_markdown = Some("**replayed** result body".to_string());
        live_presentation.content = Some("raw content hidden in transcript".to_string());
        assert!(live.write_tool_presentation(Some(&session), &live_presentation, true));
        let live_frame = render_transcript_buffer(&mut live, 60, 16);
        let live_text = (0..live_frame.area.height)
            .map(|row| content_row_text(&live_frame, row))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(live_text.contains("replayed result body"), "{live_text}");
        assert!(!live_text.contains("raw content hidden in transcript"));
        let span_bold = live
            .transcript_visual_lines(60)
            .into_iter()
            .flat_map(|line| line.spans)
            .any(|span| {
                span.content.contains("replayed")
                    && span.style.add_modifier.contains(Modifier::BOLD)
            });
        assert!(span_bold, "live markdown result is highlighted as parsed Markdown");
        let cached = model
            .streams
            .tool_executions
            .get("execution-replay")
            .and_then(|state| state.result.as_ref())
            .expect("replayed result is cached");
        assert!(cached.source.contains("result body"));
        let mut terminal_refresh = replayed.clone();
        terminal_refresh.revision = 2;
        terminal_refresh.result_markdown = Some("**replayed** late body".to_string());
        assert!(!model.write_tool_presentation(Some(&session), &terminal_refresh, true));
        let after_terminal_refresh = transcript_text(&model, 60).join("\n");
        assert!(after_terminal_refresh.contains("replayed result body"));
        assert!(!after_terminal_refresh.contains("late body"));

        let mut settled = live_presentation.clone();
        settled.revision = 2;
        settled.status = ToolPresentationStatus::Succeeded;
        settled.result_markdown = Some("**replayed** updated body".to_string());
        assert!(live.write_tool_presentation(Some(&session), &settled, true));
        let cached = live
            .streams
            .tool_executions
            .get("execution-replay")
            .and_then(|state| state.result.as_ref())
            .expect("updated result is cached");
        assert!(cached.source.contains("updated body"));
        let updated = transcript_text(&live, 60).join("\n");
        assert!(updated.contains("updated body"));
        assert!(!updated.contains("replayed result body"));
        let mut late = settled.clone();
        late.revision = 3;
        late.result_markdown = Some("**replayed** too late".to_string());
        assert!(!live.write_tool_presentation(Some(&session), &late, true));
        let after_late = transcript_text(&live, 60).join("\n");
        assert!(after_late.contains("updated body"));
        assert!(!after_late.contains("too late"));
    }

    #[test]
    fn failed_collapsible_tool_presentation_hides_raw_body_and_keeps_header() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        let session = SessionId::new("tool-collapsible-failed");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        let presentation = tool_presentation_snapshot(
            &session,
            "execution-failed",
            "call-failed",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Failed,
            Some("secret failed body\nsecond line"),
        );

        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        let visible = transcript_text(&model, 80).join("\n");
        assert!(visible.contains("✗ Read file · read_file · failed"));
        assert!(!visible.contains("secret failed body"));
        assert!(!visible.contains("second line"));
        assert!(model.lines.iter().all(|line| {
            !line.text.contains("secret failed body") && !line.text.contains("second line")
        }));
    }

    #[test]
    fn replay_and_live_tool_presentations_dedupe_by_execution_revision() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        let session = SessionId::new("tool-replay");
        let replayed = tool_presentation_snapshot(
            &session,
            "execution-replay",
            "call-replay",
            1,
            ToolPresentationMode::Stream,
            ToolPresentationStatus::Running,
            Some("raw replay content"),
        );
        let mut message = rcode_protocol::DialogMessage {
            role: rcode_protocol::Role::Tool,
            content: "raw replay content".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some("call-replay".to_string()),
            timestamp_ms: 1,
            extra: serde_json::Map::new(),
        };
        replayed.write_metadata(&mut message);

        let mut child_presentation = replayed.clone();
        child_presentation.execution_id = "child-execution".to_string();
        child_presentation.call_id = "child-call".to_string();
        child_presentation.agent_id = AgentId::new("child-agent");
        child_presentation.is_root = false;
        child_presentation.parent_execution_id = Some("execution-replay".to_string());
        child_presentation.content = Some("child-only body".to_string());
        let mut child_message = rcode_protocol::DialogMessage {
            role: rcode_protocol::Role::Tool,
            content: "child-only body".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some("child-call".to_string()),
            timestamp_ms: 2,
            extra: serde_json::Map::new(),
        };
        child_presentation.write_metadata(&mut child_message);

        let mut tool_results = BTreeMap::new();
        tool_results.insert(
            0,
            rcode_protocol::ToolResultDisplay::markdown("final live result".to_string()),
        );
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        model.seed_session_replay(
            &session,
            SessionReplay {
                root_messages: vec![message, child_message],
                child_replies: Vec::new(),
                root_retries: Vec::new(),
                tool_results,
            },
        );
        assert_eq!(
            transcript_text(&model, 80)
                .iter()
                .filter(|line| line.contains("Read file · read_file"))
                .count(),
            1
        );
        assert!(transcript_text(&model, 80).join("\n").contains("final live result"));
        assert!(!transcript_text(&model, 80).join("\n").contains("raw replay content"));
        assert!(!transcript_text(&model, 80).join("\n").contains("child-only body"));

        assert!(!model.write_tool_presentation(Some(&session), &replayed, true));
        let mut stale = replayed.clone();
        stale.content = Some("stale duplicate".to_string());
        assert!(!model.write_tool_presentation(Some(&session), &stale, true));
        let rows = transcript_text(&model, 80);
        let visible = rows.join("\n");
        assert_eq!(
            rows.iter()
                .filter(|line| line.contains("Read file · read_file"))
                .count(),
            1
        );
        assert_eq!(
            rows.iter().filter(|line| line.contains("final live result")).count(),
            1
        );
        assert!(!visible.contains("stale duplicate"));
        assert!(!visible.contains("raw replay content"));

        let mut updated = replayed.clone();
        updated.revision = 2;
        updated.status = ToolPresentationStatus::Succeeded;
        updated.result_markdown = Some("updated live result".to_string());
        assert!(model.write_tool_presentation(Some(&session), &updated, true));
        let updated_rows = transcript_text(&model, 80);
        assert_eq!(
            updated_rows
                .iter()
                .filter(|line| line.contains("updated live result"))
                .count(),
            1
        );
        assert!(!updated_rows.join("\n").contains("final live result"));
        let mut late = updated.clone();
        late.revision = 3;
        late.result_markdown = Some("too late live result".to_string());
        assert!(!model.write_tool_presentation(Some(&session), &late, true));
        let after_late = transcript_text(&model, 80).join("\n");
        assert!(after_late.contains("updated live result"));
        assert!(!after_late.contains("too late"));

        assert!(!model.write_tool_presentation(Some(&session), &child_presentation, true));
        assert!(!transcript_text(&model, 80).join("\n").contains("child-only body"));
    }

    #[test]
    fn tool_headers_style_terminal_states_and_keep_metadata_neutral() {
        let config = CliConfig::default();
        let session = SessionId::new("tool-style");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        let cases = [
            ("running", ToolPresentationStatus::Running, "⠋", Color::Cyan, "running"),
            ("success", ToolPresentationStatus::Succeeded, "✓", Color::Green, "succeeded"),
            ("failure", ToolPresentationStatus::Failed, "✗", Color::Red, "failed"),
            ("cancel", ToolPresentationStatus::Cancelled, "⊘", Color::Gray, "cancelled"),
            (
                "unknown",
                ToolPresentationStatus::OutcomeUnknown,
                "?",
                Color::Yellow,
                "outcome unknown",
            ),
        ];
        for (name, status, ..) in cases {
            let mut presentation = tool_presentation_snapshot(
                &session,
                &format!("execution-style-{name}"),
                &format!("call-style-{name}"),
                1,
                ToolPresentationMode::Collapsible,
                status,
                None,
            );
            presentation.duration_ms = Some(12);
            assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        }
        let buffer = render_transcript_buffer(&mut model, 80, 16);
        for (name, _, marker, color, status) in cases {
            let row = (0..buffer.area.height)
                .find(|&row| {
                    let text = content_row_text(&buffer, row);
                    text.starts_with(marker) && text.contains("Read file")
                })
                .unwrap_or_else(|| panic!("missing tool header for {name}"));
            let text = content_row_text(&buffer, row);
            assert!(
                text.starts_with(&format!(
                    "{marker} Read file · read_file · {status} · read a file · 0.012 s"
                )),
                "{name} header: {text:?}"
            );
            let cell_col = |needle: &str| {
                text[..text.find(needle).expect("header contains segment")]
                    .chars()
                    .count() as u16
            };
            let marker_cell = buffer.cell((1, row)).expect("marker cell");
            assert_eq!(marker_cell.symbol(), marker);
            assert_eq!(marker_cell.fg, color);
            let title_cell = buffer.cell((3, row)).expect("title cell");
            assert_eq!(title_cell.fg, color);
            assert!(title_cell.modifier.contains(Modifier::BOLD));
            let status_cell = buffer.cell((1 + cell_col(status), row)).expect("status cell");
            assert_eq!(status_cell.fg, color);
            assert!(status_cell.modifier.contains(Modifier::BOLD));
            let summary_cell = buffer
                .cell((1 + cell_col("read a file"), row))
                .expect("summary cell");
            assert_eq!(summary_cell.fg, Color::Reset);
            assert!(!summary_cell.modifier.contains(Modifier::BOLD));
            assert!(!summary_cell.modifier.contains(Modifier::DIM));
            let duration_cell = buffer.cell((1 + cell_col("0.012 s"), row)).expect("duration cell");
            assert_eq!(duration_cell.fg, Color::DarkGray);
            assert!(duration_cell.modifier.contains(Modifier::DIM));
        }
    }

    #[test]
    fn tool_headers_show_distinct_title_then_actual_name_and_skip_duplicates() {
        let config = CliConfig::default();
        let session = SessionId::new("tool-header-names");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));

        let mut named = tool_presentation_snapshot(
            &session,
            "execution-named",
            "call-named",
            1,
            ToolPresentationMode::Reference,
            ToolPresentationStatus::Running,
            None,
        );
        named.name = "spawn_subagent".to_string();
        named.title = "Review API".to_string();
        named.summary = "named child summary".to_string();
        assert!(model.write_tool_presentation(Some(&session), &named, true));

        let mut unnamed = tool_presentation_snapshot(
            &session,
            "execution-unnamed",
            "call-unnamed",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Running,
            None,
        );
        unnamed.name = "spawn_subagent".to_string();
        unnamed.title = String::new();
        unnamed.summary = "unnamed child summary".to_string();
        assert!(model.write_tool_presentation(Some(&session), &unnamed, true));

        let mut duplicate = tool_presentation_snapshot(
            &session,
            "execution-duplicate",
            "call-duplicate",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Succeeded,
            None,
        );
        duplicate.name = "read_file".to_string();
        duplicate.title = "read_file".to_string();
        duplicate.summary = "duplicate summary".to_string();
        assert!(model.write_tool_presentation(Some(&session), &duplicate, true));

        let buffer = render_transcript_buffer(&mut model, 100, 20);
        let row_text = |needle: &str| {
            let row = (0..buffer.area.height)
                .find(|&row| buffer_row_text(&buffer, row).contains(needle))
                .unwrap_or_else(|| panic!("missing rendered row containing {needle}"));
            (row, content_row_text(&buffer, row))
        };
        let (named_row, named_text) = row_text("named child summary");
        assert!(
            named_text.starts_with("⠋ Review API · spawn_subagent · running · named child summary"),
            "named running header: {named_text:?}"
        );
        assert_eq!(named_text.matches("spawn_subagent").count(), 1);
        let cell_col = |text: &str, needle: &str| {
            text[..text.find(needle).expect("header segment")]
                .chars()
                .count() as u16
        };
        let marker_cell = buffer.cell((1, named_row)).expect("marker cell");
        assert_eq!(marker_cell.symbol(), "⠋");
        assert_eq!(marker_cell.fg, Color::Cyan);
        let title_cell = buffer.cell((3, named_row)).expect("title cell");
        assert_eq!(title_cell.fg, Color::Cyan);
        assert!(title_cell.modifier.contains(Modifier::BOLD));
        let name_cell = buffer
            .cell((1 + cell_col(&named_text, "spawn_subagent"), named_row))
            .expect("tool name cell");
        assert_eq!(name_cell.fg, Color::Cyan);
        assert!(name_cell.modifier.contains(Modifier::BOLD));

        let (_, unnamed_text) = row_text("unnamed child summary");
        assert!(
            unnamed_text.starts_with("⠋ spawn_subagent · running · unnamed child summary"),
            "unnamed running header: {unnamed_text:?}"
        );
        assert_eq!(unnamed_text.matches("spawn_subagent").count(), 1);

        let (_, duplicate_text) = row_text("duplicate summary");
        assert!(
            duplicate_text.starts_with("✓ read_file · succeeded · duplicate summary"),
            "duplicate name header: {duplicate_text:?}"
        );
        assert_eq!(duplicate_text.matches("read_file").count(), 1);
    }

    #[tokio::test]
    async fn live_tool_spinner_advances_single_cell_frames_without_reparse() {
        let config = CliConfig::default();
        let shared = SharedFrontendTemplates::default();
        let session = SessionId::new("tool-frames");
        let mut surface = test_surface_sized(&config, &shared, 80, 12);
        surface.model.focus_session(Some(&session));
        let mut presentation = tool_presentation_snapshot(
            &session,
            "execution-frames",
            "call-frames",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Running,
            None,
        );
        presentation.duration_ms = Some(5);
        surface
            .write_tool_presentation(Some(&session), &presentation, true)
            .await
            .expect("writes running tool");
        assert!(surface.tool_animation_active());
        let initial_rows = surface_rows(&surface);
        let initial_header = initial_rows
            .iter()
            .find(|row| row.contains("Read file"))
            .expect("running tool header is visible")
            .clone();
        assert!(initial_header.starts_with("⠋ Read file · read_file · running · read a file · 0.005 s"));
        let suffix: String = initial_header.chars().skip(1).collect();
        let cached_text = surface
            .model
            .lines
            .iter()
            .find(|line| line.text.contains("Read file"))
            .expect("cached tool header")
            .text
            .clone();
        let line_count = surface.model.lines.len();
        let generation = surface.model.transcript_generation;
        for step in 1..=TOOL_SPINNER_FRAMES.len() {
            surface.tick_tool_animation().expect("tick paints one frame");
            let rows = surface_rows(&surface);
            let expected_frame = TOOL_SPINNER_FRAMES[step % TOOL_SPINNER_FRAMES.len()];
            assert_eq!(rows.len(), initial_rows.len());
            for (before, after) in initial_rows.iter().zip(rows.iter()) {
                if before.contains("Read file") {
                    assert_eq!(after.chars().next(), expected_frame.chars().next());
                    assert_eq!(after.chars().skip(1).collect::<String>(), suffix);
                    assert_eq!(after.chars().count(), before.chars().count());
                } else {
                    assert_eq!(after, before);
                }
            }
            assert!(surface.tool_animation_active());
        }
        let cached_after = surface
            .model
            .lines
            .iter()
            .find(|line| line.text.contains("Read file"))
            .expect("cached tool header")
            .text
            .clone();
        assert_eq!(cached_after, cached_text);
        assert_eq!(surface.model.lines.len(), line_count);
        assert_eq!(surface.model.transcript_generation, generation);

        presentation.revision = 2;
        presentation.status = ToolPresentationStatus::Succeeded;
        surface
            .write_tool_presentation(Some(&session), &presentation, true)
            .await
            .expect("writes terminal tool state");
        assert!(!surface.tool_animation_active());
        let terminal_rows = surface_rows(&surface);
        assert!(terminal_rows
            .iter()
            .any(|row| row.starts_with("✓ Read file · read_file · succeeded · read a file · 0.005 s")));
        surface.tick_tool_animation().expect("inactive tick is a no-op");
        assert_eq!(surface_rows(&surface), terminal_rows);
    }

    #[test]
    fn replay_running_tool_marker_is_static() {
        let config = CliConfig::default();
        let shared = SharedFrontendTemplates::default();
        let session = SessionId::new("tool-replay-static");
        let mut surface = test_surface_sized(&config, &shared, 80, 12);
        surface.model.focus_session(Some(&session));
        let presentation = tool_presentation_snapshot(
            &session,
            "execution-replay-static",
            "call-replay-static",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Running,
            None,
        );
        let mut message = rcode_protocol::DialogMessage {
            role: rcode_protocol::Role::Tool,
            content: String::new(),
            tool_calls: Vec::new(),
            tool_call_id: Some("call-replay-static".to_string()),
            timestamp_ms: 1,
            extra: serde_json::Map::new(),
        };
        presentation.write_metadata(&mut message);
        surface.model.seed_session_history(&session, &[message]);
        surface.draw().expect("draws replayed tool");
        assert!(!surface.tool_animation_active());
        let rows = surface_rows(&surface);
        assert!(rows
            .iter()
            .any(|row| row.starts_with("⠋ Read file · read_file · running")));
        surface
            .model
            .tool_spinner_frame = 4;
        surface.draw().expect("redraws replayed tool");
        assert_eq!(surface_rows(&surface), rows);
        assert!(!surface.tool_animation_active());
    }

    #[tokio::test]
    async fn tool_spinner_animation_tracks_visible_live_markers() {
        let config = CliConfig::default();
        let shared = SharedFrontendTemplates::default();
        let focused = SessionId::new("tool-visible-focused");
        let parked = SessionId::new("tool-visible-parked");
        let mut surface = test_surface_sized(&config, &shared, 80, 8);
        surface.model.focus_session(Some(&focused));
        let presentation = tool_presentation_snapshot(
            &parked,
            "execution-visible",
            "call-visible",
            1,
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Running,
            None,
        );
        surface
            .write_tool_presentation(Some(&parked), &presentation, true)
            .await
            .expect("parks running tool");
        assert!(!surface.tool_animation_active());
        let parked_rows = surface_rows(&surface);
        surface.tick_tool_animation().expect("inactive tick is a no-op");
        assert_eq!(surface_rows(&surface), parked_rows);

        surface.model.focus_session(Some(&parked));
        surface.draw().expect("focuses parked transcript");
        assert!(surface.tool_animation_active());

        for index in 0..12 {
            surface.model.push(
                OutputKind::Content,
                &format!("later line {index}\n"),
                false,
            );
        }
        surface.draw().expect("draws scrolled transcript tail");
        assert!(!surface.tool_animation_active());

        assert!(surface.model.scroll_transcript(ScrollMotion::First));
        surface.draw().expect("draws scrolled transcript top");
        assert!(surface.tool_animation_active());

        surface
            .write_private("private notice")
            .await
            .expect("opens private overlay");
        assert!(!surface.tool_animation_active());
        surface.model.private_feedback = None;
        surface.draw().expect("restores transcript view");
        assert!(surface.tool_animation_active());
    }

    #[test]
    fn multiline_emphasis_reparses_only_its_logical_block() {
        let config = CliConfig::default();
        let session = SessionId::new("multiline");
        let turn = TurnId::new("multiline-turn");
        let other_turn = TurnId::new("other-turn");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        model.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "**跨行\n", true);
        assert_eq!(transcript_text(&model, 80), vec!["**跨行", ""]);
        model.push_turn_for_session(Some(&session), &other_turn, OutputKind::Content, "**other", true);
        model.finish_turn_stream_for_session(Some(&session), &turn);
        model.finish_session_block(Some(&session));
        model.push_turn_for_session(Some(&session), &other_turn, OutputKind::Content, "**", true);
        let other = model.transcript_visual_lines(80);
        let other_span = other.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref() == "other").unwrap();
        assert!(other_span.style.add_modifier.contains(Modifier::BOLD));

        let mut multiline = TuiModel::new(&config);
        multiline.focus_session(Some(&session));
        multiline.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "**跨行\n", true);
        multiline.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "格式**", true);
        assert_eq!(transcript_text(&multiline, 80), vec!["跨行", "格式", ""]);
        for line in multiline.transcript_visual_lines(80) {
            assert!(line.spans.iter().all(|span| span.style.add_modifier.contains(Modifier::BOLD)));
        }

        let mut plain = TuiModel::new(&config);
        plain.focus_session(Some(&session));
        plain.push_turn_for_session(
            Some(&session), &turn, OutputKind::Content,
            "**before <plain-text>**literal**</plain-text>\nafter**", false,
        );
        assert_eq!(
            transcript_text(&plain, 80),
            vec!["before **literal**", "after", ""]
        );
        let lines = plain.transcript_visual_lines(80);
        let literal = lines.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref().contains("**literal**")).unwrap();
        assert!(!literal.style.add_modifier.contains(Modifier::BOLD));
        let after = lines.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref() == "after").unwrap();
        assert!(after.style.add_modifier.contains(Modifier::BOLD));
    }

    #[test]
    fn markdown_echo_and_replay_preserve_unicode_draft_and_raw_submission() {
        let config = CliConfig::default();
        let session = SessionId::new("input-session");
        let raw = "**界**\n<plain-text>_原文_</plain-text>";
        let mut live = TuiModel::new(&config);
        live.focus_session(Some(&session));
        live.input = raw.to_string();
        live.cursor = "**界".chars().count();
        let cursor = live.cursor;
        let buffer = render_buffer(&mut live);
        let input_row = buffer.area.height - 2;
        let content_x = 1u16;
        let prompt_width = live.prompt_text.display_width() as u16;
        assert_eq!(buffer.cell((content_x + prompt_width, input_row)).unwrap().symbol(), "*");
        assert_eq!(buffer.cell((content_x + prompt_width + 1, input_row)).unwrap().symbol(), "*");
        assert_eq!(buffer.cell((content_x + prompt_width + 2, input_row)).unwrap().symbol(), "界");
        assert_eq!(buffer.cell((content_x + prompt_width + 4, input_row)).unwrap().symbol(), "*");
        assert_eq!(buffer.cell((content_x + prompt_width + 5, input_row)).unwrap().symbol(), "*");
        assert_eq!(live.input, raw);
        assert_eq!(live.cursor, cursor);
        assert_eq!(
            live.handle_key(&KeyEvent::new(KeyCode::Right, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(live.cursor, cursor + 1);
        assert_eq!(live.input, raw);
        live.cursor = raw.chars().count();
        assert_eq!(
            live.handle_key(&KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            ModelKeyOutcome::Input(InputEvent::Line(raw.to_string()))
        );
        assert!(live.lines.is_empty(), "keypress handling does not echo before policy");
        live.echo_submitted(raw);
        assert_eq!(
            transcript_text(&live, 80),
            vec!["", "界", "_原文_", "", ""],
            "ordinary user block is promptless and padded"
        );

        let message = rcode_protocol::DialogMessage::user(raw, 1);
        let mut replay = TuiModel::new(&config);
        replay.focus_session(Some(&session));
        replay.seed_session_history(&session, std::slice::from_ref(&message));
        assert_eq!(transcript_styles(&live), transcript_styles(&replay));
        assert_eq!(message.content, raw);
    }

    #[test]
    fn screenshot_blockquote_repeats_styled_bars_across_live_and_replay_wraps() {
        let config = CliConfig::default();
        let session = SessionId::new("quote-screenshot");
        let turn = TurnId::new("quote-screenshot-turn");
        let source = "> 我记得上一轮思考的话题是**“绕地球的绳子”**: 由于 $C = 2\\pi r$ 是线性关系, 半径增量 $\\Delta r = \\frac{1}{2\\pi} \\approx 0.16$ 米, 与 $R^{1/3}$ 成正比.";
        let mut live = TuiModel::new(&config);
        live.focus_session(Some(&session));
        live.push_turn_for_session(Some(&session), &turn, OutputKind::Content, source, true);
        live.finish_turn_stream_for_session(Some(&session), &turn);
        live.finish_session_block(Some(&session));
        let stored = rcode_protocol::DialogMessage::assistant(source, Vec::new(), 1);
        let mut replay = TuiModel::new(&config);
        replay.focus_session(Some(&session));
        replay.seed_session_history(&session, std::slice::from_ref(&stored));

        let styles_at = |model: &TuiModel, width: usize| {
            model
                .transcript_visual_lines(width)
                .into_iter()
                .map(|line| {
                    line.spans
                        .into_iter()
                        .map(|span| (span.content.into_owned(), span.style))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        };
        for width in [80usize, 24, 12, 9] {
            assert_eq!(
                transcript_text(&live, width),
                transcript_text(&replay, width),
                "live and replay agree at width {width}"
            );
            assert_eq!(styles_at(&live, width), styles_at(&replay, width));
            let rows = live.transcript_visual_lines(width);
            let visible = rows
                .iter()
                .filter(|line| line.spans.iter().any(|span| !span.content.trim().is_empty()))
                .collect::<Vec<_>>();
            assert!(visible.len() >= 2, "the quote wraps at width {width}");
            for line in &visible {
                let text = line
                    .spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect::<String>();
                assert!(text.starts_with("│ "), "missing quote bar at width {width}: {text:?}");
                assert!(
                    str_display_width(&text) <= width,
                    "row overflows at width {width}: {text:?}"
                );
                let bar = &line.spans[0];
                assert!(bar.content.starts_with('│'), "first span is the quote bar: {text:?}");
                assert!(bar.style.add_modifier.contains(Modifier::DIM));
                assert!(bar.style.bg.is_none());
                assert!(!bar.style.add_modifier.contains(Modifier::REVERSED));
            }
            let compact = visible
                .iter()
                .flat_map(|line| line.spans.iter())
                .map(|span| span.content.as_ref())
                .collect::<String>()
                .chars()
                .filter(|ch| !ch.is_whitespace() && *ch != '│')
                .collect::<String>();
            for expected in ["我记得上一轮思考的话题是", "绕地球的绳子", "线性关系", "成正比"] {
                assert!(
                    compact.contains(expected),
                    "missing {expected:?} at width {width}: {compact:?}"
                );
            }
        }
    }

    #[test]
    fn nested_quotes_repeat_bars_and_preserve_body_at_narrow_widths() {
        let config = CliConfig::default();
        let source = "> > 界界界界 嵌套引用内容 wrapped quote";
        let mut model = TuiModel::new(&config);
        model.push(OutputKind::Content, source, false);

        let wide = transcript_text(&model, 20);
        let visible: Vec<_> = wide.iter().filter(|row| !row.trim().is_empty()).collect();
        assert!(visible.len() >= 2);
        for row in &visible {
            assert!(row.starts_with("│ │ "), "nested bars missing: {row:?}");
            assert!(str_display_width(row) <= 20);
        }
        let wide_lines = model.transcript_visual_lines(20);
        for line in wide_lines
            .iter()
            .filter(|line| line.spans.iter().any(|span| !span.content.trim().is_empty()))
        {
            let bar = line.spans[0].clone();
            assert!(bar.content.contains("│ │ "), "nested bars are styled: {bar:?}");
            assert!(bar.style.add_modifier.contains(Modifier::DIM));
        }

        let expected_compact = "界界界界嵌套引用内容wrappedquote";
        for width in [8usize, 5, 3] {
            let rows = transcript_text(&model, width);
            let compact = rows
                .join("")
                .chars()
                .filter(|ch| !ch.is_whitespace() && *ch != '│')
                .collect::<String>();
            assert_eq!(compact, expected_compact, "body preserved at width {width}");
            for row in rows.iter().filter(|row| !row.trim().is_empty()) {
                assert!(
                    str_display_width(row) <= width,
                    "row overflows at width {width}: {row:?}"
                );
                assert!(row.contains('│'), "quote bar missing at width {width}: {row:?}");
            }
            let lines = model.transcript_visual_lines(width);
            for line in lines
                .iter()
                .filter(|line| line.spans.iter().any(|span| !span.content.trim().is_empty()))
            {
                let bar = line
                    .spans
                    .iter()
                    .find(|span| span.content.contains('│'))
                    .expect("bar span");
                assert!(bar.style.add_modifier.contains(Modifier::DIM));
            }
        }
    }

    #[test]
    fn user_quotes_render_promptless_dark_blocks_and_literal_bars_stay_inert() {
        let config = CliConfig::default();
        let session = SessionId::new("quote-prompt");
        let source = "> 引用 **重点** 内容需要换行展示 prompt quote";
        let mut live = TuiModel::new(&config);
        live.echo_submitted(source);
        let stored = rcode_protocol::DialogMessage::user(source, 1);
        let mut replay = TuiModel::new(&config);
        replay.focus_session(Some(&session));
        replay.seed_session_history(&session, std::slice::from_ref(&stored));

        let styles_at = |model: &TuiModel, width: usize| {
            model
                .transcript_visual_lines(width)
                .into_iter()
                .map(|line| {
                    line.spans
                        .into_iter()
                        .map(|span| (span.content.into_owned(), span.style))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        };
        for width in [32usize, 6] {
            let live_rows = transcript_text(&live, width);
            let replay_rows = transcript_text(&replay, width);
            assert_eq!(live_rows, replay_rows, "user quote agrees at width {width}");
            assert_eq!(styles_at(&live, width), styles_at(&replay, width));
            let backgrounds_at = |model: &TuiModel| {
                model
                    .transcript_visual_lines(width)
                    .into_iter()
                    .map(|line| line.style.bg)
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                backgrounds_at(&live),
                backgrounds_at(&replay),
                "replayed user block keeps the same dark rows at width {width}"
            );
            let joined = live_rows.join("\n");
            assert!(
                !joined.contains("rcode>"),
                "ordinary user block is promptless at width {width}: {joined:?}"
            );
            assert!(
                live_rows.iter().any(|row| row.contains('│')),
                "quote bars are visible at width {width}"
            );
            let compact = live_rows
                .join("")
                .chars()
                .filter(|ch| !ch.is_whitespace() && *ch != '│')
                .collect::<String>();
            assert!(compact.contains("引用重点内容需要换行展示promptquote"), "{compact:?}");
            let lines = live.transcript_visual_lines(width);
            let line_text = |line: &Line<'_>| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect::<String>()
            };
            assert!(lines
                .iter()
                .all(|line| line.spans.iter().all(|span| !span.content.contains("rcode"))));
            let dark_rows: Vec<_> = lines
                .iter()
                .filter(|line| line.style.bg == Some(USER_MESSAGE_BG))
                .collect();
            assert!(
                dark_rows.len() >= 3,
                "user block keeps top and bottom padding rows at width {width}"
            );
            assert!(
                line_text(dark_rows.first().unwrap()).is_empty(),
                "user block opens with a background-only padding row at width {width}"
            );
            assert!(
                line_text(dark_rows.last().unwrap()).is_empty(),
                "user block closes with a background-only padding row at width {width}"
            );
            assert!(
                lines.last().is_some_and(|line| line.style.bg.is_none() && line_text(line).is_empty()),
                "inter-block spacing stays separate from the user padding at width {width}"
            );
            for line in lines.iter().filter(|line| {
                line.spans.iter().any(|span| span.content.contains('│'))
            }) {
                assert_eq!(
                    line.style.bg,
                    Some(USER_MESSAGE_BG),
                    "wrapped quote row keeps the dark user background at width {width}"
                );
                for span in &line.spans {
                    if span.content.contains('│') {
                        assert!(span.style.add_modifier.contains(Modifier::DIM));
                    }
                    assert!(!span.content.contains("rcode"));
                }
            }
        }

        let mut literal = TuiModel::new(&config);
        literal.push(OutputKind::Content, "│ literal bar text that wraps", false);
        for width in [12usize, 8] {
            let rows = transcript_text(&literal, width);
            assert_eq!(
                rows.concat().matches('│').count(),
                1,
                "literal bar is not a quote prefix at width {width}: {rows:?}"
            );
        }

        let mut quoted = TuiModel::new(&config);
        quoted.push(OutputKind::Content, "> alpha │ beta gamma delta epsilon", false);
        let rows = transcript_text(&quoted, 12);
        let visible = rows.iter().filter(|row| !row.trim().is_empty()).count();
        for row in rows.iter().filter(|row| !row.trim().is_empty()) {
            assert!(row.starts_with("│ "), "quote bar missing: {row:?}");
        }
        assert_eq!(
            rows.concat().matches('│').count(),
            visible + 1,
            "literal bar inside the quote is not repeated as a prefix: {rows:?}"
        );
    }

    #[test]
    fn notices_and_plain_regions_keep_their_independent_styles() {
        let mut config = CliConfig::default();
        config.enable_syntax_highlighting = true;
        let mut model = TuiModel::new(&config);
        model.push(OutputKind::Notice, "# Notice **bold**", false);
        model.push(OutputKind::Notice, "<plain-text>**literal**\n\n```\n</plain-text>", false);
        model.push(OutputKind::Notice, "**next**", false);
        let visible = transcript_text(&model, 80);
        assert_eq!(visible, vec!["Notice bold", "", "**literal**", "", "```", "", "next", ""]);
        let lines = model.transcript_visual_lines(80);
        let literal = lines.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref() == "**literal**").unwrap();
        assert_eq!(literal.style.fg, Some(Color::Yellow));
        assert!(!literal.style.add_modifier.contains(Modifier::BOLD));
        let next = lines.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref() == "next").unwrap();
        assert!(next.style.add_modifier.contains(Modifier::BOLD));
    }

    #[test]
    fn plain_text_inside_fences_is_never_highlighted() {
        let mut config = CliConfig::default();
        config.enable_syntax_highlighting = true;
        let mut model = TuiModel::new(&config);
        model.push(
            OutputKind::Content,
            "```rust\nlet a = <plain-text>**literal**</plain-text>;\n```",
            false,
        );
        model.push(OutputKind::Content, "```<plain-text>**kept**</plain-text>", false);
        assert_eq!(transcript_text(&model, 80), vec!["let a = **literal**;", "```**kept**"]);
        let lines = model.transcript_visual_lines(80);
        let code = lines.iter().flat_map(|line| &line.spans)
            .find(|span| {
                !span.content.contains("**literal**")
                    && !span.content.contains("**kept**")
                    && span.style.fg.is_some()
            })
            .expect("fenced code tokens keep foreground styling");
        assert!(code.style.bg.is_none());
        assert!(!code.style.add_modifier.contains(Modifier::REVERSED));
        assert!(lines.iter().flat_map(|line| &line.spans)
            .filter(|span| !span.content.contains("**literal**") && !span.content.contains("**kept**"))
            .all(|span| span.style.bg.is_none()
                && !span.style.add_modifier.contains(Modifier::REVERSED)));
        let literal = lines.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref().contains("**literal**")).unwrap();
        assert_ne!(literal.style.fg, Some(Color::Cyan));
        assert!(!literal.style.add_modifier.contains(Modifier::BOLD));
        let kept = lines.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref().contains("**kept**")).unwrap();
        assert_ne!(kept.style.fg, Some(Color::Cyan));
        assert!(!kept.style.add_modifier.contains(Modifier::BOLD));
    }

    #[test]
    fn wrapping_plain_text_and_code_preserves_whitespace_and_unicode() {
        let config = CliConfig::default();
        let mut plain = TuiModel::new(&config);
        plain.push(OutputKind::Content, "<plain-text>  界  **a**  </plain-text>", false);
        assert_eq!(transcript_text(&plain, 4).concat(), "  界  **a**  ");
        assert!(plain.transcript_visual_lines(4).iter().flat_map(|line| &line.spans)
            .all(|span| !span.style.add_modifier.contains(Modifier::BOLD)));

        let mut code = TuiModel::new(&config);
        code.push(OutputKind::Content, "```\n    界  x \n```", false);
        assert_eq!(transcript_text(&code, 4).concat(), "    界  x ");
    }

    #[test]
    fn commonmark_and_gfm_project_across_thinking_notices_and_answers() {
        let mut config = CliConfig::default();
        config.show_thinking = true;
        let mut model = TuiModel::new(&config);
        let session = SessionId::new("gfm-session");
        let turn = TurnId::new("gfm-turn");
        model.focus_session(Some(&session));
        model.push_thinking_for_session(
            &session,
            &turn,
            "**thought** [docs](https://example.com)\n\n\
             | Name | Value |\n| :--- | ---: |\n| alpha | *beta* |\n\n\
             - one\n- [x] done\n\n~~old~~ www.example.com",
        );
        model.push_turn_for_session(
            Some(&session),
            &turn,
            OutputKind::Content,
            "<span>raw</span> ![alt](https://example.com/i.png)\n\n\
             ```rust\nfn main() { let s = \"hi\"; }\n```",
            false,
        );
        model.push(
            OutputKind::Notice,
            "notice **bold** with *emphasis*",
            false,
        );

        let text = transcript_text(&model, 80).join("\n");
        for expected in [
            "thought docs",
            "Name",
            "alpha",
            "beta",
            "• one",
            "• [x] done",
            "old",
            "www.example.com",
            "<span>raw</span>",
            "alt (https://example.com/i.png)",
            "fn main() { let s = \"hi\"; }",
            "notice bold with emphasis",
        ] {
            assert!(text.contains(expected), "missing {expected:?} in {text:?}");
        }
        assert!(!text.contains("](https://example.com)"));
        let lines = model.transcript_visual_lines(80);
        let struck = lines.iter().flat_map(|line| &line.spans)
            .find(|span| span.content.as_ref() == "old")
            .expect("strikethrough text is visible");
        assert!(struck.style.add_modifier.contains(Modifier::CROSSED_OUT));
        assert!(lines.iter().flat_map(|line| &line.spans).all(|span| {
            span.style.bg.is_none()
                && !span.style.add_modifier.contains(Modifier::REVERSED)
        }));
    }

    #[test]
    fn gfm_tables_align_and_wrap_readably() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        model.push(
            OutputKind::Content,
            "| Name | Description |\n| --- | --- |\n\
             | alpha | a long description that wraps |",
            false,
        );
        let wide = transcript_text(&model, 80);
        let header = wide.iter().find(|line| line.contains("Name")).unwrap();
        let data = wide.iter().find(|line| line.contains("alpha")).unwrap();
        assert_eq!(header.find('|'), data.find('|'));
        assert!(wide.iter().any(|line| line.contains("-+-")));
        let narrow = transcript_text(&model, 12);
        assert!(narrow.iter().all(|line| str_display_width(line) <= 12));
        let joined = narrow.concat();
        for expected in ["Name", "Description", "alpha", "long description", "wraps"] {
            assert!(joined.contains(expected), "missing {expected:?} in {joined:?}");
        }
    }

    #[test]
    fn user_tables_remain_visible_with_dark_full_width_blocks_at_narrow_widths() {
        let mut config = CliConfig::default();
        config.prompt = "{bg:#010203}{bold}P> {reset}".to_string();
        let session = SessionId::new("prompt-table-history");
        let table = "| Name |\n| --- |\n| 界 |\n| X |";
        let messages = [rcode_protocol::DialogMessage::user(table, 1)];
        for width in [4u16, 5, 6] {
            let mut live = TuiModel::new(&config);
            live.echo_submitted(table);
            let mut replay = TuiModel::new(&config);
            replay.focus_session(Some(&session));
            replay.seed_session_history(&session, &messages);
            let rows = transcript_text(&live, usize::from(width));
            assert_eq!(rows, transcript_text(&replay, usize::from(width)));
            assert!(rows.iter().all(|row| str_display_width(row) <= usize::from(width)));
            for model in [&mut live, &mut replay] {
                let buffer = render_buffer_at(model, width, 30);
                let body = (1..buffer.area.height - 3)
                    .map(|y| buffer_row_text(&buffer, y))
                    .collect::<String>();
                let compact = body.chars().filter(|ch| !ch.is_whitespace()).collect::<String>();
                for expected in ["Name", "界", "X"] {
                    assert!(compact.contains(expected), "missing {expected:?} at width {width}: {compact:?}");
                }
                assert!(!body.contains("P>"), "user table is promptless at width {width}");
                let dark_rows: Vec<u16> = (1..buffer.area.height - 3)
                    .filter(|&y| {
                        let mut x = 0u16;
                        while x < width {
                            let Some(cell) = buffer.cell((x, y)) else {
                                return false;
                            };
                            if cell.bg != USER_MESSAGE_BG {
                                return false;
                            }
                            x = x.saturating_add(
                                str_display_width(cell.symbol()).max(1) as u16,
                            );
                        }
                        true
                    })
                    .collect();
                assert!(
                    dark_rows.len() >= 3,
                    "dark user block includes padding rows at width {width}: {dark_rows:?}"
                );
                assert!(
                    dark_rows.windows(2).all(|pair| pair[1] == pair[0] + 1),
                    "dark user rows are contiguous at width {width}: {dark_rows:?}"
                );
                assert!(
                    buffer_row_text(&buffer, dark_rows[0]).trim().is_empty(),
                    "top padding row at width {width}"
                );
                assert!(
                    buffer_row_text(&buffer, *dark_rows.last().unwrap()).trim().is_empty(),
                    "bottom padding row at width {width}"
                );
            }
            render_transcript_rows(&mut live, width, 2);
            assert!(live.scroll_transcript(ScrollMotion::First));
            let first = render_transcript_rows(&mut live, width, 2);
            let mut visited = first.concat();
            let mut previous = first;
            for _ in 0..64 {
                if !live.scroll_transcript(ScrollMotion::PageDown) {
                    break;
                }
                let visible = render_transcript_rows(&mut live, width, 2);
                assert_eq!(
                    visible.first(),
                    previous.last(),
                    "adjacent pages overlap by one visual row at width {width}"
                );
                visited.push_str(visible.last().expect("viewport has a last row"));
                previous = visible;
            }
            let compact = visited
                .chars()
                .filter(|character| !character.is_whitespace())
                .collect::<String>();
            assert!(compact.contains("Name"), "header is reachable at width {width}");
            assert!(compact.contains('X'), "last table row is reachable at width {width}");


        }
    }

    #[test]
    fn plain_text_split_tags_and_unknown_or_disabled_code_stay_literal() {
        let mut config = CliConfig::default();
        config.enable_syntax_highlighting = true;
        let mut model = TuiModel::new(&config);
        model.push(
            OutputKind::Content,
            "<plain-text>**literal**\n\n```</plain-",
            true,
        );
        model.push(OutputKind::Content, "text>", true);
        model.finish_stream();
        assert_eq!(transcript_text(&model, 80), vec!["**literal**", "", "```"]);
        let plain = model.transcript_visual_lines(80).into_iter()
            .flat_map(|line| line.spans)
            .collect::<Vec<_>>();
        assert!(plain.iter().all(|span| {
            !span.style.add_modifier.contains(Modifier::BOLD)
                && span.style.fg != Some(Color::Cyan)
        }));

        model.push(
            OutputKind::Content,
            "```unknownlang\n**raw marker**\n```",
            false,
        );
        let unknown = transcript_text(&model, 80).join("\n");
        assert!(unknown.contains("**raw marker**"));
        let code = model.transcript_visual_lines(80).into_iter()
            .flat_map(|line| line.spans)
            .find(|span| span.content.as_ref() == "**raw marker**")
            .expect("unknown fenced language stays readable");
        assert!(!code.style.add_modifier.contains(Modifier::BOLD));
        assert!(code.style.bg.is_none());
        assert!(!code.style.add_modifier.contains(Modifier::REVERSED));

        model.highlight = false;
        let disabled = model.transcript_visual_lines(80).into_iter()
            .flat_map(|line| line.spans)
            .find(|span| span.content.as_ref() == "**raw marker**")
            .expect("disabled highlighting keeps code readable");
        assert_eq!(disabled.style.fg, Some(Color::Cyan));
        assert!(disabled.style.bg.is_none());
        assert!(!disabled.style.add_modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn syntax_highlighting_uses_scope_colors_and_weights_without_backgrounds() {
        let mut config = CliConfig::default();
        config.enable_syntax_highlighting = true;
        let mut model = TuiModel::new(&config);
        model.push(
            OutputKind::Content,
            "```rust\nfn main() { let name = \"value\"; // note\n}\n```",
            false,
        );
        let lines = model.transcript_visual_lines(80);
        let spans = lines.iter().flat_map(|line| &line.spans).collect::<Vec<_>>();
        let keyword = spans.iter()
            .find(|span| span.content.as_ref() == "fn")
            .expect("keyword token");
        let string = spans.iter()
            .find(|span| span.content.contains("value"))
            .expect("string token");
        let comment = spans.iter()
            .find(|span| span.content.contains("note"))
            .expect("comment token");
        assert!(keyword.style.fg.is_some());
        assert!(string.style.fg.is_some());
        assert_ne!(keyword.style.fg, string.style.fg);
        assert!(comment.style.add_modifier.contains(Modifier::DIM));
        for span in &spans {
            assert!(span.style.bg.is_none());
            assert!(!span.style.add_modifier.contains(Modifier::REVERSED));
        }

        let buffer = render_buffer(&mut model);
        let code_rows = (0..buffer.area.height)
            .filter(|&y| {
                let text = buffer_row_text(&buffer, y);
                text.contains("fn main") || text.contains("note")
            })
            .collect::<Vec<_>>();
        assert!(!code_rows.is_empty());
        for y in code_rows {
            let mut colored = false;
            for x in 0..buffer.area.width {
                let cell = buffer.cell((x, y)).expect("buffer cell");
                assert_eq!(cell.bg, Color::Reset);
                assert!(!cell.modifier.contains(Modifier::REVERSED));
                colored |= cell.fg != Color::Reset;
            }
            assert!(colored, "syntax rows keep foreground token styling");
        }
    }

    #[test]
    fn thinking_markdown_keeps_interior_spacing_and_one_boundary_separator() {
        let mut config = CliConfig::default();
        config.show_thinking = true;
        let mut model = TuiModel::new(&config);
        let session = SessionId::new("thinking-markdown");
        let turn = TurnId::new("thinking-markdown-turn");
        model.focus_session(Some(&session));
        model.push_thinking_for_session(
            &session,
            &turn,
            "first paragraph\n\nsecond paragraph\n\n- one\n- two",
        );
        model.push_turn_for_session(
            Some(&session),
            &turn,
            OutputKind::Content,
            "answer",
            true,
        );
        assert_eq!(
            transcript_text(&model, 80),
            vec![
                "first paragraph",
                "",
                "second paragraph",
                "",
                "• one",
                "• two",
                "",
                "answer",
                "",
            ]
        );
        model.show_thinking = false;
        assert_eq!(
            transcript_text(&model, 80),
            vec![THINKING_HINT, "", "answer", ""]
        );

        let mut empty = TuiModel::new(&config);
        empty.focus_session(Some(&session));
        let empty_turn = TurnId::new("empty-thinking-turn");
        empty.push_thinking_for_session(&session, &empty_turn, "```\n");
        empty.push_turn_for_session(
            Some(&session),
            &empty_turn,
            OutputKind::Content,
            "only answer",
            true,
        );
        assert_eq!(transcript_text(&empty, 80), vec!["only answer", ""]);
    }

    #[test]
    fn eviction_keeps_fence_and_plain_text_continuation() {
        let config = CliConfig::default();
        let mut fenced = String::from("```rust\n");
        for index in 0..MAX_TRANSCRIPT_LINES + 5 {
            fenced.push_str(&format!("let value{index} = {index};\n"));
        }
        fenced.push_str("```");
        let mut code = TuiModel::new(&config);
        code.push(OutputKind::Content, &fenced, false);
        let lines = code.transcript_visual_lines(80);
        assert!(!lines.is_empty());
        let first = lines[0].spans.iter().map(|span| span.content.as_ref()).collect::<String>();
        assert!(first.starts_with("let value"), "{first}");
        let spans = lines.iter().flat_map(|line| &line.spans).collect::<Vec<_>>();
        assert!(spans.iter().any(|span| span.style.fg.is_some()));
        assert!(spans.iter().all(|span| {
            span.style.bg.is_none()
                && !span.style.add_modifier.contains(Modifier::REVERSED)
                && !span.style.add_modifier.contains(Modifier::BOLD)
        }));

        let mut plain_text = String::from("<plain-text>\n");
        for _ in 0..MAX_TRANSCRIPT_LINES + 5 {
            plain_text.push_str("**literal**\n");
        }
        plain_text.push_str("</plain-text>");
        let mut plain = TuiModel::new(&config);
        plain.push(OutputKind::Content, &plain_text, false);
        let lines = plain.transcript_visual_lines(80);
        assert!(!lines.is_empty());
        assert!(lines.iter().flat_map(|line| &line.spans).all(|span| {
            !span.style.add_modifier.contains(Modifier::BOLD)
                && span.style.fg != Some(Color::Cyan)
        }));
        assert!(!lines.iter().flat_map(|line| &line.spans)
            .any(|span| span.content.contains("plain-text")));
    }

    #[test]
    fn eviction_transfers_open_stream_carry_to_its_cursor() {
        let mut config = CliConfig::default();
        config.enable_syntax_highlighting = false;
        config.show_thinking = true;
        let session = SessionId::new("evicted-open");
        let turn = TurnId::new("evicted-open-turn");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        model.push_thinking_for_session(&session, &turn, "```rust\n");
        let flood = "let flooded = 0;\n".repeat(MAX_TRANSCRIPT_LINES + 5);
        model.push_turn_for_session(Some(&session), &turn, OutputKind::Content, &flood, true);
        assert!(
            model.lines.iter().all(|line| line.block != Some(1)),
            "every row of the open thinking stream is evicted"
        );
        model.push_thinking_for_session(&session, &turn, "let kept = 1;\n```");
        let lines = model.transcript_visual_lines(80);
        let kept = lines
            .iter()
            .flat_map(|line| &line.spans)
            .find(|span| span.content.contains("kept"))
            .expect("continued fenced line is visible");
        assert_eq!(
            kept.style.fg,
            Some(Color::Cyan),
            "the fenced-code carry follows the stream cursor after full eviction"
        );
        assert!(!lines
            .iter()
            .flat_map(|line| &line.spans)
            .any(|span| span.content.contains("```")));
    }

    #[test]
    fn evicted_partial_code_seals_at_the_next_newline() {
        let mut config = CliConfig::default();
        config.enable_syntax_highlighting = true;
        let session = SessionId::new("pending-code-newline");
        let turn = TurnId::new("pending-code-answer");
        let flood_content = "filler\n".repeat(MAX_TRANSCRIPT_LINES + 5);
        let mut model = TuiModel::new(&config);
        let answer_key = AnswerStreamKey {
            agent_id: None,
            turn_scope: None,
            turn_id: turn.clone(),
            llm_call_id: None,
        };
        model.focus_session(Some(&session));
        model.push_turn_for_session(
            Some(&session), &turn, OutputKind::Content, "```rust\nlet message = \"", true,
        );
        let block = model.streams.answers.get(&answer_key).unwrap().block;
        let flood_turn = TurnId::new("code-flood-turn");
        model.push_turn_for_session(
            Some(&session),
            &flood_turn,
            OutputKind::Content,
            &flood_content,
            false,
        );
        assert!(model.lines.iter().all(|line| line.block != Some(block)));
        assert!(model.streams.answers.get(&answer_key).unwrap().carry.has_pending_code());

        model.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "hel", true);
        let first = model.lines.iter().find(|line| line.block == Some(block)).unwrap();
        assert!(first.carry.has_pending_code());
        assert!(!model.streams.answers.get(&answer_key).unwrap().carry.has_pending_code());

        model.push_turn_for_session(
            Some(&session), &turn, OutputKind::Content, "lo\";\nlet next = 1;", true,
        );
        let first = model.lines.iter().find(|line| line.block == Some(block)).unwrap();
        assert!(!first.carry.has_pending_code());
        assert!(!model.streams.answers.get(&answer_key).unwrap().carry.has_pending_code());

        let mut reference = TuiModel::new(&config);
        reference.push(
            OutputKind::Content, "```rust\nlet message = \"hello\";\nlet next = 1;", false,
        );
        let expected = reference.transcript_visual_lines(80).into_iter()
            .flat_map(|line| line.spans)
            .find(|span| span.content.contains("hello"))
            .expect("reference string is visible").style;
        let actual = model.transcript_visual_lines(80).into_iter()
            .flat_map(|line| line.spans)
            .find(|span| span.content.contains("hello"))
            .expect("continued string is visible").style;
        assert_eq!(actual, expected);
    }

    #[test]
    fn evicted_partial_code_seals_on_stream_completion_and_replacement() {
        let mut config = CliConfig::default();
        config.enable_syntax_highlighting = true;
        config.show_thinking = true;
        let session = SessionId::new("pending-code-finish");
        let answer_replaced = TurnId::new("answer-replaced");
        let answer_finished = TurnId::new("answer-finished");
        let thinking = TurnId::new("thinking-finished");
        let discarded = TurnId::new("discarded");
        let flood_content = "filler\n".repeat(MAX_TRANSCRIPT_LINES + 5);
        let answer_replaced_key = AnswerStreamKey {
            agent_id: None,
            turn_scope: None,
            turn_id: answer_replaced.clone(),
            llm_call_id: None,
        };
        let answer_finished_key = AnswerStreamKey {
            agent_id: None,
            turn_scope: None,
            turn_id: answer_finished.clone(),
            llm_call_id: None,
        };
        let discarded_key = AnswerStreamKey {
            agent_id: None,
            turn_scope: None,
            turn_id: discarded.clone(),
            llm_call_id: None,
        };
        let code = "```rust\nlet message = \"";
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));

        model.push(OutputKind::Content, code, true);
        let generic_block = model.streams.generic.as_ref().unwrap().block;
        model.push_turn_for_session(Some(&session), &answer_replaced, OutputKind::Content, code, true);
        let replaced_block = model.streams.answers.get(&answer_replaced_key).unwrap().block;
        model.push_turn_for_session(Some(&session), &answer_finished, OutputKind::Content, code, true);
        let finished_block = model.streams.answers.get(&answer_finished_key).unwrap().block;
        model.push_thinking_for_session(&session, &thinking, code);
        let thinking_block = model.streams.thinking.get(&thinking).unwrap().block;
        model.push_turn_for_session(Some(&session), &discarded, OutputKind::Content, code, true);
        let discarded_block = model.streams.answers.get(&discarded_key).unwrap().block;
        let blocks = [generic_block, replaced_block, finished_block, thinking_block];

        let flood_turn = TurnId::new("carry-flood-turn");
        model.push_turn_for_session(
            Some(&session),
            &flood_turn,
            OutputKind::Content,
            &flood_content,
            false,
        );
        assert!(model.lines.iter().all(|line| !blocks.contains(&line.block.unwrap_or(0))));
        assert!(model.streams.answers.get(&discarded_key).unwrap().carry.has_pending_code());
        model.finish_turn_stream_for_session(Some(&session), &discarded);
        assert!(!model.streams.answers.contains_key(&discarded_key));
        assert!(model.lines.iter().all(|line| line.block != Some(discarded_block)));

        model.push(OutputKind::Content, "hello", true);
        model.push_turn_for_session(Some(&session), &answer_replaced, OutputKind::Content, "hello", true);
        model.push_turn_for_session(Some(&session), &answer_finished, OutputKind::Content, "hello", true);
        model.push_thinking_for_session(&session, &thinking, "hello");
        for block in blocks {
            let first = model.lines.iter().find(|line| line.block == Some(block)).unwrap();
            assert!(first.carry.has_pending_code());
        }

        model.finish_stream();
        model.push_turn_for_session(Some(&session), &answer_replaced, OutputKind::Content, "replacement", false);
        model.finish_turn_stream_for_session(Some(&session), &answer_finished);
        model.finish_turn_stream_for_session(Some(&session), &thinking);
        for block in blocks {
            let first = model.lines.iter().find(|line| line.block == Some(block)).unwrap();
            assert!(!first.carry.has_pending_code());
        }

        let mut reference = TuiModel::new(&config);
        reference.push(OutputKind::Content, "```rust\nlet message = \"hello", false);
        let expected = reference.transcript_visual_lines(80).into_iter()
            .flat_map(|line| line.spans)
            .find(|span| span.content.contains("hello"))
            .expect("reference string is visible").style;
        let actual = model.transcript_visual_lines(80).into_iter()
            .flat_map(|line| line.spans)
            .filter(|span| span.content.contains("hello"))
            .map(|span| span.style)
            .collect::<Vec<_>>();
        assert_eq!(actual.len(), blocks.len());
        assert!(actual.iter().all(|style| *style == expected));
    }

    #[test]
    fn first_focus_merges_durable_prefix_with_parked_live_tail() {
        let mut config = CliConfig::default();
        config.show_tool_output = true;
        let session_id = SessionId::new("first-focus-merged-session");
        let root_agent = AgentId::new("first-focus-root-agent");
        let root_turn = TurnId::new("first-focus-root-turn");
        let root_input = root_anchor(
            &session_id,
            &root_agent,
            &root_turn,
            "first-focus-root-record",
            TurnDisplayAnchorKind::ExecutionInput,
        );
        let root_final = root_anchor(
            &session_id,
            &root_agent,
            &root_turn,
            "first-focus-root-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let durable_shared = tool_presentation_snapshot(
            &session_id,
            "execution-shared",
            "call-shared",
            1,
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Running,
            Some("stale durable result"),
        );
        let mut durable_tool_message = rcode_protocol::DialogMessage {
            role: rcode_protocol::Role::Tool,
            content: "stale durable result".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some("call-shared".to_string()),
            timestamp_ms: 1,
            extra: serde_json::Map::new(),
        };
        durable_shared.write_metadata(&mut durable_tool_message);
        let mut tool_results = BTreeMap::new();
        tool_results.insert(
            2,
            rcode_protocol::ToolResultDisplay::markdown("stale durable result".to_string()),
        );
        let replay = SessionReplay {
            root_messages: vec![
                replay_message(
                    rcode_protocol::Role::User,
                    "durable prompt",
                    Some(root_input),
                ),
                replay_message(
                    rcode_protocol::Role::Assistant,
                    "durable answer",
                    Some(root_final),
                ),
                durable_tool_message,
            ],
            child_replies: Vec::new(),
            root_retries: Vec::new(),
            tool_results,
        };
        let mut live_shared = durable_shared.clone();
        live_shared.revision = 2;
        live_shared.content = Some("raw fresh live content".to_string());
        live_shared.result_markdown = Some("fresh live result".to_string());
        let mut live_only = tool_presentation_snapshot(
            &session_id,
            "execution-live",
            "call-live",
            1,
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Succeeded,
            Some("raw live only content"),
        );
        live_only.result_markdown = Some("live only result".to_string());
        let answer_agent = AgentId::new("first-focus-answer-agent");
        let answer_turn = TurnId::new("first-focus-answer-turn");
        let parked_origin = answer_origin(&session_id, &answer_agent, &answer_turn, scope_id());
        let mut model = TuiModel::new(&config);
        assert!(model.write_tool_presentation(Some(&session_id), &live_shared, true));
        assert!(model.write_tool_presentation(Some(&session_id), &live_only, true));
        let (parked_generation, parked_block) = model
            .write_answer(&parked_origin, Some(&session_id), "parked partial", true)
            .expect("parks the streaming answer");
        assert!(model.lines.is_empty());
        assert!(model.session_transcripts.contains_key(&session_id.0));

        let retained_ids = model.seed_session_replay(&session_id, replay);
        assert_eq!(retained_ids, vec!["first-focus-root-record"]);
        assert!(model.lines.is_empty());
        model.focus_session(Some(&session_id));
        assert!(!model.session_transcripts.contains_key(&session_id.0));

        let source = transcript_text(&model, 80);
        let position = |text: &str| {
            source
                .iter()
                .position(|line| line.contains(text))
                .unwrap_or_else(|| panic!("missing transcript line {text:?}: {source:?}"))
        };
        assert!(position("durable prompt") < position("durable answer"));
        assert!(position("durable answer") < position("fresh live result"));
        assert!(position("fresh live result") < position("live only result"));
        assert!(position("live only result") < position("parked partial"));
        assert_eq!(
            source
                .iter()
                .filter(|line| line.contains("Read file ·"))
                .count(),
            2
        );
        assert!(!source
            .iter()
            .any(|line| line.contains("stale durable result")
                || line.contains("raw fresh live content")
                || line.contains("raw live only content")));

        let mut completed_shared = live_shared.clone();
        completed_shared.revision = 3;
        completed_shared.status = ToolPresentationStatus::Succeeded;
        completed_shared.content = Some("raw completed live content".to_string());
        completed_shared.result_markdown = Some("completed live result".to_string());
        assert!(model.write_tool_presentation(Some(&session_id), &completed_shared, true));
        let updated = transcript_text(&model, 80);
        assert_eq!(
            updated
                .iter()
                .filter(|line| line.contains("Read file ·"))
                .count(),
            2
        );
        let updated_position = |text: &str| {
            updated
                .iter()
                .position(|line| line.contains(text))
                .unwrap_or_else(|| panic!("missing updated line {text:?}: {updated:?}"))
        };
        assert!(
            updated_position("durable answer") < updated_position("completed live result")
        );
        assert!(
            updated_position("completed live result") < updated_position("live only result")
        );
        assert!(!updated
            .iter()
            .any(|line| line.contains("fresh live result")));
        assert!(!updated
            .iter()
            .any(|line| line.contains("stale durable result")
                || line.contains("raw completed live content")));

        assert_eq!(model.transcript_generation, parked_generation);
        let parked_line = model
            .lines
            .iter()
            .find(|line| line.block == Some(parked_block))
            .expect("parked answer block index survives the merge");
        assert_eq!(parked_line.source_line, 0);
        assert_eq!(parked_line.text, "parked partial");
        let parked_anchor = root_anchor(
            &session_id,
            &answer_agent,
            &answer_turn,
            "first-focus-parked-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        assert!(model.mark_final_reply(
            &session_id,
            parked_generation,
            parked_block,
            parked_anchor.clone(),
            "parked partial",
        ));
        assert_eq!(
            model.streams.answer_blocks[&parked_block].anchor.as_ref(),
            Some(&parked_anchor)
        );
    }

    #[test]
    fn background_tool_presentations_are_parked_by_session() {
        let mut model = TuiModel::new(&CliConfig::default());
        let session = SessionId::new("parked-tool-session");
        let other_session = SessionId::new("other-tool-session");
        let mut presentation = tool_presentation_snapshot(
            &session,
            "execution-parked",
            "call-parked",
            1,
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Succeeded,
            Some("raw parked content stays hidden"),
        );
        presentation.result_markdown = Some("parked session output".to_string());

        assert!(model.write_tool_presentation(Some(&session), &presentation, true));
        assert!(model.lines.is_empty());
        model.focus_session(Some(&other_session));
        assert!(!transcript_text(&model, 80).join("\n").contains("parked session output"));
        model.focus_session(Some(&session));
        let visible = transcript_text(&model, 80).join("\n");
        assert!(visible.contains("Read file · read_file · succeeded"));
        assert!(visible.contains("parked session output"));
        assert!(!visible.contains("raw parked content stays hidden"));
    }


    #[test]
    fn user_echo_batches_retention_without_losing_plain_context() {
        let mut model = TuiModel::new(&CliConfig::default());
        let text = format!(
            "<plain-text>\n{}</plain-text>",
            "**literal**\n".repeat(MAX_TRANSCRIPT_LINES + TRIM_BATCH_LINES + 5),
        );
        model.echo_submitted(&text);
        assert!(model.lines.len() <= MAX_TRANSCRIPT_LINES);
        let lines = model.transcript_visual_lines(80);
        assert!(lines.iter().flat_map(|line| &line.spans).any(|span| {
            span.content.contains("**literal**")
                && !span.style.add_modifier.contains(Modifier::BOLD)
        }));
        assert!(!lines.iter().flat_map(|line| &line.spans)
            .any(|span| span.content.contains("plain-text")));
    }

    #[test]
    fn same_turn_thinking_separates_answer_across_completion() {
        let mut config = CliConfig::default();
        config.show_thinking = true;
        let session = SessionId::new("spacing-call");
        let turn = TurnId::new("spacing-call-turn");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session));
        model.push_thinking_for_session(&session, &turn, "reason");
        model.finish_turn_stream_for_session(Some(&session), &turn);
        model.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "answer", true);
        model.push_turn_for_session(Some(&session), &turn, OutputKind::Content, " more", true);
        assert_eq!(
            transcript_text(&model, 80),
            vec!["reason", "", "answer more", ""],
            "the visible thinking boundary is independent of the completed model call"
        );

        model.finish_turn_stream_for_session(Some(&session), &turn);
        model.push_thinking_for_session(&session, &turn, "second");
        model.finish_turn_stream_for_session(Some(&session), &turn);
        model.push_turn_for_session(Some(&session), &turn, OutputKind::Content, "reply", false);
        assert_eq!(
            transcript_text(&model, 80),
            vec!["reason", "", "answer more", "", "second", "", "reply", ""]
        );
    }

    #[test]
    fn verbatim_wrapping_keeps_joined_emoji_graphemes() {
        let family = "👨‍👩‍👧‍👦";
        let text = format!("{family}x");
        assert_eq!(wrap_str_verbatim(&text, 1), vec![family, "x"]);
        let mut model = TuiModel::new(&CliConfig::default());
        model.push(
            OutputKind::Content,
            &format!("<plain-text>{text}</plain-text>"),
            false,
        );
        assert_eq!(
            transcript_text(&model, 1),
            vec![family.to_string(), "x".to_string()]
        );
        assert_eq!(transcript_text(&model, 1).concat(), text);
    }

    #[test]
    fn table_items_stay_compact_and_highlight_toggle_reprojects() {
        let mut config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        model.push(
            OutputKind::Content,
            "| Name | Description |\n| --- | --- |\n| alpha | beta |",
            false,
        );
        let carrier = model
            .lines
            .iter()
            .find(|line| line.rows.is_some())
            .expect("table carrier exists");
        assert!(carrier
            .rows
            .as_ref()
            .expect("table rows exist")
            .iter()
            .any(|item| matches!(item, markdown::Item::Table(_))));

        config.enable_syntax_highlighting = true;
        model.set_config(&config, &SharedFrontendTemplates::default(), false);
        model.push(OutputKind::Content, "```rust\nlet word = \"text\";\n```", false);
        let enabled = model.transcript_visual_lines(80);
        let enabled_code = enabled
            .iter()
            .flat_map(|line| &line.spans)
            .filter(|span| {
                span.content == "let" || span.content.contains("word") || span.content.contains("text")
            })
            .collect::<Vec<_>>();
        assert!(enabled_code
            .iter()
            .any(|span| span.style.fg != Some(Color::Cyan)));

        config.enable_syntax_highlighting = false;
        model.set_config(&config, &SharedFrontendTemplates::default(), false);
        let disabled = model.transcript_visual_lines(80);
        let disabled_code = disabled
            .iter()
            .flat_map(|line| &line.spans)
            .filter(|span| {
                span.content == "let" || span.content.contains("word") || span.content.contains("text")
            })
            .collect::<Vec<_>>();
        assert!(!disabled_code.is_empty());
        assert!(disabled_code
            .iter()
            .all(|span| span.style.fg == Some(Color::Cyan)));
    }

    #[test]
    fn typescript_replay_and_highlighting_reprojection_keep_scope_styles() {
        let mut config = CliConfig::default();
        config.enable_syntax_highlighting = true;
        let session = SessionId::new("typescript-replay");
        let turn = TurnId::new("typescript-turn");
        let source = "```typescript\ninterface User { name: string; }\nfunction greet(user: User): string { return user.name; }\n```";

        let mut live = TuiModel::new(&config);
        live.focus_session(Some(&session));
        live.push_turn_for_session(
            Some(&session),
            &turn,
            OutputKind::Content,
            source,
            true,
        );
        live.finish_turn_stream_for_session(Some(&session), &turn);
        live.finish_session_block(Some(&session));

        let stored = rcode_protocol::DialogMessage::assistant(source, Vec::new(), 1);
        let mut replay = TuiModel::new(&config);
        replay.focus_session(Some(&session));
        replay.seed_session_history(&session, std::slice::from_ref(&stored));
        assert_eq!(transcript_styles(&live), transcript_styles(&replay));

        let enabled = transcript_styles(&live);
        let spans = live
            .transcript_visual_lines(80)
            .into_iter()
            .flat_map(|line| line.spans)
            .collect::<Vec<_>>();
        assert!(spans.iter().all(|span| span.style.bg.is_none()));
        assert!(spans.iter().all(|span| {
            !span.style.add_modifier.contains(Modifier::REVERSED)
        }));
        for (token, color) in [
            ("interface", Color::Magenta),
            ("User", Color::LightCyan),
            ("string", Color::LightCyan),
        ] {
            let span = spans
                .iter()
                .find(|span| span.content.as_ref() == token)
                .unwrap_or_else(|| panic!("missing TypeScript token {token:?}"));
            assert_eq!(span.style.fg, Some(color), "{token}");
        }

        config.enable_syntax_highlighting = false;
        live.set_config(&config, &SharedFrontendTemplates::default(), false);
        let disabled = live.transcript_visual_lines(80);
        for token in ["interface", "User", "string"] {
            let span = disabled
                .iter()
                .flat_map(|line| &line.spans)
                .find(|span| span.content.contains(token))
                .unwrap_or_else(|| panic!("missing unhighlighted TypeScript token {token:?}"));
            assert_eq!(span.style.fg, Some(Color::Cyan), "{token}");
        }

        config.enable_syntax_highlighting = true;
        live.set_config(&config, &SharedFrontendTemplates::default(), false);
        assert_eq!(transcript_styles(&live), enabled);
    }

    #[test]
    fn forgetting_a_deleted_session_discards_only_its_transcript() {
        let config = CliConfig::default();
        let first = SessionId::new("first");
        let second = SessionId::new("second");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&first));
        model.push_for_session(Some(&first), OutputKind::Content, "first text", false);
        model.push_for_session(Some(&second), OutputKind::Content, "second text", false);
        model.forget_session(&second);
        model.focus_session(Some(&second));
        assert!(model.lines.is_empty());
        model.focus_session(Some(&first));
        assert_eq!(transcript_text(&model, 80), vec!["first text"]);
        model.forget_session(&first);
        model.focus_session(Some(&first));
        assert!(model.lines.is_empty());
    }

    #[test]
    fn prompt_origin_controls_implicit_rust_style() {
        let config = CliConfig::default();
        let mut default_model = TuiModel::new(&config);
        let default_buffer = render_buffer_at(&mut default_model, 40, 8);
        let default_prompt_row = (0..default_buffer.area.height)
            .find(|&y| buffer_row_text(&default_buffer, y).contains("rcode> "))
            .expect("default prompt is rendered");
        assert_eq!(default_model.prompt_text.text, "rcode> ");
        assert_eq!(default_model.prompt_text.display_width(), 7);
        assert_eq!(
            default_buffer.cell((1, default_prompt_row)).unwrap().fg,
            Color::Rgb(206, 65, 43)
        );

        let status_items = BTreeMap::new();
        let mut explicit_model = TuiModel::new(&config);
        apply_test_view_with_status(
            &mut explicit_model,
            &config,
            &[],
            &[],
            true,
            &status_items,
        );
        let explicit_buffer = render_buffer_at(&mut explicit_model, 40, 8);
        let explicit_prompt_row = (0..explicit_buffer.area.height)
            .find(|&y| buffer_row_text(&explicit_buffer, y).contains("rcode> "))
            .expect("explicit default prompt is rendered");
        let explicit_prompt_style = explicit_buffer.cell((1, explicit_prompt_row)).unwrap();
        assert_ne!(explicit_prompt_style.fg, Color::Rgb(206, 65, 43));
        assert!(explicit_prompt_style.modifier.contains(Modifier::BOLD));

        let mut custom_config = CliConfig::default();
        custom_config.prompt = "custom> ".to_string();
        let mut custom_model = TuiModel::new(&custom_config);
        let custom_buffer = render_buffer_at(&mut custom_model, 40, 8);
        let custom_prompt_row = (0..custom_buffer.area.height)
            .find(|&y| buffer_row_text(&custom_buffer, y).contains("custom> "))
            .expect("programmatic custom prompt is rendered");
        assert_ne!(
            custom_buffer.cell((1, custom_prompt_row)).unwrap().fg,
            Color::Rgb(206, 65, 43)
        );
    }

    #[test]
    fn prompt_formatting_supports_tags_and_literal_braces() {
        let mut config = CliConfig::default();
        config.prompt =
            "{{{bold}B{italic}I{dim}D{underline}U{#12aBcD}F{bg:#010203}G{reset}{rust}R}}"
                .to_string();
        let status_items = BTreeMap::new();
        let mut model = TuiModel::new(&config);
        apply_test_view_with_status(
            &mut model,
            &config,
            &[],
            &[],
            true,
            &status_items,
        );

        let buffer = render_buffer_at(&mut model, 40, 8);
        let visible_prompt = "{BIDUFGR}";
        let prompt_row = (0..buffer.area.height)
            .find(|&y| buffer_row_text(&buffer, y).contains(visible_prompt))
            .expect("formatted prompt omits tags and expands escaped braces");
        assert_eq!(model.prompt_text.text, visible_prompt);
        assert_eq!(model.prompt_text.display_width(), visible_prompt.len());
        assert!(buffer
            .cell((2, prompt_row))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
        assert!(buffer
            .cell((3, prompt_row))
            .unwrap()
            .modifier
            .contains(Modifier::ITALIC));
        assert!(buffer
            .cell((4, prompt_row))
            .unwrap()
            .modifier
            .contains(Modifier::DIM));
        assert!(buffer
            .cell((5, prompt_row))
            .unwrap()
            .modifier
            .contains(Modifier::UNDERLINED));
        assert_eq!(
            buffer.cell((6, prompt_row)).unwrap().fg,
            Color::Rgb(18, 171, 205)
        );
        assert_eq!(
            buffer.cell((7, prompt_row)).unwrap().bg,
            Color::Rgb(1, 2, 3)
        );
        assert_eq!(
            buffer.cell((8, prompt_row)).unwrap().fg,
            Color::Rgb(206, 65, 43)
        );
    }

    #[test]
    fn divider_uses_default_named_and_hex_colors() {
        let defaults: CliConfig = serde_json::from_value(serde_json::json!({}))
            .expect("omitted TUI settings use their defaults");
        let shared_defaults = SharedFrontendTemplates::default();
        assert_eq!(defaults.divider_color, "dark_gray");
        assert_eq!(
            shared_defaults.top_status_bar,
            rcode_protocol::DEFAULT_TOP_STATUS_TEMPLATE
                .iter()
                .map(|template| (*template).to_string())
                .collect::<Vec<_>>()
        );

        let mut default_model =
            TuiModel::new_with_templates(&defaults, &shared_defaults);
        let default_buffer = render_buffer_at(&mut default_model, 40, 8);
        assert!(buffer_row_has_color(&default_buffer, 1, Color::DarkGray));
        assert!(buffer_row_has_color(&default_buffer, 5, Color::DarkGray));
        assert_eq!(
            shared_defaults.status_bar,
            vec![
                "{turn_status}".to_string(),
                "{background_busy}".to_string(),
                "{model}".to_string(),
                "config v{config_version}".to_string(),
                "cache rate {cache_rate|percent}".to_string(),
            ]
        );

        let colors = [
            ("dark_gray", Color::DarkGray),
            ("gray", Color::Gray),
            ("black", Color::Black),
            ("white", Color::White),
            ("red", Color::Red),
            ("green", Color::Green),
            ("yellow", Color::Yellow),
            ("blue", Color::Blue),
            ("magenta", Color::Magenta),
            ("cyan", Color::Cyan),
            ("rust", Color::Rgb(206, 65, 43)),
            ("#CE412B", Color::Rgb(206, 65, 43)),
            ("#01aBcD", Color::Rgb(1, 171, 205)),
        ];
        for (name, color) in colors {
            let mut config = CliConfig::default();
            config.divider_color = name.to_string();
            assert!(config.validate().is_ok(), "{name} is accepted");
            let mut model = TuiModel::new(&config);
            let buffer = render_buffer_at(&mut model, 40, 8);
            assert!(
                buffer_row_has_color(&buffer, 1, color),
                "divider uses configured color {name}"
            );
            assert!(
                buffer_row_has_color(&buffer, 5, color),
                "bottom divider uses configured color {name}"
            );
        }

        let mut invalid = CliConfig::default();
        invalid.divider_color = "orange".to_string();
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn status_templates_filter_empty_values_and_keep_provider_text_literal() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.status_bar = vec![
            "{missing}".to_string(),
            "config v{config_version}".to_string(),
            "{model}".to_string(),
            "{{literal}}".to_string(),
            "{bold}styled{reset}".to_string(),
            "{empty}".to_string(),
            "{control}".to_string(),
        ];
        shared.top_status_bar.clone_from(&shared.status_bar);
        let status_items = BTreeMap::from([
            ("config_version".to_string(), "42".to_string()),
            ("model".to_string(), "{rust}{bold} literal".to_string()),
            ("empty".to_string(), String::new()),
            (
                "control".to_string(),
                "first\r\nsecond\u{0085}\tend".to_string(),
            ),
        ]);
        let mut model = TuiModel::new_with_templates(&config, &shared);
        apply_test_view_with_shared_status(
            &mut model,
            &config,
            &shared,
            &[],
            &[],
            false,
            &status_items,
        );

        let buffer = render_buffer_at(&mut model, 80, 8);
        let expected = "config v42 · {rust}{bold} literal · {literal} · styled · first  second  end";
        for row in [0, 6] {
            let status = buffer_row_text(&buffer, row);
            assert_eq!(status.trim(), expected);
            let provider_start = status.find("{rust}").expect("provider value is literal") as u16;
            let provider_cell = buffer.cell((provider_start, row)).unwrap();
            assert_eq!(provider_cell.fg, Color::DarkGray);
            assert!(!provider_cell.modifier.contains(Modifier::BOLD));
            let styled_start = status.find("styled").expect("format tags style template text") as u16;
            assert!(buffer
                .cell((styled_start, row))
                .unwrap()
                .modifier
                .contains(Modifier::BOLD));
        }

        let updated_config = config.clone();
        let mut updated_shared = shared.clone();
        updated_shared.status_bar = vec!["{model}".to_string()];
        updated_shared.top_status_bar = vec!["top: {model}".to_string()];
        let updated_items = BTreeMap::from([("model".to_string(), "updated".to_string())]);
        apply_test_view_with_shared_status(
            &mut model,
            &updated_config,
            &updated_shared,
            &[],
            &[],
            false,
            &updated_items,
        );
        let updated_buffer = render_buffer_at(&mut model, 80, 8);
        assert_eq!(buffer_row_text(&updated_buffer, 0).trim(), "top: updated");
        assert_eq!(buffer_row_text(&updated_buffer, 6).trim(), "updated");
    }

    #[test]
    fn status_templates_apply_protocol_display_formats_per_occurrence() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar.clear();
        shared.status_bar = vec![
            "{input_tokens|grouped}".to_string(),
            "{input_tokens|compact}".to_string(),
            "{output_tokens|compact}".to_string(),
            "{last_root_turn_duration_ms} s".to_string(),
            "{last_root_turn_completed_at_ms|yyyy-MM-dd HH:mm:ss.SSS|UTC}".to_string(),
            "{session|compact}".to_string(),
            "{model|compact}".to_string(),
            "{unknown|compact}".to_string(),
            "{live_session_count|compact}".to_string(),
        ];
        let status_items = BTreeMap::from([
            ("input_tokens".to_string(), "1234".to_string()),
            ("output_tokens".to_string(), "≥1999".to_string()),
            ("last_root_turn_duration_ms".to_string(), "42".to_string()),
            (
                "last_root_turn_completed_at_ms".to_string(),
                "1709210096789".to_string(),
            ),
            ("session".to_string(), "1234".to_string()),
            ("model".to_string(), "{bold} literal".to_string()),
            ("live_session_count".to_string(), "0".to_string()),
        ]);
        let mut model = TuiModel::new_with_templates(&config, &shared);
        apply_test_view_with_shared_status(
            &mut model,
            &config,
            &shared,
            &[],
            &[],
            false,
            &status_items,
        );
        let buffer = render_buffer_at(&mut model, 120, 8);
        let expected = "1,234 · 1.2K · ≥1.9K · 0.042 s · 2024-02-29 12:34:56.789 · 1234 · {bold} literal · 0";
        assert_eq!(buffer_row_text(&buffer, 6).trim(), expected);
    }

    #[test]
    fn cache_rates_apply_protocol_display_formats_in_both_bars_and_footer() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar = vec![
            "top {cache_rate|percent}".to_string(),
            "{cache_rate|fixed.2}".to_string(),
        ];
        shared.status_bar = vec![
            "bottom {cache_rate|fixed.2}".to_string(),
            "{cache_rate|percent}".to_string(),
        ];
        let status_items = BTreeMap::from([("cache_rate".to_string(), "0.145".to_string())]);
        let mut model = TuiModel::new_with_templates(&config, &shared);
        apply_test_view_with_shared_status(
            &mut model,
            &config,
            &shared,
            &[],
            &[],
            false,
            &status_items,
        );
        let buffer = render_buffer_at(&mut model, 120, 8);
        assert_eq!(buffer_row_text(&buffer, 0).trim(), "top 14.5% · 0.15");
        assert_eq!(buffer_row_text(&buffer, 6).trim(), "bottom 0.15 · 14.5%");

        let session_id = SessionId::new("rate-footer-session");
        let agent_id = AgentId::new("rate-footer-agent");
        let turn_id = TurnId::new("rate-footer-turn");
        let anchor = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "rate-footer-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let mut metrics = footer_metrics(&anchor, 1);
        metrics.record.totals.cache_usage = Some(rcode_protocol::TurnCacheUsage {
            input_tokens: 8,
            cache_read_input_tokens: 1,
            reported_responses: 1,
            overflowed: false,
        });
        let templates = vec![
            "{turn_cache_rate|percent}".to_string(),
            "{turn_cache_rate|percent.1}".to_string(),
            "{turn_cache_rate|fixed.2}".to_string(),
            "{turn_cache_rate|percent.0}".to_string(),
            "{turn_cache_rate|percent.7}".to_string(),
            "{turn_cache_rate}".to_string(),
        ];
        let footer = format_turn_footer(&metrics, &templates)
            .expect("paired cache metrics render the footer rate formats");
        assert_eq!(
            footer.text,
            "12.5% · 12.5% · 0.13 · 13% · 0.125 · 0.125"
        );
    }

    #[test]
    fn status_template_omission_applies_only_to_directly_parenthesized_unavailable_builtins() {
        let status_items = BTreeMap::from([
            ("cache_rate".to_string(), "0.5".to_string()),
            ("output_tokens".to_string(), "0".to_string()),
            ("model".to_string(), "({cache_rate|percent})".to_string()),
            ("custom_rate|percent".to_string(), "0.5".to_string()),
        ]);
        let templates = vec![
            "known ({cache_rate|percent})".to_string(),
            "zero ({output_tokens})".to_string(),
            "gone ({turn_cache_rate|percent})".to_string(),
            "kept before {output_tokens} ({turn_cache_rate|percent}) after".to_string(),
            "double {output_tokens}  ({turn_cache_rate|percent})".to_string(),
            "tab {output_tokens}\t({turn_cache_rate|percent})".to_string(),
            "unknown ({custom_missing|percent})".to_string(),
            "unknown value ({custom_rate|percent})".to_string(),
            "unknown {output_tokens} ({custom_missing|percent})".to_string(),
            "literal (text) and ()".to_string(),
            "text {output_tokens} (rate {turn_cache_rate|percent})".to_string(),
            "multi ({cache_rate|percent} {turn_cache_rate|percent})".to_string(),
            "escaped {output_tokens} {{x}} ({turn_cache_rate|percent})".to_string(),
            "inert {model}".to_string(),
            "{bold}{output_tokens} ({turn_cache_rate|percent}){reset} tail {{brace}}".to_string(),
        ];
        let mut rendered = Vec::new();
        format_status_templates(&templates, &status_items, &mut rendered);
        let texts: Vec<_> = rendered.iter().map(|item| item.text.as_str()).collect();
        assert_eq!(
            texts,
            vec![
                "known (50.0%)",
                "zero (0)",
                "kept before 0 after",
                "double 0 ",
                "tab 0\t",
                "unknown value (0.5)",
                "unknown 0 ()",
                "literal (text) and ()",
                "text 0 (rate )",
                "multi (50.0% )",
                "escaped 0 {x}",
                "inert ({cache_rate|percent})",
                "0 tail {brace}",
            ]
        );

        let empty = parse_styled_text(
            "({turn_cache_rate|percent})",
            Some(&BTreeMap::new()),
            Style::default(),
        );
        assert_eq!(empty.text, "");
        let prompt = parse_styled_text(
            "run ({turn_cache_rate|percent})",
            None,
            Style::default(),
        );
        assert_eq!(prompt.text, "run ({turn_cache_rate|percent})");
        let presentation = parse_presentation("run ({turn_cache_rate|percent})");
        assert_eq!(presentation.text, "run ({turn_cache_rate|percent})");
        let styled = parse_styled_text(
            "{bold}({turn_cache_rate|percent}){reset} tail {{brace}}",
            Some(&BTreeMap::new()),
            Style::default(),
        );
        assert_eq!(styled.text, " tail {brace}");
    }

    #[test]
    fn status_items_and_footer_hide_without_nonempty_placeholder_values() {
        let status_items = BTreeMap::from([
            ("cache_rate".to_string(), "0".to_string()),
            ("empty".to_string(), String::new()),
            ("provider".to_string(), "ok".to_string()),
            ("provider_empty".to_string(), String::new()),
            ("zero".to_string(), "0".to_string()),
        ]);
        let bar_templates = vec![
            "absent {missing}".to_string(),
            "empty {empty}".to_string(),
            "absent builtin {model}".to_string(),
            "provider {provider}".to_string(),
            "provider empty {provider_empty}".to_string(),
            "zero {zero}".to_string(),
            "cache rate {cache_rate|percent}".to_string(),
            "mixed {empty}/{zero}".to_string(),
            "literal-only".to_string(),
            "{bold}styled literal{reset}".to_string(),
        ];
        let mut rendered = Vec::new();
        format_status_templates(&bar_templates, &status_items, &mut rendered);
        let texts: Vec<_> = rendered.iter().map(|item| item.text.as_str()).collect();
        assert_eq!(
            texts,
            vec![
                "provider ok",
                "zero 0",
                "cache rate 0.0%",
                "mixed /0",
                "literal-only",
                "styled literal",
            ]
        );

        let session_id = SessionId::new("eligibility-footer-session");
        let agent_id = AgentId::new("eligibility-footer-agent");
        let turn_id = TurnId::new("eligibility-footer-turn");
        let anchor = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "eligibility-footer-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let footer_templates = vec![
            "absent {turn_unknown}".to_string(),
            "absent builtin {model}".to_string(),
            "missing metric {turn_cache_write_input_tokens}".to_string(),
            "zero {turn_output_tokens}".to_string(),
            "mixed {turn_unknown}/{turn_output_tokens}".to_string(),
            "literal-only".to_string(),
        ];
        assert_eq!(
            format_turn_footer(&footer_metrics(&anchor, 0), &footer_templates)
                .expect("footer keeps items with values or no placeholders")
                .text,
            "zero 0 · mixed /0 · literal-only"
        );
        assert!(format_turn_footer(
            &footer_metrics(&anchor, 0),
            &["literal-only".to_string()]
        )
        .is_none());
    }

    #[test]
    fn footer_omits_missing_turn_cache_rate_and_preserves_known_zero_and_unknown_punctuation() {
        let session_id = SessionId::new("footer-omission-session");
        let agent_id = AgentId::new("footer-omission-agent");
        let turn_id = TurnId::new("footer-omission-turn");
        let anchor = root_anchor(
            &session_id,
            &agent_id,
            &turn_id,
            "footer-omission-record",
            TurnDisplayAnchorKind::FinalReply,
        );
        let count = |known_sum: u64| rcode_protocol::TurnMetricCount {
            known_sum,
            reported_responses: 1,
            overflowed: false,
        };
        let templates = vec![
            "cached {turn_cache_read_input_tokens|compact} ({turn_cache_rate|percent})".to_string(),
        ];

        let mut missing = footer_metrics(&anchor, 7);
        missing.record.totals.cache_read_input_tokens = count(1536);
        let default_templates = SharedFrontendTemplates::default().turn_footer;
        assert_eq!(
            format_turn_footer(&missing, &default_templates)
                .expect("default footer omits the missing ratio but keeps cached count")
                .text,
            "out 7 · cached 1.5K · 1.000 s"
        );
        assert_eq!(
            format_turn_footer(&missing, &templates)
                .expect("cached count remains without the missing rate")
                .text,
            "cached 1.5K"
        );

        let mut known = footer_metrics(&anchor, 7);
        known.record.totals.cache_read_input_tokens = count(1536);
        known.record.totals.cache_usage = Some(rcode_protocol::TurnCacheUsage {
            input_tokens: 8,
            cache_read_input_tokens: 1,
            reported_responses: 1,
            overflowed: false,
        });
        assert_eq!(
            format_turn_footer(&known, &templates)
                .expect("known rate keeps its parentheses")
                .text,
            "cached 1.5K (12.5%)"
        );

        let mut zero = footer_metrics(&anchor, 7);
        zero.record.totals.cache_read_input_tokens = count(0);
        zero.record.totals.cache_usage = Some(rcode_protocol::TurnCacheUsage {
            input_tokens: 8,
            cache_read_input_tokens: 0,
            reported_responses: 1,
            overflowed: false,
        });
        assert_eq!(
            format_turn_footer(&zero, &templates)
                .expect("measured zero rate is not omitted")
                .text,
            "cached 0 (0.0%)"
        );

        let output_and_missing =
            vec!["out {turn_output_tokens} ({turn_cache_rate|percent})".to_string()];
        assert_eq!(
            format_turn_footer(&footer_metrics(&anchor, 7), &output_and_missing)
                .expect("unavailable footer rate omits its parentheses")
                .text,
            "out 7"
        );
        let output_and_unknown =
            vec!["out {turn_output_tokens} ({turn_unknown|percent})".to_string()];
        assert_eq!(
            format_turn_footer(&footer_metrics(&anchor, 7), &output_and_unknown)
                .expect("unknown footer key keeps its surrounding punctuation")
                .text,
            "out 7 ()"
        );
    }

    #[test]
    fn compact_layout_preserves_bottom_before_top_and_divider() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar = vec!["TOP".to_string()];
        shared.status_bar = vec!["BOTTOM".to_string()];

        let mut normal_model = TuiModel::new_with_templates(&config, &shared);
        let normal = render_buffer_at(&mut normal_model, 40, 8);
        assert_eq!(buffer_row_text(&normal, 0).trim(), "TOP");
        assert!(buffer_row_text(&normal, 1).contains('─'));
        assert!(buffer_row_text(&normal, 5).contains('─'));
        assert_eq!(buffer_row_text(&normal, 6).trim(), "BOTTOM");

        for (height, status_row) in [(4, 2), (3, 1), (2, 0)] {
            let mut model = TuiModel::new_with_templates(&config, &shared);
            let buffer = render_buffer_at(&mut model, 40, height);
            assert_eq!(
                buffer_row_text(&buffer, status_row).trim(),
                "BOTTOM",
                "bottom status remains visible at height {height}"
            );
            assert!(
                (0..height).all(|row| !buffer_row_text(&buffer, row).contains("TOP")),
                "top status is omitted at height {height}"
            );
            assert!(
                (0..height).all(|row| !buffer_row_text(&buffer, row).contains('─')),
                "divider is omitted with the top status at height {height}"
            );
            assert!(
                buffer_row_text(&buffer, height - 1).contains("rcode> "),
                "input remains visible at height {height}"
            );
        }

        let mut one_row_model = TuiModel::new_with_templates(&config, &shared);
        let one_row = render_buffer_at(&mut one_row_model, 40, 1);
        assert!(buffer_row_text(&one_row, 0).contains("rcode> "));
        assert!(!buffer_row_text(&one_row, 0).contains("BOTTOM"));
        assert!(!buffer_row_text(&one_row, 0).contains('─'));

        let mut hidden_shared = shared.clone();
        hidden_shared.top_status_bar.clear();
        let mut hidden_top_model = TuiModel::new_with_templates(&config, &hidden_shared);
        let hidden_top = render_buffer_at(&mut hidden_top_model, 40, 8);
        assert_eq!(buffer_row_text(&hidden_top, 6).trim(), "BOTTOM");
        assert!(!buffer_row_text(&hidden_top, 1).contains('─'));
        assert!(buffer_row_text(&hidden_top, 5).contains('─'));
    }

    #[test]
    fn echo_notice_and_completed_blocks_keep_one_trailing_blank() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        model.echo_submitted("first\nsecond");
        model.push(OutputKind::Notice, "notice", false);
        model.finish_session_block(None);
        model.finish_session_block(None);
        model.push(OutputKind::Content, "completed response", true);
        model.finish_session_block(None);

        assert_eq!(
            model.lines.iter().map(|line| line.text.as_str()).collect::<Vec<_>>(),
            vec![
                "first",
                "second",
                "",
                "notice",
                "",
                "completed response",
                "",
            ]
        );
        assert!(model.lines[0].user && model.lines[1].user);
        assert!(model.lines[0].prompt.is_none() && model.lines[1].prompt.is_none());
        assert!(!model.stream_open);

        let buffer = render_buffer_at(&mut model, 40, 16);
        for y in 2..=5 {
            for x in 0..40 {
                assert_eq!(
                    buffer.cell((x, y)).unwrap().bg,
                    USER_MESSAGE_BG,
                    "user block row {y} x {x}"
                );
            }
        }
        assert!(buffer_row_text(&buffer, 2).trim().is_empty());
        assert!(buffer_row_text(&buffer, 5).trim().is_empty());
        assert_eq!(content_row_text(&buffer, 3), "first");
        assert_eq!(content_row_text(&buffer, 4), "second");
        for y in [2u16, 3, 4, 5] {
            assert!(!buffer_row_text(&buffer, y).contains("rcode>"));
        }
        for y in [6u16, 8, 10] {
            assert!(buffer_row_text(&buffer, y).trim().is_empty());
            for x in 0..40 {
                assert_ne!(
                    buffer.cell((x, y)).unwrap().bg,
                    USER_MESSAGE_BG,
                    "inter-block row {y} x {x}"
                );
            }
        }
        assert_eq!(content_row_text(&buffer, 7), "notice");
        assert_eq!(content_row_text(&buffer, 9), "completed response");
        assert!(buffer_row_text(&buffer, 13).contains('─'));
        assert!(buffer_row_text(&buffer, 15).contains("rcode> "));
        assert_eq!(buffer.cell((1, 15)).unwrap().fg, Color::Rgb(206, 65, 43));

        model.set_prompt("next> ", true);
        let retained = render_buffer_at(&mut model, 40, 16);
        assert_eq!(content_row_text(&retained, 3), "first");
        assert_eq!(retained.cell((0, 3)).unwrap().bg, USER_MESSAGE_BG);
        assert!(buffer_row_text(&retained, 15).contains("next> "));
        assert!(!buffer_row_text(&retained, 3).contains("next> "));

        let mut wrapped = TuiModel::new(&config);
        wrapped.echo_submitted("alpha beta gamma delta");
        let wrapped_buffer = render_buffer_at(&mut wrapped, 12, 16);
        let dark_rows: Vec<u16> = (0..wrapped_buffer.area.height)
            .filter(|&y| wrapped_buffer.cell((0, y)).unwrap().bg == USER_MESSAGE_BG)
            .collect();
        assert!(
            dark_rows.len() >= 4,
            "wrapped block keeps top and bottom padding: {dark_rows:?}"
        );
        for &y in &dark_rows {
            for x in 0..12 {
                assert_eq!(wrapped_buffer.cell((x, y)).unwrap().bg, USER_MESSAGE_BG);
            }
            assert!(!buffer_row_text(&wrapped_buffer, y).contains("rcode>"));
        }
        assert!(buffer_row_text(&wrapped_buffer, dark_rows[0]).trim().is_empty());
        let content_rows: Vec<u16> = dark_rows
            .iter()
            .copied()
            .filter(|&y| !content_row_text(&wrapped_buffer, y).is_empty())
            .collect();
        assert!(content_rows.len() >= 2, "user message wraps at narrow width");
        assert_eq!(wrapped_buffer.cell((0, content_rows[0])).unwrap().symbol(), " ");
        assert_eq!(wrapped_buffer.cell((1, content_rows[0])).unwrap().symbol(), "a");
        assert!(buffer_row_text(&wrapped_buffer, *dark_rows.last().unwrap()).trim().is_empty());
    }

    #[test]
    fn command_echo_retains_prompt_while_plain_output_stays_unchanged() {
        let config = CliConfig::default();
        let mut command = TuiModel::new(&config);
        command.echo_submitted("/help");
        assert_eq!(command.lines[0].text, "rcode> /help");
        assert!(!command.lines[0].user);
        assert!(command.lines[0].prompt.is_some());

        let command_buffer = render_buffer_at(&mut command, 32, 12);
        let command_row = (0..command_buffer.area.height)
            .find(|&y| buffer_row_text(&command_buffer, y).contains("/help"))
            .expect("command echo is visible");
        assert!(buffer_row_text(&command_buffer, command_row).contains("rcode> /help"));
        assert_eq!(command_buffer.cell((1, command_row)).unwrap().symbol(), "r");
        assert_eq!(
            command_buffer.cell((1, command_row)).unwrap().fg,
            Color::Rgb(206, 65, 43)
        );
        assert!(command_buffer
            .cell((1, command_row))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
        for y in 2..command_buffer.area.height - 3 {
            for x in 0..32 {
                assert_ne!(
                    command_buffer.cell((x, y)).unwrap().bg,
                    USER_MESSAGE_BG,
                    "command echo has no user block background at y={y} x={x}"
                );
            }
        }

        let mut plain = TuiModel::new(&config);
        plain.push(OutputKind::Content, "plain text", false);
        let plain_buffer = render_buffer_at(&mut plain, 32, 12);
        let plain_row = (0..plain_buffer.area.height)
            .find(|&y| buffer_row_text(&plain_buffer, y).contains("plain text"))
            .expect("plain transcript row is visible");
        assert_eq!(content_row_text(&plain_buffer, plain_row), "plain text");
        for y in 2..plain_buffer.area.height - 3 {
            for x in 0..32 {
                assert_ne!(
                    plain_buffer.cell((x, y)).unwrap().bg,
                    USER_MESSAGE_BG,
                    "plain output keeps default background at y={y} x={x}"
                );
            }
        }
    }

    #[test]
    fn finishing_a_stream_does_not_add_block_spacing() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        model.push(OutputKind::Content, "stream", true);
        model.finish_stream();
        assert_eq!(
            model.lines.iter().map(|line| line.text.as_str()).collect::<Vec<_>>(),
            vec!["stream"]
        );

        model.finish_session_block(None);
        assert_eq!(
            model.lines.iter().map(|line| line.text.as_str()).collect::<Vec<_>>(),
            vec!["stream", ""]
        );
    }

    #[test]
    fn display_width_wrapping_handles_words_tokens_and_unicode() {
        assert_eq!(char_display_width('a'), 1);
        assert_eq!(char_display_width('界'), 2);
        assert_eq!(char_display_width('\u{200B}'), 0);
        assert_eq!(str_display_width("a界\u{200B}"), 3);
        assert_eq!(wrap_str_words("alpha beta gamma", 5), vec!["alpha", "beta", "gamma"]);
        assert_eq!(wrap_str_words("abc ", 3), vec!["abc"]);
        assert_eq!(wrap_str_words("abcdefgh", 3), vec!["abc", "def", "gh"]);
        assert_eq!(wrap_str_words("界面漢字", 3), vec!["界", "面", "漢", "字"]);
        assert_eq!(wrap_str_words("界x", 1), vec!["界", "x"]);
        assert_eq!(wrap_str_words("界\u{200B}界", 1), vec!["界\u{200B}", "界"]);
        assert_eq!(wrap_str_words("  abc", 3), vec!["  a", "bc"]);
        assert!(wrap_str_words("text", 0).is_empty());
        assert_eq!(wrap_str_words("", 4), vec![""]);
    }

    #[test]
    fn transcript_wraps_words_tokens_and_cjk_without_clipping() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let text = "alpha beta gamma https://example.com/long-token 界面漢字 ending";
        model.push(OutputKind::Content, text, false);

        let width = 12u16;
        let rows = render_transcript_rows(&mut model, width, 16);
        let compact = rows
            .join("")
            .chars()
            .filter(|ch| !ch.is_whitespace())
            .collect::<String>();
        assert_eq!(
            compact,
            "alphabetagammahttps://example.com/long-token界面漢字ending"
        );
        assert!(wrap_str_words(text, usize::from(width)).len() > 1);
    }

    #[test]
    fn transcript_scrolling_uses_wrapped_visual_lines() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        model.push(
            OutputKind::Content,
            "before\nabcdefghij\nafter\nlast",
            false,
        );

        let width = 4;
        let projected = transcript_text(&model, width);
        assert_eq!(wrap_str_words("abcdefghij", width).len(), 3);
        for row in ["abcd", "efgh", "ij"] {
            assert!(projected.iter().any(|projected| projected == row));
        }
        assert!(projected.len() > 3);
        let rendered_width = width as u16 + 2;
        render_transcript_rows(&mut model, rendered_width, 3);

        assert!(model.scroll_transcript(ScrollMotion::First));
        let first = render_transcript_rows(&mut model, rendered_width, 3);
        assert!(model.scroll_transcript(ScrollMotion::LineDown));
        let next = render_transcript_rows(&mut model, rendered_width, 3);
        assert_eq!(&next[..2], &first[1..]);
        assert!(model.scroll_transcript(ScrollMotion::LineUp));
        assert_eq!(render_transcript_rows(&mut model, rendered_width, 3), first);
        assert!(!model.scroll_transcript(ScrollMotion::LineUp));

        assert!(model.scroll_transcript(ScrollMotion::Last));
        let last = render_transcript_rows(&mut model, rendered_width, 3);
        assert!(last.iter().any(|row| row.contains("last")));
        assert!(!model.scroll_transcript(ScrollMotion::LineDown));
    }

    #[test]
    fn transcript_following_and_parked_anchor_survive_live_updates_and_reflow() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let session_id = SessionId::new("reading-anchor-session");
        let turn_id = TurnId::new("reading-anchor-turn");
        model.focus_session(Some(&session_id));
        let initial = (0..12)
            .map(|index| format!("entry-{index:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        model.push_for_session(Some(&session_id), OutputKind::Content, &initial, false);
        assert!(matches!(
            &model.reading,
            TranscriptReading::FollowTail
        ));
        let initial_view = render_transcript_rows(&mut model, 22, 4);
        assert!(initial_view.iter().any(|row| row.contains("entry-11")));

        model.push_for_session(
            Some(&session_id),
            OutputKind::Content,
            "following-live-tail",
            true,
        );
        assert!(matches!(
            &model.reading,
            TranscriptReading::FollowTail
        ));
        assert!(render_transcript_rows(&mut model, 22, 4)
            .iter()
            .any(|row| row.contains("following-live-tail")));

        assert!(model.scroll_transcript(ScrollMotion::First));
        let parked_view = render_transcript_rows(&mut model, 22, 4);
        assert!(parked_view[0].contains("entry-00"));
        let anchor = manual_transcript_anchor(&model);

        model.push_thinking_for_session(&session_id, &turn_id, "hidden private thought");
        model.push_for_session(
            Some(&session_id),
            OutputKind::Content,
            "parked-live-tail",
            true,
        );
        assert_eq!(manual_transcript_anchor(&model), anchor);
        let projection = transcript_text(&model, 20);
        assert!(projection.iter().any(|row| row.starts_with("Thinking...")));
        assert!(projection
            .iter()
            .all(|row| !row.contains("hidden private thought")));
        assert_eq!(
            render_transcript_rows(&mut model, 22, 4),
            parked_view,
            "new output does not move the manually parked viewport"
        );

        model.finish_stream_for_session(Some(&session_id));
        assert_eq!(manual_transcript_anchor(&model), anchor);
        assert_eq!(render_transcript_rows(&mut model, 22, 4), parked_view);
        let resized = render_transcript_rows(&mut model, 12, 3);
        assert_eq!(manual_transcript_anchor(&model), anchor);
        assert!(resized[0].contains("entry-00"));

        assert!(model.scroll_transcript(ScrollMotion::Last));
        assert!(matches!(
            &model.reading,
            TranscriptReading::FollowTail
        ));
        model.push_for_session(
            Some(&session_id),
            OutputKind::Content,
            "resumed-follow-tail",
            true,
        );
        assert!(matches!(
            &model.reading,
            TranscriptReading::FollowTail
        ));
        let resumed = render_transcript_rows(&mut model, 12, 3).concat();
        assert!(resumed.contains("resumed-follow-tail"));
    }

    #[test]
    fn entering_and_leaving_private_overlay_preserves_transcript_anchor() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let session_id = SessionId::new("overlay-reading-session");
        model.focus_session(Some(&session_id));
        let transcript = (0..12)
            .map(|index| format!("overlay-base-{index:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        model.push_for_session(Some(&session_id), OutputKind::Content, &transcript, false);
        render_transcript_rows(&mut model, 40, 4);
        assert!(model.scroll_transcript(ScrollMotion::First));
        let parked_view = render_transcript_rows(&mut model, 40, 4);
        let anchor = manual_transcript_anchor(&model);

        model.show_overlay(
            parse_presentation("overlay-result"),
            OverlayPolicy::other_input(),
        );
        let overlay = render_text(&mut model);
        assert!(overlay.contains("overlay-result"));
        assert!(!overlay.contains("overlay-base-00"));
        assert_eq!(manual_transcript_anchor(&model), anchor);

        let input_before = model.input.clone();
        let outcome = model.handle_key(&KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
        assert!(
            !matches!(outcome, ModelKeyOutcome::Input(InputEvent::Line(_))),
            "Esc dismissal does not submit the editor draft"
        );
        assert_eq!(model.input, input_before);
        assert!(model.private_feedback.is_none());
        assert_eq!(manual_transcript_anchor(&model), anchor);
        assert_eq!(
            render_transcript_rows(&mut model, 40, 4),
            parked_view,
            "closing the overlay restores the prior transcript viewport"
        );
    }

    #[test]
    fn transcript_manual_anchor_clamps_after_retention_trims_its_source() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let session_id = SessionId::new("trimmed-reading-anchor-session");
        model.focus_session(Some(&session_id));
        let initial = (0..8)
            .map(|index| format!("old-{index:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        model.push_for_session(Some(&session_id), OutputKind::Content, &initial, false);
        render_transcript_rows(&mut model, 40, 3);
        assert!(model.scroll_transcript(ScrollMotion::First));
        let old_anchor = manual_transcript_anchor(&model);

        let retained = (0..MAX_TRANSCRIPT_LINES + 10)
            .map(|index| format!("retained-{index:04}"))
            .collect::<Vec<_>>()
            .join("\n");
        model.push_for_session(Some(&session_id), OutputKind::Content, &retained, false);

        let visible = render_transcript_rows(&mut model, 40, 3);
        assert!(matches!(
            &model.reading,
            TranscriptReading::Manual(_)
        ));
        assert_ne!(manual_transcript_anchor(&model), old_anchor);
        assert!(visible.iter().any(|row| row.contains("retained-")));
        assert!(visible.iter().all(|row| !row.contains("old-00")));
    }

    #[test]
    fn single_line_input_wraps_grows_and_wraps_the_trailing_cursor() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        model.input = "x".repeat(40);
        model.cursor = model.input.chars().count();

        let rows = model.layout_input(12);
        assert!(model.layout_input(0).is_empty());
        assert_eq!(rows.len(), 9);
        assert_eq!(rows.last().unwrap().text, "");
        assert_eq!(rows.last().unwrap().char_start, model.cursor);
        assert_eq!(rows.last().unwrap().char_end, model.cursor);
        assert_eq!(rows.last().unwrap().indent_width, model.input_prefix_width());

        let buffer = render_buffer_at(&mut model, 14, 16);
        assert_eq!(model.viewport_width, 12);
        assert!(
            buffer_row_text(&buffer, 9).trim().is_empty(),
            "default bottom items without resolved values are hidden"
        );
        assert!(buffer_row_text(&buffer, 10).starts_with("       "));
        assert!(buffer
            .cell((8, 15))
            .is_some_and(|cell| cell.modifier.contains(Modifier::REVERSED)));
    }

    #[test]
    fn wrapped_input_navigation_precedes_history_and_preserves_display_columns() {
        let config = CliConfig::default();
        let history = vec![Arc::<str>::from("history-entry")];
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &history);
        model.input = "abcdefghijklmnop".to_string();
        model.cursor = 7;
        render_buffer_at(&mut model, 14, 16);

        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.cursor, 2);
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.cursor, 7);
        model.cursor = 2;
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.history_index, Some(0));
        assert_eq!(model.input, "history-entry");

        let mut unicode_model = TuiModel::new(&config);
        unicode_model.input = "a界bcdef".to_string();
        unicode_model.cursor = 6;
        render_buffer_at(&mut unicode_model, 14, 12);
        assert!(unicode_model.move_cursor_vertically(false));
        assert_eq!(unicode_model.cursor, 1, "vertical motion preserves display width");
        assert!(unicode_model.move_cursor_vertically(true));
        assert_eq!(unicode_model.cursor, 5);
    }

    #[test]
    fn narrow_popup_wraps_long_hint_lines() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        type_input(&mut model, "/help");
        let hint = model.completion_popup().expect("help hint popup").hint;
        let wrapped_hint = wrap_str_words(&hint, 16);
        assert!(wrapped_hint.len() > 1);

        let buffer = render_buffer_at(&mut model, 18, 16);
        for line in wrapped_hint {
            assert!((0..buffer.area.height).any(|y| buffer_row_text(&buffer, y).contains(line)));
        }
    }

    #[test]
    fn prompt_menu_keeps_content_visible_without_borders_at_width_one_or_two() {
        let config = CliConfig::default();
        for width in [1u16, 2] {
            let mut shared = SharedFrontendTemplates::default();
            shared.top_status_bar.clear();
            shared.status_bar.clear();
            let mut model = TuiModel::new_with_templates(&config, &shared);
            type_input(&mut model, "/help");
            let hint = model.completion_popup().expect("help hint popup").hint;
            let wrapped = wrap_str_words(&hint, usize::from(width));
            let buffer = render_buffer_at(&mut model, width, 16);
            let popup_rows = (0..9u16)
                .map(|y| buffer_row_text(&buffer, y))
                .collect::<Vec<_>>();
            let expected = wrapped
                .iter()
                .copied()
                .filter(|line| !line.trim().is_empty())
                .take(8)
                .collect::<Vec<_>>();
            assert!(!expected.is_empty());
            for line in expected {
                assert!(
                    popup_rows.iter().any(|row| row.contains(line)),
                    "hint content {line:?} stays visible at width {width}: {popup_rows:?}"
                );
            }
            assert!(
                popup_rows
                    .iter()
                    .all(|row| !row.chars().any(|ch| matches!(ch, '│' | '┌' | '┐' | '└' | '┘'))),
                "side borders are omitted at width {width}: {popup_rows:?}"
            );
        }
    }

    #[test]
    fn narrow_popup_wraps_candidate_descriptions() {
        let config = CliConfig::default();
        let sessions = vec![session(
            "long-session-identifier",
            Some("a very long session title"),
        )];
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &sessions, &[]);
        model.input = "/session sw ".to_string();
        model.cursor = model.input.chars().count();
        let candidate_text = {
            let popup = model
                .completion_popup()
                .expect("session completion popup");
            let candidate = popup.candidates.first().expect("session candidate");
            format!("> {} — {}", candidate.label, candidate.description)
        };
        let wrapped_candidate = wrap_str_words(&candidate_text, 16);
        assert!(wrapped_candidate.len() > 1);

        let buffer = render_buffer_at(&mut model, 18, 24);
        for line in wrapped_candidate {
            assert!((0..buffer.area.height).any(|y| buffer_row_text(&buffer, y).contains(line)));
        }
    }
    #[test]
    fn completion_popup_at_compact_height_preserves_bottom_status_and_input() {
        let config = CliConfig::default();
        let mut shared = SharedFrontendTemplates::default();
        shared.top_status_bar = vec!["TOP".to_string()];
        shared.status_bar = vec!["BOTTOM".to_string()];
        let mut model = TuiModel::new_with_templates(&config, &shared);
        type_input(&mut model, "/help");
        let hint = model.completion_popup().expect("command completion hint").hint;

        let buffer = render_buffer_at(&mut model, 40, 4);
        assert_eq!(buffer_row_text(&buffer, 2).trim(), "BOTTOM");
        assert!(buffer_row_text(&buffer, 3).contains("rcode> /help"));
        let hint_lines = wrap_str_words(&hint, 40);
        assert!(hint_lines
            .iter()
            .any(|line| (0..2).any(|row| buffer_row_text(&buffer, row).contains(line))));

        let no_transcript = render_buffer_at(&mut model, 40, 2);
        assert_eq!(buffer_row_text(&no_transcript, 0).trim(), "BOTTOM");
        assert!(buffer_row_text(&no_transcript, 1).contains("rcode> /help"));
    }

    #[test]
    fn terminal_resize_events_redraw_at_the_new_backend_size() {
        assert!(matches!(
            terminal_input_from_event(Event::Resize(8, 6)),
            Some(TerminalInput::Resize { .. })
        ));

        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        model.push(OutputKind::Content, &"0123456789".repeat(4), false);
        let terminal = Terminal::new(TestBackend::new(20, 8)).expect("test terminal");
        let (sender, keys) = mpsc::unbounded_channel();
        let mut surface = TuiSurface {
            terminal,
            model,
            keys,
            stop: Arc::new(AtomicBool::new(false)),
            input_preview_generation: Arc::new(Mutex::new(None)),
            mouse_capture_enabled: false,
            _guard: None,
        };
        surface.draw().expect("initial test draw");
        let old_visual_lines =
            wrap_str_words(&surface.model.lines[0].text, surface.model.viewport_width).len();
        assert_eq!(surface.model.viewport_width, 18);

        surface
            .terminal
            .backend_mut()
            .resize(8, 6);
        assert!(sender.send(TerminalInput::Resize { _width: 8, _height: 6 }).is_ok());
        drop(sender);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("test runtime");
        assert!(runtime
            .block_on(surface.next_input())
            .expect("resize input redraws")
            .is_none());

        assert_eq!(surface.model.viewport_width, 6);
        assert_eq!(surface.model.viewport_height, 1);
        assert!(wrap_str_words(&surface.model.lines[0].text, surface.model.viewport_width).len()
            > old_visual_lines);
        let buffer = surface.terminal.backend().buffer();
        assert_eq!((buffer.area.width, buffer.area.height), (8, 6));
        assert!(buffer_row_text(buffer, 2).contains("6789"));
    }

    #[test]
    fn renders_status_transcript_and_prompt_without_session_ids() {
        let config = CliConfig::default();
        let resolved = ResolvedFrontendConfig {
            cli: config,
            shared: SharedFrontendTemplates::default(),
        };
        let mut model = TuiModel::new(&resolved.cli);
        let sessions = vec![session("session-1", Some("alpha")), session("session-2", None)];
        let focused = Some(&sessions[0].session_id);
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let status_items = BTreeMap::from([
            ("config_version".to_string(), "4".to_string()),
            ("session".to_string(), "alpha".to_string()),
        ]);
        let view = UiView {
            config: &resolved,
            command_specs: &[],
            command_inputs: Arc::new(Default::default()),
            model_catalog: Arc::new(Default::default()),
            registered_caller_spellings: &HashSet::new(),
            sessions: &sessions,
            preferred_session_directory: None,
            focused,
            history: &[],
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit: false,
            status_items: &status_items,
            tool_summaries: &[],
            show_thinking: false,
            tool_result_mode: resolved.cli.tool_result_mode,
        };
        model.apply_view(&view);
        model.push(OutputKind::Content, "hello world", false);

        let rendered = render_text(&mut model);
        assert!(rendered.contains("hello world"), "transcript is visible");
        assert!(rendered.contains("alpha"), "focused status label is visible");
        assert!(!rendered.contains("session-1"), "full session IDs stay hidden");
        assert!(!rendered.contains("session-2"), "background session IDs stay hidden");
        assert_eq!(
            model.completion_context.sessions.len(),
            2,
            "completion session data is retained"
        );
        assert!(rendered.contains("rcode> "), "prompt is visible");
        assert!(rendered.contains("config v4"), "config version is visible");
    }

    #[test]
    fn syntax_highlighting_styles_fenced_code_tokens_when_enabled() {
        let mut config = CliConfig::default();
        config.enable_syntax_highlighting = true;
        let mut model = TuiModel::new(&config);
        model.push(OutputKind::Content, "```\nlet x = 1;\n```", false);

        let highlighted = render_buffer(&mut model);
        assert!(
            buffer_has_color(&highlighted, Color::Cyan),
            "code lines keep the code foreground"
        );

        model.highlight = false;
        let plain = render_buffer(&mut model);
        assert!(
            buffer_has_color(&plain, Color::Cyan),
            "disabled highlighting keeps the uniform code foreground"
        );
    }

    #[test]
    fn applied_config_updates_prompt_highlighting_and_bindings() {
        let initial = CliConfig::default();
        let mut model = TuiModel::new(&initial);

        let mut config = CliConfig::default();
        config.prompt = "live> ".to_string();
        config.enable_syntax_highlighting = true;
        config.keybindings.submit = "ctrl+s".to_string();
        config.keybindings.cancel_turn = "esc".to_string();
        let resolved = ResolvedFrontendConfig {
            cli: config,
            shared: SharedFrontendTemplates::default(),
        };
        let sessions = Vec::new();
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let status_items = BTreeMap::from([("config_version".to_string(), "7".to_string())]);
        let view = UiView {
            config: &resolved,
            command_specs: &[],
            command_inputs: Arc::new(Default::default()),
            model_catalog: Arc::new(Default::default()),
            sessions: &sessions,
            registered_caller_spellings: &HashSet::new(),
            preferred_session_directory: None,
            focused: None,
            history: &[],
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit: true,
            status_items: &status_items,
            tool_summaries: &[],
            show_thinking: false,
            tool_result_mode: resolved.cli.tool_result_mode,
        };
        model.apply_view(&view);

        assert_eq!(model.prompt, "live> ");
        assert!(model.highlight);
        assert_eq!(
            model.action(&KeyEvent::new(
                KeyCode::Char('s'),
                KeyModifiers::CONTROL
            )),
            Some(KeyAction::Submit)
        );
        assert_eq!(
            model.action(&KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE)),
            Some(KeyAction::CancelTurn)
        );
        let rendered = render_text(&mut model);
        assert!(rendered.contains("live> "), "reloaded prompt is visible");
        assert!(rendered.contains("config v7"), "reloaded version is visible");
    }

    #[test]
    fn edits_input_without_eagerly_echoing_submissions() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        for character in "hi".chars() {
            assert!(model.edit(&KeyEvent::new(
                KeyCode::Char(character),
                KeyModifiers::NONE
            )));
        }
        assert_eq!(model.take_input(), "hi");
        assert_eq!(model.take_input(), "");

        model.input.push_str("/help");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            ModelKeyOutcome::Input(InputEvent::Line("/help".to_string()))
        );
        assert!(model.lines.is_empty(), "submission echo waits for runtime policy");
    }

    #[test]
    fn bracketed_paste_is_atomic_at_utf8_cursor_and_editable() {
        let text = "β\nγ";
        assert!(matches!(
            terminal_input_from_event(Event::Paste(text.to_string())),
            Some(TerminalInput::Paste(pasted)) if pasted == text
        ));

        let mut model = TuiModel::new(&CliConfig::default());
        model.input = "αz".to_string();
        model.cursor = 1;
        model.history_index = Some(0);
        model.history_draft = Some("history draft".to_string());

        assert!(model.insert_paste(text));
        assert_eq!(model.input, "αβ\nγz");
        assert_eq!(model.cursor, 4);
        assert_eq!(model.history_index, None);
        assert_eq!(model.history_draft, None);
        assert!(model.edit(&KeyEvent::new(KeyCode::Backspace, KeyModifiers::NONE)));
        assert_eq!(model.input, "αβ\nz");
        assert_eq!(model.cursor, 3);
    }

    #[test]
    fn key_event_receipt_keeps_its_preview_generation() {
        let expected = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
        let input = terminal_input_from_event_with_generation(
            Event::Key(expected.clone()),
            Some(7),
        )
        .expect("key event is preserved");
        match input {
            TerminalInput::KeyReceived {
                key,
                preview_generation,
            } => {
                assert_eq!(key, expected);
                assert_eq!(preview_generation, Some(7));
            }
            _ => panic!("key event keeps receipt metadata"),
        }
    }

    #[tokio::test]
    async fn only_registered_caller_input_edits_notify_runtime_for_completion_refresh() {
        let config = CliConfig::default();
        let ordinary_terminal =
            Terminal::new(TestBackend::new(80, 16)).expect("test terminal");
        let (ordinary_sender, ordinary_keys) = mpsc::unbounded_channel();
        let mut ordinary = TuiSurface {
            terminal: ordinary_terminal,
            model: TuiModel::new(&config),
            keys: ordinary_keys,
            stop: Arc::new(AtomicBool::new(false)),
            input_preview_generation: Arc::new(Mutex::new(None)),
            mouse_capture_enabled: false,
            _guard: None,
        };
        ordinary_sender
            .send(TerminalInput::Key(KeyEvent::new(
                KeyCode::Char('x'),
                KeyModifiers::NONE,
            )))
            .expect("ordinary key is queued");
        drop(ordinary_sender);
        assert_eq!(
            ordinary.next_input().await.expect("ordinary input ends"),
            None
        );
        assert_eq!(ordinary.model.input, "x");

        let mut model = TuiModel::new(&config);
        model
            .registered_caller_spellings
            .insert("/caller".to_string());
        let terminal = Terminal::new(TestBackend::new(80, 16)).expect("test terminal");
        let (sender, keys) = mpsc::unbounded_channel();
        let mut surface = TuiSurface {
            terminal,
            model,
            keys,
            stop: Arc::new(AtomicBool::new(false)),
            input_preview_generation: Arc::new(Mutex::new(None)),
            mouse_capture_enabled: false,
            _guard: None,
        };
        for character in "/caller".chars() {
            sender
                .send(TerminalInput::Key(KeyEvent::new(
                    KeyCode::Char(character),
                    KeyModifiers::NONE,
                )))
                .expect("caller key is queued");
        }

        assert_eq!(
            surface.next_input().await.expect("caller input change"),
            Some(InputEvent::InputChanged("/caller".to_string()))
        );
        sender
            .send(TerminalInput::Key(KeyEvent::new(
                KeyCode::Char(' '),
                KeyModifiers::NONE,
            )))
            .expect("caller argument separator is queued");
        assert_eq!(
            surface.next_input().await.expect("caller source refresh"),
            Some(InputEvent::InputChanged("/caller ".to_string()))
        );
        sender
            .send(TerminalInput::Key(KeyEvent::new(
                KeyCode::Char('c'),
                KeyModifiers::CONTROL,
            )))
            .expect("caller clear key is queued");
        assert_eq!(
            surface.next_input().await.expect("caller input clearing"),
            Some(InputEvent::InputChanged(String::new()))
        );
        assert!(surface.model.input.is_empty());

        sender
            .send(TerminalInput::Key(KeyEvent::new(
                KeyCode::Char('x'),
                KeyModifiers::NONE,
            )))
            .expect("ordinary key is queued");
        drop(sender);
        assert_eq!(
            surface.next_input().await.expect("ordinary input ends"),
            None
        );
        assert_eq!(surface.model.input, "x");
    }

    #[tokio::test]
    async fn pasted_private_draft_submits_once_without_echo_or_history() {
        let config = CliConfig::default();
        let existing_history = vec![Arc::<str>::from("previous prompt")];
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &existing_history);
        let terminal = Terminal::new(TestBackend::new(80, 16)).expect("test terminal");
        let (sender, keys) = mpsc::unbounded_channel();
        let mut surface = TuiSurface {
            terminal,
            model,
            keys,
            stop: Arc::new(AtomicBool::new(false)),
            input_preview_generation: Arc::new(Mutex::new(None)),
            mouse_capture_enabled: false,
            _guard: None,
        };
        let pasted = "/config set private.token 'pasted-secret\n/exit";
        assert!(sender
            .send(terminal_input_from_event(Event::Paste(pasted.to_string())).unwrap())
            .is_ok());
        assert!(sender
            .send(TerminalInput::Key(KeyEvent::new(
                KeyCode::Enter,
                KeyModifiers::NONE,
            )))
            .is_ok());
        drop(sender);

        assert_eq!(
            surface.next_input().await.expect("input change"),
            Some(InputEvent::InputChanged(pasted.to_string()))
        );
        assert_eq!(
            surface.next_input().await.expect("submitted input"),
            Some(InputEvent::SubmittedLine {
                line: pasted.to_string(),
                preview_generation: None,
            })
        );
        assert!(surface.model.lines.is_empty(), "private paste is not echoed");
        assert_eq!(surface.model.history, existing_history);
        assert!(surface.model.input.is_empty());
        assert_eq!(surface.next_input().await.expect("no trailing input"), None);
    }

    #[tokio::test]
    async fn private_output_is_literal_and_keeps_notice_history_separate() {
        let config = CliConfig::default();
        let existing_history = vec![Arc::<str>::from("previous prompt")];
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &existing_history);
        let terminal = Terminal::new(TestBackend::new(80, 16)).expect("test terminal");
        let (_sender, keys) = mpsc::unbounded_channel();
        let mut surface = TuiSurface {
            terminal,
            model,
            keys,
            stop: Arc::new(AtomicBool::new(false)),
            input_preview_generation: Arc::new(Mutex::new(None)),
            mouse_capture_enabled: false,
            _guard: None,
        };

        surface
            .write_private("**literal**\u{001b}[2J\nsecond line")
            .await
            .expect("private output draws");
        let buffer = surface.terminal.backend().buffer();
        let rendered = (0..buffer.area.height)
            .map(|row| buffer_row_text(buffer, row))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(rendered.contains("**literal**\\u001B[2J"));
        assert!(rendered.contains("second line"));
        assert!(!rendered.contains('\u{001b}'));
        assert!(surface.model.lines.is_empty());
        assert!(surface.model.private_feedback.is_some());
        assert_eq!(surface.model.history, existing_history);

        surface
            .write(OutputKind::Notice, "ordinary notice", false)
            .await
            .expect("normal notice remains on the transcript");
        assert!(surface
            .model
            .lines
            .iter()
            .any(|line| line.text.contains("ordinary notice")));
        assert_eq!(surface.model.history, existing_history);
    }


    #[test]
    fn private_config_input_is_not_echoed_and_does_not_disturb_interleaved_draft() {
        let config = CliConfig::default();
        for line in [
            "/config set service.token \"exact-secret\"",
            " \u{2003}/config set service.token 'malformed-secret",
            "/config\"ambiguous-secret",
        ] {
            let mut model = TuiModel::new(&config);
            model.input.push_str(line);
            model.cursor = line.chars().count();

            model.push(OutputKind::Content, "interleaved assistant output", false);
            assert_eq!(model.input, line, "output leaves the live draft untouched");
            assert_eq!(model.cursor, line.chars().count());

            assert_eq!(
                model.handle_key(&KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
                ModelKeyOutcome::Input(InputEvent::Line(line.to_string()))
            );
            assert!(
                model.lines.iter().all(|row| !row.text.contains("secret")),
                "private command text is not echoed into the transcript"
            );
            assert!(
                model.lines.iter().any(|row| row.text.contains("interleaved assistant output")),
                "interleaved output remains visible"
            );
        }
    }

    #[test]
    fn quoted_and_escaped_submissions_wait_for_ingress_echo_policy() {
        let config = CliConfig::default();
        for line in [
            "\"/config set service.token quoted-secret\"",
            r"\/config set service.token escaped-secret",
        ] {
            let mut model = TuiModel::new(&config);
            model.input.push_str(line);
            model.cursor = line.chars().count();

            assert_eq!(
                model.handle_key(&KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
                ModelKeyOutcome::Input(InputEvent::Line(line.to_string()))
            );
            assert!(
                model.lines.is_empty(),
                "the runtime decides whether a submission is echoed"
            );
        }
    }

    #[test]
    fn surface_echoes_submissions_only_after_runtime_approval() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        model.push(OutputKind::Notice, "prior notice", false);
        model.input.push_str("allowed prompt");
        model.cursor = model.input.chars().count();
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            ModelKeyOutcome::Input(InputEvent::Line("allowed prompt".to_string()))
        );
        assert!(
            model.lines.iter().all(|line| !line.text.contains("allowed prompt")),
            "keypress handling leaves echo ownership to the runtime"
        );

        let terminal = Terminal::new(TestBackend::new(80, 16)).expect("test terminal");
        let (_sender, keys) = mpsc::unbounded_channel();
        let mut surface = TuiSurface {
            terminal,
            model,
            keys,
            stop: Arc::new(AtomicBool::new(false)),
            input_preview_generation: Arc::new(Mutex::new(None)),
            mouse_capture_enabled: false,
            _guard: None,
        };
        surface
            .echo_submitted("allowed prompt")
            .expect("runtime-approved submission draws");

        let transcript = transcript_text(&surface.model, 80);
        let notice = transcript
            .iter()
            .position(|line| line == "prior notice")
            .expect("prior output remains visible");
        let submission = transcript
            .iter()
            .position(|line| line == "allowed prompt")
            .expect("approved submission is echoed without a prompt");
        assert!(notice < submission, "submission follows earlier transcript output");
        assert!(
            transcript.iter().all(|line| !line.contains("rcode>")),
            "ordinary user submission does not echo the prompt"
        );
        let buffer = surface.terminal.backend().buffer();
        assert!(
            (0..buffer.area.height)
                .any(|row| buffer_row_text(buffer, row).contains("allowed prompt")),
            "approved submission is drawn to the terminal"
        );

        let before_blank = surface.model.lines.len();
        surface
            .echo_submitted(" \n\t")
            .expect("blank submission is a no-op");
        assert_eq!(surface.model.lines.len(), before_blank);
    }

    #[test]
    fn arbitrary_command_history_remains_recallable_and_editable() {
        let config = CliConfig::default();
        let history: Vec<Arc<str>> = vec![
            Arc::from("older prompt"),
            Arc::from("/private set service.token \"history-secret\""),
            Arc::from("/private\"unfinished-history-secret"),
            Arc::from("\"/private quoted prompt\""),
            Arc::from("\\/private escaped prompt"),
            Arc::from("newer prompt"),
        ];
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &history);

        assert_eq!(
            model.history.iter().map(|entry| entry.as_ref()).collect::<Vec<_>>(),
            vec![
                "older prompt",
                "/private set service.token \"history-secret\"",
                "/private\"unfinished-history-secret",
                "\"/private quoted prompt\"",
                "\\/private escaped prompt",
                "newer prompt",
            ]
        );

        type_input(&mut model, "unsent draft");
        for _ in 0..5 {
            assert!(model.history_up());
        }
        assert_eq!(
            model.input,
            "/private set service.token \"history-secret\""
        );
        type_input(&mut model, "!");
        assert_eq!(
            model.input,
            "/private set service.token \"history-secret\"!"
        );
        assert_eq!(model.history_index, None);
    }

    #[test]
    fn malformed_command_history_preserves_trailing_newline_when_recalled_and_edited() {
        let config = CliConfig::default();
        let malformed = "/private\"unfinished-history-secret\n";
        let history = vec![Arc::<str>::from(malformed)];
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &history);
        type_input(&mut model, "unsent draft");

        assert!(model.history_up());
        assert_eq!(model.input, malformed);
        type_input(&mut model, "!");
        assert_eq!(model.input, "/private\"unfinished-history-secret\n!");
        assert_eq!(model.history_index, None);
    }

    #[test]
    fn replacing_history_restores_the_unsent_draft() {
        let config = CliConfig::default();
        let initial_history = vec![Arc::<str>::from("old entry")];
        let replacement_history = vec![Arc::<str>::from("new entry")];
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &initial_history);
        type_input(&mut model, "unsent draft");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "old entry");

        apply_test_view(&mut model, &config, &[], &replacement_history);
        assert_eq!(model.history_index, None);
        assert_eq!(model.input, "unsent draft");
        assert_eq!(model.history, replacement_history);
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "new entry");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "unsent draft");
    }


    #[test]
    fn shift_enter_inserts_and_renders_multiline_input_with_anchored_hint() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &[]);
        type_input(&mut model, "/help");

        let before = render_buffer_at(&mut model, 80, 16);
        let prompt_row_before = (0..before.area.height)
            .find(|&y| buffer_row_text(&before, y).contains("rcode> /help"))
            .expect("single-line prompt is visible");
        let popup_hint = model
            .completion_popup()
            .expect("command hint remains available")
            .hint;
        let hint_line = wrap_str_words(&popup_hint, 78)
            .into_iter()
            .next()
            .expect("command hint wraps");
        let popup_row = (0..prompt_row_before)
            .find(|&y| buffer_row_text(&before, y).contains(hint_line))
            .expect("completion hint renders above the prompt");
        assert!(popup_row < prompt_row_before);

        let shift_enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT);
        assert_eq!(model.action(&shift_enter), Some(KeyAction::Newline));
        assert_eq!(model.handle_key(&shift_enter), ModelKeyOutcome::Consumed);
        assert_eq!(model.input, "/help\n");
        assert!(model.lines.is_empty(), "newline does not submit the input");
        assert!(model.completion_popup().is_none(), "multiline input clears the command hint");

        let after = render_buffer_at(&mut model, 80, 16);
        let prompt_row_after = (0..after.area.height)
            .find(|&y| buffer_row_text(&after, y).contains("rcode> /help"))
            .expect("first prompt line is visible");
        assert_eq!(prompt_row_before, prompt_row_after + 1);
        assert_eq!(prompt_row_after + 1, after.area.height - 1);

        let cursor_x = 1 + model.prompt_text.display_width() as u16;
        assert!(after
            .cell((cursor_x, prompt_row_after + 1))
            .is_some_and(|cell| cell.modifier.contains(Modifier::REVERSED)));

    }

    #[test]
    fn multiline_input_scrolls_cursor_into_view_when_height_is_limited() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        model.input = "a\nb\nc\nd\ne\nf\ng\nh".to_string();
        model.cursor = model.input.chars().count();

        let buffer = render_buffer_at(&mut model, 80, 16);
        assert!(buffer_row_text(&buffer, 10).contains("       c"));
        assert!(buffer_row_text(&buffer, 15).contains("       h"));
        assert!(buffer
            .cell((9, 15))
            .is_some_and(|cell| cell.modifier.contains(Modifier::REVERSED)));

        let tiny = render_buffer_at(&mut model, 10, 4);
        assert_eq!((tiny.area.width, tiny.area.height), (10, 4));
        assert!(content_row_text(&tiny, 3).contains('h'));
        assert!(tiny
            .cell((2, 3))
            .is_some_and(|cell| cell.modifier.contains(Modifier::REVERSED)));
    }

    #[test]
    fn multiline_vertical_navigation_enters_history_only_at_line_boundaries() {
        let config = CliConfig::default();
        let history = vec![
            Arc::<str>::from("older\nentry"),
            Arc::from("newer\nentry"),
        ];
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &history);
        model.input = "ab\nwxyz".to_string();
        model.cursor = model.input.chars().count();

        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.cursor, 2, "Up clamps to the first line's length");
        assert_eq!(model.history_index, None);
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.cursor, 5, "Down preserves the clamped column");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE)),
            ModelKeyOutcome::Ignored,
            "Down on the last draft line falls through to history navigation"
        );
        assert_eq!(model.input, "ab\nwxyz");
        assert_eq!(model.history_index, None);

        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.cursor, 2);
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "newer\nentry");
        assert_eq!(model.history_index, Some(1));
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "older\nentry", "history entries remain navigable");
        assert_eq!(model.history_index, Some(0));
        model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        assert_eq!(model.input, "ab\nwxyz", "history restores the multiline draft");
        assert_eq!(model.history_index, None);

        model.cursor = 5;
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Home, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.cursor, 3, "Home moves to the current line start");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::End, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.cursor, 7, "End moves to the current line end");
    }

    #[test]
    fn newline_binding_tracks_submit_default_and_defers_multiline_echo() {
        let config: CliConfig = serde_json::from_value(serde_json::json!({
            "keybindings": { "submit": "ctrl+s" }
        }))
        .expect("partial config uses the submit-dependent newline default");
        assert_eq!(config.keybindings.newline, "enter");
        let mut model = TuiModel::new(&config);
        let enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
        let shift_enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT);
        let ctrl_s = KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL);
        assert_eq!(model.action(&enter), Some(KeyAction::Newline));
        assert_eq!(model.action(&ctrl_s), Some(KeyAction::Submit));
        assert_eq!(model.action(&shift_enter), None);

        type_input(&mut model, "first");
        assert_eq!(model.handle_key(&enter), ModelKeyOutcome::Consumed);
        type_input(&mut model, "second");
        assert_eq!(
            model.handle_key(&ctrl_s),
            ModelKeyOutcome::Input(InputEvent::Line("first\nsecond".to_string()))
        );
        assert!(model.lines.is_empty(), "keypress handling does not echo the submission");
        model.echo_submitted("first\nsecond");
        assert_eq!(model.lines.len(), 3);
        assert!(model.lines[2].text.is_empty(), "echo ends with one blank line");
        assert_eq!(model.lines[0].text, "first");
        assert_eq!(model.lines[1].text, "second");
        assert!(model.lines[0].user && model.lines[1].user);
        assert!(model.lines[0].prompt.is_none() && model.lines[1].prompt.is_none());
        assert!(model
            .lines
            .iter()
            .all(|transcript_line| !transcript_line.text.contains('\n')));
    }

    #[test]
    fn busy_state_is_flagged_and_actions_remain_available() {
        let config = CliConfig::default();
        let resolved = ResolvedFrontendConfig {
            cli: config,
            shared: SharedFrontendTemplates::default(),
        };
        let mut model = TuiModel::new(&resolved.cli);
        let sessions = vec![session("session-1", None)];
        let focused = Some(&sessions[0].session_id);
        let mut active_turns = HashMap::new();
        active_turns.insert(
            sessions[0].session_id.clone(),
            rcode_protocol::TurnId::new("turn-1"),
        );
        let busy = HashSet::new();
        let status_items = BTreeMap::from([
            ("turn_status".to_string(), "running".to_string()),
            ("config_version".to_string(), "1".to_string()),
        ]);
        let view = UiView {
            config: &resolved,
            command_specs: &[],
            command_inputs: Arc::new(Default::default()),
            model_catalog: Arc::new(Default::default()),
            sessions: &sessions,
            preferred_session_directory: None,
            registered_caller_spellings: &HashSet::new(),
            history: &[],
            focused,
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit: false,
            status_items: &status_items,
            tool_summaries: &[],
            show_thinking: false,
            tool_result_mode: resolved.cli.tool_result_mode,
        };
        model.apply_view(&view);

        assert!(model
            .completion_context
            .sessions
            .iter()
            .any(|completion| completion.id == sessions[0].session_id && completion.busy));
        let root_target = InjectionTarget {
            session_id: sessions[0].session_id.clone(),
            agent_id: AgentId::new("session-1.agent-0"),
            execution_id: "exec-root".to_string(),
        };
        model.set_injection_view(&sessions[0].session_id, &[root_target.clone()], &[]);
        let ctrl_c = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
        assert_eq!(
            model.bindings.matching_actions(&ctrl_c),
            vec![KeyAction::ClearInput, KeyAction::CancelTurn]
        );
        type_input(&mut model, "cancel me");
        assert_eq!(model.handle_key(&ctrl_c), ModelKeyOutcome::Consumed);
        assert!(model.input.is_empty());
        assert_eq!(
            model.handle_key(&ctrl_c),
            ModelKeyOutcome::Input(InputEvent::Interrupt)
        );
        let buffer = render_buffer_at(&mut model, 80, 16);
        let input_row = 15;
        let status_row = 14;
        assert!(buffer_row_text(&buffer, input_row).trim_start().starts_with("rcode> "));
        assert_eq!(
            buffer.cell((1, input_row)).unwrap().fg,
            Color::Rgb(206, 65, 43)
        );
        assert!(buffer_row_text(&buffer, status_row).contains("running"));
        let rendered = render_text(&mut model);
        assert!(!rendered.contains("[turn running]"));

        type_input(&mut model, "/help");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            ModelKeyOutcome::Input(InputEvent::Line("/help".to_string()))
        );
        type_input(&mut model, "blocked");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            ModelKeyOutcome::Input(InputEvent::InjectLine {
                target: Some(root_target),
                content: "blocked".to_string(),
            })
        );
        assert!(model.input.is_empty(), "busy ordinary input is submitted for enqueue");
        assert!(model
            .lines
            .iter()
            .all(|line| !line.text.contains("blocked")));
        let submitted = render_buffer_at(&mut model, 80, 16);
        assert_eq!(
            buffer_row_text(&submitted, input_row).trim(),
            "rcode>"
        );
    }

    #[test]
    fn pop_injection_binding_requires_empty_draft_and_customizes() {
        let config = CliConfig::default();
        let ctrl_p = KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL);
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &[]);
        assert_eq!(model.action(&ctrl_p), Some(KeyAction::PopInjection));
        assert_eq!(
            model.handle_key(&ctrl_p),
            ModelKeyOutcome::Input(InputEvent::PopInjection(None))
        );

        type_input(&mut model, "draft");
        assert_eq!(model.handle_key(&ctrl_p), ModelKeyOutcome::Consumed);
        assert_eq!(model.input, "draft");
        assert!(model.private_feedback.is_some());
        let rendered = render_text(&mut model);
        assert!(rendered.contains("Clear the input before restoring a pending message."));
        assert_eq!(
            model.handle_key(&ctrl_p),
            ModelKeyOutcome::Consumed,
            "other-input dismissal closes the hint and keeps the draft"
        );
        assert_eq!(model.input, "draft");

        let mut custom = CliConfig::default();
        custom.keybindings.pop_injection = "alt+p".to_string();
        let mut custom_model = TuiModel::new(&custom);
        apply_test_view(&mut custom_model, &custom, &[], &[]);
        let alt_p = KeyEvent::new(KeyCode::Char('p'), KeyModifiers::ALT);
        assert_eq!(custom_model.action(&ctrl_p), None);
        assert_eq!(custom_model.action(&alt_p), Some(KeyAction::PopInjection));
        assert_eq!(
            custom_model.handle_key(&alt_p),
            ModelKeyOutcome::Input(InputEvent::PopInjection(None))
        );
    }

    #[test]
    fn busy_without_snapshot_and_idle_classification_and_pinned_pop_stay_exact() {
        let config = CliConfig::default();
        let resolved = ResolvedFrontendConfig {
            cli: config,
            shared: SharedFrontendTemplates::default(),
        };
        let mut model = TuiModel::new(&resolved.cli);
        let sessions = vec![session("session-a", None), session("session-b", None)];
        let session_a = sessions[0].session_id.clone();
        let session_b = sessions[1].session_id.clone();
        let status_items = BTreeMap::new();
        let busy = HashSet::new();
        let mut active_turns = HashMap::new();
        active_turns.insert(session_a.clone(), rcode_protocol::TurnId::new("turn-a"));
        {
            let view = UiView {
                config: &resolved,
                command_specs: &[],
                command_inputs: Arc::new(Default::default()),
                model_catalog: Arc::new(Default::default()),
                sessions: &sessions,
                preferred_session_directory: None,
                registered_caller_spellings: &HashSet::new(),
                history: &[],
                focused: Some(&session_a),
                active_turns: &active_turns,
                busy: &busy,
                prompt_explicit: false,
                status_items: &status_items,
                tool_summaries: &[],
                show_thinking: false,
                tool_result_mode: resolved.cli.tool_result_mode,
            };
            model.apply_view(&view);
        }
        type_input(&mut model, "busy without snapshot");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            ModelKeyOutcome::Input(InputEvent::InjectLine {
                target: None,
                content: "busy without snapshot".to_string(),
            })
        );
        type_input(&mut model, "   ");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            ModelKeyOutcome::Input(InputEvent::Line("   ".to_string()))
        );

        let target_a = InjectionTarget {
            session_id: session_a.clone(),
            agent_id: AgentId::new("session-a.agent-0"),
            execution_id: "exec-a".to_string(),
        };
        let child_target_a = InjectionTarget {
            session_id: session_a.clone(),
            agent_id: AgentId::new("session-a.agent-1"),
            execution_id: "exec-child".to_string(),
        };
        model.set_injection_view(&session_a, &[child_target_a, target_a.clone()], &[]);
        let ctrl_p = KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL);
        let pinned = model.handle_key(&ctrl_p);
        model.focus_session(Some(&session_b));
        assert_eq!(
            pinned,
            ModelKeyOutcome::Input(InputEvent::PopInjection(Some(target_a.clone()))),
            "withdrawal intent keeps the target captured before focus changed"
        );
        assert_eq!(
            model.handle_key(&ctrl_p),
            ModelKeyOutcome::Input(InputEvent::PopInjection(None))
        );

        active_turns.clear();
        model.focus_session(Some(&session_a));
        {
            let view = UiView {
                config: &resolved,
                command_specs: &[],
                command_inputs: Arc::new(Default::default()),
                model_catalog: Arc::new(Default::default()),
                sessions: &sessions,
                preferred_session_directory: None,
                registered_caller_spellings: &HashSet::new(),
                history: &[],
                focused: Some(&session_a),
                active_turns: &active_turns,
                busy: &busy,
                prompt_explicit: false,
                status_items: &status_items,
                tool_summaries: &[],
                show_thinking: false,
                tool_result_mode: resolved.cli.tool_result_mode,
            };
            model.apply_view(&view);
        }
        model.set_injection_view(&session_a, &[target_a], &[]);
        type_input(&mut model, "idle prompt");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            ModelKeyOutcome::Input(InputEvent::Line("idle prompt".to_string()))
        );
    }

    #[test]
    fn pending_injection_block_pins_latest_three_above_bottom_divider() {
        let config = CliConfig::default();
        let shared = SharedFrontendTemplates::default();
        let session = SessionId::new("session-pending");
        let mut surface = test_surface_sized(&config, &shared, 60, 16);
        surface.model.focus_session(Some(&session));
        surface
            .model
            .push(OutputKind::Content, "transcript body", false);
        let target = InjectionTarget {
            session_id: session.clone(),
            agent_id: AgentId::new("session-pending.agent-0"),
            execution_id: "exec-root".to_string(),
        };
        let mut pending = (1..=5)
            .map(|index| PendingInjection {
                id: format!("injection-{index}"),
                sequence: index,
                role: InjectionRole::User,
                content: format!("message-{index}"),
                timeout_ms: None,
                created_at_ms: index,
                source_id: "test".to_string(),
            })
            .collect::<Vec<_>>();
        pending.push(PendingInjection {
            id: "injection-system".to_string(),
            sequence: 6,
            role: InjectionRole::System,
            content: "system-secret".to_string(),
            timeout_ms: None,
            created_at_ms: 6,
            source_id: "test".to_string(),
        });
        surface.set_injection_view(&session, &[target], &pending);

        let buffer = surface.terminal.backend().buffer();
        let rows = (0..usize::from(buffer.area.height))
            .map(|row| content_row_text(buffer, row as u16))
            .collect::<Vec<_>>();
        let position = |text: &str| {
            rows.iter()
                .position(|row| row.contains(text))
                .unwrap_or_else(|| panic!("missing pending row {text:?}: {rows:?}"))
        };
        let total_row = position("Pending user messages: 5");
        let third = position("message-3");
        let fourth = position("message-4");
        let fifth = position("message-5");
        assert!(total_row < third && third < fourth && fourth < fifth);
        assert!(!rows
            .iter()
            .any(|row| row.contains("message-1")
                || row.contains("message-2")
                || row.contains("system-secret")));
        let bottom_divider = (0..usize::from(buffer.area.height))
            .filter(|&row| buffer_row_text(buffer, row as u16).contains('─'))
            .last()
            .expect("bottom divider is visible");
        assert!(fifth < bottom_divider);
        assert!(position("transcript body") < total_row);
        let raw_total = buffer_row_text(buffer, total_row as u16);
        assert!(raw_total.starts_with(' '), "pending block aligns the TUI content margin");
        assert_eq!(raw_total.chars().nth(1), Some('P'));
    }

    #[test]
    fn pending_injection_block_hides_on_focus_change_and_preserves_scroll() {
        let config = CliConfig::default();
        let shared = SharedFrontendTemplates::default();
        let session = SessionId::new("session-scroll");
        let other = SessionId::new("session-other");
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session));
        let long_transcript = (0..30)
            .map(|index| format!("line-{index:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        model.push(OutputKind::Content, &long_transcript, false);
        let target = InjectionTarget {
            session_id: session.clone(),
            agent_id: AgentId::new("session-scroll.agent-0"),
            execution_id: "exec-scroll".to_string(),
        };
        let pending = vec![PendingInjection {
            id: "injection-1".to_string(),
            sequence: 1,
            role: InjectionRole::User,
            content: "pending user".to_string(),
            timeout_ms: None,
            created_at_ms: 1,
            source_id: "test".to_string(),
        }];
        render_buffer_at(&mut model, 40, 16);
        assert!(model.scroll_transcript(ScrollMotion::PageUp));
        let anchor = manual_transcript_anchor(&model);
        model.set_injection_view(&session, std::slice::from_ref(&target), &pending);
        let buffer = render_buffer_at(&mut model, 40, 16);
        let rows = (0..usize::from(buffer.area.height))
            .map(|row| content_row_text(&buffer, row as u16))
            .collect::<Vec<_>>();
        assert!(rows.iter().any(|row| row.contains("Pending user messages: 1")));
        assert_eq!(manual_transcript_anchor(&model), anchor);
        assert!(model
            .completion_context
            .contextual_candidates
            .contains_key("injection.targets"));

        model.focus_session(Some(&other));
        let buffer = render_buffer_at(&mut model, 40, 16);
        let rows = (0..usize::from(buffer.area.height))
            .map(|row| content_row_text(&buffer, row as u16))
            .collect::<Vec<_>>();
        assert!(!rows.iter().any(|row| row.contains("Pending user messages")));
        assert!(!model
            .completion_context
            .contextual_candidates
            .contains_key("injection.targets"));

        model.focus_session(Some(&session));
        model.set_injection_view(&session, std::slice::from_ref(&target), &pending);
        for (width, height) in [(8, 5), (8, 4), (4, 3), (1, 1)] {
            let tiny = render_buffer_at(&mut model, width, height);
            assert_eq!(tiny.area.width, width);
            assert_eq!(tiny.area.height, height);
        }
    }

    #[test]
    fn injection_targets_drive_dynamic_completion_candidates() {
        let config = CliConfig::default();
        let session = SessionId::new("session-complete");
        let other = SessionId::new("session-other");
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &[]);
        model
            .completion_specs
            .push(rcode_command_contract::inject_command_spec());
        model.focus_session(Some(&session));
        let targets = vec![
            InjectionTarget {
                session_id: session.clone(),
                agent_id: AgentId::new("session-complete.agent-0"),
                execution_id: "exec-root".to_string(),
            },
            InjectionTarget {
                session_id: session.clone(),
                agent_id: AgentId::new("session-complete.agent-1"),
                execution_id: "exec-child".to_string(),
            },
            InjectionTarget {
                session_id: other,
                agent_id: AgentId::new("session-other.agent-0"),
                execution_id: "exec-other".to_string(),
            },
        ];
        model.set_injection_view(&session, &targets, &[]);
        let candidates = model
            .completion_context
            .contextual_candidates
            .get("injection.targets")
            .expect("injection target candidates exist");
        assert_eq!(
            candidates
                .iter()
                .map(|candidate| candidate.value.as_str())
                .collect::<Vec<_>>(),
            vec!["exec-root", "exec-child"]
        );
        assert!(candidates.iter().all(|candidate| !candidate.label.is_empty()));

        type_input(&mut model, "/inject to ");
        let popup = model
            .completion_popup()
            .expect("execution_id completion popup opens");
        assert_eq!(popup.candidates.len(), 2);
        assert_eq!(
            popup
                .candidates
                .iter()
                .map(|candidate| candidate.insert_text.as_str())
                .collect::<Vec<_>>(),
            vec!["exec-root", "exec-child"]
        );
        assert!(model.complete_selected());
        assert_eq!(model.input.trim_end(), "/inject to exec-root");
    }

    #[test]
    fn surface_injection_flow_restores_draft_and_echoes_committed_once() {
        let config = CliConfig::default();
        let shared = SharedFrontendTemplates::default();
        let session = SessionId::new("session-commit");
        let mut surface = test_surface_sized(&config, &shared, 60, 16);
        surface.model.focus_session(Some(&session));
        let pending = vec![PendingInjection {
            id: "injection-queued".to_string(),
            sequence: 1,
            role: InjectionRole::User,
            content: "queued pending message".to_string(),
            timeout_ms: None,
            created_at_ms: 1,
            source_id: "test".to_string(),
        }];
        surface.set_injection_view(&session, &[], &pending);
        let rows = surface_rows(&surface);
        assert!(rows
            .iter()
            .any(|row| row.contains("queued pending message")));
        assert!(surface
            .model
            .lines
            .iter()
            .all(|line| !line.text.contains("queued pending message")));

        surface.committed_injection(&session, "committed busy message");
        assert_eq!(
            surface
                .model
                .lines
                .iter()
                .filter(|line| line.text == "committed busy message")
                .count(),
            1
        );
        assert!(surface
            .model
            .lines
            .iter()
            .filter(|line| line.text == "committed busy message")
            .all(|line| line.user && line.prompt.is_none()));
        let rows = surface_rows(&surface);
        assert_eq!(
            rows.iter()
                .filter(|row| row.contains("committed busy message"))
                .count(),
            1
        );

        surface.model.input = "manual draft".to_string();
        surface.model.cursor = "manual draft".chars().count();
        surface.restore_injection_draft("withdrawn pending".to_string());
        assert_eq!(surface.model.input, "manual draft");
        surface.model.input.clear();
        surface.model.cursor = 0;
        surface.restore_injection_draft("withdrawn pending".to_string());
        assert_eq!(surface.model.input, "withdrawn pending");
        assert_eq!(
            surface.model.cursor,
            "withdrawn pending".chars().count()
        );
        let rows = surface_rows(&surface);
        assert!(rows
            .iter()
            .any(|row| row.contains("rcode> withdrawn pending")));

        let background = SessionId::new("session-background");
        surface.committed_injection(&background, "background committed");
        let rows = surface_rows(&surface);
        assert!(!rows
            .iter()
            .any(|row| row.contains("background committed")));
        surface.model.focus_session(Some(&background));
        surface.draw_io().expect("draws focused background transcript");
        let rows = surface_rows(&surface);
        assert!(rows
            .iter()
            .any(|row| row.contains("background committed")));
    }

    #[test]
    fn committed_injection_preserves_manual_scroll_anchor_and_user_style() {
        let config = CliConfig::default();
        let shared = SharedFrontendTemplates::default();
        let session = SessionId::new("session-manual-scroll");
        let mut model = TuiModel::new_with_templates(&config, &shared);
        model.focus_session(Some(&session));
        let long_transcript = (0..30)
            .map(|index| format!("line-{index:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        model.push(OutputKind::Content, &long_transcript, false);
        render_buffer_at(&mut model, 40, 16);
        assert!(model.scroll_transcript(ScrollMotion::PageUp));
        let anchor = manual_transcript_anchor(&model);
        assert!(model.committed_injection(&session, "committed while scrolled"));
        let buffer = render_buffer_at(&mut model, 40, 16);
        let rows = (0..usize::from(buffer.area.height))
            .map(|row| content_row_text(&buffer, row as u16))
            .collect::<Vec<_>>();
        assert_eq!(
            manual_transcript_anchor(&model),
            anchor,
            "committed echo must not reset a manual scroll anchor"
        );
        assert!(!rows
            .iter()
            .any(|row| row.contains("committed while scrolled")));
        let committed = model
            .lines
            .iter()
            .find(|line| line.text == "committed while scrolled")
            .expect("committed line is appended");
        assert!(committed.user);
        assert!(committed.prompt.is_none());
    }

    #[test]
    fn custom_clear_input_chord_prioritizes_clear_and_falls_through_when_empty() {
        let mut config = CliConfig::default();
        config.keybindings.clear_input = "ctrl+x".to_string();
        config.keybindings.submit = "ctrl+x".to_string();
        let mut model = TuiModel::new(&config);
        let ctrl_x = KeyEvent::new(KeyCode::Char('x'), KeyModifiers::CONTROL);

        assert_eq!(
            model.bindings.matching_actions(&ctrl_x),
            vec![KeyAction::ClearInput, KeyAction::Submit]
        );
        type_input(&mut model, "draft");
        assert_eq!(model.handle_key(&ctrl_x), ModelKeyOutcome::Consumed);
        assert!(model.input.is_empty());
        assert!(model.lines.is_empty());
        assert_eq!(
            model.handle_key(&ctrl_x),
            ModelKeyOutcome::Input(InputEvent::Line(String::new()))
        );
    }

    #[test]
    fn background_session_writes_are_isolated_until_focused() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let focused_id = SessionId::new("session-1");
        let background_id = SessionId::new("session-2");
        model.focus_session(Some(&focused_id));
        let focused_rows = (0..8)
            .map(|index| format!("focused-{index:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        model.push_for_session(
            Some(&focused_id),
            OutputKind::Content,
            &focused_rows,
            false,
        );
        render_transcript_rows(&mut model, 40, 3);
        assert!(model.scroll_transcript(ScrollMotion::First));
        let focused_view = render_transcript_rows(&mut model, 40, 3);
        let focused_anchor = manual_transcript_anchor(&model);

        let background_rows = (0..8)
            .map(|index| format!("background-{index:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        model.push_for_session(
            Some(&background_id),
            OutputKind::Content,
            &background_rows,
            true,
        );
        assert!(model.lines.iter().any(|line| line.text.contains("focused-00")));
        assert_eq!(manual_transcript_anchor(&model), focused_anchor);
        assert!(model
            .session_transcripts
            .get(&background_id.0)
            .is_some_and(|transcript| transcript.stream_open));
        model.finish_stream_for_session(Some(&background_id));

        model.focus_session(Some(&background_id));
        assert!(model.lines.iter().any(|line| line.text.contains("background-00")));
        assert!(!model.stream_open);
        render_transcript_rows(&mut model, 40, 3);
        assert!(model.scroll_transcript(ScrollMotion::First));
        let background_view = render_transcript_rows(&mut model, 40, 3);
        let background_anchor = manual_transcript_anchor(&model);

        model.push_for_session(Some(&focused_id), OutputKind::Content, "later", false);
        assert!(model.lines.iter().any(|line| line.text.contains("background-00")));
        assert_eq!(manual_transcript_anchor(&model), background_anchor);
        assert_eq!(render_transcript_rows(&mut model, 40, 3), background_view);

        model.focus_session(Some(&focused_id));
        assert!(model.lines.iter().any(|line| line.text.contains("focused-00")));
        assert!(model.lines.iter().any(|line| line.text == "later"));
        assert_eq!(
            render_transcript_rows(&mut model, 40, 3),
            focused_view,
            "background writes do not move the parked focused-session viewport"
        );
        assert_eq!(manual_transcript_anchor(&model), focused_anchor);
    }

    #[test]
    fn thinking_collapses_per_turn_and_expands_retained_text() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let focused_id = SessionId::new("session-1");
        let background_id = SessionId::new("session-2");
        model.focus_session(Some(&focused_id));
        let first_turn = TurnId::new("turn-1");
        let second_turn = TurnId::new("turn-2");

        // Two model-call iterations in one turn still collapse to one hint.
        model.push_thinking_for_session(&focused_id, &first_turn, "first 界");
        model.push_for_session(Some(&focused_id), OutputKind::Content, "answer one", false);
        model.push_thinking_for_session(&focused_id, &first_turn, "\nsecond fragment");
        model.push_for_session(Some(&focused_id), OutputKind::Content, "answer two", false);
        model.push_thinking_for_session(&focused_id, &second_turn, "third idea");
        model.push_thinking_for_session(&background_id, &second_turn, "background idea");

        let thinking_texts = model
            .lines
            .iter()
            .filter(|line| line.kind == LineKind::Thinking)
            .map(|line| line.text.as_str())
            .collect::<Vec<_>>();
        assert_eq!(thinking_texts, vec!["first 界", "second fragment", "third idea"]);

        let collapsed = render_text(&mut model);
        assert_eq!(collapsed.matches("thinking").count(), 2);
        assert!(!collapsed.contains("first 界"));
        assert!(!collapsed.contains("second fragment"));
        assert!(!collapsed.contains("third idea"));
        assert!(!collapsed.contains("background idea"));
        assert!(collapsed.contains("answer one"));
        assert!(collapsed.contains("answer two"));

        let sessions = vec![session("session-1", Some("one")), session("session-2", None)];
        apply_thinking_view(&mut model, &config, &sessions, Some(&focused_id), true);
        let expanded = render_text(&mut model);
        assert!(!expanded.contains("thinking"));
        assert!(expanded.contains("first 界"));
        assert!(expanded.contains("second fragment"));
        assert!(expanded.contains("third idea"));
        assert!(!expanded.contains("background idea"));

        model.focus_session(Some(&background_id));
        let background_expanded = render_text(&mut model);
        assert!(background_expanded.contains("background idea"));
        assert!(!background_expanded.contains("first 界"));

        apply_thinking_view(&mut model, &config, &sessions, Some(&background_id), false);
        let background_collapsed = render_text(&mut model);
        assert_eq!(background_collapsed.matches("thinking").count(), 1);
        assert!(!background_collapsed.contains("background idea"));

        model.focus_session(Some(&focused_id));
        apply_thinking_view(&mut model, &config, &sessions, Some(&focused_id), true);
        let expanded_rows = model.transcript_visual_lines(80).len();
        apply_thinking_view(&mut model, &config, &sessions, Some(&focused_id), false);
        let folded_rows = model.transcript_visual_lines(80).len();
        assert!(folded_rows < expanded_rows);
    }

    #[test]
    fn thinking_does_not_disturb_interleaved_answer_blocks() {
        let mut config = CliConfig::default();
        config.enable_syntax_highlighting = true;
        config.show_thinking = true;
        let session_id = SessionId::new("session-1");
        let turn_id = TurnId::new("turn-1");
        let mut model = TuiModel::new(&config);
        model.focus_session(Some(&session_id));
        model.push_turn_for_session(Some(&session_id), &turn_id, OutputKind::Content, "```rust\nco", true);
        model.push_thinking_for_session(&session_id, &turn_id, "mid");
        model.push_thinking_for_session(&session_id, &turn_id, " more");
        model.push_turn_for_session(Some(&session_id), &turn_id, OutputKind::Content, "de\n```", true);
        assert_eq!(
            transcript_text(&model, 80),
            vec!["mid more", "", "code", ""]
        );
        let buffer = render_buffer(&mut model);
        let code_row = (0..buffer.area.height)
            .find(|&y| buffer_row_text(&buffer, y).trim() == "code")
            .expect("code row is rendered");
        let code_cell = buffer.cell((1, code_row)).expect("code cell exists");
        assert_ne!(code_cell.fg, Color::Reset);
        assert_eq!(code_cell.bg, Color::Reset);
        assert!(!code_cell.modifier.contains(Modifier::REVERSED));
        assert!(model.lines.iter().any(|line| line.text == "code" && line.answer));

        let mut chunked = TuiModel::new(&config);
        chunked.focus_session(Some(&session_id));
        chunked.push_thinking_for_session(&session_id, &turn_id, "alpha\n");
        chunked.push_thinking_for_session(&session_id, &turn_id, "\nbeta");
        let mut whole = TuiModel::new(&config);
        whole.focus_session(Some(&session_id));
        whole.push_thinking_for_session(&session_id, &turn_id, "alpha\n\nbeta");
        assert_eq!(transcript_styles(&chunked), transcript_styles(&whole));
        assert_eq!(transcript_text(&whole, 80), vec!["alpha", "", "beta", ""]);

        let mut trimmed = TuiModel::new(&config);
        trimmed.focus_session(Some(&session_id));
        trimmed.push_for_session(Some(&session_id), OutputKind::Content, "open", true);
        trimmed.push_thinking_for_session(&session_id, &turn_id, &"line\n".repeat(MAX_TRANSCRIPT_LINES + 5));
        assert!(trimmed.lines.iter().all(|line| line.kind == LineKind::Thinking));
        trimmed.push_for_session(Some(&session_id), OutputKind::Content, "tail", true);
        assert!(trimmed.lines.iter().all(|line| line.text != "opentail"));
        assert_eq!(trimmed.lines.last().unwrap().text, "tail");
    }

    #[test]
    fn hidden_thinking_shares_transcript_bound_and_keeps_one_surviving_hint() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let session_id = SessionId::new("session-1");
        model.focus_session(Some(&session_id));
        let evicted_turn = TurnId::new("turn-old");
        let retained_turn = TurnId::new("turn-new");

        model.push_thinking_for_session(&session_id, &evicted_turn, "evicted");
        let blob = "line\n".repeat(MAX_TRANSCRIPT_LINES + 10);
        model.push_thinking_for_session(&session_id, &retained_turn, &blob);

        assert_eq!(model.lines.len(), MAX_TRANSCRIPT_LINES);
        assert!(model
            .lines
            .iter()
            .all(|line| line.turn.as_deref() != Some(&evicted_turn)));
        let surviving_turns = model
            .lines
            .iter()
            .filter_map(|line| line.turn.as_deref())
            .collect::<HashSet<_>>();
        assert_eq!(surviving_turns.len(), 1);
        assert_eq!(
            model.transcript_visual_lines(80).len(),
            2,
            "one folded hint and its trailing blank cover the surviving turn"
        );

        apply_thinking_view(&mut model, &config, &[], Some(&session_id), true);
        assert_eq!(
            model.transcript_visual_lines(80).len(),
            MAX_TRANSCRIPT_LINES + 1
        );
    }

    #[test]
    fn unscoped_notices_render_into_focused_session_view() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let focused_id = SessionId::new("session-1");
        model.focus_session(Some(&focused_id));
        model.push_for_session(None, OutputKind::Notice, "commands:\n  /help  Show help", false);

        let rendered = render_text(&mut model);
        assert!(rendered.contains("commands:"), "{rendered}");
        assert!(rendered.contains("/help"), "{rendered}");
        assert!(model.global_transcript.lines.is_empty());
    }

    fn sequential_syntax_spans(
        content: &str,
        tokens: &[(&str, rcode_protocol::CommandSyntaxRole)],
    ) -> Vec<rcode_protocol::CommandSyntaxSpan> {
        let mut cursor = 0usize;
        tokens
            .iter()
            .map(|(needle, role)| {
                let start = cursor
                    + content[cursor..]
                        .find(needle)
                        .unwrap_or_else(|| panic!("syntax token {needle:?} is present"));
                let end = start + needle.len();
                cursor = end;
                rcode_protocol::CommandSyntaxSpan {
                    range: start..end,
                    role: *role,
                }
            })
            .collect()
    }

    fn buffer_token_column(row: &str, token: &str) -> u16 {
        let byte = row
            .find(token)
            .unwrap_or_else(|| panic!("token {token:?} is in row {row:?}"));
        row[..byte]
            .chars()
            .map(char_display_width)
            .sum::<usize>() as u16
    }

    fn buffer_cell_at_token(buffer: &Buffer, token: &str) -> (Color, Modifier) {
        for y in 0..buffer.area.height {
            let row = buffer_row_text(buffer, y);
            if row.contains(token) {
                let column = buffer_token_column(&row, token);
                let cell = buffer
                    .cell((column, y))
                    .expect("token cell is in the test buffer");
                return (cell.fg, cell.modifier);
            }
        }
        panic!("token {token:?} is visible in the test buffer");
    }

    fn buffer_cell_at_token_in_row(
        buffer: &Buffer,
        row_token: &str,
        token: &str,
    ) -> (Color, Modifier) {
        for y in 0..buffer.area.height {
            let row = buffer_row_text(buffer, y);
            if row.contains(row_token) {
                let column = buffer_token_column(&row, token);
                let cell = buffer
                    .cell((column, y))
                    .expect("row token cell is in the test buffer");
                return (cell.fg, cell.modifier);
            }
        }
        panic!("row containing {row_token:?} is visible in the test buffer");
    }

    #[tokio::test]
    async fn syntax_notice_styles_generated_help_syntax_with_typed_palette() {
        use rcode_protocol::CommandSyntaxRole::{
            Command, Fixed, Option, Parameter, Punctuation,
        };
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &[]);
        let mut surface = test_surface_sized(&config, &SharedFrontendTemplates::default(), 80, 16);
        surface.model = model;
        let content = "commands:\n  /session {sw|ls|rm} <session> [--all] — manage sessions\nother input is submitted to the focused session";
        let syntax = rcode_protocol::CommandSyntax {
            text: content.to_string(),
            spans: sequential_syntax_spans(
                content,
                &[
                    ("/session", Command),
                    ("{", Punctuation),
                    ("sw", Fixed),
                    ("|", Punctuation),
                    ("ls", Fixed),
                    ("|", Punctuation),
                    ("rm", Fixed),
                    ("}", Punctuation),
                    ("<session>", Parameter),
                    ("[", Punctuation),
                    ("--all", Option),
                    ("]", Punctuation),
                ],
            ),
        };
        surface
            .write_syntax_notice(OutputKind::Notice, content, Some(&syntax))
            .await
            .expect("writes syntax notice");
        let buffer = surface.terminal.backend().buffer().clone();
        let (command_fg, command_modifier) = buffer_cell_at_token(&buffer, "/session");
        assert_eq!(command_fg, Color::Rgb(0xC4, 0xA7, 0xFF));
        assert!(command_modifier.contains(Modifier::BOLD));
        assert_eq!(
            buffer_cell_at_token(&buffer, "sw").0,
            Color::Rgb(0x6F, 0xCF, 0x97)
        );
        assert_eq!(
            buffer_cell_at_token(&buffer, "<session>").0,
            Color::Rgb(0xFF, 0xB8, 0x6C)
        );
        assert_eq!(
            buffer_cell_at_token(&buffer, "--all").0,
            Color::Rgb(0x58, 0xA6, 0xFF)
        );
        assert_eq!(
            buffer_cell_at_token(&buffer, "{").0,
            Color::Rgb(0x80, 0x80, 0x80)
        );
        assert_eq!(buffer_cell_at_token(&buffer, "manage").0, Color::Yellow);
        let kinds = surface
            .model
            .lines
            .iter()
            .map(|line| (line.kind, line.block.is_some()))
            .collect::<Vec<_>>();
        assert!(kinds.iter().any(|(kind, block)| *kind == LineKind::Notice && *block));
        assert!(surface
            .model
            .lines
            .last()
            .is_some_and(|line| line.block.is_none() && line.text.is_empty()));

        let mut narrow_model = TuiModel::new(&config);
        apply_test_view(&mut narrow_model, &config, &[], &[]);
        let mut narrow = test_surface_sized(&config, &SharedFrontendTemplates::default(), 24, 20);
        narrow.model = narrow_model;
        narrow
            .write_syntax_notice(OutputKind::Notice, content, Some(&syntax))
            .await
            .expect("writes wrapped syntax notice");
        let narrow_buffer = narrow.terminal.backend().buffer().clone();
        for color in [
            Color::Rgb(0xC4, 0xA7, 0xFF),
            Color::Rgb(0x6F, 0xCF, 0x97),
            Color::Rgb(0xFF, 0xB8, 0x6C),
            Color::Rgb(0x58, 0xA6, 0xFF),
            Color::Rgb(0x80, 0x80, 0x80),
        ] {
            assert!(buffer_has_color(&narrow_buffer, color));
        }
    }

    #[test]
    fn session_history_seeds_all_dialog_roles_idempotently() {
        let mut config = CliConfig::default();
        config.prompt = "{bold}界> {reset}".to_string();
        let mut model = TuiModel::new(&config);
        let session_id = SessionId::new("history-session");
        model.focus_session(Some(&session_id));
        let messages = vec![
            rcode_protocol::DialogMessage::user("user one\nuser two", 1),
            rcode_protocol::DialogMessage::assistant(
                "assistant reply",
                vec![rcode_protocol::ToolCallRequest {
                    id: "call-1".to_string(),
                    name: "lookup".to_string(),
                    arguments: serde_json::Map::new(),
                }],
                2,
            ),
            rcode_protocol::DialogMessage {
                role: rcode_protocol::Role::Tool,
                content: "tool output".to_string(),
                tool_calls: Vec::new(),
                tool_call_id: Some("call-1".to_string()),
                timestamp_ms: 3,
                extra: serde_json::Map::new(),
            },
            rcode_protocol::DialogMessage::system("system notice", 4),
        ];

        model.seed_session_history(&session_id, &messages);
        assert_eq!(
            model.lines.iter().map(|line| line.text.as_str()).collect::<Vec<_>>(),
            vec![
                "user one",
                "user two",
                "",
                "assistant reply",
                "✓ tool · succeeded",
                "",
                "[system] system notice",
                "",
            ]
        );
        assert!(model.lines[0].user && model.lines[1].user);
        assert!(model.lines.iter().all(|line| !line.text.contains("界>")));
        assert_eq!(
            model.lines.iter().map(|line| line.kind).collect::<Vec<_>>(),
            vec![
                LineKind::Text,
                LineKind::Text,
                LineKind::Text,
                LineKind::Text,
                LineKind::Text,
                LineKind::Text,
                LineKind::Notice,
                LineKind::Text,
            ]
        );
        assert!(model
            .lines
            .windows(2)
            .all(|pair| !(pair[0].text.is_empty() && pair[1].text.is_empty())));
        assert!(model.current_history_seeded);
        assert!(matches!(
            &model.reading,
            TranscriptReading::FollowTail
        ));
        assert!(render_transcript_rows(&mut model, 40, 4)
            .iter()
            .any(|row| row.contains("[system] system notice")));

        let buffer = render_buffer_at(&mut model, 40, 24);
        let user_row = (0..buffer.area.height)
            .find(|&y| buffer_row_text(&buffer, y).contains("user one"))
            .expect("replayed user message is visible");
        let user_two_row = (0..buffer.area.height)
            .find(|&y| buffer_row_text(&buffer, y).contains("user two"))
            .expect("second replayed user line is visible");
        assert_eq!(user_two_row, user_row + 1);
        for y in user_row - 1..=user_two_row + 1 {
            assert!(
                if y == user_row || y == user_two_row {
                    true
                } else {
                    buffer_row_text(&buffer, y).trim().is_empty()
                },
                "user padding rows are blank at y={y}"
            );
            for x in 0..40 {
                assert_eq!(
                    buffer.cell((x, y)).unwrap().bg,
                    USER_MESSAGE_BG,
                    "replayed user row {y} x {x}"
                );
            }
        }
        assert_eq!(buffer.cell((0, user_row)).unwrap().symbol(), " ");
        assert_eq!(buffer.cell((1, user_row)).unwrap().symbol(), "u");
        assert!(!buffer
            .cell((1, user_row))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
        assert!(!buffer_row_text(&buffer, user_row).contains("界>"));
        let tool_row = (0..buffer.area.height)
            .find(|&y| buffer_row_text(&buffer, y).contains("✓ tool · succeeded"))
            .expect("replayed tool presentation is visible");
        let tool_marker = buffer.cell((1, tool_row)).unwrap();
        assert_eq!(tool_marker.symbol(), "✓");
        assert_eq!(tool_marker.fg, Color::Green);

        let narrow = render_buffer_at(&mut model, 8, 40);
        let narrow_user_row = (0..narrow.area.height)
            .find(|&y| buffer_row_text(&narrow, y).contains("user"))
            .expect("narrow replayed user message fits");
        assert_eq!(narrow.cell((1, narrow_user_row)).unwrap().symbol(), "u");
        assert!(!narrow
            .cell((1, narrow_user_row))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
        assert!(!buffer_row_text(&narrow, narrow_user_row).contains("界>"));
        for x in 0..8 {
            assert_eq!(
                narrow.cell((x, narrow_user_row)).unwrap().bg,
                USER_MESSAGE_BG,
                "narrow user row x {x}"
            );
        }

        let line_identity = |model: &TuiModel| {
            model
                .lines
                .iter()
                .map(|line| {
                    (
                        line.text.clone(),
                        line.kind,
                        line.block,
                        line.source_line,
                        line.display_order,
                        line.turn.as_deref().map(|turn| turn.0.clone()),
                    )
                })
                .collect::<Vec<_>>()
        };
        let seeded_lines = line_identity(&model);
        model.seed_session_history(&session_id, &messages);
        assert_eq!(
            line_identity(&model),
            seeded_lines,
            "seeding the same history twice is idempotent"
        );
    }

    #[test]
    fn session_history_replays_thinking_display_by_turn_and_skips_invalid_metadata() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let session_id = SessionId::new("thinking-history");
        model.focus_session(Some(&session_id));

        let with_thinking = |mut message: rcode_protocol::DialogMessage,
                             turn: &str,
                             text: &str| {
            message.extra.insert(
                THINKING_DISPLAY_KEY.to_string(),
                serde_json::to_value(ThinkingDisplay {
                    turn_id: TurnId::new(turn),
                    text: text.to_string(),
                })
                .expect("thinking display serializes"),
            );
            message
        };
        let mut malformed =
            rcode_protocol::DialogMessage::assistant("malformed answer", Vec::new(), 7);
        malformed.extra.insert(
            THINKING_DISPLAY_KEY.to_string(),
            serde_json::json!("not a display"),
        );
        let mut empty =
            rcode_protocol::DialogMessage::assistant("empty answer", Vec::new(), 8);
        empty.extra.insert(
            THINKING_DISPLAY_KEY.to_string(),
            serde_json::to_value(ThinkingDisplay {
                turn_id: TurnId::new("turn-empty"),
                text: String::new(),
            })
            .expect("thinking display serializes"),
        );

        let messages = vec![
            rcode_protocol::DialogMessage::user("question", 1),
            with_thinking(
                rcode_protocol::DialogMessage::assistant(
                    "answer one",
                    vec![rcode_protocol::ToolCallRequest {
                        id: "call-1".to_string(),
                        name: "lookup".to_string(),
                        arguments: serde_json::Map::new(),
                    }],
                    2,
                ),
                "turn-1",
                "first idea",
            ),
            rcode_protocol::DialogMessage {
                role: rcode_protocol::Role::Tool,
                content: "lookup output".to_string(),
                tool_calls: Vec::new(),
                tool_call_id: Some("call-1".to_string()),
                timestamp_ms: 3,
                extra: serde_json::Map::new(),
            },
            with_thinking(
                rcode_protocol::DialogMessage::assistant("answer two", Vec::new(), 4),
                "turn-1",
                "second idea",
            ),
            // Separate completed responses with no intervening text still start distinct runs.
            with_thinking(
                rcode_protocol::DialogMessage::assistant(String::new(), Vec::new(), 5),
                "turn-2",
                "third idea",
            ),
            with_thinking(
                rcode_protocol::DialogMessage::assistant(String::new(), Vec::new(), 6),
                "turn-2",
                "fourth idea",
            ),
            malformed,
            empty,
            rcode_protocol::DialogMessage::assistant("plain answer", Vec::new(), 9),
        ];

        model.seed_session_history(&session_id, &messages);
        let thinking = model
            .lines
            .iter()
            .filter(|line| line.kind == LineKind::Thinking)
            .collect::<Vec<_>>();
        assert_eq!(
            thinking.iter().map(|line| line.text.as_str()).collect::<Vec<_>>(),
            vec!["first idea", "second idea", "third idea", "fourth idea"]
        );
        assert_eq!(
            thinking
                .iter()
                .map(|line| line.turn.as_deref().map(|turn| turn.0.as_str()))
                .collect::<Vec<_>>(),
            vec![
                Some("turn-1"),
                Some("turn-1"),
                Some("turn-2"),
                Some("turn-2"),
            ]
        );
        assert!(
            thinking.iter().all(|line| !line.text.is_empty()),
            "empty thinking display metadata is skipped"
        );
        assert!(model
            .lines
            .iter()
            .all(|line| line.turn.as_deref().map(|turn| turn.0.as_str()) != Some("turn-empty")));

        let visible_text = |model: &TuiModel| {
            model
                .transcript_visual_lines(80)
                .into_iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.content.as_ref())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
        };

        let collapsed = visible_text(&model);
        assert_eq!(
            collapsed.iter().filter(|line| line.as_str() == THINKING_HINT).count(),
            2,
            "multiple model calls in one turn collapse to one hint"
        );
        assert!(collapsed.iter().all(|line| !line.contains("idea")));
        assert!(collapsed.iter().any(|line| line.contains("answer one")));
        assert!(collapsed.iter().any(|line| line.contains("answer two")));
        for answer in [
            "answer one",
            "answer two",
            "malformed answer",
            "empty answer",
            "plain answer",
        ] {
            assert_model_tail_after(&model, answer, 80);
        }
        for (index, row) in collapsed.iter().enumerate() {
            if row == THINKING_HINT {
                assert_eq!(
                    collapsed.get(index + 1).map(String::as_str),
                    Some(""),
                    "collapsed hints keep their generated trailing blank"
                );
            }
        }

        apply_thinking_view(&mut model, &config, &[], Some(&session_id), true);
        let expanded = visible_text(&model);
        assert!(expanded.iter().all(|line| line.as_str() != THINKING_HINT));
        for text in ["first idea", "second idea", "third idea", "fourth idea"] {
            assert!(
                expanded.iter().any(|line| line.contains(text)),
                "{text} is visible after expanding"
            );
        }
        assert_visible_tail_after(&expanded, "second idea");
        assert_visible_tail_after(&expanded, "fourth idea");

        apply_thinking_view(&mut model, &config, &[], Some(&session_id), false);
        assert_eq!(
            visible_text(&model)
                .iter()
                .filter(|line| line.as_str() == THINKING_HINT)
                .count(),
            2
        );

        let line_identity = |model: &TuiModel| {
            model
                .lines
                .iter()
                .map(|line| {
                    (
                        line.text.clone(),
                        line.kind,
                        line.block,
                        line.source_line,
                        line.display_order,
                        line.turn.as_deref().map(|turn| turn.0.clone()),
                    )
                })
                .collect::<Vec<_>>()
        };
        let line_shape = |lines: &[TuiLine]| {
            lines
                .iter()
                .map(|line| {
                    (
                        line.text.clone(),
                        line.kind,
                        line.source_line,
                        line.answer,
                        line.user,
                        line.turn.as_deref().map(|turn| turn.0.clone()),
                    )
                })
                .collect::<Vec<_>>()
        };
        let seeded_lines = line_identity(&model);
        let line_count = model.lines.len();
        model.seed_session_history(&session_id, &messages);
        assert_eq!(
            line_identity(&model),
            seeded_lines,
            "replayed thinking is idempotent"
        );

        let mut live = TuiModel::new(&config);
        live.focus_session(Some(&session_id));
        live.push_thinking_for_session(&session_id, &TurnId::new("turn-1"), "first idea");
        assert_eq!(live.lines.len(), 1, "live thinking starts as one line");
        let live_block = live.lines[0].block.expect("live thinking line has a block");
        let live_source_line = live.lines[0].source_line;
        let live_display_order = live.lines[0].display_order;
        assert!(
            live.seed_session_history(&session_id, &messages),
            "seeding history merges the replay prefix into a live transcript"
        );
        assert_eq!(
            live.lines.len(),
            line_count + 1,
            "history merges as a prefix before the existing live thinking"
        );
        assert_eq!(
            line_shape(&live.lines[..line_count]),
            line_shape(&model.lines),
            "merged history prefix matches replay content, order and turn identity"
        );
        let live_line = live.lines.last().expect("live thinking tail");
        assert_eq!(live_line.text, "first idea");
        assert_eq!(live_line.kind, LineKind::Thinking);
        assert_eq!(live_line.block, Some(live_block));
        assert_eq!(live_line.source_line, live_source_line);
        assert_eq!(
            live_line.turn.as_deref().map(|turn| turn.0.as_str()),
            Some("turn-1")
        );
        assert!(live_line.display_order.0 > live_display_order.0);
        assert!(
            live.lines[..line_count]
                .iter()
                .filter_map(|line| line.block)
                .all(|block| block > live_block),
            "historical blocks are offset after the live block identity"
        );
        assert_eq!(
            live.streams
                .thinking
                .get(&TurnId::new("turn-1"))
                .map(|cursor| cursor.block),
            Some(live_block),
            "live thinking stream keeps its block identity"
        );
        let thinking = live
            .lines
            .iter()
            .filter(|line| line.kind == LineKind::Thinking)
            .map(|line| line.text.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            thinking,
            vec!["first idea", "second idea", "third idea", "fourth idea", "first idea"],
            "replayed thinking keeps its turn order before the preserved live tail"
        );
        let tail_index = live.lines.len() - 1;
        let line_index = |text: &str| {
            live.lines
                .iter()
                .position(|line| line.text == text)
                .unwrap_or_else(|| panic!("missing live transcript line {text:?}"))
        };
        let mut previous = 0;
        for text in [
            "question",
            "answer one",
            "✓ tool · succeeded",
            "answer two",
            "malformed answer",
            "empty answer",
            "plain answer",
        ] {
            let index = line_index(text);
            assert!(
                index < tail_index && index >= previous,
                "{text:?} stays in replayed order before the live tail"
            );
            previous = index + 1;
        }
        let live_lines = line_identity(&live);
        assert!(
            !live.seed_session_history(&session_id, &messages),
            "re-seeding a merged live transcript is a no-op"
        );
        assert_eq!(
            line_identity(&live),
            live_lines,
            "re-seeding a merged live transcript preserves its lines"
        );
    }

    #[test]
    fn slash_prefix_renders_floating_completion_and_hint() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &[]);
        model.push(OutputKind::Content, "hello world", false);
        type_input(&mut model, "/");

        let popup = model
            .completion_popup()
            .expect("slash command completion popup");
        assert_eq!(
            popup.candidates.len(),
            9,
            "slash branch includes every local and fallback command"
        );
        for command in [
            "/session",
            "/subagent",
            "/tools",
            "/retry",
            "/exit",
            "/thinking",
            "/help",
            "/new",
            "/model",
        ] {
            assert!(
                popup
                    .candidates
                    .iter()
                    .any(|candidate| candidate.insert_text == command),
                "slash branch contains {command}"
            );
        }

        let rendered = render_text(&mut model);
        assert!(
            rendered.contains("/session"),
            "first matching command is visible"
        );
        assert!(rendered.contains("Tab complete"), "completion hint is visible");
        assert!(rendered.contains("hello world"), "transcript remains visible");
        assert!(rendered.contains("rcode> "), "prompt remains below the popup");
    }

    #[test]
    fn completion_popup_hint_and_candidate_syntax_use_semantic_palette() {
        use rcode_protocol::CommandSyntaxRole::{Command, Fixed, Option, Parameter, Punctuation};
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &[]);
        type_input(&mut model, "/new ");
        let popup = model.completion_popup().expect("new command hint popup");
        let hint_syntax = popup
            .hint_syntax
            .as_ref()
            .expect("command hint carries protocol syntax spans");
        assert_eq!(hint_syntax.text, popup.hint);
        assert!(hint_syntax
            .spans
            .iter()
            .any(|span| span.role == Command && &hint_syntax.text[span.range.clone()] == "/new"));
        assert!(hint_syntax
            .spans
            .iter()
            .any(|span| span.role == Option && hint_syntax.text[span.range.clone()].starts_with('-')));
        assert!(hint_syntax
            .spans
            .iter()
            .any(|span| span.role == Parameter));
        assert!(hint_syntax
            .spans
            .iter()
            .any(|span| span.role == Punctuation));
        let buffer = render_buffer_at(&mut model, 100, 20);
        let hint_row = "/new [";
        let (command_fg, command_modifier) =
            buffer_cell_at_token_in_row(&buffer, hint_row, "/new");
        assert_eq!(command_fg, Color::Rgb(0xC4, 0xA7, 0xFF));
        assert!(command_modifier.contains(Modifier::BOLD));
        assert_eq!(
            buffer_cell_at_token_in_row(&buffer, hint_row, "--dir").0,
            Color::Rgb(0x58, 0xA6, 0xFF)
        );
        assert_eq!(
            buffer_cell_at_token_in_row(&buffer, hint_row, "directory").0,
            Color::Rgb(0xFF, 0xB8, 0x6C)
        );
        assert_eq!(
            buffer_cell_at_token_in_row(&buffer, hint_row, "[").0,
            Color::Rgb(0x80, 0x80, 0x80)
        );
        assert!(render_text(&mut model).contains("create a new session"));

        model.take_input();
        type_input(&mut model, "/session ");
        let session_popup = model.completion_popup().expect("session branch popup");
        let syntax = session_popup
            .candidate_syntax
            .iter()
            .zip(&session_popup.candidates)
            .find_map(|(syntax, candidate)| {
                (candidate.insert_text == "sw")
                    .then_some(syntax.as_ref().expect("branch label syntax"))
            })
            .expect("sw branch candidate");
        assert!(syntax
            .spans
            .iter()
            .any(|span| span.role == Fixed && &syntax.text[span.range.clone()] == "sw"));
        let session_buffer = render_buffer_at(&mut model, 100, 20);
        let (branch_fg, branch_modifier) = buffer_cell_at_token(&session_buffer, "sw");
        assert_eq!(branch_fg, Color::Rgb(0x6F, 0xCF, 0x97));
        assert!(branch_modifier.contains(Modifier::BOLD));
        assert!(!branch_modifier.contains(Modifier::REVERSED));

        model.take_input();
        type_input(&mut model, "/thinking ");
        model.selected_index = 0;
        let selected_buffer = render_buffer_at(&mut model, 100, 20);
        let selected_rows = (0..selected_buffer.area.height)
            .map(|row| buffer_row_text(&selected_buffer, row))
            .collect::<Vec<_>>();
        let selected_row = selected_rows
            .iter()
            .position(|row| row.contains("> on"))
            .expect("selected on candidate row is visible") as u16;
        let selected_column =
            buffer_token_column(&selected_rows[usize::from(selected_row)], "on");
        let selected_cell = selected_buffer
            .cell((selected_column, selected_row))
            .expect("selected candidate cell");
        assert_eq!(selected_cell.fg, Color::Rgb(0x6F, 0xCF, 0x97));
        assert!(selected_cell.modifier.contains(Modifier::BOLD));
        assert!(!selected_cell.modifier.contains(Modifier::REVERSED));
        assert_eq!(selected_cell.bg, COMPLETION_SELECTION_BACKGROUND);
        let description_column =
            buffer_token_column(&selected_rows[usize::from(selected_row)], "show");
        let description_cell = selected_buffer
            .cell((description_column, selected_row))
            .expect("selected description cell");
        assert_eq!(description_cell.fg, Color::Yellow);
        assert!(!description_cell.modifier.contains(Modifier::REVERSED));
        assert_eq!(description_cell.bg, COMPLETION_SELECTION_BACKGROUND);

        model.selected_index = 1;
        let unselected_buffer = render_buffer_at(&mut model, 100, 20);
        let rows = (0..unselected_buffer.area.height)
            .map(|row| buffer_row_text(&unselected_buffer, row))
            .collect::<Vec<_>>();
        let on_row = rows
            .iter()
            .position(|row| row.contains("  on — "))
            .expect("unselected on candidate row is visible") as u16;
        let on_column = buffer_token_column(&rows[usize::from(on_row)], "on");
        let on_cell = unselected_buffer
            .cell((on_column, on_row))
            .expect("unselected candidate cell");
        assert_eq!(on_cell.fg, Color::Rgb(0x6F, 0xCF, 0x97));
        assert!(!on_cell.modifier.contains(Modifier::REVERSED));
        let off_row = rows
            .iter()
            .position(|row| row.contains("> off"))
            .expect("selected off candidate row is visible") as u16;
        let off_column = buffer_token_column(&rows[usize::from(off_row)], "off");
        let off_cell = unselected_buffer
            .cell((off_column, off_row))
            .expect("selected off cell");
        assert_eq!(off_cell.fg, Color::Rgb(0x6F, 0xCF, 0x97));
        assert!(!off_cell.modifier.contains(Modifier::REVERSED));
        assert_eq!(off_cell.bg, COMPLETION_SELECTION_BACKGROUND);
    }

    #[test]
    fn completion_popup_dynamic_session_labels_remain_unstyled() {
        let config = CliConfig::default();
        let sessions = vec![session("session-alpha", Some("Alpha"))];
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &sessions, &[]);
        type_input(&mut model, "/session sw ");
        let popup = model.completion_popup().expect("session completion popup");
        let index = popup
            .candidates
            .iter()
            .position(|candidate| candidate.insert_text == "session-alpha")
            .expect("session candidate is available");
        assert_eq!(popup.candidate_syntax[index], None);
        let buffer = render_buffer_at(&mut model, 100, 20);
        let (fg, modifier) = buffer_cell_at_token(&buffer, "session-alpha");
        assert_eq!(fg, Color::Yellow);
        assert!(modifier.contains(Modifier::BOLD));
        assert!(!modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn selected_completion_rows_use_uniform_full_width_background_when_wrapped() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &[]);
        type_input(&mut model, "/thinking ");
        let buffer = render_buffer_at(&mut model, 24, 20);
        let selected_rows = (0..buffer.area.height)
            .filter(|&y| {
                (0..buffer.area.width).any(|x| {
                    buffer
                        .cell((x, y))
                        .is_some_and(|cell| cell.bg == COMPLETION_SELECTION_BACKGROUND)
                })
            })
            .collect::<Vec<_>>();
        assert!(
            selected_rows.len() >= 2,
            "selected candidate wraps across visual rows: {selected_rows:?}"
        );
        let pointer_row = selected_rows
            .iter()
            .copied()
            .find(|&y| buffer_row_text(&buffer, y).contains("> on"))
            .expect("selected pointer row is visible");
        assert!(selected_rows.iter().any(|&y| y > pointer_row));
        let last_x = buffer.area.width - 1;
        for y in selected_rows {
            let row = buffer_row_text(&buffer, y);
            assert_eq!(buffer.cell((0, y)).unwrap().symbol(), "│", "{row:?}");
            assert_eq!(buffer.cell((last_x, y)).unwrap().symbol(), "│", "{row:?}");
            for x in 1..last_x {
                let cell = buffer
                    .cell((x, y))
                    .expect("completion popup inner cell is in the buffer");
                assert_eq!(cell.bg, COMPLETION_SELECTION_BACKGROUND, "{row:?} x={x}");
                assert!(!cell.modifier.contains(Modifier::REVERSED), "{row:?} x={x}");
            }
        }
        let pointer_text = buffer_row_text(&buffer, pointer_row);
        let pointer_column = buffer_token_column(&pointer_text, "> on");
        let pointer_cell = buffer
            .cell((pointer_column, pointer_row))
            .expect("selection pointer cell");
        assert_eq!(pointer_cell.bg, COMPLETION_SELECTION_BACKGROUND);
        assert!(!pointer_cell.modifier.contains(Modifier::REVERSED));
        let label_column = buffer_token_column(&pointer_text, "on");
        let label_cell = buffer
            .cell((label_column, pointer_row))
            .expect("selected candidate syntax cell");
        assert_eq!(label_cell.fg, Color::Rgb(0x6F, 0xCF, 0x97));
        assert_eq!(label_cell.bg, COMPLETION_SELECTION_BACKGROUND);
        assert!(!label_cell.modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn catalog_model_completion_renders_descriptive_metadata() {
        let config = CliConfig::default();
        let snapshot = rcode_protocol::ModelCatalogSnapshot {
            providers: vec![rcode_protocol::ProviderModelCatalog {
                provider_id: "acme".to_string(),
                status: rcode_protocol::ModelCatalogStatus::Available,
                generation: Some(1),
                models: vec![rcode_protocol::ProviderModelInfo {
                    id: "vision".to_string(),
                    display_name: Some("Vision".to_string()),
                    context_window: Some(128_000),
                    max_output_tokens: Some(8_192),
                    thinking_levels: Some(vec![rcode_protocol::ThinkingLevel::High]),
                    vision: Some(true),
                    tool_calling: Some(true),
                }],
                refreshed_at_ms: Some(1),
            }],
        };
        let model_catalog = Arc::new(rcode_protocol::model_catalog_completion_candidates(&snapshot));
        let mut model = TuiModel::new(&config);
        apply_test_view_with_model_catalog(&mut model, &config, model_catalog);

        type_input(&mut model, "/model ls a");
        let provider_popup = model
            .completion_popup()
            .expect("provider catalog completion popup");
        assert!(provider_popup
            .candidates
            .iter()
            .any(|candidate| candidate.label == "acme (ready)"
                && candidate.description == "1 model(s); catalog ready"));
        let provider_screen = render_text(&mut model);
        assert!(provider_screen.contains("acme (ready)"));
        assert!(provider_screen.contains("1 model(s); catalog ready"));

        model.take_input();
        type_input(&mut model, "/model acme/vision:");
        let model_popup = model
            .completion_popup()
            .expect("model catalog completion popup");
        assert!(model_popup.candidates.iter().any(|candidate| {
            candidate.label == "Vision (high)"
                && candidate.description == "acme/vision · thinking level: high"
        }));
        let model_screen = render_text(&mut model);
        assert!(model_screen.contains("Vision (high)"));
        assert!(model_screen.contains("acme/vision · thinking level: high"));
    }

    #[test]
    fn model_catalog_refresh_renders_open_completion_without_new_input() {
        let config = CliConfig::default();
        let snapshot = rcode_protocol::ModelCatalogSnapshot {
            providers: vec![rcode_protocol::ProviderModelCatalog {
                provider_id: "acme".to_string(),
                status: rcode_protocol::ModelCatalogStatus::Available,
                generation: Some(1),
                models: vec![rcode_protocol::ProviderModelInfo {
                    id: "vision".to_string(),
                    display_name: Some("Vision".to_string()),
                    context_window: None,
                    max_output_tokens: None,
                    thinking_levels: Some(vec![rcode_protocol::ThinkingLevel::High]),
                    vision: None,
                    tool_calling: None,
                }],
                refreshed_at_ms: Some(1),
            }],
        };
        let mut model = TuiModel::new(&config);
        apply_test_view_with_model_catalog(
            &mut model,
            &config,
            Arc::new(rcode_protocol::model_catalog_completion_candidates(&snapshot)),
        );
        type_input(&mut model, "/model acme/vision:");
        assert!(render_text(&mut model).contains("Vision (high)"));
        let input = model.input.clone();

        let mut refreshed = snapshot;
        refreshed.providers[0].models[0].display_name = Some("Vision Revised".to_string());
        apply_test_view_with_model_catalog(
            &mut model,
            &config,
            Arc::new(rcode_protocol::model_catalog_completion_candidates(&refreshed)),
        );
        let rendered = render_text(&mut model);
        assert_eq!(model.input, input, "catalog refresh does not edit the query");
        assert!(rendered.contains("Vision Revised (high)"));
        assert!(!rendered.contains("Vision (high)"));
    }

    #[test]
    fn session_action_completion_shows_empty_session_hint() {
        let config = CliConfig::default();
        let mut help_model = TuiModel::new(&config);
        apply_test_view(&mut help_model, &config, &[], &[]);
        type_input(&mut help_model, "/help");
        let help_popup = help_model.completion_popup().expect("command hint popup");
        assert!(help_popup.candidates.is_empty());
        assert!(help_popup.hint.contains("/help"));
        assert!(help_popup.hint.contains("show this help"));

        let mut session_model = TuiModel::new(&config);
        apply_test_view(&mut session_model, &config, &[], &[]);
        type_input(&mut session_model, "/session sw ");
        let session_popup = session_model
            .completion_popup()
            .expect("session hint popup");
        assert!(session_popup.candidates.is_empty());
        assert!(session_popup.hint.contains("/session"));
    }

    #[test]
    fn exit_alias_shows_hint_and_command_completion() {
        let config = CliConfig::default();
        let mut exit_model = TuiModel::new(&config);
        apply_test_view(&mut exit_model, &config, &[], &[]);
        type_input(&mut exit_model, "/q");
        let exit_popup = exit_model.completion_popup().expect("exit alias hint popup");
        assert!(exit_popup.candidates.is_empty());
        assert!(exit_popup.hint.contains("/q"));
        assert!(exit_popup.hint.contains("exit the CLI"));

        let mut slash_model = TuiModel::new(&config);
        apply_test_view(&mut slash_model, &config, &[], &[]);
        type_input(&mut slash_model, "/");
        let slash_popup = slash_model
            .completion_popup()
            .expect("slash command completion popup");
        assert!(slash_popup.candidates.iter().any(|candidate| {
            candidate.label == "/exit" && candidate.insert_text == "/exit"
        }));
    }

    #[test]
    fn session_completion_filters_ids_and_titles_case_insensitively() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let sessions = vec![
            session("session-1", Some("alpha")),
            session("session-2", Some("Beta")),
            session("ls", Some("list target")),
        ];
        apply_test_view(&mut model, &config, &sessions, &[]);
        type_input(&mut model, "/session s");
        let popup = model.completion_popup().expect("session action prefix popup");
        assert_eq!(popup.candidates.len(), 1);
        assert_eq!(popup.candidates[0].label, "sw <session_id>");
        assert_eq!(popup.candidates[0].description, "switch to a session");

        model.take_input();
        type_input(&mut model, "/session sw");
        let popup = model.completion_popup().expect("session action popup");
        assert_eq!(popup.candidates.len(), 1);
        assert_eq!(popup.candidates[0].label, "sw <session_id>");
        assert_eq!(popup.candidates[0].description, "switch to a session");
        model.take_input();

        type_input(&mut model, "/session sw AL");
        let popup = model.completion_popup().expect("filtered session popup");
        assert_eq!(popup.candidates.len(), 1);
        assert_eq!(popup.candidates[0].insert_text, "session-1");
        assert!(popup.candidates[0].label.contains("alpha"));
        assert_eq!(popup.candidates[0].description, "alpha");

        model.take_input();
        type_input(&mut model, "/session rm bet");
        let popup = model.completion_popup().expect("session ID completion popup");
        assert_eq!(popup.candidates.len(), 1);
        assert_eq!(popup.candidates[0].insert_text, "session-2");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "/session rm session-2 ");
        type_input(&mut model, "con");
        let popup = model.completion_popup().expect("confirmation completion popup");
        assert_eq!(popup.candidates.len(), 1);
        assert_eq!(popup.candidates[0].description, "confirm deletion");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "/session rm session-2 confirm");
        model.take_input();
        type_input(&mut model, "/session ");
        let popup = model.completion_popup().expect("session action popup");
        for (action, label, description) in [
            ("sw", "sw <session_id>", "switch to a session"),
            ("ls", "ls [{current|all}]", "list sessions"),
            (
                "rm",
                "rm [{<session_id> confirm|confirm}]",
                "delete a session with confirmation",
            ),
        ] {
            let candidate = popup
                .candidates
                .iter()
                .find(|candidate| candidate.insert_text == action)
                .expect("session action candidate");
            assert_eq!(candidate.label, label);
            assert_eq!(candidate.description, description);
        }

        model.take_input();
        type_input(&mut model, "/session ls ");
        let popup = model.completion_popup().expect("session scope popup");
        assert_eq!(
            popup
                .candidates
                .iter()
                .map(|candidate| candidate.label.as_str())
                .collect::<Vec<_>>(),
            vec!["current", "all"]
        );
        for (scope, description) in [
            ("current", "list current sessions in the preferred directory"),
            ("all", "list all sessions across all directories"),
        ] {
            let candidate = popup
                .candidates
                .iter()
                .find(|candidate| candidate.label == scope)
                .expect("session scope candidate");
            assert_eq!(candidate.description, description);
        }

        model.take_input();
        type_input(&mut model, "/session sw l");
        let popup = model.completion_popup().expect("session ID popup");
        let list_session = popup
            .candidates
            .iter()
            .find(|candidate| candidate.insert_text == "ls")
            .expect("session with an action-like ID");
        assert_eq!(list_session.description, "list target");
    }

    #[test]
    fn focused_rm_completion_uses_the_confirmation_alternative() {
        let config = CliConfig::default();
        let sessions = vec![
            session("session-2", Some("Beta")),
            session("confirm", Some("confirm title")),
        ];
        let focused_id = SessionId::new("session-2");
        let mut model = TuiModel::new(&config);
        apply_thinking_view(&mut model, &config, &sessions, Some(&focused_id), false);
        assert_eq!(model.completion_context.session_id.as_ref(), Some(&focused_id));

        type_input(&mut model, "/session rm con");
        let popup = model.completion_popup().expect("focused confirmation popup");
        assert_eq!(popup.candidates.len(), 1);
        assert_eq!(popup.candidates[0].insert_text, "confirm");
        assert_eq!(popup.candidates[0].description, "confirm deletion");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "/session rm confirm");
    }

    #[test]
    fn completion_replaces_quoted_unicode_tokens_at_the_cursor() {
        let config = CliConfig::default();
        let sessions = vec![session("session café", None)];
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &sessions, &[]);
        model.input = "/session rm \"ses\" confirm".to_string();
        model.cursor = "/session rm \"ses".chars().count();

        let popup = model
            .completion_popup()
            .expect("quoted session completion popup");
        assert_eq!(popup.candidates.len(), 1);
        assert_eq!(popup.candidates[0].insert_text, "\"session café\"");
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "/session rm \"session café\" confirm");
        assert_eq!(
            model.cursor,
            "/session rm \"session café\"".chars().count(),
            "cursor remains after the replaced token instead of jumping past the suffix"
        );
    }

    #[test]
    fn completion_uses_cursor_and_replaces_the_full_token() {
        let config = CliConfig::default();
        let mut command_model = TuiModel::new(&config);
        apply_test_view(&mut command_model, &config, &[], &[]);
        command_model.input = "/session".to_string();
        command_model.cursor = 3;
        assert_eq!(
            command_model
                .completion_popup()
                .expect("command completion popup")
                .candidates[0]
                .insert_text,
            "/session"
        );
        assert_eq!(
            command_model.handle_key(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(command_model.input, "/session ");

        let mut session_model = TuiModel::new(&config);
        let sessions = vec![session("session-1", None), session("session-2", None)];
        apply_test_view(&mut session_model, &config, &sessions, &[]);
        session_model.input = "/session sw session-1".to_string();
        session_model.cursor = "/session sw se".chars().count();
        assert_eq!(
            session_model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(
            session_model.handle_key(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(session_model.input, "/session sw session-2");
    }

    #[test]
    fn completion_cursor_offset_preserves_suffix_and_avoids_trailing_space() {
        let mut input = "/config set a old suffix".to_string();
        let start = input.find("old").expect("replaceable token");
        let end = start + "old".len();
        let candidate = CompletionCandidate {
            insert_text: "\"\"".to_string(),
            label: "value".to_string(),
            description: "value".to_string(),
            trailing_space: true,
            cursor_offset: Some(1),
        };
        let (cursor, changed) =
            apply_completion_insertion(&mut input, start, end, &candidate)
                .expect("completion insertion applies");
        assert!(changed);
        assert_eq!(input, "/config set a \"\" suffix");
        assert_eq!(cursor, start + 1, "cursor lands inside paired delimiters");
        assert!(
            !input[..cursor].ends_with(' ') && !input[cursor..].starts_with(' '),
            "cursor_offset suppresses trailing space"
        );

        let mut unicode = "/config set a old".to_string();
        let start = unicode.find("old").expect("replaceable token");
        let end = start + "old".len();
        let candidate = CompletionCandidate {
            insert_text: "é\"".to_string(),
            label: "value".to_string(),
            description: "value".to_string(),
            trailing_space: false,
            cursor_offset: Some(1),
        };
        let (cursor, _) = apply_completion_insertion(&mut unicode, start, end, &candidate)
            .expect("unicode completion insertion applies");
        assert_eq!(cursor, start, "mid-codepoint offset snaps to a valid boundary");
        assert!(unicode.is_char_boundary(cursor));
    }

    #[test]
    fn tab_completes_selected_command_then_session() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let sessions = vec![
            session("session-1", Some("alpha")),
            session("session-2", Some("beta")),
        ];
        apply_test_view(&mut model, &config, &sessions, &[]);
        type_input(&mut model, "/sess");

        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "/session ");
        type_input(&mut model, "sw ");
        let popup = model.completion_popup().expect("session completion popup");
        assert_eq!(popup.candidates.len(), 2);
        assert_eq!(popup.candidates[0].insert_text, "session-1");
        assert_eq!(popup.candidates[1].insert_text, "session-2");

        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.selected_index, 1);
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.selected_index, 0);
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.selected_index, 1);
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "/session sw session-2");
        assert_eq!(model.cursor, model.input.chars().count());
    }

    #[test]
    fn session_completions_share_full_ids_and_rank_directories_before_unknowns() {
        let config = CliConfig::default();
        let preferred = std::path::PathBuf::from("/workspace/preferred");
        let sessions = vec![
            session_in_directory("session-z", Some("preferred z"), "/workspace/preferred"),
            session_in_directory("session-a", Some("other a"), "/workspace/other"),
            session("session-e", Some("unknown e")),
            session_in_directory("session-b", Some("preferred b"), "/workspace/preferred"),
            session_in_directory("session-c", Some("other c"), "/workspace/third"),
            session("session-d", Some("unknown d")),
        ];
        let mut model = TuiModel::new(&config);
        apply_test_view_with_preferred_directory(
            &mut model,
            &config,
            &sessions,
            Some(preferred.as_path()),
        );

        type_input(&mut model, "/session sw session-");
        let switch_ids = model
            .completion_popup()
            .expect("switch session candidates")
            .candidates
            .iter()
            .map(|candidate| candidate.insert_text.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            switch_ids,
            vec![
                "session-b".to_string(),
                "session-z".to_string(),
                "session-a".to_string(),
                "session-c".to_string(),
                "session-d".to_string(),
                "session-e".to_string(),
            ]
        );

        model.take_input();
        type_input(&mut model, "/session rm session-");
        let remove_ids = model
            .completion_popup()
            .expect("remove session candidates")
            .candidates
            .iter()
            .map(|candidate| candidate.insert_text.clone())
            .collect::<Vec<_>>();
        assert_eq!(remove_ids, switch_ids);
        assert!(remove_ids.len() > 5);

        for _ in 0..5 {
            assert_eq!(
                model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE)),
                ModelKeyOutcome::Consumed
            );
        }
        let last_buffer = render_buffer_at(&mut model, 80, 40);
        let last_rendered = (0..last_buffer.area.height)
            .map(|row| buffer_row_text(&last_buffer, row))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!last_rendered.contains("preferred b"));
        assert!(last_rendered.contains("unknown e"), "late unknown candidate is visible:\n{last_rendered}");
        assert!(last_rendered.contains("unknown d"), "unknown-directory candidate is visible:\n{last_rendered}");

        model.selected_index = 0;
        let first_buffer = render_buffer_at(&mut model, 80, 40);
        let first_rendered = (0..first_buffer.area.height)
            .map(|row| buffer_row_text(&first_buffer, row))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(first_rendered.contains("preferred b"));
        assert!(!first_rendered.contains("unknown e"));

    }

    #[test]
    fn session_completion_displays_shared_short_id_and_unicode_directory_label() {
        let config = CliConfig::default();
        let directory = std::path::PathBuf::from(format!(
            "/workspace/{}/資料",
            "long-directory-name-".repeat(8)
        ));
        let directory_label =
            rcode_protocol::session_directory_label(Some(directory.as_path()));
        let session_id = SessionId::new("session-1234567890abcdef");
        let mut meta = session(session_id.0.as_str(), Some("café"));
        meta.directory = Some(directory.clone());
        let short_id = rcode_protocol::short_session_id(&meta.session_id);
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[meta], &[]);
        type_input(&mut model, "/session sw session-");

        let popup = model.completion_popup().expect("session completion popup");
        let candidate = popup.candidates.first().expect("session candidate");
        let displayed = format!("{} {}", candidate.label, candidate.description);
        assert_eq!(candidate.insert_text, session_id.0);
        assert!(candidate.label.contains(&short_id));
        assert!(displayed.contains(&directory_label));
        assert!(!displayed.contains(&directory.display().to_string()));
        assert!(directory_label.contains("資料"));
        assert!(directory_label.chars().count() < directory.display().to_string().chars().count());
    }

    #[test]
    fn escape_dismisses_completion_and_history_restores_the_draft() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let history = vec![Arc::<str>::from("oldest"), Arc::from("newest")];
        apply_test_view(&mut model, &config, &[], &history);
        model.input = "/he".to_string();
        model.cursor = model.input.chars().count();

        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert!(model.popup_dismissed);
        assert!(!render_text(&mut model).contains("/help"));

        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "newest");
        assert_eq!(model.history_index, Some(1));
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "/he", "Esc restores the unsent draft");
        assert_eq!(model.history_index, None);

        model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE));
        assert_eq!(model.input, "newest");
        model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE));
        assert_eq!(model.input, "oldest");
        model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        assert_eq!(model.input, "newest");
        model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        assert_eq!(model.input, "/he", "Down past newest restores the draft");
        assert_eq!(model.history_index, None);
        assert_eq!(model.cursor, model.input.chars().count());
    }

    #[test]
    fn configured_up_down_and_tab_bindings_precede_navigation_and_completion() {
        let mut config = CliConfig::default();
        config.keybindings.scroll_up = "up".to_string();
        config.keybindings.scroll_down = "down".to_string();
        config.keybindings.submit = "tab".to_string();
        let mut model = TuiModel::new(&config);
        let history = vec![Arc::<str>::from("previous")];
        apply_test_view(&mut model, &config, &[], &history);
        let transcript = (0..40)
            .map(|index| format!("line-{index}"))
            .collect::<Vec<_>>()
            .join("\n");
        model.push(OutputKind::Content, &transcript, false);
        model.input = "/s".to_string();
        model.cursor = model.input.chars().count();
        let popup = model.completion_popup().expect("custom-binding popup");
        assert!(!popup.hint.contains("Tab complete"));
        assert!(!popup.hint.contains("Up/Down select"));
        let before_page = render_transcript_rows(&mut model, 40, 4);
        assert!(before_page.iter().any(|row| row.contains("line-39")));

        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        let after_page_up = render_transcript_rows(&mut model, 40, 4);
        assert_eq!(after_page_up.last(), before_page.first());
        assert_eq!(model.history_index, None);
        assert_eq!(model.selected_index, 0);
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(render_transcript_rows(&mut model, 40, 4), before_page);
        assert_eq!(model.history_index, None);
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
            ModelKeyOutcome::Input(InputEvent::Line("/s".to_string()))
        );
        assert_eq!(model.input, "");
    }

    #[test]
    fn popup_renders_on_narrow_and_short_terminals() {
        for (width, height) in [(20, 4), (80, 5)] {
            let config = CliConfig::default();
            let mut model = TuiModel::new(&config);
            type_input(&mut model, "/s");
            let buffer = render_buffer_at(&mut model, width, height);
            assert_eq!(buffer.area.width, width);
            assert_eq!(buffer.area.height, height);
        }
    }

    #[test]
    fn mouse_scroll_obeys_default_and_hot_reloaded_config() {
        let config = CliConfig::default();
        assert!(!config.enable_mouse_scroll);
        let mut model = TuiModel::new(&config);
        let sessions = Vec::new();
        let history = Vec::new();
        apply_test_view(&mut model, &config, &sessions, &history);
        let transcript = (0..40)
            .map(|index| format!("line-{index}"))
            .collect::<Vec<_>>()
            .join("\n");
        model.push(OutputKind::Content, &transcript, false);
        let at_bottom = render_transcript_rows(&mut model, 40, 4);
        assert!(!model.handle_mouse_scroll(true));
        assert_eq!(render_transcript_rows(&mut model, 40, 4), at_bottom);

        let mut enabled = CliConfig::default();
        enabled.enable_mouse_scroll = true;
        apply_test_view(&mut model, &enabled, &sessions, &history);
        render_transcript_rows(&mut model, 40, 4);
        assert!(model.mouse_scroll_enabled);
        assert!(model.handle_mouse_scroll(true));
        let after_wheel = render_transcript_rows(&mut model, 40, 4);
        assert_eq!(&after_wheel[1..], &at_bottom[..at_bottom.len() - 1]);

        apply_test_view(&mut model, &config, &sessions, &history);
        assert!(!model.mouse_scroll_enabled);
        let parked = render_transcript_rows(&mut model, 40, 4);
        assert!(!model.handle_mouse_scroll(true));
        assert_eq!(render_transcript_rows(&mut model, 40, 4), parked);
    }

    #[test]
    fn replacing_or_clearing_synced_history_restores_the_draft() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let original = vec![Arc::<str>::from("oldest"), Arc::from("newest")];
        apply_test_view(&mut model, &config, &[], &original);
        model.input = "draft".to_string();
        model.cursor = model.input.chars().count();
        model.history_up();

        let mut switched_config = CliConfig::default();
        switched_config.history_file = Some(std::path::PathBuf::from("alternate-history"));
        let replacement = vec![Arc::<str>::from("fresh")];
        apply_test_view(&mut model, &switched_config, &[], &replacement);
        assert_eq!(model.history, replacement);
        assert_eq!(model.history_index, None);
        assert_eq!(model.input, "draft");

        model.input = "second draft".to_string();
        model.cursor = model.input.chars().count();
        model.history_up();
        apply_test_view(&mut model, &switched_config, &[], &[]);
        assert!(model.history.is_empty());
        assert_eq!(model.history_index, None);
        assert_eq!(model.input, "second draft");
    }

    // --- CLI-EXC-04: isolated real-PTY regression ---
    //
    // `script` is the approved Unix test-only host tool. The parent runs the ignored child
    // helper with a cleared environment and captured pipes; Windows is outside this test.

    #[cfg(unix)]
    const PTY_SENTINEL: &str = "RCODE_PTY_OK";
    #[cfg(unix)]
    const PTY_CASE_MARKERS: [&str; 3] = [
        "RCODE_PTY_CASE:normal_drop",
        "RCODE_PTY_CASE:async_cancel",
        "RCODE_PTY_CASE:panic",
    ];

    #[cfg(unix)]
    #[test]
    fn cli_exc_04_pty_guard_restores_terminal() {
        let directory = tempfile::tempdir().expect("unique PTY test directory");
        let home = directory.path().join("home");
        let temporary = directory.path().join("tmp");
        let config_home = directory.path().join("config");
        let working = directory.path().join("cwd");
        for path in [&home, &temporary, &config_home, &working] {
            std::fs::create_dir_all(path).expect("PTY fixture directory");
        }
        let executable = std::fs::canonicalize(
            std::env::current_exe().expect("current test executable"),
        )
        .expect("canonical test executable");

        let mut command = pty_script_command(&executable);
        command
            .current_dir(&working)
            .env_clear()
            .env("HOME", &home)
            .env("TMPDIR", &temporary)
            .env("XDG_CONFIG_HOME", &config_home)
            .env("TERM", "xterm-256color")
            .env("SHELL", "/bin/sh")
            .env("PATH", "/usr/bin:/bin")
            .env("LANG", "C")
            .env("LC_ALL", "C")
            .env("RCODE_PTY_CHILD", "1")
            .env("RCODE_PTY_TEST_EXE", &executable)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let output = command.output().unwrap_or_else(|error| {
            panic!(
                "CLI-EXC-04 PTY regression requires the system `script` utility on Unix; \
                 refusing to skip: {error}"
            )
        });
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(
            output.status.success(),
            "PTY helper failed (status {:?})\nstdout:\n{stdout}\nstderr:\n{stderr}",
            output.status.code()
        );
        for marker in PTY_CASE_MARKERS {
            assert!(
                stdout.contains(marker),
                "PTY case did not complete: {marker}\nstdout:\n{stdout}\nstderr:\n{stderr}"
            );
        }
        assert!(
            stdout.contains(PTY_SENTINEL),
            "PTY helper did not report success\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
        assert_pty_escape_sequence(&stdout);
    }

    #[cfg(unix)]
    fn pty_script_program() -> std::path::PathBuf {
        for candidate in ["/usr/bin/script", "/bin/script"] {
            let path = std::path::Path::new(candidate);
            if path.is_file() {
                return path.to_path_buf();
            }
        }
        std::path::PathBuf::from("script")
    }

    #[cfg(all(unix, target_os = "linux"))]
    fn pty_script_command(_executable: &std::path::Path) -> Command {
        let mut command = Command::new(pty_script_program());
        command
            .arg("-q")
            .arg("-e")
            .arg("-c")
            .arg(concat!(
                "exec \"$RCODE_PTY_TEST_EXE\" --ignored --nocapture ",
                "--test-threads=1 cli_exc_04_pty_child_helper"
            ))
            .arg("/dev/null");
        command
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    fn pty_script_command(executable: &std::path::Path) -> Command {
        let mut command = Command::new(pty_script_program());
        command
            .arg("-q")
            .arg("-e")
            .arg("/dev/null")
            .arg(executable)
            .args([
                "--ignored",
                "--nocapture",
                "--test-threads=1",
                "cli_exc_04_pty_child_helper",
            ]);
        command
    }

    #[cfg(unix)]
    fn assert_pty_escape_sequence(transcript: &str) {
        const ENTER: &str = "\x1b[?1049h";
        const LEAVE: &str = "\x1b[?1049l";
        const HIDE: &str = "\x1b[?25l";
        const SHOW: &str = "\x1b[?25h";
        const MOUSE_CAPTURE_ON: &str = "\x1b[?1000h";
        const MOUSE_CAPTURE_OFF: &str = "\x1b[?1000l";
        const KEYBOARD_ENHANCEMENT_ON: &str = "\x1b[>1u";
        const KEYBOARD_ENHANCEMENT_OFF: &str = "\x1b[<1u";

        let enters = transcript
            .match_indices(ENTER)
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        let leaves = transcript
            .match_indices(LEAVE)
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        assert_eq!(
            enters.len(),
            3,
            "expected one alternate-screen enter per PTY case\n{transcript}"
        );
        assert_eq!(
            leaves.len(),
            3,
            "expected one alternate-screen leave per PTY case\n{transcript}"
        );

        let mut order = Vec::with_capacity(enters.len() + leaves.len());
        order.extend(enters.iter().map(|index| (*index, true)));
        order.extend(leaves.iter().map(|index| (*index, false)));
        order.sort_unstable();
        assert_eq!(
            order.iter().map(|(_, enter)| *enter).collect::<Vec<_>>(),
            vec![true, false, true, false, true, false],
            "alternate-screen enter/leave must be balanced and ordered\n{transcript}"
        );

        for (case, (enter, leave)) in enters.iter().zip(leaves.iter()).enumerate() {
            assert!(
                enter < leave,
                "case {} must leave the alternate screen after entering\n{transcript}",
                case + 1
            );
            let segment = &transcript[*enter..*leave];
            let hide = segment.find(HIDE).unwrap_or_else(|| {
                panic!(
                    "case {} must hide the cursor after entering\n{transcript}",
                    case + 1
                )
            });
            let show = segment.find(SHOW).unwrap_or_else(|| {
                panic!(
                    "case {} must restore the cursor before leaving\n{transcript}",
                    case + 1
                )
            });
            assert!(
                hide < show,
                "case {} cursor restoration must follow the hide\n{transcript}",
                case + 1
            );
            let mouse_on = segment.find(MOUSE_CAPTURE_ON).unwrap_or_else(|| {
                panic!(
                    "case {} must enable mouse capture after entering\n{transcript}",
                    case + 1
                )
            });
            let mouse_off = segment.find(MOUSE_CAPTURE_OFF).unwrap_or_else(|| {
                panic!(
                    "case {} must restore mouse capture before leaving\n{transcript}",
                    case + 1
                )
            });
            assert!(
                mouse_on < mouse_off,
                "case {} mouse capture must be disabled after being enabled\n{transcript}",
                case + 1
            );
            let kbd_on = segment.find(KEYBOARD_ENHANCEMENT_ON).unwrap_or_else(|| {
                panic!(
                    "case {} must enable keyboard enhancement after entering\n{transcript}",
                    case + 1
                )
            });
            let kbd_off = segment.find(KEYBOARD_ENHANCEMENT_OFF).unwrap_or_else(|| {
                panic!(
                    "case {} must restore keyboard enhancement before leaving\n{transcript}",
                    case + 1
                )
            });
            assert!(
                kbd_on < kbd_off,
                "case {} keyboard enhancement must be disabled after being enabled\n{transcript}",
                case + 1
            );
        }

        let sentinel = transcript
            .find(PTY_SENTINEL)
            .expect("success sentinel follows terminal restoration");
        assert!(
            *leaves.last().expect("last alternate-screen leave") < sentinel,
            "success sentinel must follow the final alternate-screen leave\n{transcript}"
        );
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "spawned explicitly by cli_exc_04_pty_guard_restores_terminal"]
    fn cli_exc_04_pty_child_helper() {
        let child = std::env::var("RCODE_PTY_CHILD").expect("PTY helper child marker");
        assert_eq!(
            child.as_str(),
            "1",
            "PTY helper must be spawned by its parent test"
        );
        let mut config = CliConfig::default();
        config.enable_mouse_scroll = true;
        let resolved = ResolvedFrontendConfig {
            cli: config,
            shared: SharedFrontendTemplates::default(),
        };

        pty_normal_drop(&resolved);
        println!("RCODE_PTY_CASE:normal_drop");

        pty_async_cancellation(&resolved);
        println!("RCODE_PTY_CASE:async_cancel");

        pty_panic_unwind(&resolved);
        println!("RCODE_PTY_CASE:panic");

        println!("{}", PTY_SENTINEL);
    }

    #[cfg(unix)]
    fn pty_normal_drop(config: &ResolvedFrontendConfig) {
        let surface = TuiSurface::start(config).expect("normal PTY surface starts");
        assert!(pty_raw_mode_enabled(), "normal PTY surface enables raw mode");
        drop(surface);
        assert!(
            !pty_raw_mode_enabled(),
            "normal PTY drop restores raw mode"
        );
    }

    #[cfg(unix)]
    fn pty_async_cancellation(config: &ResolvedFrontendConfig) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("PTY test runtime");
        runtime.block_on(async {
            let local = LocalSet::new();
            local
                .run_until(async {
                    let (ready_tx, ready_rx) = oneshot::channel();
                    let task_config = config.clone();
                    let handle = tokio::task::spawn_local(async move {
                        let _surface =
                            TuiSurface::start(&task_config).expect("async PTY surface starts");
                        assert!(
                            pty_raw_mode_enabled(),
                            "async PTY surface enables raw mode"
                        );
                        ready_tx.send(()).expect("PTY ready receiver");
                        std::future::pending::<()>().await;
                    });
                    ready_rx.await.expect("PTY surface reaches ready barrier");
                    assert!(
                        pty_raw_mode_enabled(),
                        "PTY surface remains in raw mode while pending"
                    );
                    handle.abort();
                    let error = handle.await.expect_err("PTY task must be cancelled");
                    assert!(error.is_cancelled(), "PTY task cancellation was observed");
                    assert!(
                        !pty_raw_mode_enabled(),
                        "async PTY cancellation restores raw mode"
                    );
                })
                .await;
        });
    }

    #[cfg(unix)]
    fn pty_panic_unwind(config: &ResolvedFrontendConfig) {
        let started = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let started_in_surface = std::sync::Arc::clone(&started);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _surface = TuiSurface::start(config).expect("panic PTY surface starts");
            started_in_surface.store(true, std::sync::atomic::Ordering::SeqCst);
            assert!(pty_raw_mode_enabled(), "panic PTY surface enables raw mode");
            panic!("RCODE_PTY_INTENTIONAL_PANIC");
        }));
        assert!(result.is_err(), "panic case must unwind");
        assert!(
            started.load(std::sync::atomic::Ordering::SeqCst),
            "panic PTY surface must start before the intentional panic"
        );
        assert!(!pty_raw_mode_enabled(), "panic unwind restores raw mode");
    }

    #[cfg(unix)]
    fn pty_raw_mode_enabled() -> bool {
        crossterm::terminal::is_raw_mode_enabled().expect("query PTY raw mode")
    }
    #[tokio::test]
    async fn approval_backend_keeps_draft_and_rejects_buffered_gestures() {
        use rcode_protocol::{ShellApprovalBroker, ShellApprovalDecision, ShellOperation, ShellOperationKind};
        let broker = ShellApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let operation = ShellOperation {
            kind: ShellOperationKind::External,
            target: "echo\u{1b}[2J".into(),
            args: vec!["{bold}".into()],
            cwd: "/tmp".into(),
        };
        let decision = broker.request(
            SessionId::new("background"), AgentId::new("child"), TurnId::new("turn"),
            "call".into(), &operation,
        );
        let request = owner.snapshot().remove(0);
        let terminal = Terminal::new(TestBackend::new(80, 20)).unwrap();
        let (sender, keys) = mpsc::unbounded_channel();
        let mut model = TuiModel::new(&CliConfig::default());
        model.input = "draft".into();
        model.cursor = 5;
        model.focused_session_id = Some("focused".into());
        let mut surface = TuiSurface {
            terminal, model, keys,
            stop: Arc::new(AtomicBool::new(false)),
            input_preview_generation: Arc::new(Mutex::new(None)),
            mouse_capture_enabled: false,
            _guard: None,
        };
        sender.send(TerminalInput::Key(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE))).unwrap();
        surface.set_shell_approval(Some(&request)).await.unwrap();
        let rendered = surface_rows(&surface).join("\n");
        assert!(rendered.contains("background"));
        assert!(rendered.contains("child"));
        assert!(rendered.contains("\\u{1b}"));
        let generation = surface.model.approval_receipt.lock().unwrap().unwrap();
        sender.send(TerminalInput::ApprovalKey {
            key: KeyEvent::new(KeyCode::Char('f'), KeyModifiers::NONE), generation,
        }).unwrap();
        sender.send(TerminalInput::ApprovalKey {
            key: KeyEvent::new(KeyCode::Char('a'), KeyModifiers::NONE), generation,
        }).unwrap();
        sender.send(TerminalInput::ApprovalPaste { text: "use read_file".into(), generation: generation + 1 }).unwrap();
        sender.send(TerminalInput::ApprovalKey {
            key: KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), generation: generation + 1,
        }).unwrap();
        let event = surface.next_input().await.unwrap().unwrap();
        assert_eq!(event, InputEvent::ShellApproval {
            request_id: request.request_id.clone(), allow: false, advice: Some("use read_file".into()),
        });
        let InputEvent::ShellApproval { request_id, allow, advice } = event else { unreachable!() };
        owner.respond(&request_id, allow, advice).unwrap();
        assert_eq!(decision.await, ShellApprovalDecision::Deny(Some("use read_file".into())));
        assert_eq!(surface.model.input, "draft");
        assert_eq!(surface.model.focused_session_id.as_deref(), Some("focused"));
        surface.set_shell_approval(None).await.unwrap();
        sender.send(TerminalInput::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE))).unwrap();
        assert_eq!(surface.next_input().await.unwrap(), Some(InputEvent::SubmittedLine {
            line: "draftx".into(), preview_generation: None,
        }));
    }

    #[tokio::test]
    async fn approval_requires_reviewing_narrow_long_details_before_allow() {
        use rcode_protocol::{ShellApprovalBroker, ShellApprovalDecision, ShellOperation, ShellOperationKind};
        let broker = ShellApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let operation = ShellOperation {
            kind: ShellOperationKind::External,
            target: "echo".into(),
            args: vec![format!("--payload={} ARG-END-MARKER", "x".repeat(120))],
            cwd: "/tmp".into(),
        };
        let decision = broker.request(
            SessionId::new("background"), AgentId::new("child"), TurnId::new("turn"),
            "call".into(), &operation,
        );
        let request = owner.snapshot().remove(0);
        let terminal = Terminal::new(TestBackend::new(30, 8)).unwrap();
        let (_sender, keys) = mpsc::unbounded_channel();
        let mut model = TuiModel::new(&CliConfig::default());
        model.input = "draft".into();
        model.cursor = 5;
        model.focused_session_id = Some("focused".into());
        let mut surface = TuiSurface {
            terminal, model, keys,
            stop: Arc::new(AtomicBool::new(false)),
            input_preview_generation: Arc::new(Mutex::new(None)),
            mouse_capture_enabled: false,
            _guard: None,
        };
        surface.set_shell_approval(Some(&request)).await.unwrap();
        let approval = surface.model.approval.as_ref().unwrap();
        assert!(approval.max_scroll > 0);
        assert!(!approval.reviewed, "narrow wrapped details are not initially reviewed");
        assert!(!surface_rows(&surface).join("\n").contains("ARG-END-MARKER"));
        assert_eq!(
            surface.handle_approval_key(KeyEvent::new(KeyCode::Char('a'), KeyModifiers::NONE)).unwrap(),
            None,
            "Allow must stay unavailable before the full operation is reviewed"
        );
        assert_eq!(owner.snapshot().len(), 1);
        assert_eq!(
            surface.handle_approval_key(KeyEvent::new(KeyCode::End, KeyModifiers::NONE)).unwrap(),
            None
        );
        assert!(surface.model.approval.as_ref().unwrap().reviewed);
        assert!(surface_rows(&surface).join("\n").contains("ARG-END-MARKER"));
        let event = surface
            .handle_approval_key(KeyEvent::new(KeyCode::Char('a'), KeyModifiers::NONE))
            .unwrap()
            .unwrap();
        assert_eq!(event, InputEvent::ShellApproval {
            request_id: request.request_id.clone(), allow: true, advice: None,
        });
        let InputEvent::ShellApproval { request_id, allow, advice } = event else { unreachable!() };
        owner.respond(&request_id, allow, advice).unwrap();
        assert_eq!(decision.await, ShellApprovalDecision::Allow);
        assert_eq!(surface.model.input, "draft");
        assert_eq!(surface.model.cursor, 5);
        assert_eq!(surface.model.focused_session_id.as_deref(), Some("focused"));
    }

    #[tokio::test]
    async fn approval_ctrl_c_denies_only_displayed_request_and_preserves_draft() {
        use rcode_protocol::{ShellApprovalBroker, ShellApprovalDecision, ShellOperation, ShellOperationKind};
        let broker = ShellApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let operation = ShellOperation {
            kind: ShellOperationKind::External,
            target: "echo".into(),
            args: vec!["hello".into()],
            cwd: "/tmp".into(),
        };
        let first = broker.request(
            SessionId::new("background"), AgentId::new("child"), TurnId::new("turn-1"),
            "call-1".into(), &operation,
        );
        let second = broker.request(
            SessionId::new("other"), AgentId::new("child"), TurnId::new("turn-2"),
            "call-2".into(), &operation,
        );
        let mut pending = owner.snapshot();
        let request = pending.remove(0);
        let unrelated = pending.remove(0);
        let terminal = Terminal::new(TestBackend::new(80, 20)).unwrap();
        let (_sender, keys) = mpsc::unbounded_channel();
        let mut model = TuiModel::new(&CliConfig::default());
        model.input = "draft".into();
        model.cursor = 5;
        model.focused_session_id = Some("focused".into());
        let mut surface = TuiSurface {
            terminal, model, keys,
            stop: Arc::new(AtomicBool::new(false)),
            input_preview_generation: Arc::new(Mutex::new(None)),
            mouse_capture_enabled: false,
            _guard: None,
        };
        surface.set_shell_approval(Some(&request)).await.unwrap();
        let event = surface
            .handle_approval_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL))
            .unwrap()
            .unwrap();
        assert_eq!(event, InputEvent::ShellApproval {
            request_id: request.request_id.clone(), allow: false, advice: None,
        });
        let InputEvent::ShellApproval { request_id, allow, advice } = event else { unreachable!() };
        owner.respond(&request_id, allow, advice).unwrap();
        assert_eq!(first.await, ShellApprovalDecision::Deny(None));
        assert_eq!(owner.snapshot(), vec![unrelated.clone()]);
        assert_eq!(surface.model.input, "draft");
        assert_eq!(surface.model.cursor, 5);
        assert_eq!(surface.model.focused_session_id.as_deref(), Some("focused"));
        owner.close();
        assert_eq!(second.await, ShellApprovalDecision::Deny(None));
    }

}
