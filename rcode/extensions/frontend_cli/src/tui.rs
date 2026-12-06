//! Opt-in full-screen TUI renderer and input surface (`CLI-ACC-04`).
//!
//! Compiled only with `feature = "tui"`; the default build links zero TUI crates
//! (`CLI-EXC-03`). Terminal restoration is RAII-guarded so raw mode is never left active
//! (`CLI-EXC-04`).

use crate::commands::LOCAL_COMMAND_SPECS;
use crate::config::{
    parse_tui_color, CliConfig, TuiColor, TuiKeybindings, DEFAULT_PROMPT,
};
use crate::keys::{KeyAction, ParsedKeybindings};
use crate::surface::{InputEvent, OutputKind, Surface, UiView};
use async_trait::async_trait;
use crossterm::event::{
    DisableMouseCapture, EnableMouseCapture, Event, KeyboardEnhancementFlags, KeyCode, KeyEvent,
    KeyEventKind, KeyModifiers, MouseEvent, MouseEventKind, PopKeyboardEnhancementFlags,
    PushKeyboardEnhancementFlags,
};
use crossterm::terminal::{EnterAlternateScreen, LeaveAlternateScreen};
use crossterm::{cursor::Hide, execute};
use ratatui::backend::{Backend, CrosstermBackend};
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Paragraph};
use ratatui::{Frame, Terminal};
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{
    CompletionSession, LlmThinkingChunkEvent, SessionId, ThinkingDisplay, TurnId,
    THINKING_DISPLAY_KEY,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::IsTerminal;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::mpsc;

const MAX_TRANSCRIPT_LINES: usize = 2_000;
const SCROLL_STEP: u16 = 3;
const MAX_INPUT_LINES: usize = 6;

fn char_display_width(ch: char) -> usize {
    let mut utf8 = [0; 4];
    let text = ch.encode_utf8(&mut utf8);
    Span::raw(&*text).width()
}

fn str_display_width(text: &str) -> usize {
    Span::raw(text).width()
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

fn apply_format_tag(tag: &str, style: &mut Style) -> bool {
    match tag {
        "bold" => *style = style.add_modifier(Modifier::BOLD),
        "italic" => *style = style.add_modifier(Modifier::ITALIC),
        "dim" => *style = style.add_modifier(Modifier::DIM),
        "underline" => *style = style.add_modifier(Modifier::UNDERLINED),
        "rust" => *style = style.fg(ratatui_color(TuiColor::Rust)),
        "reset" => *style = Style::default(),
        _ => {
            if let Some(hex) = tag.strip_prefix("bg:").filter(|hex| hex.starts_with('#')) {
                if let Some(color) = parse_tui_color(hex) {
                    *style = style.bg(ratatui_color(color));
                    return true;
                }
            }
            if tag.starts_with('#') {
                if let Some(color) = parse_tui_color(tag) {
                    *style = style.fg(ratatui_color(color));
                    return true;
                }
            }
            return false;
        }
    }
    true
}

fn parse_styled_text(
    template: &str,
    substitutions: Option<&BTreeMap<String, String>>,
    initial_style: Style,
) -> StyledText {
    let mut rendered = StyledText::default();
    let mut style = initial_style;
    let mut cursor = 0;
    while cursor < template.len() {
        let remaining = &template[cursor..];
        if remaining.starts_with("{{") {
            rendered.push("{", style);
            cursor += 2;
            continue;
        }
        if remaining.starts_with("}}") {
            rendered.push("}", style);
            cursor += 2;
            continue;
        }
        if remaining.starts_with('{') {
            if let Some(close) = remaining[1..].find('}') {
                let end = cursor + 1 + close;
                let tag = &template[cursor + 1..end];
                if apply_format_tag(tag, &mut style) {
                    cursor = end + 1;
                    continue;
                }
                if let Some(items) = substitutions {
                    if let Some(value) = items.get(tag) {
                        rendered.push(value, style);
                    }
                } else {
                    rendered.push(&template[cursor..=end], style);
                }
                cursor = end + 1;
                continue;
            }
        }

        let next_special = remaining.find(|ch| ch == '{' || ch == '}');
        let text_end = next_special.unwrap_or(remaining.len());
        if text_end > 0 {
            rendered.push(&remaining[..text_end], style);
            cursor += text_end;
        } else {
            rendered.push(&remaining[..1], style);
            cursor += 1;
        }
    }
    rendered.width = str_display_width(&rendered.text);
    rendered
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

fn thinking_hint_line() -> Line<'static> {
    Line::from(Span::styled(
        "thinking",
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
    Code,
    Notice,
    Error,
    Thinking,
}

struct TuiLine {
    text: String,
    kind: LineKind,
    prompt: Option<Arc<StyledText>>,
    /// Turn whose retained thinking produced this line (`CLI-API-07`).
    turn: Option<Arc<TurnId>>,
}

impl TuiLine {
    fn to_line<'a>(&self, text: &'a str, highlight: bool) -> Line<'a> {
        let style = match self.kind {
            LineKind::Code if highlight => Style::default().fg(Color::Cyan),
            LineKind::Notice => Style::default().fg(Color::Yellow),
            LineKind::Error => Style::default().fg(Color::Red),
            LineKind::Thinking => Style::default().fg(Color::DarkGray),
            LineKind::Text | LineKind::Code => Style::default(),
        };
        let Some(prompt) = self.prompt.as_ref() else {
            return Line::from(Span::styled(text, style));
        };
        if text.is_empty() {
            return Line::from(Span::styled(text, style));
        }
        // `text` is one of `wrap_str_words`'s slices of `self.text`, so this is its byte offset.
        let text_start = text.as_ptr() as usize - self.text.as_ptr() as usize;
        let text_end = text_start + text.len();
        let styled_end = prompt.text.len().min(text_end);
        if text_start >= styled_end {
            return Line::from(Span::styled(text, style));
        }
        let mut spans = Vec::with_capacity(prompt.spans.len() + 1);
        for span in &prompt.spans {
            if span.start >= styled_end {
                break;
            }
            let start = span.start.max(text_start);
            let end = span.end.min(styled_end);
            if start < end {
                spans.push(Span::styled(
                    &text[start - text_start..end - text_start],
                    span.style,
                ));
            }
        }
        if styled_end < text_end {
            spans.push(Span::styled(
                &text[styled_end - text_start..],
                style,
            ));
        }
        Line::from(spans)
    }
}

/// Continuation state of a session's retained thinking transcript (`CLI-API-07`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum ThinkingState {
    /// Other output or a block boundary ended the previous thinking run, so a
    /// chunk-leading newline marks a run boundary instead of a blank line.
    #[default]
    Interrupted,
    /// The last thinking chunk ended with a newline; a leading newline in the next
    /// chunk is a genuine blank line.
    Closed,
    /// The last thinking chunk left an unterminated line that a continuation appends to.
    Open,
}

#[derive(Default)]
struct SessionTranscript {
    lines: Vec<TuiLine>,
    stream_open: bool,
    thinking: ThinkingState,
    in_code_block: bool,
    scroll: u16,
    history_seeded: bool,
}

fn push_transcript_line(
    lines: &mut Vec<TuiLine>,
    in_code_block: &mut bool,
    kind: OutputKind,
    text: &str,
) {
    let kind = match kind {
        OutputKind::Notice => LineKind::Notice,
        OutputKind::Error => LineKind::Error,
        OutputKind::Content if text.trim_start().starts_with("```") => {
            *in_code_block = !*in_code_block;
            LineKind::Code
        }
        OutputKind::Content if *in_code_block => LineKind::Code,
        OutputKind::Content => LineKind::Text,
    };
    lines.push(TuiLine {
        text: text.to_string(),
        kind,
        prompt: None,
        turn: None,
    });
}

/// Appends retained provider thinking without disturbing answer stream or code-fence state
/// (`CLI-API-07`). Chunk partition must not change the expanded logical lines.
fn push_thinking_transcript(
    lines: &mut Vec<TuiLine>,
    thinking: &mut ThinkingState,
    turn_id: &TurnId,
    content: &str,
) {
    if content.is_empty() {
        return;
    }
    let turn = Arc::new(turn_id.clone());
    let mut segments = content.split('\n').peekable();
    let mut first = true;
    let mut append_to_open = *thinking == ThinkingState::Open
        && lines.last().is_some_and(|line| {
            line.kind == LineKind::Thinking && line.turn.as_deref() == Some(turn_id)
        });
    while let Some(segment) = segments.next() {
        if segment.is_empty() && segments.peek().is_none() {
            break;
        }
        if first {
            if segment.is_empty() {
                match *thinking {
                    ThinkingState::Interrupted => {
                        // The run boundary newline is not a blank thinking line.
                        first = false;
                        continue;
                    }
                    ThinkingState::Open => {
                        // This newline closes the open line without adding a blank row.
                        append_to_open = false;
                        first = false;
                        continue;
                    }
                    ThinkingState::Closed => {
                        // The previous chunk's terminal newline ended a line, so this
                        // leading newline is a genuine blank line.
                    }
                }
            } else if append_to_open {
                if let Some(last) = lines.last_mut() {
                    last.text.push_str(segment);
                    append_to_open = false;
                    first = false;
                    continue;
                }
            }
        }
        lines.push(TuiLine {
            text: segment.to_string(),
            kind: LineKind::Thinking,
            prompt: None,
            turn: Some(Arc::clone(&turn)),
        });
        append_to_open = false;
        first = false;
    }
    *thinking = if content.ends_with('\n') {
        ThinkingState::Closed
    } else {
        ThinkingState::Open
    };
    trim_transcript_lines(lines);
}

fn trim_transcript_lines(lines: &mut Vec<TuiLine>) {
    if lines.len() > MAX_TRANSCRIPT_LINES {
        let excess = lines.len() - MAX_TRANSCRIPT_LINES;
        lines.drain(0..excess);
    }
}

fn finish_transcript_block(lines: &mut Vec<TuiLine>) {
    if lines.is_empty() {
        return;
    }
    while lines.last().is_some_and(|line| line.text.is_empty()) {
        lines.pop();
    }
    lines.push(TuiLine {
        text: String::new(),
        kind: LineKind::Text,
        prompt: None,
        turn: None,
    });
    trim_transcript_lines(lines);
}

fn push_transcript(
    lines: &mut Vec<TuiLine>,
    stream_open: &mut bool,
    thinking: &mut ThinkingState,
    in_code_block: &mut bool,
    scroll: &mut u16,
    kind: OutputKind,
    content: &str,
    stream_chunk: bool,
) {
    if content.is_empty() {
        return;
    }
    *thinking = ThinkingState::Interrupted;
    if !stream_chunk {
        *stream_open = false;
    }
    let mut segments = content.split('\n').peekable();
    let mut first = true;
    while let Some(segment) = segments.next() {
        if segment.is_empty() && segments.peek().is_none() {
            break;
        }
        if stream_chunk && first && *stream_open {
            // The open answer line can sit before retained thinking rows, so find the
            // last non-thinking line instead of assuming it is the tail.
            if let Some(open) = lines
                .iter_mut()
                .rev()
                .find(|line| line.kind != LineKind::Thinking)
            {
                open.text.push_str(segment);
            } else {
                push_transcript_line(lines, in_code_block, kind, segment);
            }
        } else {
            push_transcript_line(lines, in_code_block, kind, segment);
        }
        first = false;
    }
    if stream_chunk {
        *stream_open = !content.ends_with('\n');
    }
    *scroll = 0;
    trim_transcript_lines(lines);
}

fn seed_transcript_history(
    lines: &mut Vec<TuiLine>,
    stream_open: &mut bool,
    thinking: &mut ThinkingState,
    in_code_block: &mut bool,
    scroll: &mut u16,
    history_seeded: &mut bool,
    prompt: &Arc<StyledText>,
    messages: &[rcode_protocol::DialogMessage],
) {
    if *history_seeded {
        return;
    }
    *history_seeded = true;
    if lines.is_empty() {
        let continuation_prefix = " ".repeat(prompt.display_width());
        for message in messages {
            match message.role {
                rcode_protocol::Role::User => {
                    finish_transcript_block(lines);
                    for (index, text) in message.content.split('\n').enumerate() {
                        let prefix = if index == 0 {
                            prompt.text.as_str()
                        } else {
                            continuation_prefix.as_str()
                        };
                        lines.push(TuiLine {
                            text: format!("{prefix}{text}"),
                            kind: LineKind::Text,
                            prompt: (index == 0).then(|| Arc::clone(prompt)),
                            turn: None,
                        });
                    }
                    finish_transcript_block(lines);
                }
                rcode_protocol::Role::Assistant => {
                    if let Some(display) = message
                        .extra
                        .get(THINKING_DISPLAY_KEY)
                        .and_then(|value| {
                            serde_json::from_value::<ThinkingDisplay>(value.clone()).ok()
                        })
                        .filter(|display| !display.text.is_empty())
                    {
                        // Each stored response is its own completed thinking run, even
                        // when the next assistant message follows without answer text.
                        *thinking = ThinkingState::Interrupted;
                        push_thinking_transcript(
                            lines,
                            thinking,
                            &display.turn_id,
                            &display.text,
                        );
                    }
                    push_transcript(
                        lines,
                        stream_open,
                        thinking,
                        in_code_block,
                        scroll,
                        OutputKind::Content,
                        &message.content,
                        false,
                    );
                    for call in &message.tool_calls {
                        let notice = format!("[tool call] {}", call.name);
                        push_transcript(
                            lines,
                            stream_open,
                            thinking,
                            in_code_block,
                            scroll,
                            OutputKind::Notice,
                            &notice,
                            false,
                        );
                        finish_transcript_block(lines);
                    }
                }
                rcode_protocol::Role::Tool if !message.content.is_empty() => {
                    let notice = format!("[tool] {}", message.content);
                    push_transcript(
                        lines,
                        stream_open,
                        thinking,
                        in_code_block,
                        scroll,
                        OutputKind::Notice,
                        &notice,
                        false,
                    );
                    finish_transcript_block(lines);
                }
                rcode_protocol::Role::System if !message.content.is_empty() => {
                    let notice = format!("[system] {}", message.content);
                    push_transcript(
                        lines,
                        stream_open,
                        thinking,
                        in_code_block,
                        scroll,
                        OutputKind::Notice,
                        &notice,
                        false,
                    );
                    finish_transcript_block(lines);
                }
                rcode_protocol::Role::Tool | rcode_protocol::Role::System => {}
            }
        }
        finish_transcript_block(lines);
    }
    *scroll = 0;
    trim_transcript_lines(lines);
}

struct VisualInputRow<'a> {
    text: &'a str,
    char_start: usize,
    char_end: usize,
    indent_width: usize,
    display_width: usize,
}

type SessionTab = CompletionSession;
type CompletionCandidate = rcode_protocol::CompletionCandidate;

struct CompletionPopup {
    candidates: Vec<CompletionCandidate>,
    hint: String,
    replace_range: Option<(usize, usize)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ModelKeyOutcome {
    Consumed,
    Input(InputEvent),
    Ignored,
}

enum TerminalInput {
    Key(KeyEvent),
    MouseScroll(bool),
    Resize { _width: u16, _height: u16 },
}

fn completion_specs(shared: &[rcode_protocol::CommandSpec]) -> Vec<rcode_protocol::CommandSpec> {
    let mut specs = Vec::with_capacity(LOCAL_COMMAND_SPECS.len() + shared.len());
    specs.extend(LOCAL_COMMAND_SPECS.iter().map(|spec| rcode_protocol::CommandSpec {
        name: spec.name.to_string(),
        aliases: spec.aliases.iter().map(|alias| (*alias).to_string()).collect(),
        usage: spec.usage.to_string(),
        summary: spec.summary.to_string(),
        takes_argument: spec.takes_argument,
        arg_kind: spec.arg_kind,
    }));
    specs.extend_from_slice(shared);
    specs
}

struct TuiModel {
    lines: Vec<TuiLine>,
    stream_open: bool,
    thinking: ThinkingState,
    in_code_block: bool,
    show_thinking: bool,
    input: String,
    cursor: usize,
    scroll: u16,
    current_history_seeded: bool,
    focused_session_id: Option<String>,
    global_transcript: SessionTranscript,
    session_transcripts: HashMap<String, SessionTranscript>,
    viewport_height: usize,
    viewport_width: usize,
    prompt: String,
    prompt_text: Arc<StyledText>,
    prompt_explicit: bool,
    highlight: bool,
    bindings: ParsedKeybindings,
    bindings_source: Option<TuiKeybindings>,
    sessions: Vec<SessionTab>,
    completion_specs: Vec<rcode_protocol::CommandSpec>,
    history: Vec<String>,
    history_index: Option<usize>,
    history_draft: Option<String>,
    history_file: Option<PathBuf>,
    status_bar: Vec<String>,
    status_items: BTreeMap<String, String>,
    rendered_status: Vec<StyledText>,
    divider_color: Color,
    input_blocked: bool,
    mouse_scroll_enabled: bool,
    selected_index: usize,
    popup_dismissed: bool,
}

impl TuiModel {
    fn new(config: &CliConfig) -> Self {
        let mut model = Self {
            lines: Vec::new(),
            stream_open: false,
            thinking: ThinkingState::default(),
            in_code_block: false,
            show_thinking: config.show_thinking,
            input: String::new(),
            cursor: 0,
            scroll: 0,
            current_history_seeded: false,
            focused_session_id: None,
            global_transcript: SessionTranscript::default(),
            session_transcripts: HashMap::new(),
            viewport_height: 0,
            viewport_width: 0,
            prompt: String::new(),
            prompt_text: Arc::default(),
            prompt_explicit: false,
            highlight: false,
            bindings: ParsedKeybindings::default(),
            bindings_source: None,
            sessions: Vec::new(),
            completion_specs: completion_specs(&[]),
            history: Vec::new(),
            history_index: None,
            history_draft: None,
            history_file: config.history_file.clone(),
            status_bar: Vec::new(),
            status_items: BTreeMap::new(),
            rendered_status: Vec::new(),
            divider_color: validated_divider_color(config),
            input_blocked: false,
            mouse_scroll_enabled: config.enable_mouse_scroll,
            selected_index: 0,
            popup_dismissed: false,
        };
        model.set_config(config, false);
        model.refresh_status_bar();
        model
    }

    fn set_config(&mut self, config: &CliConfig, prompt_explicit: bool) -> bool {
        self.set_prompt(&config.prompt, prompt_explicit);
        self.highlight = config.enable_syntax_highlighting;
        self.mouse_scroll_enabled = config.enable_mouse_scroll;
        let status_bar_changed = self.status_bar != config.status_bar;
        if status_bar_changed {
            self.status_bar.clone_from(&config.status_bar);
        }
        self.divider_color = validated_divider_color(config);
        if self.bindings_source.as_ref() != Some(&config.keybindings) {
            self.bindings_source = Some(config.keybindings.clone());
            self.bindings = ParsedKeybindings::parse(&config.keybindings).unwrap_or_default();
        }
        status_bar_changed
    }

    fn refresh_status_bar(&mut self) {
        let base_style = Style::default().fg(Color::DarkGray);
        self.rendered_status.clear();
        for template in &self.status_bar {
            let item = parse_styled_text(template, Some(&self.status_items), base_style);
            if !item.text.is_empty() {
                self.rendered_status.push(item);
            }
        }
    }

    fn set_prompt(&mut self, prompt: &str, prompt_explicit: bool) {
        if self.prompt != prompt || self.prompt_explicit != prompt_explicit {
            self.prompt.clear();
            self.prompt.push_str(prompt);
            self.prompt_explicit = prompt_explicit;
            self.prompt_text = Arc::new(parse_prompt(prompt, prompt_explicit));
        }
    }

    fn apply_view(&mut self, view: &UiView<'_>) {
        let history_file_changed = self.history_file != view.config.history_file;
        let history_replaced = self.history.as_slice() != view.history
            && !view.history.starts_with(self.history.as_slice());
        if self.history.as_slice() != view.history {
            self.history.clear();
            self.history.extend(view.history.iter().cloned());
        }
        self.history_file.clone_from(&view.config.history_file);
        if history_file_changed
            || history_replaced
            || self.history.is_empty()
            || self
                .history_index
                .is_some_and(|index| index >= self.history.len())
        {
            self.reset_history_navigation();
        }
        let local_spec_count = LOCAL_COMMAND_SPECS.len();
        let specs_match = self.completion_specs.len()
            == local_spec_count + view.command_specs.len()
            && self.completion_specs.get(local_spec_count..) == Some(view.command_specs);
        if !specs_match {
            self.completion_specs = completion_specs(view.command_specs);
        }
        self.sessions.clear();
        for meta in view.sessions {
            let focused = view.focused == Some(&meta.session_id);
            let busy = view.busy.contains(&meta.session_id)
                || view.active_turns.contains_key(&meta.session_id);
            self.sessions.push(CompletionSession {
                id: meta.session_id.clone(),
                title: meta.title.clone(),
                focused,
                busy,
            });
        }
        let status_items_changed = self.status_items != *view.status_items;
        if status_items_changed {
            self.status_items.clone_from(view.status_items);
        }
        self.input_blocked = view.focused.map_or(false, |session_id| {
            view.active_turns.contains_key(session_id) || view.busy.contains(session_id)
        });
        self.show_thinking = view.show_thinking;
        let status_bar_changed = self.set_config(view.config, view.prompt_explicit);
        if status_items_changed || status_bar_changed {
            self.refresh_status_bar();
        }
        if self.focused_session_id.as_deref()
            != view.focused.map(|session_id| session_id.0.as_str())
        {
            self.focus_session(view.focused);
        }
    }

    fn push(&mut self, kind: OutputKind, content: &str, stream_chunk: bool) {
        push_transcript(
            &mut self.lines,
            &mut self.stream_open,
            &mut self.thinking,
            &mut self.in_code_block,
            &mut self.scroll,
            kind,
            content,
            stream_chunk,
        );
        if kind == OutputKind::Notice && !stream_chunk && !content.is_empty() {
            finish_transcript_block(&mut self.lines);
            self.scroll = 0;
        }
    }

    fn push_echo(&mut self, text: String, prompt: Option<Arc<StyledText>>) {
        self.thinking = ThinkingState::Interrupted;
        self.lines.push(TuiLine {
            text,
            kind: LineKind::Text,
            prompt,
            turn: None,
        });
        self.scroll = 0;
        self.trim_transcript();
    }

    fn trim_transcript(&mut self) {
        trim_transcript_lines(&mut self.lines);
    }

    fn finish_stream(&mut self) {
        self.stream_open = false;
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
            let transcript = self
                .session_transcripts
                .entry(session_id.0.clone())
                .or_default();
            push_transcript(
                &mut transcript.lines,
                &mut transcript.stream_open,
                &mut transcript.thinking,
                &mut transcript.in_code_block,
                &mut transcript.scroll,
                kind,
                content,
                stream_chunk,
            );
            if kind == OutputKind::Notice && !stream_chunk && !content.is_empty() {
                finish_transcript_block(&mut transcript.lines);
                transcript.scroll = 0;
            }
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
                &mut self.thinking,
                turn_id,
                content,
            );
            self.scroll = 0;
        } else {
            let transcript = self
                .session_transcripts
                .entry(session_id.0.clone())
                .or_default();
            push_thinking_transcript(
                &mut transcript.lines,
                &mut transcript.thinking,
                turn_id,
                content,
            );
            transcript.scroll = 0;
        }
    }

    fn finish_stream_for_session(&mut self, session_id: Option<&SessionId>) {
        if session_id.is_none()
            || session_id.map(|id| id.0.as_str()) == self.focused_session_id.as_deref()
        {
            self.finish_stream();
        } else if let Some(session_id) = session_id {
            if let Some(transcript) = self.session_transcripts.get_mut(&session_id.0) {
                transcript.stream_open = false;
            }
        }
    }

    fn finish_session_block(&mut self, session_id: Option<&SessionId>) {
        if session_id.is_none()
            || session_id.map(|id| id.0.as_str()) == self.focused_session_id.as_deref()
        {
            self.finish_stream();
            self.thinking = ThinkingState::Interrupted;
            finish_transcript_block(&mut self.lines);
            self.scroll = 0;
        } else if let Some(session_id) = session_id {
            if let Some(transcript) = self.session_transcripts.get_mut(&session_id.0) {
                transcript.stream_open = false;
                transcript.thinking = ThinkingState::Interrupted;
                finish_transcript_block(&mut transcript.lines);
                transcript.scroll = 0;
            }
        }
    }

    fn focus_session(&mut self, session_id: Option<&SessionId>) {
        if session_id.map(|id| id.0.as_str()) == self.focused_session_id.as_deref() {
            return;
        }

        let current = SessionTranscript {
            lines: std::mem::take(&mut self.lines),
            stream_open: self.stream_open,
            thinking: self.thinking,
            in_code_block: self.in_code_block,
            scroll: self.scroll,
            history_seeded: self.current_history_seeded,
        };
        if let Some(focused_session_id) = self.focused_session_id.take() {
            self.session_transcripts.insert(focused_session_id, current);
        } else {
            self.global_transcript = current;
        }

        let transcript = match session_id {
            Some(session_id) => self
                .session_transcripts
                .remove(&session_id.0)
                .unwrap_or_default(),
            None => std::mem::take(&mut self.global_transcript),
        };
        self.lines = transcript.lines;
        self.stream_open = transcript.stream_open;
        self.thinking = transcript.thinking;
        self.in_code_block = transcript.in_code_block;
        self.scroll = transcript.scroll;
        self.current_history_seeded = transcript.history_seeded;
        self.focused_session_id = session_id.map(|session_id| session_id.0.clone());
    }

    fn seed_session_history(
        &mut self,
        session_id: &SessionId,
        messages: &[rcode_protocol::DialogMessage],
    ) {
        let prompt = Arc::clone(&self.prompt_text);
        if self.focused_session_id.as_deref() == Some(session_id.0.as_str()) {
            seed_transcript_history(
                &mut self.lines,
                &mut self.stream_open,
                &mut self.thinking,
                &mut self.in_code_block,
                &mut self.scroll,
                &mut self.current_history_seeded,
                &prompt,
                messages,
            );
        } else {
            let transcript = self
                .session_transcripts
                .entry(session_id.0.clone())
                .or_default();
            seed_transcript_history(
                &mut transcript.lines,
                &mut transcript.stream_open,
                &mut transcript.thinking,
                &mut transcript.in_code_block,
                &mut transcript.scroll,
                &mut transcript.history_seeded,
                &prompt,
                messages,
            );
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
                self.input.clone_from(&self.history[index]);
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
                self.input.clone_from(&self.history[index]);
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
            self.input.clone_from(&self.history[index]);
            self.cursor = self.input.chars().count();
            true
        } else {
            self.history_index = None;
            self.input = self.history_draft.take().unwrap_or_default();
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
            self.input = self.history_draft.take().unwrap_or_default();
            self.cursor = self.input.chars().count();
        } else {
            self.history_draft = None;
        }
        self.history_index = None;
    }

    fn input_edited(&mut self) {
        self.clear_history_navigation();
        self.popup_dismissed = false;
        self.selected_index = 0;
    }

    fn handle_mouse_scroll(&mut self, scroll_up: bool) -> bool {
        if !self.mouse_scroll_enabled {
            return false;
        }
        if scroll_up {
            self.scroll_up();
        } else {
            self.scroll_down();
        }
        true
    }

    fn completion_popup(&self) -> Option<CompletionPopup> {
        if let Some(index) = self.history_index {
            return Some(CompletionPopup {
                candidates: Vec::new(),
                hint: self.history_hint(index),
                replace_range: None,
            });
        }

        let result = rcode_protocol::complete_input(
            &self.input,
            self.byte_index(self.cursor),
            &self.completion_specs,
            &self.sessions,
        )?;
        let hint = if result.hint == "Command completion" {
            self.completion_navigation_hint()
        } else {
            result.hint
        };
        Some(CompletionPopup {
            candidates: result.candidates,
            hint,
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
        if popup.candidates.is_empty() {
            return false;
        }
        let index = self.selected_index.min(popup.candidates.len() - 1);
        let candidate = &popup.candidates[index];
        let insert_text = candidate.insert_text.as_str();
        let trailing_space = candidate.trailing_space;
        self.input.replace_range(start..end, insert_text);
        let insert_end = start + insert_text.len();
        let followed_by_whitespace = self
            .input
            .get(insert_end..)
            .and_then(|suffix| suffix.chars().next())
            .is_some_and(char::is_whitespace);
        if trailing_space && !followed_by_whitespace {
            self.input.insert_str(insert_end, " ");
        }
        self.cursor = self.input.chars().count();
        self.clear_history_navigation();
        self.popup_dismissed = false;
        self.selected_index = 0;
        true
    }

    fn handle_key(&mut self, key: &KeyEvent) -> ModelKeyOutcome {
        // CLI-API-02: configured actions take precedence over built-in key handling.
        let matched = self.bindings.matching_actions(key);
        let mut tier_start = 0;
        while tier_start < matched.len() {
            let priority = matched[tier_start].priority();
            let mut tier_end = tier_start;
            let mut succeeded = false;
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
                        self.scroll_up();
                        (true, None)
                    }
                    KeyAction::ScrollDown => {
                        self.scroll_down();
                        (true, None)
                    }
                    KeyAction::Newline => {
                        self.insert_char('\n');
                        (true, None)
                    }
                    KeyAction::Submit => {
                        if self.input_blocked && !self.input.trim_start().starts_with('/') {
                            (true, None)
                        } else {
                            let line = self.take_input();
                            self.echo_submitted(&line);
                            (true, Some(InputEvent::Line(line)))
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
                return input_event.map_or(ModelKeyOutcome::Consumed, ModelKeyOutcome::Input);
            }
            tier_start = tier_end;
        }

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

    fn scroll_up(&mut self) {
        let width = self.viewport_width.max(1);
        let total = self.transcript_visual_lines(width).len();
        let max = total
            .saturating_sub(self.viewport_height)
            .min(u16::MAX as usize) as u16;
        self.scroll = self.scroll.saturating_add(SCROLL_STEP).min(max);
    }

    fn scroll_down(&mut self) {
        self.scroll = self.scroll.saturating_sub(SCROLL_STEP);
    }

    fn take_input(&mut self) -> String {
        self.cursor = 0;
        self.clear_history_navigation();
        self.popup_dismissed = false;
        self.selected_index = 0;
        std::mem::take(&mut self.input)
    }

    fn echo_submitted(&mut self, line: &str) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return;
        }
        let prompt = Arc::clone(&self.prompt_text);
        let continuation_prefix = if trimmed.contains('\n') {
            " ".repeat(prompt.display_width())
        } else {
            String::new()
        };
        for (index, submitted_line) in trimmed.split('\n').enumerate() {
            let text = if index == 0 {
                format!("{}{submitted_line}", prompt.text)
            } else {
                format!("{continuation_prefix}{submitted_line}")
            };
            self.push_echo(text, (index == 0).then(|| Arc::clone(&prompt)));
        }
        finish_transcript_block(&mut self.lines);
    }

    fn insert_char(&mut self, character: char) {
        let byte = self.byte_index(self.cursor);
        self.input.insert(byte, character);
        self.cursor += 1;
        self.input_edited();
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
        let area = frame.area();
        self.viewport_width = usize::from(area.width);
        if area.width == 0 || area.height == 0 {
            return;
        }

        let desired_input_height = self
            .layout_input(usize::from(area.width))
            .len()
            .clamp(1, MAX_INPUT_LINES) as u16;
        // CLI-API-06: retain the prompt while giving compact terminals a safe layout.
        let (header_height, body_height, divider_height, status_height, input_height) =
            if area.height >= 5 {
                let input_height = desired_input_height
                    .min(area.height.saturating_sub(4))
                    .max(1);
                let body_height = area.height.saturating_sub(3).saturating_sub(input_height);
                (1, body_height, 1, 1, input_height)
            } else {
                match area.height {
                    4 => (1, 2, 0, 0, 1),
                    3 => (1, 1, 0, 0, 1),
                    2 => (1, 0, 0, 0, 1),
                    _ => (0, 0, 0, 0, 1),
                }
            };
        let chunks = Layout::vertical([
            Constraint::Length(header_height),
            Constraint::Length(body_height),
            Constraint::Length(divider_height),
            Constraint::Length(status_height),
            Constraint::Length(input_height),
        ])
        .split(area);
        let header_area = chunks[0];
        let body_area = chunks[1];
        let divider_area = chunks[2];
        let status_area = chunks[3];
        let input_area = chunks[4];
        self.render_header(frame, header_area);
        self.render_transcript(frame, body_area);
        self.render_divider(frame, divider_area);
        self.render_status(frame, status_area);
        self.render_input(frame, input_area);
        self.render_popup(frame, area, input_area);
    }

    fn render_header(&self, frame: &mut Frame, area: ratatui::layout::Rect) {
        let mut spans: Vec<Span<'static>> = Vec::with_capacity(self.sessions.len() * 2 + 1);
        if self.sessions.is_empty() {
            spans.push(Span::styled(
                "rcode",
                Style::default().add_modifier(Modifier::BOLD),
            ));
        } else {
            for (index, session) in self.sessions.iter().enumerate() {
                if index > 0 {
                    spans.push(Span::raw(" | "));
                }
                let mut label = String::new();
                if session.focused {
                    label.push('*');
                }
                if session.busy {
                    label.push('~');
                }
                if !label.is_empty() {
                    label.push(' ');
                }
                label.push_str(session.title.as_deref().unwrap_or(session.id.0.as_str()));
                let style = if session.focused {
                    Style::default().add_modifier(Modifier::BOLD | Modifier::REVERSED)
                } else {
                    Style::default()
                };
                spans.push(Span::styled(label, style));
            }
        }
        frame.render_widget(Paragraph::new(Line::from(spans)), area);
    }

    /// Wrapping and scroll extents use only lines the active display mode would show, so hidden
    /// thinking still shares the logical retention bound without occupying rows (`CLI-API-07`).
    fn transcript_visual_lines(&self, width: usize) -> Vec<Line<'_>> {
        let mut visual_lines = Vec::with_capacity(self.lines.len());
        if width == 0 {
            return visual_lines;
        }
        let mut hinted_turns: HashSet<&str> = HashSet::new();
        for line in &self.lines {
            if line.kind == LineKind::Thinking && !self.show_thinking {
                let Some(turn) = line.turn.as_deref() else {
                    continue;
                };
                if !hinted_turns.insert(turn.0.as_str()) {
                    continue;
                }
                visual_lines.push(thinking_hint_line());
                continue;
            }
            for text in wrap_str_words(&line.text, width) {
                visual_lines.push(line.to_line(text, self.highlight));
            }
        }
        visual_lines
    }

    fn render_transcript(&mut self, frame: &mut Frame, area: ratatui::layout::Rect) {
        self.viewport_height = usize::from(area.height);
        self.viewport_width = usize::from(area.width);
        if area.width == 0 || area.height == 0 {
            return;
        }

        let visual_lines = self.transcript_visual_lines(usize::from(area.width));
        let total = visual_lines.len();
        let max_start = total.saturating_sub(self.viewport_height);
        let scroll = usize::from(self.scroll).min(max_start);
        let start = max_start - scroll;
        let end = (start + self.viewport_height).min(total);
        frame.render_widget(Paragraph::new(visual_lines[start..end].to_vec()), area);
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

    fn render_status(&self, frame: &mut Frame, area: ratatui::layout::Rect) {
        if area.width == 0 || area.height == 0 {
            return;
        }
        let base_style = Style::default().fg(Color::DarkGray);
        let span_count = self
            .rendered_status
            .iter()
            .map(|item| item.spans.len())
            .sum::<usize>()
            + self.rendered_status.len().saturating_sub(1);
        let mut spans = Vec::with_capacity(span_count);
        for (index, item) in self.rendered_status.iter().enumerate() {
            if index > 0 {
                spans.push(Span::styled(" · ", base_style));
            }
            spans.extend(item.spans());
        }
        frame.render_widget(Paragraph::new(Line::from(spans)), area);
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

    fn render_input(&self, frame: &mut Frame, area: ratatui::layout::Rect) {
        if area.width == 0 || area.height == 0 {
            return;
        }
        let rows = self.layout_input(usize::from(area.width));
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
        frame.render_widget(Paragraph::new(lines), area);
    }

    fn render_popup(
        &self,
        frame: &mut Frame,
        area: ratatui::layout::Rect,
        input_area: ratatui::layout::Rect,
    ) {
        if self.popup_dismissed {
            return;
        }
        let Some(popup) = self.completion_popup() else {
            return;
        };
        let max_height = area.height.saturating_sub(2);
        let available = input_area
            .y
            .saturating_sub(area.y)
            .min(max_height);
        if available == 0 || area.width == 0 {
            return;
        }

        let bordered = available >= 3;
        let inner_width = if bordered {
            usize::from(area.width.saturating_sub(2))
        } else {
            usize::from(area.width)
        };
        let wrap_width = inner_width.max(1);
        let hint_lines = wrap_str_words(&popup.hint, wrap_width);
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
                .min(4)
                .min(candidate_slots.max(1))
        };
        let mut candidate_texts = Vec::with_capacity(candidate_limit);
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
                let style = if offset == selected {
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD | Modifier::REVERSED)
                } else {
                    Style::default().fg(Color::White)
                };
                let mut text = String::with_capacity(
                    candidate.label.len() + candidate.description.len() + 7,
                );
                text.push_str(if offset == selected { "> " } else { "  " });
                text.push_str(&candidate.label);
                if !candidate.description.is_empty() {
                    text.push_str(" — ");
                    text.push_str(&candidate.description);
                }
                candidate_texts.push((text, style));
            }
        }
        let candidate_lines: Vec<(Vec<&str>, Style)> = candidate_texts
            .iter()
            .map(|(text, style)| (wrap_str_words(text, wrap_width), *style))
            .collect();
        let desired_content = candidate_lines
            .iter()
            .map(|(lines, _)| lines.len())
            .sum::<usize>()
            .saturating_add(hint_lines.len())
            .max(1)
            .min(usize::from(available));
        let desired_height = if bordered {
            desired_content.saturating_add(2)
        } else {
            desired_content
        };
        let height = (desired_height.min(usize::from(available)) as u16).max(1);
        let popup_area = ratatui::layout::Rect::new(
            area.x,
            input_area.y.saturating_sub(height),
            area.width,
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
                hint_lines
                    .iter()
                    .take(inner_height)
                    .map(|text| Line::styled(*text, Style::default().fg(Color::White))),
            );
        } else {
            let hint_capacity = hint_lines.len().min(inner_height.saturating_sub(1));
            let mut candidate_capacity = inner_height.saturating_sub(hint_capacity);
            for (candidate, style) in &candidate_lines {
                for text in candidate.iter().take(candidate_capacity) {
                    lines.push(Line::styled(*text, *style));
                }
                candidate_capacity = candidate_capacity.saturating_sub(candidate.len());
                if candidate_capacity == 0 {
                    break;
                }
            }
            lines.extend(
                hint_lines
                    .iter()
                    .take(inner_height.saturating_sub(lines.len()))
                    .map(|text| Line::styled(*text, Style::default().fg(Color::DarkGray))),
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
    mouse_capture_enabled: bool,
    _guard: Option<TerminalGuard>,
}

impl TuiSurface<CrosstermBackend<std::io::Stdout>> {
    pub(crate) fn start(config: &CliConfig) -> CoreResult<Self> {
        if !terminal_available() {
            return Err(CoreError::External {
                extension: crate::EXTENSION_NAME.to_string(),
                message: "the tui feature requires interactive stdin and stdout".to_string(),
            });
        }
        let guard = TerminalGuard::enter()?;
        if config.enable_mouse_scroll {
            execute!(std::io::stdout(), EnableMouseCapture)?;
        }
        let terminal = Terminal::new(CrosstermBackend::new(std::io::stdout()))?;
        let (sender, keys) = mpsc::unbounded_channel();
        let stop = Arc::new(AtomicBool::new(false));
        spawn_key_reader(sender, Arc::clone(&stop))?;
        let mut surface = Self {
            terminal,
            model: TuiModel::new(config),
            keys,
            stop,
            mouse_capture_enabled: config.enable_mouse_scroll,
            _guard: Some(guard),
        };
        surface.draw()?;
        Ok(surface)
    }
}

impl<B: Backend + Send> TuiSurface<B> {
    fn draw(&mut self) -> CoreResult<()> {
        let terminal = &mut self.terminal;
        let model = &mut self.model;
        terminal.draw(|frame| model.render(frame))?;
        Ok(())
    }
}

impl<B: Backend + Send> Drop for TuiSurface<B> {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.terminal.show_cursor();
        // `TerminalGuard` drops after this method and restores the screen and raw mode.
    }
}

#[async_trait]
impl<B: Backend + Send> Surface for TuiSurface<B> {
    fn accepts_input_while_busy(&self) -> bool {
        true
    }

    fn supports_status_bar(&self) -> bool {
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
        self.model.push(kind, content, stream_chunk);
        self.draw()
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
        self.draw()
    }

    async fn write_thinking(&mut self, event: &LlmThinkingChunkEvent) -> CoreResult<()> {
        self.model
            .push_thinking_for_session(&event.session_id, &event.turn_id, &event.delta);
        self.draw()
    }

    async fn seed_session_history(
        &mut self,
        session_id: &SessionId,
        messages: &[rcode_protocol::DialogMessage],
    ) -> CoreResult<()> {
        self.model.seed_session_history(session_id, messages);
        self.draw()
    }

    async fn focus_session(&mut self, session_id: Option<&SessionId>) -> CoreResult<()> {
        self.model.focus_session(session_id);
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

    async fn finish_session_block(
        &mut self,
        session_id: Option<&SessionId>,
    ) -> CoreResult<()> {
        self.model.finish_session_block(session_id);
        self.draw()
    }

    async fn show_prompt(&mut self, prompt: &str) -> CoreResult<()> {
        let prompt_explicit = self.model.prompt_explicit;
        self.model.set_prompt(prompt, prompt_explicit);
        self.draw()
    }

    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> {
        loop {
            let Some(input) = self.keys.recv().await else {
                return Ok(None);
            };
            match input {
                TerminalInput::MouseScroll(scroll_up) => {
                    if self.mouse_capture_enabled && self.model.handle_mouse_scroll(scroll_up) {
                        self.draw()?;
                    }
                }
                TerminalInput::Key(key) => {
                    if key.kind != KeyEventKind::Press {
                        continue;
                    }
                    match self.model.handle_key(&key) {
                        ModelKeyOutcome::Consumed => self.draw()?,
                        ModelKeyOutcome::Input(event) => {
                            self.draw()?;
                            return Ok(Some(event));
                        }
                        ModelKeyOutcome::Ignored => {}
                    }
                }
                TerminalInput::Resize { .. } => self.draw()?,
            }
        }
    }

    fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()> {
        let mouse_capture_enabled = view.config.enable_mouse_scroll;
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
        self.model.apply_view(view);
        self.draw()
    }
}

fn spawn_key_reader(
    sender: mpsc::UnboundedSender<TerminalInput>,
    stop: Arc<AtomicBool>,
) -> CoreResult<()> {
    // The handle is intentionally detached; the thread exits on the stop flag or a closed
    // input channel, and `TuiSurface::drop` flips the stop flag before restoring the terminal.
    let _handle = std::thread::Builder::new()
        .name("rcode-frontend-cli-tui-input".to_string())
        .spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                match crossterm::event::poll(Duration::from_millis(50)) {
                    Ok(true) => match crossterm::event::read() {
                        Ok(event) => {
                            if let Some(input) = terminal_input_from_event(event) {
                                if sender.send(input).is_err() {
                                    break;
                                }
                            }
                        }
                        Err(_) => break,
                    },
                    Ok(false) => {}
                    Err(_) => break,
                }
            }
        })?;
    Ok(())
}

fn terminal_input_from_event(event: Event) -> Option<TerminalInput> {
    match event {
        Event::Key(key) => Some(TerminalInput::Key(key)),
        Event::Mouse(mouse) => mouse_scroll_input(mouse),
        Event::Resize(width, height) => Some(TerminalInput::Resize {
            _width: width,
            _height: height,
        }),
        _ => None,
    }
}

fn mouse_scroll_input(mouse: MouseEvent) -> Option<TerminalInput> {
    match mouse.kind {
        MouseEventKind::ScrollUp => Some(TerminalInput::MouseScroll(true)),
        MouseEventKind::ScrollDown => Some(TerminalInput::MouseScroll(false)),
        _ => None,
    }
}

/// RAII terminal state guard; restores raw mode and the alternate screen on every exit path
/// including panics (`CLI-EXC-04`).
struct TerminalGuard {
    active: bool,
    keyboard_enhancement: bool,
}

impl TerminalGuard {
    fn enter() -> std::io::Result<Self> {
        crossterm::terminal::enable_raw_mode()?;
        let mut guard = Self {
            active: true,
            keyboard_enhancement: false,
        };
        let mut stdout = std::io::stdout();
        if let Err(error) = execute!(stdout, EnterAlternateScreen, Hide) {
            guard.restore();
            return Err(error);
        }
        guard.keyboard_enhancement = execute!(
            stdout,
            PushKeyboardEnhancementFlags(KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES)
        )
        .is_ok();
        Ok(guard)
    }

    fn restore(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let mut stdout = std::io::stdout();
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
mod tests {
    use super::*;
    use ratatui::backend::TestBackend;
    use ratatui::buffer::Buffer;
    use rcode_protocol::SessionMeta;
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
        }
    }
    fn shared_test_command_specs() -> Vec<rcode_protocol::CommandSpec> {
        let mut specs = rcode_protocol::CommandRegistry::default().specs();
        specs.push(rcode_protocol::CommandSpec {
            name: "/close".to_string(),
            aliases: Vec::new(),
            usage: "/close [id]".to_string(),
            summary: "close the focused or given session".to_string(),
            takes_argument: true,
            arg_kind: rcode_protocol::CommandArgKind::SessionId,
        });
        specs
    }

    fn apply_test_view(
        model: &mut TuiModel,
        config: &CliConfig,
        sessions: &[SessionMeta],
        history: &[String],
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

    fn apply_test_view_with_status(
        model: &mut TuiModel,
        config: &CliConfig,
        sessions: &[SessionMeta],
        history: &[String],
        prompt_explicit: bool,
        status_items: &BTreeMap<String, String>,
    ) {
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let command_specs = shared_test_command_specs();
        let view = UiView {
            config,
            command_specs: &command_specs,
            sessions,
            focused: None,
            history,
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit,
            status_items,
            show_thinking: false,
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
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let status_items = BTreeMap::new();
        let command_specs = shared_test_command_specs();
        let view = UiView {
            config,
            command_specs: &command_specs,
            sessions,
            focused,
            history: &[],
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit: false,
            status_items: &status_items,
            show_thinking,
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

    fn buffer_row_has_color(buffer: &Buffer, y: u16, color: Color) -> bool {
        (0..buffer.area.width)
            .any(|x| buffer.cell((x, y)).is_some_and(|cell| cell.fg == color))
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
            default_buffer.cell((0, default_prompt_row)).unwrap().fg,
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
        let explicit_prompt_style = explicit_buffer.cell((0, explicit_prompt_row)).unwrap();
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
            custom_buffer.cell((0, custom_prompt_row)).unwrap().fg,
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
            .cell((1, prompt_row))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
        assert!(buffer
            .cell((2, prompt_row))
            .unwrap()
            .modifier
            .contains(Modifier::ITALIC));
        assert!(buffer
            .cell((3, prompt_row))
            .unwrap()
            .modifier
            .contains(Modifier::DIM));
        assert!(buffer
            .cell((4, prompt_row))
            .unwrap()
            .modifier
            .contains(Modifier::UNDERLINED));
        assert_eq!(
            buffer.cell((5, prompt_row)).unwrap().fg,
            Color::Rgb(18, 171, 205)
        );
        assert_eq!(
            buffer.cell((6, prompt_row)).unwrap().bg,
            Color::Rgb(1, 2, 3)
        );
        assert_eq!(
            buffer.cell((7, prompt_row)).unwrap().fg,
            Color::Rgb(206, 65, 43)
        );
    }

    #[test]
    fn divider_uses_default_named_and_hex_colors() {
        let defaults: CliConfig = serde_json::from_value(serde_json::json!({}))
            .expect("omitted TUI settings use their defaults");
        assert_eq!(defaults.divider_color, "dark_gray");

        let mut default_model = TuiModel::new(&defaults);
        let default_buffer = render_buffer_at(&mut default_model, 40, 8);
        assert!(buffer_row_has_color(&default_buffer, 5, Color::DarkGray));
        assert_eq!(
            defaults.status_bar,
            vec![
                "{turn_status}".to_string(),
                "{background_busy}".to_string(),
                "{model}".to_string(),
                "config v{config_version}".to_string(),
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
                buffer_row_has_color(&buffer, 5, color),
                "divider uses configured color {name}"
            );
        }

        let mut invalid = CliConfig::default();
        invalid.divider_color = "orange".to_string();
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn status_templates_filter_empty_values_and_keep_provider_text_literal() {
        let mut config = CliConfig::default();
        config.status_bar = vec![
            "{missing}".to_string(),
            "config v{config_version}".to_string(),
            "{model}".to_string(),
            "{{literal}}".to_string(),
            "{bold}styled{reset}".to_string(),
            "{empty}".to_string(),
        ];
        let status_items = BTreeMap::from([
            ("config_version".to_string(), "42".to_string()),
            ("model".to_string(), "{rust}{bold} literal".to_string()),
            ("empty".to_string(), String::new()),
        ]);
        let mut model = TuiModel::new(&config);
        apply_test_view_with_status(
            &mut model,
            &config,
            &[],
            &[],
            false,
            &status_items,
        );

        let buffer = render_buffer_at(&mut model, 80, 8);
        let status_row = 6;
        let status = buffer_row_text(&buffer, status_row);
        assert_eq!(
            status.trim_end(),
            "config v42 · {rust}{bold} literal · {literal} · styled"
        );
        let provider_start = status.find("{rust}").expect("provider value is literal") as u16;
        let provider_cell = buffer.cell((provider_start, status_row)).unwrap();
        assert_eq!(provider_cell.fg, Color::DarkGray);
        assert!(!provider_cell.modifier.contains(Modifier::BOLD));
        let styled_start = status.find("styled").expect("format tags style template text") as u16;
        assert!(buffer
            .cell((styled_start, status_row))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));

        let mut updated_config = config.clone();
        updated_config.status_bar = vec!["{model}".to_string()];
        let updated_items = BTreeMap::from([("model".to_string(), "updated".to_string())]);
        apply_test_view_with_status(
            &mut model,
            &updated_config,
            &[],
            &[],
            false,
            &updated_items,
        );
        let updated_buffer = render_buffer_at(&mut model, 80, 8);
        assert_eq!(buffer_row_text(&updated_buffer, 6).trim_end(), "updated");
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
                "rcode> first",
                "       second",
                "",
                "notice",
                "",
                "completed response",
                "",
            ]
        );
        assert!(!model.stream_open);

        let buffer = render_buffer_at(&mut model, 40, 12);
        assert_eq!(buffer.cell((0, 1)).unwrap().fg, Color::Rgb(206, 65, 43));
        assert!(buffer
            .cell((0, 1))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
        assert_eq!(buffer.cell((7, 1)).unwrap().symbol(), "f");
        assert_ne!(buffer.cell((7, 1)).unwrap().fg, Color::Rgb(206, 65, 43));
        assert!(!buffer
            .cell((7, 1))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
        assert!(!buffer
            .cell((7, 2))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
        assert!(buffer_row_text(&buffer, 3).trim().is_empty());
        assert!(buffer_row_text(&buffer, 5).trim().is_empty());
        assert!(buffer_row_text(&buffer, 7).trim().is_empty());

        model.set_prompt("next> ", true);
        let retained = render_buffer_at(&mut model, 40, 12);
        assert_eq!(retained.cell((0, 1)).unwrap().fg, Color::Rgb(206, 65, 43));
        assert!(buffer_row_text(&retained, 1).contains("rcode> first"));

        let mut wrapped_config = CliConfig::default();
        wrapped_config.prompt = "{bold}AB界CD界> {reset}".to_string();
        let mut wrapped = TuiModel::new(&wrapped_config);
        wrapped.echo_submitted("message");
        let wrapped_buffer = render_buffer_at(&mut wrapped, 5, 20);
        let first_prompt_row = (0..wrapped_buffer.area.height)
            .find(|&y| buffer_row_text(&wrapped_buffer, y).contains("AB界"))
            .expect("first wrapped prompt row is visible");
        let later_prompt_row = (0..wrapped_buffer.area.height)
            .find(|&y| buffer_row_text(&wrapped_buffer, y).contains("D界"))
            .expect("prompt style survives a later wrap row");
        assert!(later_prompt_row > first_prompt_row);
        assert!(wrapped_buffer
            .cell((0, later_prompt_row))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
        let message_row = (0..wrapped_buffer.area.height)
            .find(|&y| buffer_row_text(&wrapped_buffer, y).contains("messa"))
            .expect("wrapped message row is visible");
        assert_eq!(wrapped_buffer.cell((0, message_row)).unwrap().symbol(), "m");
        assert!(!wrapped_buffer
            .cell((0, message_row))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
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

        let buffer = render_buffer_at(&mut model, 12, 16);
        let mut rendered = String::new();
        for y in 1..buffer.area.height - 3 {
            for x in 0..buffer.area.width {
                if let Some(cell) = buffer.cell((x, y)) {
                    rendered.push_str(cell.symbol());
                }
            }
        }
        let compact = rendered
            .chars()
            .filter(|ch| !ch.is_whitespace())
            .collect::<String>();
        assert_eq!(
            compact,
            "alphabetagammahttps://example.com/long-token界面漢字ending"
        );
        assert!(wrap_str_words(text, usize::from(buffer.area.width)).len() > 1);
    }

    #[test]
    fn transcript_scrolling_uses_wrapped_visual_lines() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        model.push(OutputKind::Content, &"x".repeat(80), false);
        render_buffer_at(&mut model, 8, 8);

        let visual_total = wrap_str_words(&model.lines[0].text, model.viewport_width).len();
        assert_eq!(visual_total, 10);
        assert_eq!(model.viewport_height, 4);
        model.scroll_up();
        assert_eq!(model.scroll, SCROLL_STEP);
        model.scroll_up();
        assert_eq!(model.scroll, 6, "scrolling is capped by wrapped rows");
        model.scroll_down();
        assert_eq!(model.scroll, 3);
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

        let buffer = render_buffer_at(&mut model, 12, 16);
        assert_eq!(model.viewport_width, 12);
        assert!(buffer_row_text(&buffer, 9).contains("config v"));
        assert!(buffer_row_text(&buffer, 10).starts_with("       "));
        assert!(buffer
            .cell((7, 15))
            .is_some_and(|cell| cell.modifier.contains(Modifier::REVERSED)));
    }

    #[test]
    fn wrapped_input_navigation_precedes_history_and_preserves_display_columns() {
        let config = CliConfig::default();
        let history = vec!["history-entry".to_string()];
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &history);
        model.input = "abcdefghijklmnop".to_string();
        model.cursor = 7;
        render_buffer_at(&mut model, 12, 16);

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
        render_buffer_at(&mut unicode_model, 12, 12);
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
    fn narrow_popup_wraps_candidate_descriptions() {
        let config = CliConfig::default();
        let sessions = vec![session(
            "long-session-identifier",
            Some("a very long session title"),
        )];
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &sessions, &[]);
        model.input = "/switch ".to_string();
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
            mouse_capture_enabled: false,
            _guard: None,
        };
        surface.draw().expect("initial test draw");
        let old_visual_lines =
            wrap_str_words(&surface.model.lines[0].text, surface.model.viewport_width).len();
        assert_eq!(surface.model.viewport_width, 20);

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

        assert_eq!(surface.model.viewport_width, 8);
        assert_eq!(surface.model.viewport_height, 2);
        assert!(wrap_str_words(&surface.model.lines[0].text, surface.model.viewport_width).len()
            > old_visual_lines);
        let buffer = surface.terminal.backend().buffer();
        assert_eq!((buffer.area.width, buffer.area.height), (8, 6));
        assert!(buffer_row_text(buffer, 1).contains("45678901"));
        assert!(buffer_row_text(buffer, 2).contains("23456789"));
    }

    #[test]
    fn renders_sessions_transcript_and_prompt() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let sessions = vec![session("session-1", Some("alpha")), session("session-2", None)];
        let focused = Some(&sessions[0].session_id);
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let status_items = BTreeMap::from([("config_version".to_string(), "4".to_string())]);
        let view = UiView {
            config: &config,
            command_specs: &[],
            sessions: &sessions,
            focused,
            history: &[],
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit: false,
            status_items: &status_items,
            show_thinking: false,
        };
        model.apply_view(&view);
        model.push(OutputKind::Content, "hello world", false);

        let rendered = render_text(&mut model);
        assert!(rendered.contains("hello world"), "transcript is visible");
        assert!(rendered.contains("alpha"), "focused session tab is visible");
        assert!(rendered.contains("session-2"), "background tab is visible");
        assert!(rendered.contains("rcode> "), "prompt is visible");
        assert!(rendered.contains("config v4"), "config version is visible");
    }

    #[test]
    fn syntax_highlighting_styles_fenced_code_only_when_enabled() {
        let mut config = CliConfig::default();
        config.enable_syntax_highlighting = true;
        let mut model = TuiModel::new(&config);
        model.push(OutputKind::Content, "```\nlet x = 1;\n```", false);

        let highlighted = render_buffer(&mut model);
        assert!(
            buffer_has_color(&highlighted, Color::Cyan),
            "code lines are highlighted"
        );

        model.highlight = false;
        let plain = render_buffer(&mut model);
        assert!(
            !buffer_has_color(&plain, Color::Cyan),
            "highlighting is disabled live"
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
        let sessions = Vec::new();
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let status_items = BTreeMap::from([("config_version".to_string(), "7".to_string())]);
        let view = UiView {
            config: &config,
            command_specs: &[],
            sessions: &sessions,
            focused: None,
            history: &[],
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit: true,
            status_items: &status_items,
            show_thinking: false,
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
    fn edits_input_and_echoes_submissions() {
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

        model.echo_submitted("/help");
        let rendered = render_text(&mut model);
        assert!(rendered.contains("/help"), "submitted input is echoed");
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
        let shift_enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT);
        assert_eq!(model.action(&shift_enter), Some(KeyAction::Newline));
        assert_eq!(model.handle_key(&shift_enter), ModelKeyOutcome::Consumed);
        assert_eq!(model.input, "/help\n");
        assert!(model.lines.is_empty(), "newline does not submit the input");

        let popup_hint = model
            .completion_popup()
            .expect("command hint remains available")
            .hint;
        let after = render_buffer_at(&mut model, 80, 16);
        let prompt_row_after = (0..after.area.height)
            .find(|&y| buffer_row_text(&after, y).contains("rcode> /help"))
            .expect("first prompt line is visible");
        assert_eq!(prompt_row_before, prompt_row_after + 1);
        assert_eq!(prompt_row_after + 1, after.area.height - 1);

        let cursor_x = model.prompt_text.display_width() as u16;
        assert!(after
            .cell((cursor_x, prompt_row_after + 1))
            .is_some_and(|cell| cell.modifier.contains(Modifier::REVERSED)));

        let popup_row = (0..prompt_row_after)
            .find(|&y| buffer_row_text(&after, y).contains(&popup_hint))
            .expect("completion hint renders above the multiline prompt");
        assert!(popup_row < prompt_row_after);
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
            .cell((8, 15))
            .is_some_and(|cell| cell.modifier.contains(Modifier::REVERSED)));

        let tiny = render_buffer_at(&mut model, 10, 4);
        assert_eq!((tiny.area.width, tiny.area.height), (10, 4));
        assert!(buffer_row_text(&tiny, 3).contains("       h"));
        assert!(tiny
            .cell((8, 3))
            .is_some_and(|cell| cell.modifier.contains(Modifier::REVERSED)));
    }

    #[test]
    fn multiline_vertical_navigation_enters_history_only_at_line_boundaries() {
        let config = CliConfig::default();
        let history = vec!["older\nentry".to_string(), "newer\nentry".to_string()];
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
    fn newline_binding_tracks_submit_default_and_echoes_multiline_submission() {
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
        assert_eq!(model.lines.len(), 3);
        assert!(model.lines[2].text.is_empty(), "echo ends with one blank line");
        assert_eq!(model.lines[0].text, format!("{}first", model.prompt));
        let continuation_prefix = " ".repeat(model.prompt_text.display_width());
        assert_eq!(
            model.lines[1].text,
            format!("{continuation_prefix}second")
        );
        assert!(model
            .lines
            .iter()
            .all(|transcript_line| !transcript_line.text.contains('\n')));
    }

    #[test]
    fn busy_state_is_flagged_and_actions_remain_available() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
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
            config: &config,
            command_specs: &[],
            sessions: &sessions,
            history: &[],
            focused,
            active_turns: &active_turns,
            busy: &busy,
            prompt_explicit: false,
            status_items: &status_items,
            show_thinking: false,
        };
        model.apply_view(&view);

        assert!(model.input_blocked);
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
        assert!(buffer_row_text(&buffer, input_row).starts_with("rcode> "));
        assert_eq!(
            buffer.cell((0, input_row)).unwrap().fg,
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
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "blocked", "busy guard keeps the draft unsubmitted");
        let guarded = render_buffer_at(&mut model, 80, 16);
        assert_eq!(
            buffer_row_text(&guarded, input_row).trim_end(),
            "rcode> blocked"
        );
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
        model.push_for_session(Some(&focused_id), OutputKind::Content, "focused", false);
        model.scroll = 7;

        model.push_for_session(Some(&background_id), OutputKind::Content, "background", true);
        assert_eq!(model.lines.len(), 1);
        assert_eq!(model.lines[0].text, "focused");
        assert_eq!(model.scroll, 7, "background writes leave focused scrolling unchanged");
        assert!(model
            .session_transcripts
            .get(&background_id.0)
            .is_some_and(|transcript| transcript.stream_open));
        model.finish_stream_for_session(Some(&background_id));

        model.focus_session(Some(&background_id));
        assert_eq!(model.lines.len(), 1);
        assert_eq!(model.lines[0].text, "background");
        assert!(!model.stream_open);
        model.scroll = 3;

        model.push_for_session(Some(&focused_id), OutputKind::Content, "later", false);
        assert_eq!(model.lines[0].text, "background");
        assert_eq!(model.scroll, 3, "writes to another session do not move focused scrolling");
        model.focus_session(Some(&focused_id));
        assert_eq!(
            model.lines.iter().map(|line| line.text.as_str()).collect::<Vec<_>>(),
            vec!["focused", "later"]
        );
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
        let expanded_rows = model.transcript_visual_lines(12).len();
        apply_thinking_view(&mut model, &config, &sessions, Some(&focused_id), false);
        let folded_rows = model.transcript_visual_lines(12).len();
        assert!(folded_rows < expanded_rows);
    }

    #[test]
    fn thinking_leaves_answer_stream_and_code_fence_state_alone() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let session_id = SessionId::new("session-1");
        let turn_id = TurnId::new("turn-1");
        model.focus_session(Some(&session_id));

        model.push_for_session(Some(&session_id), OutputKind::Content, "```", false);
        model.push_for_session(Some(&session_id), OutputKind::Content, "code", true);
        assert!(model.stream_open);
        assert!(model.in_code_block);

        model.push_thinking_for_session(&session_id, &turn_id, "mid");
        model.push_thinking_for_session(&session_id, &turn_id, " more");
        assert!(model.stream_open, "thinking does not close the answer stream");
        assert!(model.in_code_block, "thinking does not disturb fence state");
        let retained = model.lines.last().unwrap();
        assert_eq!(retained.kind, LineKind::Thinking);
        assert_eq!(retained.text, "mid more");

        model.push_for_session(Some(&session_id), OutputKind::Content, "tail", true);
        assert!(model.stream_open);
        let answer = model
            .lines
            .iter()
            .rev()
            .find(|line| line.kind != LineKind::Thinking)
            .expect("answer line");
        assert_eq!(
            answer.text, "codetail",
            "the answer stream continues its open line across thinking rows"
        );
        assert_eq!(answer.kind, LineKind::Code);
        assert_eq!(model.lines.last().unwrap().text, "mid more");
        assert_eq!(
            model
                .lines
                .iter()
                .filter(|line| line.kind == LineKind::Thinking)
                .count(),
            1
        );

        model.push_thinking_for_session(&session_id, &turn_id, "again");
        assert_eq!(model.lines.last().unwrap().text, "again");

        // A chunk-leading newline after non-thinking output starts a fresh line without
        // synthesizing a blank row.
        model.push_for_session(Some(&session_id), OutputKind::Content, "gap", false);
        model.push_thinking_for_session(&session_id, &turn_id, "\nboundary");
        assert_eq!(model.lines.last().unwrap().text, "boundary");
        assert!(model
            .lines
            .iter()
            .all(|line| line.kind != LineKind::Thinking || !line.text.is_empty()));

        // Adjacent newlines still retain one genuine blank thinking line.
        model.push_thinking_for_session(&session_id, &turn_id, "\n\nafter blank");
        assert_eq!(model.lines.last().unwrap().text, "after blank");
        assert_eq!(
            model
                .lines
                .iter()
                .filter(|line| line.kind == LineKind::Thinking && line.text.is_empty())
                .count(),
            1,
            "adjacent newlines preserve a genuine blank thinking line"
        );

        // A genuine blank thinking line does not depend on how the stream is partitioned.
        let mut chunked = TuiModel::new(&config);
        chunked.focus_session(Some(&session_id));
        chunked.push_thinking_for_session(&session_id, &turn_id, "alpha\n");
        chunked.push_thinking_for_session(&session_id, &turn_id, "\nbeta");
        let mut whole = TuiModel::new(&config);
        whole.focus_session(Some(&session_id));
        whole.push_thinking_for_session(&session_id, &turn_id, "alpha\n\nbeta");
        let thinking_texts = |model: &TuiModel| {
            model
                .lines
                .iter()
                .filter(|line| line.kind == LineKind::Thinking)
                .map(|line| line.text.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(thinking_texts(&chunked), thinking_texts(&whole));
        assert_eq!(
            thinking_texts(&whole),
            vec!["alpha".to_string(), String::new(), "beta".to_string()]
        );

        // Answer deltas split by thinking extend one answer line, including after the
        // transcript was retained for an unfocused session.
        let other_id = SessionId::new("session-2");
        let mut interleaved = TuiModel::new(&config);
        interleaved.focus_session(Some(&other_id));
        interleaved.push_for_session(Some(&session_id), OutputKind::Content, "hel", true);
        interleaved.push_thinking_for_session(&session_id, &turn_id, "deliberating");
        interleaved.push_for_session(Some(&session_id), OutputKind::Content, "lo", true);
        let background = &interleaved
            .session_transcripts
            .get(&session_id.0)
            .expect("unfocused transcript")
            .lines;
        assert_eq!(background[0].text, "hello");
        assert_eq!(background[0].kind, LineKind::Text);
        assert_eq!(background[1].text, "deliberating");
        assert_eq!(background[1].kind, LineKind::Thinking);
        interleaved.focus_session(Some(&session_id));
        interleaved.push_for_session(Some(&session_id), OutputKind::Content, "!", true);
        assert_eq!(interleaved.lines[0].text, "hello!");

        // Once trimming evicts the open answer line, later deltas start a fresh line
        // instead of extending unrelated retained lines.
        let mut trimmed = TuiModel::new(&config);
        trimmed.focus_session(Some(&session_id));
        trimmed.push_for_session(Some(&session_id), OutputKind::Content, "open", true);
        trimmed.push_thinking_for_session(
            &session_id,
            &turn_id,
            &"line\n".repeat(MAX_TRANSCRIPT_LINES + 5),
        );
        assert!(trimmed.lines.iter().all(|line| line.kind == LineKind::Thinking));
        trimmed.push_for_session(Some(&session_id), OutputKind::Content, "tail", true);
        assert!(trimmed.lines.iter().all(|line| line.text != "opentail"));
        assert_eq!(
            trimmed.lines.last().unwrap().text, "tail",
            "a delta after the open line was trimmed starts a new line"
        );
        assert_eq!(
            trimmed
                .lines
                .iter()
                .filter(|line| line.kind != LineKind::Thinking)
                .count(),
            1
        );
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
            1,
            "one folded hint covers the surviving turn"
        );

        apply_thinking_view(&mut model, &config, &[], Some(&session_id), true);
        assert_eq!(model.transcript_visual_lines(80).len(), MAX_TRANSCRIPT_LINES);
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

    #[test]
    fn session_history_seeds_all_dialog_roles_idempotently() {
        let mut config = CliConfig::default();
        config.prompt = "{bold}界> {reset}".to_string();
        let mut model = TuiModel::new(&config);
        let session_id = SessionId::new("history-session");
        model.focus_session(Some(&session_id));
        model.scroll = 12;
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
                "界> user one",
                "    user two",
                "",
                "assistant reply",
                "[tool call] lookup",
                "",
                "[tool] tool output",
                "",
                "[system] system notice",
                "",
            ]
        );
        assert_eq!(
            model.lines.iter().map(|line| line.kind).collect::<Vec<_>>(),
            vec![
                LineKind::Text,
                LineKind::Text,
                LineKind::Text,
                LineKind::Text,
                LineKind::Notice,
                LineKind::Text,
                LineKind::Notice,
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
        assert_eq!(model.scroll, 0);

        let buffer = render_buffer_at(&mut model, 40, 16);
        let user_row = (0..buffer.area.height)
            .find(|&y| buffer_row_text(&buffer, y).contains("user one"))
            .expect("replayed user prompt is visible");
        assert_eq!(buffer.cell((0, user_row)).unwrap().symbol(), "界");
        assert!(buffer
            .cell((0, user_row))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
        assert_eq!(buffer.cell((4, user_row)).unwrap().symbol(), "u");
        assert!(!buffer
            .cell((4, user_row))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
        let tool_row = (0..buffer.area.height)
            .find(|&y| buffer_row_text(&buffer, y).contains("[tool] tool output"))
            .expect("replayed tool notice is visible");
        assert_eq!(buffer.cell((0, tool_row)).unwrap().fg, Color::Yellow);

        let narrow = render_buffer_at(&mut model, 8, 40);
        let narrow_user_row = (0..narrow.area.height)
            .find(|&y| {
                narrow
                    .cell((0, y))
                    .is_some_and(|cell| cell.symbol() == "界")
            })
            .expect("narrow replayed prompt fits");
        assert!(buffer_row_text(&narrow, narrow_user_row).contains("user"));
        assert!(narrow
            .cell((0, narrow_user_row))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));
        assert_eq!(narrow.cell((4, narrow_user_row)).unwrap().symbol(), "u");
        assert!(!narrow
            .cell((4, narrow_user_row))
            .unwrap()
            .modifier
            .contains(Modifier::BOLD));

        model.seed_session_history(&session_id, &messages);
        assert_eq!(model.lines.len(), 10, "seeding the same history twice is idempotent");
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
            collapsed.iter().filter(|line| line.as_str() == "thinking").count(),
            2,
            "multiple model calls in one turn collapse to one hint"
        );
        assert!(collapsed.iter().all(|line| !line.contains("idea")));
        assert!(collapsed.iter().any(|line| line.contains("answer one")));
        assert!(collapsed.iter().any(|line| line.contains("answer two")));

        apply_thinking_view(&mut model, &config, &[], Some(&session_id), true);
        let expanded = visible_text(&model);
        assert!(expanded.iter().all(|line| line.as_str() != "thinking"));
        for text in ["first idea", "second idea", "third idea", "fourth idea"] {
            assert!(
                expanded.iter().any(|line| line.contains(text)),
                "{text} is visible after expanding"
            );
        }

        apply_thinking_view(&mut model, &config, &[], Some(&session_id), false);
        assert_eq!(
            visible_text(&model)
                .iter()
                .filter(|line| line.as_str() == "thinking")
                .count(),
            2
        );

        let line_count = model.lines.len();
        model.seed_session_history(&session_id, &messages);
        assert_eq!(model.lines.len(), line_count, "replayed thinking is idempotent");

        // A session with live thinking is not re-seeded, so completion cannot duplicate it.
        let mut live = TuiModel::new(&config);
        live.focus_session(Some(&session_id));
        live.push_thinking_for_session(&session_id, &TurnId::new("turn-1"), "first idea");
        live.seed_session_history(&session_id, &messages);
        assert_eq!(live.lines.len(), 1, "live transcript is not re-seeded");
    }

    #[test]
    fn slash_prefix_renders_floating_completion_and_hint() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        apply_test_view(&mut model, &config, &[], &[]);
        model.push(OutputKind::Content, "hello world", false);
        type_input(&mut model, "/");

        let rendered = render_text(&mut model);
        assert!(rendered.contains("/help"), "matching command is visible");
        assert!(rendered.contains("Tab complete"), "completion hint is visible");
        assert!(rendered.contains("hello world"), "transcript remains visible");
        assert!(rendered.contains("rcode> "), "prompt remains below the popup");
    }

    #[test]
    fn complete_commands_show_syntax_and_empty_sessions_show_a_hint() {
        let config = CliConfig::default();
        let mut help_model = TuiModel::new(&config);
        apply_test_view(&mut help_model, &config, &[], &[]);
        type_input(&mut help_model, "/help");
        let help_popup = help_model.completion_popup().expect("command hint popup");
        assert!(help_popup.candidates.is_empty());
        assert!(help_popup.hint.contains("/help"));
        assert!(help_popup.hint.contains("show this help"));

        let mut switch_model = TuiModel::new(&config);
        type_input(&mut switch_model, "/switch ");
        let switch_popup = switch_model
            .completion_popup()
            .expect("session hint popup");
        assert!(switch_popup.candidates.is_empty());
        assert_eq!(switch_popup.hint, "no active sessions");
    }

    #[test]
    fn exit_alias_shows_hint_and_command_completion() {
        let config = CliConfig::default();
        let mut exit_model = TuiModel::new(&config);
        type_input(&mut exit_model, "/q");
        let exit_popup = exit_model.completion_popup().expect("exit alias hint popup");
        assert!(exit_popup.candidates.is_empty());
        assert!(exit_popup.hint.contains("/exit, /q"));
        assert!(exit_popup.hint.contains("exit the CLI"));

        let mut slash_model = TuiModel::new(&config);
        type_input(&mut slash_model, "/");
        let slash_popup = slash_model
            .completion_popup()
            .expect("slash command completion popup");
        assert!(slash_popup.candidates.iter().any(|candidate| {
            candidate.label == "/exit, /q" && candidate.insert_text == "/exit"
        }));
    }

    #[test]
    fn session_completion_filters_ids_and_titles_case_insensitively() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let sessions = vec![
            session("session-1", Some("alpha")),
            session("session-2", Some("Beta")),
        ];
        apply_test_view(&mut model, &config, &sessions, &[]);

        type_input(&mut model, "/switch AL");
        let popup = model.completion_popup().expect("filtered session popup");
        assert_eq!(popup.candidates.len(), 1);
        assert_eq!(popup.candidates[0].insert_text, "session-1");
        assert!(popup.candidates[0].label.contains("alpha"));
        assert_eq!(popup.candidates[0].description, "alpha");

        model.take_input();
        type_input(&mut model, "/close bet");
        let popup = model.completion_popup().expect("title-matched popup");
        assert_eq!(popup.candidates.len(), 1);
        assert_eq!(popup.candidates[0].insert_text, "session-2");
    }

    #[test]
    fn completion_uses_cursor_and_replaces_the_full_token() {
        let config = CliConfig::default();
        let mut command_model = TuiModel::new(&config);
        command_model.input = "/switch".to_string();
        command_model.cursor = 3;
        assert_eq!(
            command_model
                .completion_popup()
                .expect("command completion popup")
                .candidates[0]
                .insert_text,
            "/switch"
        );
        assert_eq!(
            command_model.handle_key(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(command_model.input, "/switch ");

        let mut session_model = TuiModel::new(&config);
        let sessions = vec![session("session-1", None), session("session-2", None)];
        apply_test_view(&mut session_model, &config, &sessions, &[]);
        session_model.input = "/switch session-1".to_string();
        session_model.cursor = "/switch se".chars().count();
        assert_eq!(
            session_model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(
            session_model.handle_key(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(session_model.input, "/switch session-2");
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
        type_input(&mut model, "/sw");

        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.input, "/switch ");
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
        assert_eq!(model.input, "/switch session-2");
        assert_eq!(model.cursor, model.input.chars().count());
    }

    #[test]
    fn escape_dismisses_completion_and_history_restores_the_draft() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let history = vec!["oldest".to_string(), "newest".to_string()];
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
        let history = vec!["previous".to_string()];
        apply_test_view(&mut model, &config, &[], &history);
        let transcript = (0..40)
            .map(|index| format!("line-{index}"))
            .collect::<Vec<_>>()
            .join("\n");
        model.push(OutputKind::Content, &transcript, false);
        render_buffer(&mut model);
        model.input = "/s".to_string();
        model.cursor = model.input.chars().count();
        let popup = model.completion_popup().expect("custom-binding popup");
        assert!(!popup.hint.contains("Tab complete"));
        assert!(!popup.hint.contains("Up/Down select"));

        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.scroll, SCROLL_STEP);
        assert_eq!(model.history_index, None);
        assert_eq!(model.selected_index, 0);
        assert_eq!(
            model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE)),
            ModelKeyOutcome::Consumed
        );
        assert_eq!(model.scroll, 0);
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
        render_buffer(&mut model);
        assert!(!model.handle_mouse_scroll(true));
        assert_eq!(model.scroll, 0);

        let mut enabled = CliConfig::default();
        enabled.enable_mouse_scroll = true;
        apply_test_view(&mut model, &enabled, &sessions, &history);
        render_buffer(&mut model);
        assert!(model.mouse_scroll_enabled);
        assert!(model.handle_mouse_scroll(true));
        assert_eq!(model.scroll, SCROLL_STEP);

        apply_test_view(&mut model, &config, &sessions, &history);
        assert!(!model.mouse_scroll_enabled);
        assert!(!model.handle_mouse_scroll(true));
        assert_eq!(model.scroll, SCROLL_STEP);
    }

    #[test]
    fn replacing_or_clearing_synced_history_restores_the_draft() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let original = vec!["oldest".to_string(), "newest".to_string()];
        apply_test_view(&mut model, &config, &[], &original);
        model.input = "draft".to_string();
        model.cursor = model.input.chars().count();
        model.history_up();

        let mut switched_config = CliConfig::default();
        switched_config.history_file = Some(std::path::PathBuf::from("alternate-history"));
        let replacement = vec!["fresh".to_string()];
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

        pty_normal_drop(&config);
        println!("RCODE_PTY_CASE:normal_drop");

        pty_async_cancellation(&config);
        println!("RCODE_PTY_CASE:async_cancel");

        pty_panic_unwind(&config);
        println!("RCODE_PTY_CASE:panic");

        println!("{}", PTY_SENTINEL);
    }

    #[cfg(unix)]
    fn pty_normal_drop(config: &CliConfig) {
        let surface = TuiSurface::start(config).expect("normal PTY surface starts");
        assert!(pty_raw_mode_enabled(), "normal PTY surface enables raw mode");
        drop(surface);
        assert!(
            !pty_raw_mode_enabled(),
            "normal PTY drop restores raw mode"
        );
    }

    #[cfg(unix)]
    fn pty_async_cancellation(config: &CliConfig) {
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
    fn pty_panic_unwind(config: &CliConfig) {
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
}
