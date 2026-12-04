//! Opt-in full-screen TUI renderer and input surface (`CLI-ACC-04`).
//!
//! Compiled only with `feature = "tui"`; the default build links zero TUI crates
//! (`CLI-EXC-03`). Terminal restoration is RAII-guarded so raw mode is never left active
//! (`CLI-EXC-04`).

use crate::commands::COMMAND_SPECS;
use crate::config::{CliConfig, TuiKeybindings};
use crate::keys::{KeyAction, ParsedKeybindings};
use crate::surface::{InputEvent, OutputKind, Surface, UiView};
use async_trait::async_trait;
use crossterm::event::{
    DisableMouseCapture, EnableMouseCapture, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers,
    MouseEvent, MouseEventKind,
};
use crossterm::terminal::{EnterAlternateScreen, LeaveAlternateScreen};
use crossterm::{cursor::Hide, execute};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Paragraph};
use ratatui::{Frame, Terminal};
use rcode_core::{CoreError, CoreResult};
use std::io::IsTerminal;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::mpsc;

const MAX_TRANSCRIPT_LINES: usize = 2_000;
const SCROLL_STEP: u16 = 3;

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
}

struct TuiLine {
    text: String,
    kind: LineKind,
}

impl TuiLine {
    fn to_line(&self, highlight: bool) -> Line<'_> {
        let style = match self.kind {
            LineKind::Code if highlight => Style::default().fg(Color::Cyan),
            LineKind::Notice => Style::default().fg(Color::Yellow),
            LineKind::Error => Style::default().fg(Color::Red),
            LineKind::Text | LineKind::Code => Style::default(),
        };
        Line::from(Span::styled(self.text.as_str(), style))
    }
}

struct SessionTab {
    id: String,
    title: Option<String>,
    focused: bool,
    busy: bool,
}
#[derive(Debug, Clone)]
struct CompletionCandidate {
    insert_text: String,
    label: String,
    description: String,
    trailing_space: bool,
}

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
}

fn command_hint(usage: &str, summary: &str) -> String {
    format!("{usage} — {summary}")
}

fn starts_with_case_insensitive(value: &str, prefix: &str) -> bool {
    let mut value = value.chars().flat_map(char::to_lowercase);
    prefix
        .chars()
        .flat_map(char::to_lowercase)
        .all(|character| value.next() == Some(character))
}


struct TuiModel {
    lines: Vec<TuiLine>,
    stream_open: bool,
    in_code_block: bool,
    input: String,
    cursor: usize,
    scroll: u16,
    viewport_height: usize,
    prompt: String,
    highlight: bool,
    bindings: ParsedKeybindings,
    bindings_source: Option<TuiKeybindings>,
    sessions: Vec<SessionTab>,
    history: Vec<String>,
    history_index: Option<usize>,
    history_draft: Option<String>,
    history_file: Option<PathBuf>,
    active_session: Option<String>,
    background_busy: usize,
    input_blocked: bool,
    mouse_scroll_enabled: bool,
    config_version: u64,
    selected_index: usize,
    popup_dismissed: bool,
}

impl TuiModel {
    fn new(config: &CliConfig) -> Self {
        let mut model = Self {
            lines: Vec::new(),
            stream_open: false,
            in_code_block: false,
            input: String::new(),
            cursor: 0,
            scroll: 0,
            viewport_height: 0,
            prompt: String::new(),
            highlight: false,
            bindings: ParsedKeybindings::default(),
            bindings_source: None,
            sessions: Vec::new(),
            history: Vec::new(),
            history_index: None,
            history_draft: None,
            history_file: config.history_file.clone(),
            active_session: None,
            background_busy: 0,
            input_blocked: false,
            mouse_scroll_enabled: config.enable_mouse_scroll,
            config_version: 0,
            selected_index: 0,
            popup_dismissed: false,
        };
        model.set_config(config);
        model
    }

    fn set_config(&mut self, config: &CliConfig) {
        self.prompt = config.prompt.clone();
        self.highlight = config.enable_syntax_highlighting;
        self.mouse_scroll_enabled = config.enable_mouse_scroll;
        if self.bindings_source.as_ref() != Some(&config.keybindings) {
            self.bindings_source = Some(config.keybindings.clone());
            self.bindings =
                ParsedKeybindings::parse(&config.keybindings).unwrap_or_default();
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
        self.sessions.clear();
        for meta in view.sessions {
            let focused = view.focused == Some(&meta.session_id);
            let busy = view.busy.contains(&meta.session_id)
                || view.active_turns.contains_key(&meta.session_id);
            self.sessions.push(SessionTab {
                id: meta.session_id.0.clone(),
                title: meta.title.clone(),
                focused,
                busy,
            });
        }
        self.active_session = view.focused.and_then(|session_id| {
            let busy = view.active_turns.contains_key(session_id)
                || view.busy.contains(session_id);
            busy.then(|| session_id.0.clone())
        });
        self.background_busy = view
            .busy
            .iter()
            .filter(|session_id| Some(*session_id) != view.focused)
            .count();
        self.input_blocked = view.focused.map_or(false, |session_id| {
            view.active_turns.contains_key(session_id) || view.busy.contains(session_id)
        });
        self.config_version = view.config_version;
        self.set_config(view.config);
    }

    fn push(&mut self, kind: OutputKind, content: &str, stream_chunk: bool) {
        if content.is_empty() {
            return;
        }
        if !stream_chunk {
            self.stream_open = false;
        }
        let mut segments = content.split('\n').peekable();
        let mut first = true;
        while let Some(segment) = segments.next() {
            if segment.is_empty() && segments.peek().is_none() {
                break;
            }
            if stream_chunk && first && self.stream_open {
                if let Some(last) = self.lines.last_mut() {
                    last.text.push_str(segment);
                } else {
                    self.push_line(kind, segment);
                }
            } else {
                self.push_line(kind, segment);
            }
            first = false;
        }
        if stream_chunk {
            self.stream_open = !content.ends_with('\n');
        }
        self.scroll = 0;
        self.trim_transcript();
    }

    fn push_line(&mut self, kind: OutputKind, text: &str) {
        let kind = match kind {
            OutputKind::Notice => LineKind::Notice,
            OutputKind::Error => LineKind::Error,
            OutputKind::Content => self.classify_content(text),
        };
        self.lines.push(TuiLine { text: text.to_string(), kind });
    }

    fn push_echo(&mut self, text: String) {
        self.lines.push(TuiLine { text, kind: LineKind::Text });
        self.scroll = 0;
        self.trim_transcript();
    }

    fn classify_content(&mut self, text: &str) -> LineKind {
        if text.trim_start().starts_with("```") {
            self.in_code_block = !self.in_code_block;
            return LineKind::Code;
        }
        if self.in_code_block {
            LineKind::Code
        } else {
            LineKind::Text
        }
    }

    fn trim_transcript(&mut self) {
        if self.lines.len() > MAX_TRANSCRIPT_LINES {
            let excess = self.lines.len() - MAX_TRANSCRIPT_LINES;
            self.lines.drain(0..excess);
        }
    }

    fn finish_stream(&mut self) {
        self.stream_open = false;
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

        let input = self.input.as_str();
        let cursor_byte = self.byte_index(self.cursor);
        let input_prefix = &input[..cursor_byte];
        let trimmed = input_prefix.trim_start();
        let full_trimmed = input.trim_start();
        if !trimmed.starts_with('/') {
            return None;
        }
        let full_leading_bytes = input.len() - full_trimmed.len();
        let command_end = trimmed.find(char::is_whitespace).unwrap_or(trimmed.len());
        let command = &trimmed[..command_end];
        let command_spec = COMMAND_SPECS.iter().find(|spec| spec.name == command);
        let full_command_end = full_trimmed
            .find(char::is_whitespace)
            .unwrap_or(full_trimmed.len());

        if command_end == trimmed.len() {
            if let Some(spec) = command_spec {
                if !spec.takes_argument {
                    return Some(CompletionPopup {
                        candidates: Vec::new(),
                        hint: command_hint(spec.usage, spec.summary),
                        replace_range: None,
                    });
                }
            }
            let candidates = COMMAND_SPECS
                .iter()
                .filter(|spec| spec.name.starts_with(command))
                .map(|spec| CompletionCandidate {
                    insert_text: spec.name.to_string(),
                    label: spec.usage.to_string(),
                    description: spec.summary.to_string(),
                    trailing_space: spec.takes_argument,
                })
                .collect();
            return Some(CompletionPopup {
                candidates,
                hint: self.completion_navigation_hint(),
                replace_range: Some((full_leading_bytes, full_leading_bytes + full_command_end)),
            });
        }

        if command == "/switch" || command == "/close" {
            let prefix_separator_bytes = trimmed[command_end..]
                .chars()
                .take_while(|character| character.is_whitespace())
                .map(char::len_utf8)
                .sum::<usize>();
            let prefix_argument_start = command_end + prefix_separator_bytes;
            let prefix_arguments = &trimmed[prefix_argument_start..];
            let prefix_argument_end = prefix_arguments
                .find(char::is_whitespace)
                .unwrap_or(prefix_arguments.len());
            let prefix = &prefix_arguments[..prefix_argument_end];

            let full_separator_bytes = full_trimmed[full_command_end..]
                .chars()
                .take_while(|character| character.is_whitespace())
                .map(char::len_utf8)
                .sum::<usize>();
            let full_argument_start = full_command_end + full_separator_bytes;
            let full_arguments = &full_trimmed[full_argument_start..];
            let full_argument_end = full_arguments
                .find(char::is_whitespace)
                .unwrap_or(full_arguments.len());
            let has_second_argument = full_arguments[full_argument_end..]
                .chars()
                .any(|character| !character.is_whitespace());
            let spec = command_spec.expect("switch and close have command descriptors");
            if !has_second_argument {
                let candidates = self
                    .sessions
                    .iter()
                    .filter(|session| {
                        starts_with_case_insensitive(&session.id, prefix)
                            || session.title.as_deref().is_some_and(|title| {
                                starts_with_case_insensitive(title, prefix)
                            })
                    })
                    .map(|session| {
                        let mut label = session.id.clone();
                        if let Some(title) = &session.title {
                            label.push_str(" (");
                            label.push_str(title);
                            label.push(')');
                        }
                        if session.focused {
                            label.push_str(" [*]");
                        }
                        if session.busy {
                            label.push_str(" [~]");
                        }
                        CompletionCandidate {
                            insert_text: session.id.clone(),
                            label,
                            description: session
                                .title
                                .clone()
                                .unwrap_or_else(|| "session".to_string()),
                            trailing_space: false,
                        }
                    })
                    .collect();
                let hint = if self.sessions.is_empty() {
                    "no active sessions".to_string()
                } else {
                    command_hint(spec.usage, spec.summary)
                };
                let start = full_leading_bytes + full_argument_start;
                return Some(CompletionPopup {
                    candidates,
                    hint,
                    replace_range: Some((start, start + full_argument_end)),
                });
            }
            return Some(CompletionPopup {
                candidates: Vec::new(),
                hint: command_hint(spec.usage, spec.summary),
                replace_range: None,
            });
        }

        command_spec.map(|spec| CompletionPopup {
            candidates: Vec::new(),
            hint: command_hint(spec.usage, spec.summary),
            replace_range: None,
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
        if let Some(action) = self.action(key) {
            return match action {
                KeyAction::CancelTurn => ModelKeyOutcome::Input(InputEvent::Interrupt),
                KeyAction::Quit => ModelKeyOutcome::Input(InputEvent::Quit),
                KeyAction::NextSession => ModelKeyOutcome::Input(InputEvent::NextSession),
                KeyAction::ScrollUp => {
                    self.scroll_up();
                    ModelKeyOutcome::Consumed
                }
                KeyAction::ScrollDown => {
                    self.scroll_down();
                    ModelKeyOutcome::Consumed
                }
                KeyAction::Submit => {
                    if self.input_blocked && !self.input.trim_start().starts_with('/') {
                        ModelKeyOutcome::Consumed
                    } else {
                        let line = self.take_input();
                        self.echo_submitted(&line);
                        ModelKeyOutcome::Input(InputEvent::Line(line))
                    }
                }
            };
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

    fn scroll_up(&mut self) {
        let max = self
            .lines
            .len()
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
        let text = format!("{}{trimmed}", self.prompt);
        self.push_echo(text);
    }

    fn edit(&mut self, key: &KeyEvent) -> bool {
        match key.code {
            KeyCode::Char(character)
                if !key.modifiers.contains(KeyModifiers::CONTROL)
                    && !key.modifiers.contains(KeyModifiers::ALT) =>
            {
                let byte = self.byte_index(self.cursor);
                self.input.insert(byte, character);
                self.cursor += 1;
                self.input_edited();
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
                self.cursor = 0;
                true
            }
            KeyCode::End => {
                self.cursor = self.input.chars().count();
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

    fn render(&mut self, frame: &mut Frame) {
        let area = frame.area();
        if area.width == 0 || area.height == 0 {
            return;
        }
        let chunks = Layout::vertical([
            Constraint::Length(1),
            Constraint::Min(1),
            Constraint::Length(1),
            Constraint::Length(1),
        ])
        .split(area);
        let header_area = chunks[0];
        let body_area = chunks[1];
        let status_area = chunks[2];
        let input_area = chunks[3];

        self.render_header(frame, header_area);
        self.render_transcript(frame, body_area);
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
                label.push_str(session.title.as_deref().unwrap_or(&session.id));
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

    fn render_transcript(&mut self, frame: &mut Frame, area: ratatui::layout::Rect) {
        self.viewport_height = usize::from(area.height);
        let total = self.lines.len();
        let max_start = total.saturating_sub(self.viewport_height);
        let scroll = usize::from(self.scroll).min(max_start);
        let start = max_start - scroll;
        let end = (start + self.viewport_height).min(total);
        let lines: Vec<Line<'_>> = self.lines[start..end]
            .iter()
            .map(|line| line.to_line(self.highlight))
            .collect();
        frame.render_widget(Paragraph::new(lines), area);
    }

    fn render_status(&self, frame: &mut Frame, area: ratatui::layout::Rect) {
        let status = if let Some(active) = &self.active_session {
            format!("turn running in {active} | config v{}", self.config_version)
        } else if self.background_busy > 0 {
            format!(
                "{} background session(s) busy | config v{}",
                self.background_busy, self.config_version
            )
        } else {
            format!("config v{}", self.config_version)
        };
        frame.render_widget(
            Paragraph::new(Line::styled(status, Style::default().fg(Color::DarkGray))),
            area,
        );
    }

    fn render_input(&self, frame: &mut Frame, area: ratatui::layout::Rect) {
        let (before, at, after) = self.input_parts();
        let mut spans = Vec::with_capacity(5);
        if self.input_blocked {
            spans.push(Span::styled(
                "[turn running] ",
                Style::default().fg(Color::Yellow),
            ));
        }
        spans.push(Span::styled(
            self.prompt.clone(),
            Style::default().add_modifier(Modifier::BOLD),
        ));
        spans.push(Span::raw(before));
        spans.push(Span::styled(
            at,
            Style::default().add_modifier(Modifier::REVERSED),
        ));
        spans.push(Span::raw(after));
        frame.render_widget(Paragraph::new(Line::from(spans)), area);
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
        let desired_content = if popup.candidates.is_empty() {
            1
        } else {
            popup.candidates.len().min(4) + 1
        };
        let desired_height = if bordered {
            desired_content + 2
        } else {
            usize::from(available)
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
            lines.push(Line::styled(
                popup.hint.as_str(),
                Style::default().fg(Color::White),
            ));
        } else {
            let selected = self.selected_index.min(popup.candidates.len() - 1);
            let candidate_capacity = if inner_height > 1 {
                inner_height - 1
            } else {
                inner_height
            }
            .min(4)
            .max(1);
            let visible_count = popup.candidates.len().min(candidate_capacity);
            let first = selected
                .saturating_add(1)
                .saturating_sub(visible_count)
                .min(popup.candidates.len() - visible_count);
            for (offset, candidate) in popup
                .candidates
                .iter()
                .enumerate()
                .skip(first)
                .take(visible_count)
            {
                let selected_style = if offset == selected {
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD | Modifier::REVERSED)
                } else {
                    Style::default().fg(Color::White)
                };
                let mut spans = vec![Span::styled(
                    if offset == selected { "> " } else { "  " },
                    selected_style,
                )];
                spans.push(Span::styled(candidate.label.as_str(), selected_style));
                if !candidate.description.is_empty() {
                    spans.push(Span::styled(" — ", selected_style));
                    spans.push(Span::styled(candidate.description.as_str(), selected_style));
                }
                lines.push(Line::from(spans));
            }
            if lines.len() < inner_height {
                lines.push(Line::styled(
                    popup.hint.as_str(),
                    Style::default().fg(Color::DarkGray),
                ));
            }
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


    fn input_parts(&self) -> (String, String, String) {
        let mut before = String::new();
        let mut at = String::new();
        let mut after = String::new();
        for (index, character) in self.input.chars().enumerate() {
            if index < self.cursor {
                before.push(character);
            } else if index == self.cursor {
                at.push(character);
            } else {
                after.push(character);
            }
        }
        if at.is_empty() {
            at.push(' ');
        }
        (before, at, after)
    }
}

pub(crate) struct TuiSurface {
    terminal: Terminal<CrosstermBackend<std::io::Stdout>>,
    model: TuiModel,
    keys: mpsc::UnboundedReceiver<TerminalInput>,
    stop: Arc<AtomicBool>,
    mouse_capture_enabled: bool,
    _guard: TerminalGuard,
}

impl TuiSurface {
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
            _guard: guard,
        };
        surface.draw()?;
        Ok(surface)
    }

    fn draw(&mut self) -> CoreResult<()> {
        let terminal = &mut self.terminal;
        let model = &mut self.model;
        terminal.draw(|frame| model.render(frame))?;
        Ok(())
    }
}

impl Drop for TuiSurface {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.terminal.show_cursor();
        // `TerminalGuard` drops after this method and restores the screen and raw mode.
    }
}

#[async_trait]
impl Surface for TuiSurface {
    fn accepts_input_while_busy(&self) -> bool {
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

    async fn finish_stream(&mut self) -> CoreResult<()> {
        self.model.finish_stream();
        Ok(())
    }

    async fn show_prompt(&mut self, prompt: &str) -> CoreResult<()> {
        self.model.prompt = prompt.to_string();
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
            }
        }
    }

    fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()> {
        let mouse_capture_enabled = view.config.enable_mouse_scroll;
        if mouse_capture_enabled != self.mouse_capture_enabled {
            if mouse_capture_enabled {
                execute!(std::io::stdout(), EnableMouseCapture)?;
            } else {
                execute!(std::io::stdout(), DisableMouseCapture)?;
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
                        Ok(Event::Key(key)) => {
                            if sender.send(TerminalInput::Key(key)).is_err() {
                                break;
                            }
                        }
                        Ok(Event::Mouse(mouse)) => {
                            if let Some(input) = mouse_scroll_input(mouse) {
                                if sender.send(input).is_err() {
                                    break;
                                }
                            }
                        }
                        Ok(_) => {}
                        Err(_) => break,
                    },
                    Ok(false) => {}
                    Err(_) => break,
                }
            }
        })?;
    Ok(())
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
}

impl TerminalGuard {
    fn enter() -> std::io::Result<Self> {
        crossterm::terminal::enable_raw_mode()?;
        let mut guard = Self { active: true };
        let mut stdout = std::io::stdout();
        if let Err(error) = execute!(stdout, EnterAlternateScreen, Hide) {
            guard.restore();
            return Err(error);
        }
        Ok(guard)
    }

    fn restore(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let mut stdout = std::io::stdout();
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
    fn apply_test_view(
        model: &mut TuiModel,
        config: &CliConfig,
        sessions: &[SessionMeta],
        history: &[String],
    ) {
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let view = UiView {
            config,
            config_version: 0,
            sessions,
            focused: None,
            history,
            active_turns: &active_turns,
            busy: &busy,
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

    #[test]
    fn renders_sessions_transcript_and_prompt() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
        let sessions = vec![session("session-1", Some("alpha")), session("session-2", None)];
        let focused = Some(&sessions[0].session_id);
        let active_turns = HashMap::new();
        let busy = HashSet::new();
        let view = UiView {
            config: &config,
            config_version: 4,
            sessions: &sessions,
            focused,
            history: &[],
            active_turns: &active_turns,
            busy: &busy,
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
        let view = UiView {
            config: &config,
            config_version: 7,
            sessions: &sessions,
            focused: None,
            history: &[],
            active_turns: &active_turns,
            busy: &busy,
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
        let view = UiView {
            config: &config,
            config_version: 1,
            sessions: &sessions,
            history: &[],
            focused,
            active_turns: &active_turns,
            busy: &busy,
        };
        model.apply_view(&view);

        assert!(model.input_blocked);
        assert_eq!(
            model.action(&KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)),
            Some(KeyAction::CancelTurn)
        );
        let rendered = render_text(&mut model);
        assert!(rendered.contains("turn running"), "busy hint is visible");
    }

    #[test]
    fn slash_prefix_renders_floating_completion_and_hint() {
        let config = CliConfig::default();
        let mut model = TuiModel::new(&config);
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
