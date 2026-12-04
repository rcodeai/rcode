//! Opt-in full-screen TUI renderer and input surface (`CLI-ACC-04`).
//!
//! Compiled only with `feature = "tui"`; the default build links zero TUI crates
//! (`CLI-EXC-03`). Terminal restoration is RAII-guarded so raw mode is never left active
//! (`CLI-EXC-04`).

use crate::config::{CliConfig, TuiKeybindings};
use crate::keys::{KeyAction, ParsedKeybindings};
use crate::surface::{InputEvent, OutputKind, Surface, UiView};
use async_trait::async_trait;
use crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use crossterm::terminal::{EnterAlternateScreen, LeaveAlternateScreen};
use crossterm::{cursor::Hide, execute};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;
use ratatui::{Frame, Terminal};
use rcode_core::{CoreError, CoreResult};
use std::io::IsTerminal;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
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
    active_session: Option<String>,
    background_busy: usize,
    input_blocked: bool,
    config_version: u64,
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
            active_session: None,
            background_busy: 0,
            input_blocked: false,
            config_version: 0,
        };
        model.set_config(config);
        model
    }

    fn set_config(&mut self, config: &CliConfig) {
        self.prompt = config.prompt.clone();
        self.highlight = config.enable_syntax_highlighting;
        if self.bindings_source.as_ref() != Some(&config.keybindings) {
            self.bindings_source = Some(config.keybindings.clone());
            self.bindings =
                ParsedKeybindings::parse(&config.keybindings).unwrap_or_default();
        }
    }

    fn apply_view(&mut self, view: &UiView<'_>) {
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
                true
            }
            KeyCode::Backspace if self.cursor > 0 => {
                let byte = self.byte_index(self.cursor - 1);
                self.input.remove(byte);
                self.cursor -= 1;
                true
            }
            KeyCode::Delete if self.cursor < self.input.chars().count() => {
                let byte = self.byte_index(self.cursor);
                self.input.remove(byte);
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

/// Full-screen terminal surface owning raw mode, the alternate screen, and key input.
pub(crate) struct TuiSurface {
    terminal: Terminal<CrosstermBackend<std::io::Stdout>>,
    model: TuiModel,
    keys: mpsc::UnboundedReceiver<KeyEvent>,
    stop: Arc<AtomicBool>,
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
        let terminal = Terminal::new(CrosstermBackend::new(std::io::stdout()))?;
        let (sender, keys) = mpsc::unbounded_channel();
        let stop = Arc::new(AtomicBool::new(false));
        spawn_key_reader(sender, Arc::clone(&stop))?;
        let mut surface = Self {
            terminal,
            model: TuiModel::new(config),
            keys,
            stop,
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
            let Some(key) = self.keys.recv().await else {
                return Ok(None);
            };
            if key.kind != KeyEventKind::Press {
                continue;
            }
            match self.model.action(&key) {
                Some(KeyAction::CancelTurn) => return Ok(Some(InputEvent::Interrupt)),
                Some(KeyAction::Quit) => return Ok(Some(InputEvent::Quit)),
                Some(KeyAction::NextSession) => return Ok(Some(InputEvent::NextSession)),
                Some(KeyAction::ScrollUp) => {
                    self.model.scroll_up();
                    self.draw()?;
                }
                Some(KeyAction::ScrollDown) => {
                    self.model.scroll_down();
                    self.draw()?;
                }
                Some(KeyAction::Submit) => {
                    if self.model.input_blocked
                        && !self.model.input.trim_start().starts_with('/')
                    {
                        continue;
                    }
                    let line = self.model.take_input();
                    self.model.echo_submitted(&line);
                    self.draw()?;
                    return Ok(Some(InputEvent::Line(line)));
                }
                None => {
                    if self.model.edit(&key) {
                        self.draw()?;
                    }
                }
            }
        }
    }

    fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()> {
        self.model.apply_view(view);
        self.draw()
    }
}

fn spawn_key_reader(
    sender: mpsc::UnboundedSender<KeyEvent>,
    stop: Arc<AtomicBool>,
) -> CoreResult<()> {
    // The handle is intentionally detached; the thread exits on the stop flag or a closed
    // key channel, and `TuiSurface::drop` flips the stop flag before restoring the terminal.
    let _handle = std::thread::Builder::new()
        .name("rcode-frontend-cli-tui-input".to_string())
        .spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                match crossterm::event::poll(Duration::from_millis(50)) {
                    Ok(true) => match crossterm::event::read() {
                        Ok(Event::Key(key)) => {
                            if sender.send(key).is_err() {
                                break;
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
        let _ = execute!(stdout, crossterm::cursor::Show, LeaveAlternateScreen);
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

    fn render_buffer(model: &mut TuiModel) -> Buffer {
        let backend = TestBackend::new(80, 16);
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
        let config = CliConfig::default();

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
