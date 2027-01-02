//! Local bottom approval panel and F2 fullscreen detail popup (`CLI-API-03`).
//!
//! The panel overlays a bounded region above the input bar so the transcript and the
//! original input remain visible. Decisions stay private to this module's state: the
//! normal input draft, history, completion selection and focus are never touched. The
//! feedback editor is drawn by the caller in the real input area; this module only
//! owns the approval state and its compact/F2 presentation. Shell and file operations
//! share one queue and frame; shell requests keep syntax highlighting and dialect
//! context while file requests show the action, workspace, resolved paths and any
//! display-only file preview.

use super::transcript_reading::horizontal_content_area;
use super::{
    completion_row_style, editor_insert_text, popup_vertical_layout, render_divider_bar,
    str_display_width, style_selected_item_row, wrap_str_words, COMPLETION_SELECTED_MARKER,
    COMPLETION_UNSELECTED_MARKER,
};
use crate::approval::{
    display_path, display_text, file_operation_label, file_preview_text,
};
use crossterm::event::KeyEvent;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Paragraph};
use ratatui::Frame;
use rcode_protocol::{ApprovalOperation, ApprovalRequest, FileApprovalPreview, ShellOperationKind};

const MAX_COLLAPSED_DETAIL_ROWS: usize = 8;
const MIN_BORDERED_HEIGHT: usize = 9;
const MIN_BORDERED_WIDTH: usize = 5;
const APPROVE_LABEL: &str = "Approve";
const ESC_TO_APPROVE_LABEL: &str = "Esc to Approve";
const REJECT_LABEL: &str = "Reject & Send what to do instead";
const OVERFLOW_MARKERS: &[&str] = &["… more (F2 details)", "… more", "…"];

/// Display-only source context for the pending request (never raw IDs).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ApprovalSource {
    pub(super) session: String,
    pub(super) agent: String,
}

impl Default for ApprovalSource {
    fn default() -> Self {
        Self {
            session: "session 1".to_string(),
            agent: "agent 1".to_string(),
        }
    }
}

impl ApprovalSource {
    fn session_label(&self) -> String {
        let text = display_text(self.session.trim());
        if text.is_empty() {
            "session".to_string()
        } else {
            text
        }
    }

    fn agent_label(&self) -> String {
        let text = display_text(self.agent.trim());
        if text.is_empty() {
            "agent".to_string()
        } else {
            text
        }
    }
}

/// Quotes an expanded argument, escaping quotes, backslashes and controls only.
fn display_quoted(value: &str) -> String {
    let mut output = String::with_capacity(value.len() + 2);
    output.push('"');
    for ch in value.chars() {
        match ch {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            ch if ch.is_control() => output.extend(ch.escape_default()),
            ch => output.push(ch),
        }
    }
    output.push('"');
    output
}

fn truncate_left_to_width(text: &str, width: usize) -> String {
    let line = Line::raw(text);
    let graphemes: Vec<(&str, usize)> = line
        .styled_graphemes(Style::default())
        .map(|grapheme| (grapheme.symbol, str_display_width(grapheme.symbol)))
        .collect();
    let mut used = 0usize;
    let mut start = graphemes.len();
    while start > 0 {
        let grapheme_width = graphemes[start - 1].1;
        if used.saturating_add(grapheme_width) > width {
            break;
        }
        used = used.saturating_add(grapheme_width);
        start -= 1;
    }
    graphemes[start..]
        .iter()
        .map(|(symbol, _)| *symbol)
        .collect()
}

fn compact_tail(text: &str, max_width: usize) -> String {
    if max_width == 0 {
        return String::new();
    }
    if str_display_width(text) <= max_width {
        return text.to_string();
    }
    if max_width == 1 {
        return "…".to_string();
    }
    let tail = truncate_left_to_width(text, max_width - 1);
    format!("…{tail}")
}

fn operation_kind_label(kind: ShellOperationKind) -> &'static str {
    match kind {
        ShellOperationKind::External => "external",
        ShellOperationKind::Builtin => "builtin",
        ShellOperationKind::Function => "function",
        ShellOperationKind::Source => "source",
        ShellOperationKind::Redirect => "redirect",
    }
}

fn display_arg(arg: &str) -> String {
    let needs_quote = arg.is_empty()
        || arg
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control() || matches!(ch, '"' | '\\'));
    if needs_quote {
        display_quoted(arg)
    } else {
        display_text(arg)
    }
}

fn blocked_operation_text(request: &ApprovalRequest) -> String {
    let ApprovalOperation::Shell {
        kind,
        target,
        args,
        ..
    } = &request.operation
    else {
        return String::new();
    };
    let kind = operation_kind_label(*kind);
    let target = display_text(target);
    let mut text = if target.is_empty() {
        format!("Blocked: {kind}")
    } else {
        format!("Blocked: {kind} · {target}")
    };
    for arg in args {
        text.push(' ');
        text.push_str(&display_arg(arg));
    }
    text
}

/// Pre-escaped file-operation fields for the compact and full detail views.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FilePanelInfo {
    action: &'static str,
    workspace_root: Option<String>,
    path: String,
    resolved_path: Option<String>,
    destination: Option<String>,
    resolved_destination: Option<String>,
}

impl FilePanelInfo {
    fn from_operation(operation: &ApprovalOperation) -> Option<Self> {
        match operation {
            ApprovalOperation::File {
                action, workspace_root, path, resolved_path, destination, resolved_destination,
            } => Some(Self {
                action: file_operation_label(*action),
                workspace_root: Some(display_path(workspace_root)),
                path: display_path(path),
                resolved_path: Some(display_path(resolved_path)),
                destination: destination.as_deref().map(display_path),
                resolved_destination: resolved_destination.as_deref().map(display_path),
            }),
            ApprovalOperation::VirtualFile { action, path, destination } => Some(Self {
                action: file_operation_label(*action),
                workspace_root: None,
                path: display_text(path),
                resolved_path: None,
                destination: destination.as_deref().map(display_text),
                resolved_destination: None,
            }),
            _ => None,
        }
    }

    fn primary_text(&self) -> String {
        if self.workspace_root.is_none() {
            format!("Virtual {} {}", self.action, self.path)
        } else {
            format!("{} {}", self.action, self.path)
        }
    }

    fn compact_operation_texts(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if let Some(resolved_path) = &self.resolved_path {
            lines.push(format!("Resolved target: {resolved_path}"));
        }
        if let Some(destination) = &self.destination {
            let label = if self.workspace_root.is_none() { "Virtual destination" } else { "Destination" };
            lines.push(format!("{label}: {destination}"));
        }
        if let Some(destination) = &self.resolved_destination {
            lines.push(format!("Resolved destination: {destination}"));
        }
        lines
    }
}

/// Pre-rendered display-only file preview for compact and full detail views.
struct PreviewPanel {
    label: &'static str,
    body: Vec<Line<'static>>,
}

impl PreviewPanel {
    fn from_request(request: &ApprovalRequest, highlight: bool) -> Option<Self> {
        let preview = request.preview.as_ref()?;
        let (label, body) = file_preview_text(preview);
        let token = preview_syntax_token(preview, &request.operation);
        let body = match preview {
            FileApprovalPreview::Edit { .. } => {
                let text = body.as_ref();
                let (mode_line, changes) = text.split_once('\n').unwrap_or((text, ""));
                let mut lines = super::markdown::highlight_preview(mode_line, None, false);
                lines.extend(super::markdown::highlight_preview(
                    changes,
                    token.as_deref(),
                    highlight,
                ));
                lines
            }
            FileApprovalPreview::Write { .. } => super::markdown::highlight_preview(
                body.as_ref(),
                token.as_deref(),
                highlight,
            ),
            FileApprovalPreview::Read {
                content: Some(content),
                ..
            } => match content.format {
                rcode_protocol::TextFormat::Plain => {
                    super::markdown::highlight_preview(&content.text, None, false)
                }
                rcode_protocol::TextFormat::Markdown => {
                    super::markdown::render_markdown_preview(&content.text, highlight)
                }
            },
            FileApprovalPreview::Read {
                content: None,
                ..
            }
            | FileApprovalPreview::EditPreimage => {
                super::markdown::highlight_preview(body.as_ref(), None, false)
            }
        };
        Some(Self { label, body })
    }
}

fn preview_syntax_token(
    preview: &FileApprovalPreview,
    operation: &ApprovalOperation,
) -> Option<String> {
    match preview {
        FileApprovalPreview::Write { .. } => preview_path(operation)
            .and_then(|path| path_language_token(&path)),
        FileApprovalPreview::Edit { mode, .. } => edit_language_token(mode).map(str::to_string),
        FileApprovalPreview::Read { .. } | FileApprovalPreview::EditPreimage => None,
    }
}

fn preview_path(operation: &ApprovalOperation) -> Option<String> {
    match operation {
        ApprovalOperation::File {
            path, resolved_path, ..
        } => {
            let requested = path.to_string_lossy().into_owned();
            if path_language_token(&requested).is_some() {
                Some(requested)
            } else {
                Some(resolved_path.to_string_lossy().into_owned())
            }
        }
        ApprovalOperation::VirtualFile { path, .. } => Some(path.clone()),
        ApprovalOperation::Shell { .. } | ApprovalOperation::McpTool { .. } => None,
    }
}

fn path_language_token(path: &str) -> Option<String> {
    if matches!(
        path,
        "config://global/batch"
            | "config://project/shared/batch"
            | "config://project/local/batch"
    ) {
        return Some("toml".to_string());
    }
    let file = path.rsplit(['/', '\\']).next().unwrap_or(path);
    let (_, extension) = file.rsplit_once('.')?;
    if extension.is_empty() {
        return None;
    }
    Some(extension.to_ascii_lowercase())
}

fn edit_language_token(mode: &str) -> Option<&'static str> {
    if mode.eq_ignore_ascii_case("replace") || mode.eq_ignore_ascii_case("patch") {
        Some("json")
    } else if mode.eq_ignore_ascii_case("apply_patch") {
        Some("diff")
    } else {
        None
    }
}

fn overflow_marker_line(width: usize) -> Line<'static> {
    if width == 0 {
        return Line::raw("");
    }
    let text = OVERFLOW_MARKERS
        .iter()
        .copied()
        .find(|candidate| str_display_width(candidate) <= width)
        .map(str::to_string)
        .unwrap_or_else(|| truncate_to_width(OVERFLOW_MARKERS[2], width));
    Line::from(Span::styled(text, hint_style()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ApprovalAction {
    Approve,
    Reject,
}

impl ApprovalAction {
    fn label(self) -> &'static str {
        match self {
            ApprovalAction::Approve => APPROVE_LABEL,
            ApprovalAction::Reject => REJECT_LABEL,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ApprovalMode {
    Actions,
    Advice,
}

pub(super) struct TuiApproval {
    pub(super) request: ApprovalRequest,
    pub(super) mode: ApprovalMode,
    pub(super) selected: ApprovalAction,
    pub(super) advice: String,
    pub(super) advice_cursor: usize,
    pub(super) expanded: bool,
    pub(super) scroll: usize,
    pub(super) detail_viewport: usize,
    pub(super) max_scroll: usize,
    pub(super) popup_scroll: usize,
    pub(super) popup_viewport: usize,
    pub(super) popup_max_scroll: usize,
    pub(super) overflow: bool,
    pub(super) visible: bool,
    highlight: bool,
    command_lines: Vec<Line<'static>>,
    source: ApprovalSource,
    file: Option<FilePanelInfo>,
    preview: Option<PreviewPanel>,
    detail_source: Vec<DetailLine>,
    wrapped_width: Option<usize>,
    wrapped_lines: Vec<Line<'static>>,
    compact_key: Option<(usize, bool)>,
    compact_command: Vec<Line<'static>>,
    compact_operation: Vec<Line<'static>>,
    compact_preview_body_offset: Option<usize>,
    pub(super) compact_preview_body_visible: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DetailWrap {
    Words,
    Exact,
}

struct DetailLine {
    line: Line<'static>,
    wrap: DetailWrap,
}

impl TuiApproval {
    pub(super) fn new(request: ApprovalRequest, highlight: bool) -> Self {
        let file = FilePanelInfo::from_operation(&request.operation);
        let command_lines = match &request.operation {
            ApprovalOperation::Shell {
                command, shell_type, ..
            } => super::markdown::highlight_shell(command, shell_type),
            ApprovalOperation::File { .. } | ApprovalOperation::VirtualFile { .. } => vec![Line::raw(
                file.as_ref()
                    .map(FilePanelInfo::primary_text)
                    .unwrap_or_default(),
            )],
            ApprovalOperation::McpTool { tool_name, .. } => vec![Line::raw(format!(
                "MCP tool call · {}",
                display_text(tool_name)
            ))],
        };
        let preview = PreviewPanel::from_request(&request, highlight);
        let source = ApprovalSource::default();
        let detail_source = build_detail_source(
            &request,
            &source,
            &command_lines,
            file.as_ref(),
            preview.as_ref(),
        );
        Self {
            request,
            mode: ApprovalMode::Actions,
            selected: ApprovalAction::Approve,
            advice: String::new(),
            advice_cursor: 0,
            expanded: false,
            scroll: 0,
            detail_viewport: 0,
            max_scroll: 0,
            popup_scroll: 0,
            popup_viewport: 0,
            popup_max_scroll: 0,
            overflow: false,
            visible: false,
            highlight,
            command_lines,
            source,
            file,
            preview,
            detail_source,
            wrapped_width: None,
            wrapped_lines: Vec::new(),
            compact_key: None,
            compact_command: Vec::new(),
            compact_operation: Vec::new(),
            compact_preview_body_offset: None,
            compact_preview_body_visible: false,
        }
    }

    pub(super) fn set_highlight(&mut self, highlight: bool) {
        if self.highlight == highlight {
            return;
        }
        self.highlight = highlight;
        self.preview = PreviewPanel::from_request(&self.request, highlight);
        self.rebuild_detail_source();
        self.wrapped_width = None;
        self.wrapped_lines.clear();
        self.compact_key = None;
        self.compact_command.clear();
        self.compact_operation.clear();
        self.compact_preview_body_offset = None;
        self.compact_preview_body_visible = false;
    }

    fn rebuild_detail_source(&mut self) {
        self.detail_source = build_detail_source(
            &self.request,
            &self.source,
            &self.command_lines,
            self.file.as_ref(),
            self.preview.as_ref(),
        );
    }

    fn sync_source(&mut self, source: &ApprovalSource) {
        if self.source == *source {
            return;
        }
        self.source = source.clone();
        self.rebuild_detail_source();
        self.wrapped_width = None;
        self.wrapped_lines.clear();
    }

    fn header_parts(&self) -> (String, String) {
        if let Some(file) = &self.file {
            return (file.action.to_string(), file.workspace_root.clone().unwrap_or_else(|| "Virtual target".to_string()));
        }
        match &self.request.operation {
            ApprovalOperation::Shell {
                cwd, shell_type, ..
            } => (display_text(shell_type), display_path(cwd)),
            ApprovalOperation::McpTool { server_id, .. } => {
                ("MCP tool".to_string(), display_text(server_id))
            }
            ApprovalOperation::File { .. } | ApprovalOperation::VirtualFile { .. } => (String::new(), String::new()),
        }
    }

    fn expanded_title(&self) -> &'static str {
        match &self.request.operation {
            ApprovalOperation::McpTool { .. } => "MCP tool approval · full details",
            ApprovalOperation::File { .. } | ApprovalOperation::VirtualFile { .. } => {
                "File approval · full details"
            }
            ApprovalOperation::Shell { .. } => "Shell approval · full details",
        }
    }

    pub(super) fn on_empty_area(&mut self) {
        self.visible = false;
        self.scroll = 0;
        self.detail_viewport = 0;
        self.max_scroll = 0;
        self.popup_scroll = 0;
        self.popup_viewport = 0;
        self.popup_max_scroll = 0;
        self.overflow = false;
        self.compact_preview_body_visible = false;
    }

    pub(super) fn insert_advice_paste(&mut self, text: &str) -> bool {
        if self.mode != ApprovalMode::Advice || self.expanded {
            return false;
        }
        editor_insert_text(&mut self.advice, &mut self.advice_cursor, text)
    }

    pub(super) fn insert_advice_text(&mut self, text: &str) -> bool {
        editor_insert_text(&mut self.advice, &mut self.advice_cursor, text)
    }

    pub(super) fn edit_advice_key(&mut self, key: &KeyEvent) -> bool {
        !matches!(
            super::editor_edit_key(&mut self.advice, &mut self.advice_cursor, key),
            super::EditorEdit::Ignored
        )
    }

    fn ensure_wrapped(&mut self, width: usize) {
        if self.wrapped_width == Some(width) {
            return;
        }
        self.wrapped_width = Some(width);
        self.wrapped_lines = wrap_detail_lines(&self.detail_source, width);
    }

    fn ensure_compact(&mut self, inner_width: usize, bordered: bool) {
        if self.compact_key == Some((inner_width, bordered)) {
            return;
        }
        let mut command = Vec::new();
        for line in &self.command_lines {
            let mut prominent = line.clone();
            prominent.style = prominent.style.add_modifier(Modifier::BOLD);
            command.extend(wrap_styled_line(&prominent, inner_width));
        }
        let operation_texts = match &self.file {
            Some(file) => file.compact_operation_texts(),
            None => match &self.request.operation {
                ApprovalOperation::McpTool { server_id, tool_name, reference, binding_version } => {
                    vec![
                        format!("Server: {}", display_text(server_id)),
                        format!("Tool: {}", display_text(tool_name)),
                        format!("Reference: {}", display_text(reference)),
                        format!("Binding version: {binding_version}"),
                    ]
                }
                _ => vec![blocked_operation_text(&self.request)],
            },
        };
        let mut operation = Vec::new();
        let mut preview_body_offset = None;
        if let Some(preview) = &self.preview {
            let label_text = if bordered {
                format!("Preview: {}", preview.label)
            } else {
                format!("Preview: {} · F2 details", preview.label)
            };
            let label = Line::from(Span::styled(label_text, label_style()));
            operation.extend(wrap_styled_words(&label, inner_width));
            preview_body_offset = Some(operation.len());
            for line in &preview.body {
                operation.extend(wrap_styled_line(line, inner_width));
            }
        }
        for text in operation_texts {
            let line = Line::from(Span::styled(text, operation_style()));
            operation.extend(wrap_styled_words(&line, inner_width));
        }
        self.compact_command = command;
        self.compact_operation = operation;
        self.compact_preview_body_offset = preview_body_offset;
        self.compact_key = Some((inner_width, bordered));
    }

    fn action_lines_for(&self, action: ApprovalAction, inner_width: usize) -> Vec<Line<'static>> {
        let mut lines = Vec::new();
        let available = inner_width.saturating_sub(3).max(1);
        let reject_selected = self.selected == ApprovalAction::Reject;
        let selected = self.selected == action;
        let style = completion_row_style(selected);
        let marker = if selected {
            COMPLETION_SELECTED_MARKER
        } else {
            COMPLETION_UNSELECTED_MARKER
        };
        let label = if action == ApprovalAction::Approve && reject_selected {
            ESC_TO_APPROVE_LABEL
        } else {
            action.label()
        };
        for (index, segment) in wrap_str_words(label, available).iter().enumerate() {
            let prefix = if index == 0 {
                format!(" {marker}")
            } else {
                format!(" {COMPLETION_UNSELECTED_MARKER}")
            };
            let line = Line::from(Span::styled(format!("{prefix}{segment}"), style));
            let line = if selected {
                style_selected_item_row(line, inner_width)
            } else {
                line
            };
            lines.push(line);
        }
        lines
    }

    fn action_lines(&self, inner_width: usize) -> Vec<Line<'static>> {
        let mut lines = self.action_lines_for(ApprovalAction::Approve, inner_width);
        lines.extend(self.action_lines_for(ApprovalAction::Reject, inner_width));
        lines
    }

    fn visible_action_lines(&self, inner_width: usize, rows: usize) -> Vec<Line<'static>> {
        if rows == 0 {
            return Vec::new();
        }
        let approve = self.action_lines_for(ApprovalAction::Approve, inner_width);
        let reject = self.action_lines_for(ApprovalAction::Reject, inner_width);
        if approve.len().saturating_add(reject.len()) <= rows {
            let mut lines = approve;
            lines.extend(reject);
            return lines;
        }
        if rows == 1 {
            return match self.selected {
                ApprovalAction::Approve => approve.into_iter().take(1).collect(),
                ApprovalAction::Reject => reject.into_iter().take(1).collect(),
            };
        }
        approve.into_iter().chain(reject).take(rows).collect()
    }
}

const POPUP_HINTS: &[&str] = &[
    "↑↓/PgUp/PgDn/Home/End scroll · Esc back · Ctrl-C reject",
    "↑↓ PgUp/PgDn scroll · Esc back · Ctrl-C reject",
    "PgUp/PgDn scroll · Esc back",
    "Esc back",
];

fn popup_hint(width: usize) -> String {
    if width == 0 {
        return String::new();
    }
    for candidate in POPUP_HINTS {
        if str_display_width(candidate) <= width {
            return (*candidate).to_string();
        }
    }
    let fallback = POPUP_HINTS.last().copied().unwrap_or("");
    truncate_to_width(fallback, width)
}

fn truncate_to_width(text: &str, width: usize) -> String {
    let mut output = String::new();
    let mut used: usize = 0;
    let line = Line::raw(text);
    for grapheme in line.styled_graphemes(Style::default()) {
        let grapheme_width = str_display_width(grapheme.symbol);
        if used.saturating_add(grapheme_width) > width {
            break;
        }
        output.push_str(grapheme.symbol);
        used = used.saturating_add(grapheme_width);
    }
    output
}

fn title_style() -> Style {
    Style::default()
        .fg(Color::Yellow)
        .add_modifier(Modifier::BOLD)
}

fn label_style() -> Style {
    Style::default()
        .fg(Color::Yellow)
        .add_modifier(Modifier::BOLD)
}

fn hint_style() -> Style {
    Style::default().fg(Color::Cyan)
}

fn operation_style() -> Style {
    Style::default().fg(Color::Gray)
}

fn build_detail_source(
    request: &ApprovalRequest,
    source: &ApprovalSource,
    command_lines: &[Line<'static>],
    file: Option<&FilePanelInfo>,
    preview: Option<&PreviewPanel>,
) -> Vec<DetailLine> {
    let label = label_style();
    let value = Style::default();
    let mut lines = Vec::new();
    let words = |line: Line<'static>| DetailLine {
        line,
        wrap: DetailWrap::Words,
    };
    let exact = |line: Line<'static>| DetailLine {
        line,
        wrap: DetailWrap::Exact,
    };

    lines.push(words(Line::from(vec![
        Span::styled("Description: ", label),
        Span::styled(display_text(&request.description), value),
    ])));
    if let Some(file) = file {
        let field = |name: &'static str, text: &str| {
            Line::from(vec![
                Span::styled(name, label),
                Span::styled(text.to_string(), value),
            ])
        };
        lines.push(words(field("Action: ", file.action)));
        if let Some(workspace_root) = &file.workspace_root {
            lines.push(words(field("Workspace: ", workspace_root)));
            lines.push(words(field("Path: ", &file.path)));
        } else {
            lines.push(words(field("Virtual path: ", &file.path)));
        }
        if let Some(resolved_path) = &file.resolved_path {
            lines.push(words(field("Resolved target: ", resolved_path)));
        }
        if let Some(destination) = &file.destination {
            let label = if file.workspace_root.is_none() { "Virtual destination: " } else { "Destination: " };
            lines.push(words(field(label, destination)));
        }
        if let Some(destination) = &file.resolved_destination {
            lines.push(words(field("Resolved destination: ", destination)));
        }
        if let Some(preview) = preview {
            lines.push(words(field("Preview: ", preview.label)));
            lines.extend(preview.body.iter().cloned().map(exact));
        }
    } else if let ApprovalOperation::Shell {
        kind,
        target,
        args,
        cwd,
        shell_type,
        ..
    } = &request.operation
    {
        lines.push(words(Line::from(Span::styled("Command:", label))));
        lines.extend(command_lines.iter().cloned().map(exact));
        lines.push(words(Line::from(vec![
            Span::styled("Operation: ", label),
            Span::styled(
                format!(
                    "{} · {}",
                    operation_kind_label(*kind),
                    display_text(target)
                ),
                value,
            ),
        ])));
        if args.is_empty() {
            lines.push(words(Line::from(vec![
                Span::styled("Arguments: ", label),
                Span::styled("(none)", value),
            ])));
        } else {
            lines.push(words(Line::from(Span::styled("Arguments:", label))));
            for arg in args {
                lines.push(exact(Line::from(Span::styled(
                    format!("  {}", display_quoted(arg)),
                    value,
                ))));
            }
        }
        lines.push(words(Line::from(vec![
            Span::styled("Shell: ", label),
            Span::styled(display_text(shell_type), value),
        ])));
        lines.push(words(Line::from(vec![
            Span::styled("Directory: ", label),
            Span::styled(display_path(cwd), value),
        ])));
    } else if let ApprovalOperation::McpTool {
        server_id,
        tool_name,
        reference,
        binding_version,
    } = &request.operation
    {
        let field = |name: &'static str, text: &str| {
            words(Line::from(vec![
                Span::styled(name, label),
                Span::styled(text.to_string(), value),
            ]))
        };
        lines.push(field("Server: ", &display_text(server_id)));
        lines.push(field("Tool: ", &display_text(tool_name)));
        lines.push(field("Reference: ", &display_text(reference)));
        lines.push(field("Binding version: ", &binding_version.to_string()));
        lines.push(words(Line::from(Span::styled(
            "Grants only this single MCP tool call once (no filesystem, shell or server-enable authority).",
            value,
        ))));
    }
    lines.push(words(Line::from(vec![
        Span::styled("Source: ", label),
        Span::styled(source.session_label(), value),
        Span::styled(" · ", value),
        Span::styled(source.agent_label(), value),
    ])));
    lines
}

fn wrap_detail_lines(source: &[DetailLine], width: usize) -> Vec<Line<'static>> {
    if width == 0 {
        return source.iter().map(|line| line.line.clone()).collect();
    }
    let mut lines = Vec::with_capacity(source.len());
    for detail in source {
        match detail.wrap {
            DetailWrap::Words => lines.extend(wrap_styled_words(&detail.line, width)),
            DetailWrap::Exact => lines.extend(wrap_styled_line(&detail.line, width)),
        }
    }
    lines
}

fn wrap_styled_words(line: &Line<'static>, width: usize) -> Vec<Line<'static>> {
    if width == 0 {
        return vec![line.clone()];
    }
    let line_style = line.style;
    let mut graphemes: Vec<(String, Style)> = Vec::new();
    for span in &line.spans {
        let style = line_style.patch(span.style);
        let source = Line::raw(span.content.as_ref());
        for grapheme in source.styled_graphemes(style) {
            graphemes.push((grapheme.symbol.to_string(), style));
        }
    }
    if graphemes.is_empty() {
        return vec![Line::from(Span::styled("", line_style))];
    }
    let widths: Vec<usize> = graphemes
        .iter()
        .map(|(symbol, _)| str_display_width(symbol))
        .collect();
    let is_space = |symbol: &str| symbol.chars().all(char::is_whitespace);
    let mut rows = Vec::new();
    let mut start = 0usize;
    while start < graphemes.len() {
        let mut end = start;
        let mut row_width = 0usize;
        let mut last_break: Option<usize> = None;
        while end < graphemes.len() {
            let grapheme_width = widths[end];
            if end > start && row_width.saturating_add(grapheme_width) > width {
                break;
            }
            row_width = row_width.saturating_add(grapheme_width);
            if is_space(&graphemes[end].0) {
                last_break = Some(end + 1);
            }
            end += 1;
        }
        if end < graphemes.len() && !is_space(&graphemes[end].0) {
            if let Some(break_at) = last_break {
                if break_at > start && break_at < end {
                    end = break_at;
                }
            }
        }
        let mut spans = Vec::new();
        for (symbol, style) in &graphemes[start..end] {
            append_styled_text(&mut spans, symbol, *style);
        }
        rows.push(Line::from(spans));
        start = end;
    }
    rows
}

fn wrap_styled_line(line: &Line<'static>, width: usize) -> Vec<Line<'static>> {
    if width == 0 {
        return vec![line.clone()];
    }
    let line_style = line.style;
    let mut rows = Vec::new();
    let mut spans: Vec<Span<'static>> = Vec::new();
    let mut row_width = 0usize;
    let mut has_content = false;
    for span in &line.spans {
        let style = line_style.patch(span.style);
        let content: &str = span.content.as_ref();
        let source_line = Line::raw(content);
        for grapheme in source_line.styled_graphemes(style) {
            let symbol = grapheme.symbol;
            let grapheme_width = str_display_width(symbol);
            if has_content && row_width.saturating_add(grapheme_width) > width {
                rows.push(Line::from(std::mem::take(&mut spans)));
                row_width = 0;
            }
            append_styled_text(&mut spans, symbol, style);
            row_width = row_width.saturating_add(grapheme_width);
            has_content = true;
        }
    }
    if has_content || spans.is_empty() {
        if spans.is_empty() && line_style != Style::default() {
            rows.push(Line::from(Span::styled("", line_style)));
        } else {
            rows.push(Line::from(spans));
        }
    } else {
        rows.push(Line::from(spans));
    }
    rows
}

fn append_styled_text(spans: &mut Vec<Span<'static>>, text: &str, style: Style) {
    if text.is_empty() {
        return;
    }
    if let Some(last) = spans.last_mut() {
        if last.style == style {
            last.content.to_mut().push_str(text);
            return;
        }
    }
    spans.push(Span::styled(text.to_string(), style));
}

fn valid_position(position: (usize, usize)) -> Option<(usize, usize)> {
    let (pos, count) = position;
    (count > 1).then(|| (pos.clamp(1, count), count))
}

fn fit_cluster(content_width: usize, candidates: &[String]) -> String {
    if content_width == 0 {
        return String::new();
    }
    let comfortable = content_width.saturating_sub(2);
    for candidate in candidates {
        if str_display_width(candidate) <= comfortable {
            return candidate.clone();
        }
    }
    for candidate in candidates {
        if str_display_width(candidate) <= content_width {
            return candidate.clone();
        }
    }
    candidates
        .last()
        .map(|candidate| truncate_to_width(candidate, content_width))
        .unwrap_or_default()
}

fn multi_queue_candidates(pos: usize, count: usize, details: bool) -> Vec<String> {
    if details {
        vec![
            format!("{pos}/{count} · Ctrl+←/→ · F2 details"),
            format!("{pos}/{count} · Ctrl+←/→ · F2"),
            format!("{pos}/{count} · Ctrl+←/→"),
            format!("{pos}/{count} · F2"),
            format!("{pos}/{count}"),
        ]
    } else {
        vec![
            format!("{pos}/{count} · Ctrl+←/→ · F2"),
            format!("{pos}/{count} · Ctrl+←/→"),
            format!("{pos}/{count} · F2"),
            format!("{pos}/{count}"),
        ]
    }
}

fn collapsed_right_text(content_width: usize, position: (usize, usize)) -> String {
    if let Some((pos, count)) = valid_position(position) {
        return fit_cluster(content_width, &multi_queue_candidates(pos, count, true));
    }
    if content_width >= 24 {
        "F2 details".to_string()
    } else if content_width >= 2 {
        "F2".to_string()
    } else {
        String::new()
    }
}

fn header_line(
    left: &str,
    location: &str,
    inner_width: usize,
    divider_color: Color,
    position: (usize, usize),
) -> Line<'static> {
    let content_width = inner_width.saturating_sub(2);
    if content_width == 0 {
        return Line::raw("");
    }
    let hint = collapsed_right_text(content_width, position);
    let hint_width = str_display_width(&hint);
    let show_hint = hint_width > 0;
    let raw_left_budget = if show_hint {
        content_width.saturating_sub(hint_width)
    } else {
        content_width
    };
    let gap = usize::from(show_hint && raw_left_budget >= 2);
    let left_budget = raw_left_budget.saturating_sub(gap);
    let left_style = Style::default()
        .fg(divider_color)
        .add_modifier(Modifier::BOLD);
    let location_style = Style::default().fg(Color::Gray);
    let left_text = {
        let text = display_text(left.trim());
        if text.is_empty() {
            "shell".to_string()
        } else {
            text
        }
    };
    let separator = " · ";
    let mut spans: Vec<Span<'static>> = Vec::new();
    let mut used = 0usize;
    if left_budget > str_display_width(separator) + 1 {
        let left_trunc = truncate_to_width(
            &left_text,
            left_budget.saturating_sub(str_display_width(separator)),
        );
        used = used.saturating_add(str_display_width(&left_trunc));
        spans.push(Span::styled(left_trunc, left_style));
        let remaining = left_budget.saturating_sub(used);
        if remaining > str_display_width(separator) + 1 {
            spans.push(Span::styled(separator.to_string(), location_style));
            used = used.saturating_add(str_display_width(separator));
            let location_text = compact_tail(location, left_budget.saturating_sub(used));
            used = used.saturating_add(str_display_width(&location_text));
            spans.push(Span::styled(location_text, location_style));
        }
    } else if left_budget > 0 {
        let text = truncate_to_width(&left_text, left_budget);
        used = used.saturating_add(str_display_width(&text));
        spans.push(Span::styled(text, left_style));
    }
    if show_hint {
        let padding = content_width.saturating_sub(used.saturating_add(hint_width));
        if padding > 0 {
            spans.push(Span::styled(" ".repeat(padding), Style::default()));
        }
        spans.push(Span::styled(hint, hint_style()));
    }
    Line::from(spans)
}

/// Clips `text` to at most `budget` display cells, appending `…` when cut.
fn clip_top_title(text: &str, budget: usize) -> String {
    if budget == 0 {
        return String::new();
    }
    let line = Line::raw(text);
    let total: usize = line
        .styled_graphemes(Style::default())
        .map(|grapheme| str_display_width(grapheme.symbol))
        .sum();
    if total <= budget {
        return text.to_string();
    }
    if budget == 1 {
        return "…".to_string();
    }
    let max_prefix = budget - 1;
    let mut output = String::new();
    let mut used = 0usize;
    for grapheme in Line::raw(text).styled_graphemes(Style::default()) {
        let grapheme_width = str_display_width(grapheme.symbol);
        if used.saturating_add(grapheme_width) > max_prefix {
            break;
        }
        output.push_str(grapheme.symbol);
        used = used.saturating_add(grapheme_width);
    }
    output.push('…');
    output
}

/// Top border of the compact approval frame, aligned with tool result frames.
///
/// `┌─ ` places the short description at the same column as an unframed tool title's
/// title, with one space on each side. Rules and corners stay in the theme divider
/// color and the description is clipped so both corners remain intact.
fn frame_top_line(description: &str, width: usize, divider_color: Color) -> Line<'static> {
    let border = Style::default().fg(divider_color);
    if width == 0 {
        return Line::raw("");
    }
    let title = display_text(description);
    if title.is_empty() || width < 6 {
        if width == 1 {
            return Line::from(Span::styled("┌", border));
        }
        return Line::from(vec![
            Span::styled("┌", border),
            Span::styled("─".repeat(width - 2), border),
            Span::styled("┐", border),
        ]);
    }
    let content_budget = width - 5;
    let fitted = clip_top_title(&title, content_budget);
    let fill = content_budget.saturating_sub(str_display_width(&fitted));
    let text_style = Style::default().fg(Color::Reset);
    let mut spans = Vec::with_capacity(5);
    spans.push(Span::styled("┌─", border));
    spans.push(Span::styled(" ", text_style));
    spans.push(Span::styled(fitted, text_style));
    spans.push(Span::styled(" ", text_style));
    if fill > 0 {
        spans.push(Span::styled("─".repeat(fill), border));
    }
    spans.push(Span::styled("┐", border));
    Line::from(spans)
}

fn inner_rule_line(width: usize, divider_color: Color) -> Line<'static> {
    let style = Style::default().fg(divider_color);
    if width == 0 {
        return Line::raw("");
    }
    if width == 1 {
        return Line::from(Span::styled("─", style));
    }
    let mut text = String::with_capacity(width);
    text.push('├');
    for _ in 0..width - 2 {
        text.push('─');
    }
    text.push('┤');
    Line::from(Span::styled(text, style))
}

pub(super) fn render(
    frame: &mut Frame,
    area: Rect,
    approval: &mut TuiApproval,
    source: &ApprovalSource,
    divider_color: Color,
    max_panel_height: usize,
    position: (usize, usize),
) {
    if approval.expanded {
        render_expanded(frame, area, approval, source, divider_color, position);
    } else {
        render_collapsed(
            frame,
            area,
            approval,
            source,
            divider_color,
            max_panel_height,
            position,
        );
    }
}

struct CollapsedLayout {
    detail_viewport: usize,
    overflow_marker: bool,
    action_rows: usize,
    header_rows: usize,
    panel_height: usize,
    scroll: usize,
    bordered: bool,
    rules: usize,
    middle_rule: bool,
    inner_width: usize,
    text_width: usize,
}

pub(super) fn collapsed_panel_height(
    approval: &mut TuiApproval,
    width: usize,
    height: usize,
    max_panel_height: usize,
) -> usize {
    if width == 0 || height == 0 {
        approval.on_empty_area();
        return 0;
    }
    collapsed_layout(approval, width, height, max_panel_height).panel_height
}

fn collapsed_layout(
    approval: &mut TuiApproval,
    width: usize,
    height: usize,
    max_panel_height: usize,
) -> CollapsedLayout {
    let max_panel = if height >= 2 { height - 1 } else { height };
    let panel_limit = max_panel.min(max_panel_height).min(height);
    if width == 0 || height == 0 || panel_limit == 0 {
        approval.scroll = 0;
        approval.detail_viewport = 0;
        approval.max_scroll = 0;
        approval.overflow = false;
        approval.compact_preview_body_visible = false;
        return CollapsedLayout {
            detail_viewport: 0,
            overflow_marker: false,
            action_rows: 0,
            header_rows: 0,
            panel_height: 0,
            scroll: 0,
            bordered: false,
            rules: 0,
            middle_rule: false,
            inner_width: 0,
            text_width: 0,
        };
    }

    let bordered = panel_limit >= MIN_BORDERED_HEIGHT && width >= MIN_BORDERED_WIDTH;
    let inner_width = if bordered {
        width.saturating_sub(2)
    } else {
        width
    };
    let text_width = if bordered {
        inner_width.saturating_sub(2)
    } else {
        inner_width
    };
    approval.ensure_compact(text_width, bordered);
    let inner_capacity = if bordered {
        panel_limit.saturating_sub(2)
    } else {
        panel_limit
    };
    let action_total = approval.action_lines(inner_width).len();
    let header_rows = usize::from(bordered && inner_capacity >= 2);

    let mut rules = 0usize;
    let mut middle_rule = false;
    if bordered {
        let rest = inner_capacity.saturating_sub(header_rows);
        if rest >= action_total.saturating_add(4) {
            rules = 2;
            middle_rule = true;
        } else if rest >= action_total.saturating_add(2) {
            rules = 1;
        }
    }

    let body_total = approval
        .compact_command
        .len()
        .saturating_add(approval.compact_operation.len())
        .saturating_add(usize::from(middle_rule));
    let reserve_body = bordered || inner_capacity >= 2;
    let reserved_body = usize::from(
        reserve_body
            && inner_capacity > header_rows.saturating_add(rules),
    );
    let action_rows = action_total.min(
        inner_capacity.saturating_sub(header_rows.saturating_add(rules).saturating_add(reserved_body)),
    );
    let body_budget =
        inner_capacity.saturating_sub(header_rows.saturating_add(rules).saturating_add(action_rows));
    let half_cap = height / 2;
    let max_detail_limit = body_total
        .min(MAX_COLLAPSED_DETAIL_ROWS)
        .min(half_cap);
    let full_viewport = max_detail_limit.min(body_budget);
    let preview_body_start = approval.compact_preview_body_offset.map(|offset| {
        approval
            .compact_command
            .len()
            .saturating_add(usize::from(middle_rule))
            .saturating_add(offset)
    });
    let overflow_marker = approval.preview.is_some()
        && body_total > full_viewport
        && preview_body_start
            .is_some_and(|start| full_viewport > start.saturating_add(1));
    let detail_viewport = full_viewport.saturating_sub(usize::from(overflow_marker));
    let compact_preview_body_visible = preview_body_start
        .is_some_and(|start| detail_viewport > start);

    let panel_height = if bordered {
        2usize
            .saturating_add(header_rows)
            .saturating_add(rules)
            .saturating_add(detail_viewport)
            .saturating_add(usize::from(overflow_marker))
            .saturating_add(action_rows)
    } else {
        detail_viewport
            .saturating_add(usize::from(overflow_marker))
            .saturating_add(action_rows)
    }
    .min(panel_limit);

    let max_scroll = body_total.saturating_sub(detail_viewport);
    let scroll = approval.scroll.min(max_scroll);
    let overflow = body_total > detail_viewport;
    approval.scroll = scroll;
    approval.detail_viewport = detail_viewport;
    approval.max_scroll = max_scroll;
    approval.overflow = overflow;
    approval.compact_preview_body_visible = compact_preview_body_visible;
    CollapsedLayout {
        detail_viewport,
        overflow_marker,
        action_rows,
        header_rows,
        panel_height,
        scroll,
        bordered,
        rules,
        middle_rule,
        inner_width,
        text_width,
    }
}

fn render_collapsed(
    frame: &mut Frame,
    area: Rect,
    approval: &mut TuiApproval,
    source: &ApprovalSource,
    divider_color: Color,
    max_panel_height: usize,
    position: (usize, usize),
) {
    let width = usize::from(area.width);
    let height = usize::from(area.height);
    if width == 0 || height == 0 {
        approval.on_empty_area();
        return;
    }
    approval.sync_source(source);
    let layout = collapsed_layout(approval, width, height, max_panel_height);
    approval.visible = layout.panel_height > 0;
    if layout.panel_height == 0 {
        return;
    }

    let panel_y = area
        .y
        .saturating_add((height.saturating_sub(layout.panel_height)) as u16);
    let clear_rect = Rect::new(area.x, panel_y, area.width, layout.panel_height as u16);
    frame.render_widget(Clear, clear_rect);
    let box_rect = Rect::new(area.x, panel_y, area.width, layout.panel_height as u16);
    let border_style = Style::default().fg(divider_color);

    let inner_rect = if layout.bordered {
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(border_style);
        frame.render_widget(block, box_rect);
        frame.render_widget(
            Paragraph::new(frame_top_line(
                &approval.request.description,
                usize::from(box_rect.width),
                divider_color,
            )),
            Rect::new(box_rect.x, box_rect.y, box_rect.width, 1),
        );
        Rect::new(
            box_rect.x.saturating_add(1),
            box_rect.y.saturating_add(1),
            box_rect.width.saturating_sub(2),
            box_rect.height.saturating_sub(2),
        )
    } else {
        Rect::new(area.x, panel_y, area.width, layout.panel_height as u16)
    };

    let mut y = inner_rect.y;
    if layout.header_rows > 0 {
        let (left, location) = approval.header_parts();
        let header = header_line(
            &left,
            &location,
            layout.inner_width,
            divider_color,
            position,
        );
        frame.render_widget(
            Paragraph::new(header),
            Rect::new(
                inner_rect.x.saturating_add(1),
                y,
                layout.text_width as u16,
                1,
            ),
        );
        y = y.saturating_add(1);
    }
    if layout.rules >= 2 {
        frame.render_widget(
            Paragraph::new(inner_rule_line(usize::from(box_rect.width), divider_color)),
            Rect::new(box_rect.x, y, box_rect.width, 1),
        );
        y = y.saturating_add(1);
    }
    let body_x = if layout.bordered {
        inner_rect.x.saturating_add(1)
    } else {
        inner_rect.x
    };
    if layout.detail_viewport > 0 {
        let command_count = approval.compact_command.len();
        let operation_count = approval.compact_operation.len();
        let middle_rule = layout.middle_rule;
        let body_total = command_count
            .saturating_add(operation_count)
            .saturating_add(usize::from(middle_rule));
        let start = layout.scroll;
        for offset in 0..layout.detail_viewport {
            let index = start.saturating_add(offset);
            if index >= body_total {
                break;
            }
            let row_y = y.saturating_add(offset as u16);
            if middle_rule && index == command_count {
                frame.render_widget(
                    Paragraph::new(inner_rule_line(
                        usize::from(box_rect.width),
                        divider_color,
                    )),
                    Rect::new(box_rect.x, row_y, box_rect.width, 1),
                );
                continue;
            }
            let line = if index < command_count {
                approval.compact_command[index].clone()
            } else {
                let operation_index =
                    index.saturating_sub(command_count.saturating_add(usize::from(middle_rule)));
                approval.compact_operation[operation_index].clone()
            };
            frame.render_widget(
                Paragraph::new(line),
                Rect::new(body_x, row_y, layout.text_width as u16, 1),
            );
        }
        y = y.saturating_add(layout.detail_viewport as u16);
    }
    if layout.overflow_marker {
        frame.render_widget(
            Paragraph::new(overflow_marker_line(layout.text_width)),
            Rect::new(body_x, y, layout.text_width as u16, 1),
        );
        y = y.saturating_add(1);
    }
    if layout.rules >= 1 {
        frame.render_widget(
            Paragraph::new(inner_rule_line(usize::from(box_rect.width), divider_color)),
            Rect::new(box_rect.x, y, box_rect.width, 1),
        );
        y = y.saturating_add(1);
    }
    if layout.action_rows > 0 {
        let lines = approval.visible_action_lines(layout.inner_width, layout.action_rows);
        if !lines.is_empty() {
            frame.render_widget(
                Paragraph::new(lines),
                Rect::new(inner_rect.x, y, inner_rect.width, layout.action_rows as u16),
            );
        }
    }
}

fn expanded_header_lines(
    width: usize,
    position: (usize, usize),
    title: &'static str,
) -> Vec<Line<'static>> {
    let Some((pos, count)) = valid_position(position) else {
        return wrap_styled_line(
            &Line::from(Span::styled(title, title_style())),
            width,
        );
    };
    let cluster = fit_cluster(width, &multi_queue_candidates(pos, count, false));
    let title_width = str_display_width(title);
    let cluster_width = str_display_width(&cluster);
    if title_width
        .saturating_add(cluster_width)
        .saturating_add(1)
        <= width
    {
        let gap = width.saturating_sub(title_width.saturating_add(cluster_width));
        return vec![Line::from(vec![
            Span::styled(title.to_string(), title_style()),
            Span::styled(" ".repeat(gap), Style::default()),
            Span::styled(cluster, hint_style()),
        ])];
    }
    let mut lines = wrap_styled_line(
        &Line::from(Span::styled(title, title_style())),
        width,
    );
    if width >= cluster_width {
        let padding = width.saturating_sub(cluster_width);
        lines.push(Line::from(vec![
            Span::styled(" ".repeat(padding), Style::default()),
            Span::styled(cluster, hint_style()),
        ]));
    } else {
        lines.push(Line::from(Span::styled(
            truncate_to_width(&cluster, width),
            hint_style(),
        )));
    }
    lines
}

fn render_expanded(
    frame: &mut Frame,
    area: Rect,
    approval: &mut TuiApproval,
    source: &ApprovalSource,
    divider_color: Color,
    position: (usize, usize),
) {
    let content = horizontal_content_area(area);
    let width = usize::from(content.width);
    let height = usize::from(area.height);
    if width == 0 || height == 0 {
        approval.on_empty_area();
        return;
    }
    approval.visible = true;
    approval.sync_source(source);
    approval.ensure_wrapped(width);
    let total_details = approval.wrapped_lines.len();

    let header_lines = expanded_header_lines(width, position, approval.expanded_title());
    let footer_source = Line::from(Span::styled(popup_hint(width), hint_style()));
    let footer_lines = wrap_styled_line(&footer_source, width);
    let layout = popup_vertical_layout(height, header_lines.len(), footer_lines.len());

    approval.popup_viewport = layout.body_height;
    let max_scroll = total_details.saturating_sub(layout.body_height);
    approval.popup_max_scroll = max_scroll;
    let popup_scroll = approval.popup_scroll.min(max_scroll);
    approval.popup_scroll = popup_scroll;

    frame.render_widget(Clear, area);

    if layout.header_height > 0 {
        let header_area = Rect::new(content.x, area.y, content.width, layout.header_height as u16);
        let visible: Vec<Line<'static>> = header_lines
            .into_iter()
            .take(layout.header_height)
            .collect();
        frame.render_widget(Paragraph::new(visible), header_area);
    }
    if layout.top_separator_height > 0 {
        let separator_y = area.y.saturating_add(layout.header_height as u16);
        render_divider_bar(
            frame,
            Rect::new(
                area.x,
                separator_y,
                area.width,
                layout.top_separator_height as u16,
            ),
            divider_color,
        );
    }
    let body_y = area
        .y
        .saturating_add((layout.header_height + layout.top_separator_height) as u16);
    if layout.bottom_separator_height > 0 {
        let separator_y = body_y.saturating_add(layout.body_height as u16);
        render_divider_bar(
            frame,
            Rect::new(
                area.x,
                separator_y,
                area.width,
                layout.bottom_separator_height as u16,
            ),
            divider_color,
        );
    }
    if layout.body_height > 0 {
        let start = popup_scroll;
        let visible: Vec<Line<'static>> = approval
            .wrapped_lines
            .iter()
            .skip(start)
            .take(layout.body_height)
            .cloned()
            .collect();
        let body_area = Rect::new(content.x, body_y, content.width, layout.body_height as u16);
        frame.render_widget(Paragraph::new(visible), body_area);
    }
    if layout.footer_height > 0 {
        let footer_y = area
            .y
            .saturating_add((height.saturating_sub(layout.footer_height)) as u16);
        let footer_area = Rect::new(
            content.x,
            footer_y,
            content.width,
            layout.footer_height as u16,
        );
        let visible: Vec<Line<'static>> = footer_lines
            .into_iter()
            .take(layout.footer_height)
            .collect();
        frame.render_widget(Paragraph::new(visible), footer_area);
    }
}

#[cfg(test)]
mod virtual_tests {
    use super::*;
    use rcode_protocol::{AgentId, FileOperation, SessionId, TurnId};

    fn preview_request(
        action: FileOperation,
        path: &str,
        preview: Option<FileApprovalPreview>,
    ) -> ApprovalRequest {
        let operation = if path.contains("://") {
            ApprovalOperation::VirtualFile {
                action,
                path: path.into(),
                destination: None,
            }
        } else {
            ApprovalOperation::File {
                action,
                workspace_root: "/work".into(),
                path: path.into(),
                resolved_path: format!("/work/{path}").into(),
                destination: None,
                resolved_destination: None,
            }
        };
        ApprovalRequest {
            request_id: "request".into(),
            session_id: SessionId::new("session"),
            agent_id: AgentId::new("agent"),
            turn_id: TurnId::new("turn"),
            call_id: "call".into(),
            description: "preview".into(),
            operation,
            preview,
        }
    }

    fn line_text(line: &Line<'_>) -> String {
        line.spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect()
    }

    fn detail_texts(approval: &TuiApproval) -> Vec<String> {
        approval
            .detail_source
            .iter()
            .map(|detail| line_text(&detail.line))
            .collect()
    }

    fn preview_body_rows_after_label(approval: &TuiApproval, label: &str) -> Vec<String> {
        let rows = detail_texts(approval);
        let index = rows
            .iter()
            .position(|row| row == label)
            .unwrap_or_else(|| panic!("missing preview label {label:?} in {rows:?}"));
        let end = rows[index + 1..]
            .iter()
            .position(|row| row.starts_with("Source: "))
            .map(|offset| index + 1 + offset)
            .unwrap_or(rows.len());
        rows[index + 1..end].to_vec()
    }

    #[test]
    fn virtual_move_details_are_inert_and_have_no_disk_fields() {
        let request = ApprovalRequest {
            request_id: "request".into(),
            session_id: SessionId::new("session"),
            agent_id: AgentId::new("agent"),
            turn_id: TurnId::new("turn"),
            call_id: "call".into(),
            description: "move".into(),
            operation: ApprovalOperation::VirtualFile {
                action: FileOperation::Edit,
                path: "notes://source\u{1b}[2J".into(),
                destination: Some("notes://destination".into()),
            },
            preview: None,
        };
        let approval = TuiApproval::new(request, true);
        assert_eq!(approval.header_parts().1, "Virtual target");
        let text = approval.detail_source.iter().flat_map(|line| &line.line.spans)
            .map(|span| span.content.as_ref()).collect::<String>();
        assert!(text.contains("Virtual path: notes://source\\u{1b}[2J"));
        assert!(text.contains("Virtual destination: notes://destination"));
        assert!(!text.contains('\u{1b}'));
        assert!(!text.contains("Workspace:"));
        assert!(!text.contains("Resolved"));
    }

    #[test]
    fn mcp_tool_panel_is_inert_compact_and_has_no_disk_fields() {
        let request = ApprovalRequest {
            request_id: "request".into(),
            session_id: SessionId::new("session"),
            agent_id: AgentId::new("agent"),
            turn_id: TurnId::new("turn"),
            call_id: "call".into(),
            description: "remote call".into(),
            operation: ApprovalOperation::McpTool {
                server_id: "srv\u{1b}[2J".into(),
                tool_name: "search".into(),
                reference: "mcp://tools/0123456789abcdef0123456789abcdef".into(),
                binding_version: 7,
            },
            preview: None,
        };
        let mut approval = TuiApproval::new(request, true);
        assert_eq!(approval.header_parts(), ("MCP tool".to_string(), "srv\\u{1b}[2J".to_string()));
        assert_eq!(approval.expanded_title(), "MCP tool approval · full details");
        assert!(approval.preview.is_none());
        approval.ensure_compact(80, true);
        let compact = approval
            .compact_command
            .iter()
            .chain(approval.compact_operation.iter())
            .map(line_text)
            .collect::<Vec<_>>()
            .join("\n");
        let detail = detail_texts(&approval).join("\n");
        for text in [&compact, &detail] {
            assert!(text.contains("MCP tool call · search") || text.contains("Tool: search"), "{text}");
            assert!(text.contains("srv\\u{1b}[2J"), "{text}");
            assert!(text.contains("mcp://tools/0123456789abcdef0123456789abcdef"), "{text}");
            assert!(text.contains("Binding version: 7"), "{text}");
            assert!(!text.contains('\u{1b}'));
            assert!(!text.contains("Workspace:"));
            assert!(!text.contains("Resolved"));
        }
    }

    #[test]
    fn write_preview_is_compact_complete_and_preserves_whitespace() {
        let long = "x".repeat(200);
        let content = format!(
            "[config_loader]\nwatch_enabled = true  \n\n  indented = 1 # note\n{long}\n"
        );
        let request = preview_request(
            FileOperation::Write,
            "config://global/batch",
            Some(FileApprovalPreview::Write {
                content: content.clone(),
            }),
        );
        let mut approval = TuiApproval::new(request, true);
        let expected_lines: Vec<String> =
            content.split('\n').map(str::to_string).collect();
        assert_eq!(
            preview_body_rows_after_label(&approval, "Preview: Proposed write"),
            expected_lines,
            "full details preserve whitespace, blanks and trailing empty lines"
        );
        assert!(
            approval
                .preview
                .as_ref()
                .unwrap()
                .body
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.style.fg == Some(Color::Yellow)),
            "config://global/batch TOML tokens are highlighted when enabled"
        );

        let mut unhighlighted = TuiApproval::new(
            preview_request(
                FileOperation::Write,
                "config://global/batch",
                Some(FileApprovalPreview::Write {
                    content: content.clone(),
                }),
            ),
            false,
        );
        assert!(
            unhighlighted
                .preview
                .as_ref()
                .unwrap()
                .body
                .iter()
                .flat_map(|line| &line.spans)
                .all(|span| span.style.fg.is_none()),
            "disabled syntax highlighting uses the plain fallback"
        );
        unhighlighted.set_highlight(true);
        assert!(
            unhighlighted
                .preview
                .as_ref()
                .unwrap()
                .body
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.style.fg == Some(Color::Yellow)),
            "set_highlight rebuilds preview styles"
        );

        approval.ensure_compact(24, true);
        let compact = approval
            .compact_operation
            .iter()
            .map(line_text)
            .collect::<Vec<_>>();
        let label_index = compact
            .iter()
            .position(|row| row == "Preview: Proposed write")
            .expect("compact preview label");
        assert!(
            compact[label_index + 1..]
                .iter()
                .any(|row| row.contains("[config_loader]")),
            "compact view immediately shows proposed body rows: {compact:?}"
        );

        approval.ensure_wrapped(20);
        let wrapped = approval
            .wrapped_lines
            .iter()
            .map(line_text)
            .collect::<Vec<_>>();
        assert_eq!(
            wrapped.iter().map(|row| row.matches('x').count()).sum::<usize>(),
            200,
            "very long lines keep their entire content in scrollable details"
        );
    }

    #[test]
    fn project_batch_previews_highlight_toml_and_legacy_batch_stays_plain() {
        let content = "[config_loader]\nwatch_enabled = true\ndebounce_ms = 200\n".to_string();
        for path in [
            "config://global/batch",
            "config://project/shared/batch",
            "config://project/local/batch",
        ] {
            assert_eq!(path_language_token(path), Some("toml".to_string()));
            let approval = TuiApproval::new(
                preview_request(
                    FileOperation::Write,
                    path,
                    Some(FileApprovalPreview::Write {
                        content: content.clone(),
                    }),
                ),
                true,
            );
            assert!(
                approval
                    .preview
                    .as_ref()
                    .unwrap()
                    .body
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.style.fg == Some(Color::Yellow)),
                "{path} batch preview uses TOML token styling"
            );
        }

        assert_eq!(path_language_token("config://batch"), None);
        let legacy = TuiApproval::new(
            preview_request(
                FileOperation::Write,
                "config://batch",
                Some(FileApprovalPreview::Write { content }),
            ),
            true,
        );
        assert!(
            legacy
                .preview
                .as_ref()
                .unwrap()
                .body
                .iter()
                .flat_map(|line| &line.spans)
                .all(|span| span.style.fg.is_none()),
            "retired legacy batch URI no longer selects TOML highlighting"
        );
    }

    #[test]
    fn write_preview_uses_file_extension_and_raw_fallback() {
        let json = TuiApproval::new(
            preview_request(
                FileOperation::Write,
                "src/data.json",
                Some(FileApprovalPreview::Write {
                    content: "{\"key\": true}".into(),
                }),
            ),
            true,
        );
        assert!(
            json.preview
                .as_ref()
                .unwrap()
                .body
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.style.fg == Some(Color::Yellow)),
            "recognized file extension gets syntax highlighting"
        );
        let unknown = TuiApproval::new(
            preview_request(
                FileOperation::Write,
                "src/data.unknownext",
                Some(FileApprovalPreview::Write {
                    content: "{\"key\": true}".into(),
                }),
            ),
            true,
        );
        assert!(
            unknown
                .preview
                .as_ref()
                .unwrap()
                .body
                .iter()
                .flat_map(|line| &line.spans)
                .all(|span| span.style.fg.is_none()),
            "unknown file extension uses the raw fallback"
        );
    }

    #[test]
    fn empty_write_preview_keeps_label_and_one_blank_body_row() {
        let request = preview_request(
            FileOperation::Write,
            "empty.txt",
            Some(FileApprovalPreview::Write {
                content: String::new(),
            }),
        );
        let mut approval = TuiApproval::new(request, true);
        assert_eq!(
            preview_body_rows_after_label(&approval, "Preview: Proposed write"),
            vec![String::new()]
        );
        approval.ensure_compact(40, true);
        let compact = approval
            .compact_operation
            .iter()
            .map(line_text)
            .collect::<Vec<_>>();
        let label_index = compact
            .iter()
            .position(|row| row == "Preview: Proposed write")
            .expect("compact preview label for empty content");
        assert_eq!(compact.get(label_index + 1).map(String::as_str), Some(""));
    }

    #[test]
    fn read_edit_and_preimage_previews_keep_distinct_labels_and_modes() {
        let default_read = TuiApproval::new(
            preview_request(
                FileOperation::Read,
                "src/data.rs",
                Some(FileApprovalPreview::Read {
                    start_line: None,
                    end_line: None,
                    start_char: None,
                    end_char: None,
                    default_read_chars: 8000,
                    content: None,
                }),
            ),
            true,
        );
        assert_eq!(
            preview_body_rows_after_label(&default_read, "Preview: Read (default selection)"),
            vec!["First 8,000 characters".to_string()]
        );

        for count in [12500, 0] {
            let custom = TuiApproval::new(
                preview_request(
                    FileOperation::Read,
                    "src/data.rs",
                    Some(FileApprovalPreview::Read {
                        start_line: None,
                        end_line: None,
                        start_char: None,
                        end_char: None,
                        default_read_chars: count,
                        content: None,
                    }),
                ),
                true,
            );
            let body = preview_body_rows_after_label(
                &custom,
                "Preview: Read (default selection)",
            )
            .join(" ");
            assert!(!body.contains("8,000"), "{body}");
            assert!(!body.contains("First 0 characters"), "{body}");
            if count == 12500 {
                assert!(body.contains("12500"), "{body}");
            } else {
                assert!(body.contains("disabled"), "{body}");
            }
        }

        let explicit_read = TuiApproval::new(
            preview_request(
                FileOperation::Read,
                "src/data.rs",
                Some(FileApprovalPreview::Read {
                    start_line: Some(2),
                    end_line: Some(5),
                    start_char: None,
                    end_char: None,
                    default_read_chars: 12500,
                    content: None,
                }),
            ),
            true,
        );
        assert_eq!(
            preview_body_rows_after_label(&explicit_read, "Preview: Read (explicit range)"),
            vec!["Inclusive bounds: start_line 2, end_line 5".to_string()]
        );

        let preimage = TuiApproval::new(
            preview_request(
                FileOperation::Edit,
                "src/data.rs",
                Some(FileApprovalPreview::EditPreimage),
            ),
            true,
        );
        assert_eq!(
            preview_body_rows_after_label(&preimage, "Preview: Edit preimage"),
            vec!["Full read of the current file before editing".to_string()]
        );

        let edit = TuiApproval::new(
            preview_request(
                FileOperation::Edit,
                "src/data.json",
                Some(FileApprovalPreview::Edit {
                    mode: "replace".into(),
                    changes: "{\"old\":\"value\",\"new\":true}".into(),
                }),
            ),
            true,
        );
        let rows =
            preview_body_rows_after_label(&edit, "Preview: Proposed edit");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0], "Mode: replace");
        assert!(
            edit.preview
                .as_ref()
                .unwrap()
                .body
                .iter()
                .skip(1)
                .flat_map(|line| &line.spans)
                .any(|span| span.style.fg == Some(Color::Yellow)),
            "JSON edit mode changes use syntax highlighting"
        );

        let hashline = TuiApproval::new(
            preview_request(
                FileOperation::Edit,
                "src/data.rs",
                Some(FileApprovalPreview::Edit {
                    mode: "hashline".into(),
                    changes: "  raw edit instruction".into(),
                }),
            ),
            true,
        );
        assert!(
            hashline
                .preview
                .as_ref()
                .unwrap()
                .body
                .iter()
                .flat_map(|line| &line.spans)
                .all(|span| span.style.fg.is_none()),
            "unrecognized edit formats use the raw fallback"
        );
    }

    #[test]
    fn preview_controls_are_inert_and_markup_stays_literal() {
        let request = preview_request(
            FileOperation::Write,
            "notes.txt",
            Some(FileApprovalPreview::Write {
                content: "a\u{1b}[2J {bold}\tindent\r\nline2".into(),
            }),
        );
        let approval = TuiApproval::new(request, true);
        let rows = preview_body_rows_after_label(&approval, "Preview: Proposed write");
        assert_eq!(
            rows,
            vec![
                "a\\u{1b}[2J {bold}\\u{9}indent\\u{d}".to_string(),
                "line2".to_string(),
            ]
        );
        let body = rows.join("\n");
        assert!(!body.contains('\u{1b}'));
        assert!(!body.contains('\t'));
        assert!(!body.contains('\r'));
        assert!(body.contains("{bold}"));

        let escaped = TuiApproval::new(
            preview_request(
                FileOperation::Write,
                "notes.txt",
                Some(FileApprovalPreview::Write {
                    content: "literal \\u{1b} and \\ path".into(),
                }),
            ),
            true,
        );
        assert_eq!(
            preview_body_rows_after_label(&escaped, "Preview: Proposed write"),
            vec!["literal \\\\u{1b} and \\\\ path".to_string()],
            "literal backslashes double for reversible escaped output"
        );
    }

    #[test]
    fn compact_preview_reserves_body_row_and_keeps_small_screen_f2_cue() {
        let content = (1..=30)
            .map(|index| format!("body-{index:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        let request = preview_request(
            FileOperation::Write,
            "src/data.json",
            Some(FileApprovalPreview::Write { content }),
        );
        let mut approval = TuiApproval::new(request.clone(), true);
        let layout = collapsed_layout(&mut approval, 80, 13, 12);
        let start = approval.compact_command.len()
            + usize::from(layout.middle_rule)
            + approval.compact_preview_body_offset.unwrap();
        assert!(
            layout.detail_viewport > start,
            "80x18 compact view keeps at least one preview body row"
        );

        let mut small = TuiApproval::new(request, true);
        let layout = collapsed_layout(&mut small, 80, 6, 5);
        assert!(!layout.bordered);
        let compact = small
            .compact_operation
            .iter()
            .map(line_text)
            .collect::<Vec<_>>();
        assert!(
            compact.iter().any(|row| row.contains("F2 details")),
            "unbordered small screen keeps an F2 cue: {compact:?}"
        );
        let start = small.compact_command.len()
            + small.compact_preview_body_offset.unwrap();
        assert!(
            layout.detail_viewport > start,
            "unbordered small screen shows the first preview body row when possible"
        );
    }

    #[test]
    fn compact_preview_overflow_marker_reaches_all_content() {
        let content = (1..=40)
            .map(|index| format!("line {index:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        let request = preview_request(
            FileOperation::Write,
            "notes.txt",
            Some(FileApprovalPreview::Write { content }),
        );
        let mut approval = TuiApproval::new(request, true);
        let layout = collapsed_layout(&mut approval, 60, 24, 23);
        assert!(layout.overflow_marker);
        assert!(approval.overflow);
        assert!(layout.detail_viewport >= 1);
        assert!(approval.max_scroll > 0);
        let body_total = approval.compact_command.len()
            + approval.compact_operation.len()
            + usize::from(layout.middle_rule);
        assert_eq!(
            usize::from(approval.max_scroll) + layout.detail_viewport,
            body_total
        );
        approval.scroll = approval.max_scroll;
        let layout = collapsed_layout(&mut approval, 60, 24, 23);
        assert_eq!(
            usize::from(layout.scroll) + layout.detail_viewport,
            body_total
        );
        assert_eq!(
            line_text(&overflow_marker_line(80)),
            "… more (F2 details)"
        );
        assert_eq!(line_text(&overflow_marker_line(10)), "… more");
    }
}
