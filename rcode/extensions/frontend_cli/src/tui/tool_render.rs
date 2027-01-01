//! Shared visual projection for tool rows (`PROTO-API-13`, `CLI-API-10`).
//!
//! A tool projects to a normal (unframed) header row, optionally followed by a
//! bounded provider preview. When provider result Markdown segments are present, they
//! render inside one four-sided frame spanning the full transcript surface, separated
//! from one another by horizontal dividers. The shared frame's top edge embeds the
//! header after replacing the status glyph with the
//! aligned `┌─ ` prefix (`┌─ title · status ──┐`). Every corner and rule uses the
//! neutral frame color without inheriting tool styles, while header text keeps its
//! own styles. Frame bodies reserve one space inside each vertical border where
//! width permits, while unframed headers, previews and rewrite notices keep the
//! ordinary transcript inset. Markdown rows reuse the transcript projection so
//! tables, code blocks and quotes keep their layout and styles.

use crate::config::ToolResultMode;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use rcode_protocol::{ToolPresentationStatus, ToolPreview};

use super::markdown::{Item, RenderedBlock};
use super::transcript_reading::TranscriptLayout;
use super::{
    owned_row_spans, str_display_width, wrap_row_visual_lines, wrap_str_verbatim, wrap_str_words,
    StyledText,
};

/// One visual row of a tool projection.
///
/// `(0, 0)` is the header row (unframed header or the framed top edge). Body rows
/// use increasing `source_line` values starting at `1`; wrapped rows of one logical
/// body line share its `source_line` with contiguous `visual_row` values from `0`.
pub(super) struct ToolVisualRow {
    pub(super) line: Line<'static>,
    pub(super) source_line: usize,
    pub(super) visual_row: usize,
    /// True for four-sided frame rows, which paint edge-to-edge across the
    /// transcript surface instead of inside the ordinary content inset.
    pub(super) full_width: bool,
}

/// Default number of leading wrapped result rows kept in brief mode when the
/// provider supplies no line hint (`CLI-API-10`).
const DEFAULT_BRIEF_RESULT_LINES: usize = 4;

/// Explicit omission row appended when brief mode clips later result rows.
const BRIEF_OMISSION_MARKER: &str = "... (enter `/toolresult full` to show more)";

fn body_row_cap(result_mode: ToolResultMode, result_max_lines: Option<u16>) -> Option<usize> {
    match result_mode {
        ToolResultMode::Brief => Some(usize::from(
            result_max_lines
                .unwrap_or(DEFAULT_BRIEF_RESULT_LINES as u16)
                .max(1),
        )),
        ToolResultMode::Full | ToolResultMode::Hidden => None,
    }
}

/// One rendered result segment borrowing its parsed Markdown block (`CLI-API-10`).
pub(super) struct ToolResultSegmentBody<'a> {
    pub max_lines: Option<u16>,
    pub rendered: &'a RenderedBlock,
}

/// Whether the rendered visible result body contains `reason` after applying the
/// active result mode and per-segment brief-mode clipping (`PROTO-API-13`, `CLI-API-10`).
pub(super) fn result_body_shows_reason(
    segments: &[ToolResultSegmentBody<'_>],
    result_mode: ToolResultMode,
    layout: TranscriptLayout,
    highlight: bool,
    reason: &str,
) -> bool {
    if result_mode == ToolResultMode::Hidden {
        return false;
    }
    let normalized_reason = normalize_visible_text(reason);
    if normalized_reason.is_empty() {
        return false;
    }
    let width = layout.frame_width;
    if width < 2 {
        return false;
    }
    let inner_padding = usize::from(width >= 5);
    let interior = width
        .saturating_sub(2)
        .saturating_sub(inner_padding.saturating_mul(2));
    if interior == 0 {
        return false;
    }
    segments.iter().any(|segment| {
        let rows = shorten_result_rows(
            result_visual_rows(segment.rendered, interior, highlight),
            body_row_cap(result_mode, segment.max_lines),
        );
        rows_show_reason(rows, interior, &normalized_reason)
    })
}

fn rows_show_reason(
    rows: Vec<(Vec<Span<'static>>, usize)>,
    interior: usize,
    normalized_reason: &str,
) -> bool {
    let mut row_texts = Vec::with_capacity(rows.len());
    for (spans, _) in rows {
        let raw_text = spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect::<String>();
        if raw_text == BRIEF_OMISSION_MARKER {
            continue;
        }
        let fitted = if spans_width(&spans) > interior {
            truncate_spans_end(&spans, interior)
        } else {
            spans
        };
        let text = fitted
            .iter()
            .map(|span| span.content.as_ref())
            .collect::<String>();
        let normalized = normalize_visible_text(&text);
        if normalized.contains(&normalized_reason) {
            return true;
        }
        row_texts.push(normalized);
    }
    if row_texts.is_empty() {
        return false;
    }
    let direct = row_texts.concat();
    if direct.contains(&normalized_reason) {
        return true;
    }
    if row_texts.len() > 1 && row_texts.join(" ").contains(&normalized_reason) {
        return true;
    }
    let compact_reason = normalized_reason
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect::<String>();
    let compact_visible = direct
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect::<String>();
    compact_visible.contains(&compact_reason)
}

fn normalize_visible_text(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn result_body_rows(
    result: &RenderedBlock,
    interior: usize,
    highlight: bool,
    row_cap: Option<usize>,
) -> Vec<(Vec<Span<'static>>, usize)> {
    shorten_result_rows(result_visual_rows(result, interior, highlight), row_cap)
        .into_iter()
        .map(|(spans, group)| {
            let fitted = if spans_width(&spans) > interior {
                truncate_spans_end(&spans, interior)
            } else {
                spans
            };
            (fitted, group)
        })
        .collect()
}

/// Client-side result projection for one tool invocation (`PROTO-API-13`, `CLI-API-10`).
pub(super) struct ToolRenderProjection<'a> {
    pub(super) results: &'a [ToolResultSegmentBody<'a>],
    pub(super) result_mode: ToolResultMode,
    pub(super) settled: bool,
    pub(super) rewritten: bool,
}

pub(super) fn render_tool_layout(
    header: &StyledText,
    preview: Option<&ToolPreview>,
    projection: ToolRenderProjection<'_>,
    layout: TranscriptLayout,
    highlight: bool,
) -> Vec<ToolVisualRow> {
    if layout.frame_width == 0 && layout.content_width == 0 {
        return Vec::new();
    }
    let TranscriptLayout {
        content_width,
        frame_width,
    } = layout;
    let ToolRenderProjection {
        results,
        result_mode,
        settled,
        rewritten,
    } = projection;
    let header_spans = sanitize_spans(owned_header_spans(header));
    let has_result = !results.is_empty() || settled;
    let mut rows = if !results.is_empty() && result_mode != ToolResultMode::Hidden {
        render_framed(&header_spans, results, frame_width, highlight, result_mode)
    } else {
        let mut rows = Vec::new();
        for (visual_row, line) in header_lines(&header_spans, content_width)
            .into_iter()
            .enumerate()
        {
            rows.push(ToolVisualRow {
                line,
                source_line: 0,
                visual_row,
                full_width: false,
            });
        }
        // A hidden final frame must never fall back to a stale running preview.
        if !has_result {
            if let Some(preview) = preview {
                let body = preview_lines(preview, content_width);
                rows.extend(assign_body_anchors(body, 1, false));
            }
        }
        rows
    };
    append_rewrite_notice(&mut rows, rewritten, content_width);
    rows
}

#[cfg(test)]
pub(super) fn render_tool_with(
    header: &StyledText,
    preview: Option<&ToolPreview>,
    projection: ToolRenderProjection<'_>,
    width: usize,
    highlight: bool,
) -> Vec<ToolVisualRow> {
    render_tool_layout(
        header,
        preview,
        projection,
        TranscriptLayout::uniform(width),
        highlight,
    )
}

#[cfg(test)]
fn render_tool(
    header: &StyledText,
    preview: Option<&ToolPreview>,
    result: Option<&RenderedBlock>,
    width: usize,
    highlight: bool,
) -> Vec<ToolVisualRow> {
    let body = result.map(|rendered| ToolResultSegmentBody {
        max_lines: None,
        rendered,
    });
    render_tool_with(
        header,
        preview,
        ToolRenderProjection {
            results: body.as_slice(),
            result_mode: ToolResultMode::Full,
            settled: result.is_some(),
            rewritten: false,
        },
        width,
        highlight,
    )
}

fn append_rewrite_notice(rows: &mut Vec<ToolVisualRow>, rewritten: bool, width: usize) {
    if !rewritten || width == 0 {
        return;
    }
    let source_line = rows
        .last()
        .map_or(0, |row| row.source_line.saturating_add(1));
    let style = Style::default().fg(Color::Yellow);
    let spans = vec![Span::styled(
        crate::display::TOOL_REWRITE_NOTICE.to_string(),
        style,
    )];
    let clipped = truncate_spans_end(&spans, width);
    rows.push(ToolVisualRow {
        line: Line::from(clipped),
        source_line,
        visual_row: 0,
        full_width: false,
    });
}

/// Assigns body anchors in emitted order. Entries with the same group come from
/// wrapped rows of one logical line and share a `source_line`.
fn assign_body_anchors(
    entries: Vec<(Line<'static>, usize)>,
    start_source_line: usize,
    full_width: bool,
) -> Vec<ToolVisualRow> {
    let mut rows = Vec::with_capacity(entries.len());
    let mut source_line = start_source_line;
    let mut previous_group: Option<usize> = None;
    let mut visual_row = 0usize;
    for (line, group) in entries {
        if previous_group == Some(group) {
            visual_row += 1;
        } else {
            if previous_group.is_some() {
                source_line += 1;
            }
            previous_group = Some(group);
            visual_row = 0;
        }
        rows.push(ToolVisualRow {
            line,
            source_line,
            visual_row,
            full_width,
        });
    }
    rows
}

fn owned_header_spans(header: &StyledText) -> Vec<Span<'static>> {
    header
        .spans()
        .map(|span| Span::styled(span.content.as_ref().to_string(), span.style))
        .collect()
}

fn is_terminal_control(character: char) -> bool {
    let code = character as u32;
    code < 0x20 || (0x7f..=0x9f).contains(&code)
}

fn push_sanitized(output: &mut String, character: char) {
    match character {
        '\t' => {
            for _ in 0..4 {
                output.push(' ');
            }
        }
        character if is_terminal_control(character) => {
            let code = character as u32;
            if code < 0x20 {
                output.push(char::from_u32(0x2400 + code).unwrap_or('\u{FFFD}'));
            } else if code == 0x7f {
                output.push('\u{2421}');
            } else {
                output.push('\u{FFFD}');
            }
        }
        character => output.push(character),
    }
}

fn push_span(spans: &mut Vec<Span<'static>>, text: &str, style: Style) {
    if text.is_empty() {
        return;
    }
    if let Some(last) = spans.last_mut() {
        if last.style == style {
            let mut merged = last.content.to_string();
            merged.push_str(text);
            last.content = merged.into();
            return;
        }
    }
    spans.push(Span::styled(text.to_string(), style));
}

fn sanitize_spans(spans: Vec<Span<'static>>) -> Vec<Span<'static>> {
    let mut out = Vec::new();
    for span in spans {
        if !span.content.chars().any(is_terminal_control) {
            push_span(&mut out, span.content.as_ref(), span.style);
            continue;
        }
        let mut text = String::new();
        for character in span.content.chars() {
            push_sanitized(&mut text, character);
        }
        push_span(&mut out, &text, span.style);
    }
    out
}

fn spans_width(spans: &[Span<'static>]) -> usize {
    spans
        .iter()
        .map(|span| str_display_width(span.content.as_ref()))
        .sum()
}

fn header_lines(spans: &[Span<'static>], width: usize) -> Vec<Line<'static>> {
    if width == 0 || spans_width(spans) == 0 {
        return Vec::new();
    }
    let mut text = String::new();
    for span in spans {
        text.push_str(span.content.as_ref());
    }
    wrap_str_words(&text, width)
        .into_iter()
        .map(|part| {
            let start = part.as_ptr() as usize - text.as_ptr() as usize;
            let end = start + part.len();
            let mut line_spans = slice_spans(spans, start, end);
            if spans_width(&line_spans) > width {
                line_spans = truncate_spans_end(&line_spans, width);
            }
            Line::from(line_spans)
        })
        .collect()
}

fn slice_spans(spans: &[Span<'static>], start: usize, end: usize) -> Vec<Span<'static>> {
    let mut out = Vec::new();
    let mut offset = 0usize;
    for span in spans {
        let content = span.content.as_ref();
        let span_start = offset;
        let span_end = offset + content.len();
        offset = span_end;
        if span_end <= start || span_start >= end {
            continue;
        }
        let from = span_start.max(start);
        let to = span_end.min(end);
        if from < to {
            push_span(&mut out, &content[from - span_start..to - span_start], span.style);
        }
    }
    out
}

fn border_style() -> Style {
    Style::default().fg(Color::DarkGray)
}

fn preview_title_style() -> Style {
    Style::default()
        .fg(Color::DarkGray)
        .add_modifier(Modifier::DIM)
}

fn preview_message_style() -> Style {
    Style::default()
}

fn first_grapheme(spans: &[Span<'static>]) -> Option<(String, Style)> {
    for span in spans {
        let content = span.content.as_ref();
        let line = Line::raw(content);
        let mut graphemes = line.styled_graphemes(Style::default());
        if let Some(first) = graphemes.next() {
            return Some((first.symbol.to_string(), span.style));
        }
    }
    None
}

/// Removes the leading status glyph and the single space that follows it so the
/// aligned frame prefix (`┌─ `) can place the title at surface column 3.
fn frame_header_text(spans: &[Span<'static>]) -> Vec<Span<'static>> {
    let mut out = Vec::new();
    let mut glyph_removed = false;
    let mut space_removed = false;
    for span in spans {
        let content = span.content.as_ref();
        if content.is_empty() {
            continue;
        }
        let mut remaining = content;
        if !glyph_removed {
            let symbol_len = {
                let line = Line::raw(remaining);
                let Some(first) = line.styled_graphemes(Style::default()).next() else {
                    continue;
                };
                first.symbol.len()
            };
            remaining = &remaining[symbol_len..];
            glyph_removed = true;
        }
        if !space_removed {
            if remaining.is_empty() {
                continue;
            }
            if let Some(rest) = remaining.strip_prefix(' ') {
                remaining = rest;
            }
            space_removed = true;
        }
        if !remaining.is_empty() {
            push_span(&mut out, remaining, span.style);
        }
    }
    out
}

/// Truncates styled spans to `max_width`, appending an ellipsis when content is cut.
fn truncate_spans_end(spans: &[Span<'static>], max_width: usize) -> Vec<Span<'static>> {
    if max_width == 0 {
        return Vec::new();
    }
    let total = spans_width(spans);
    if total <= max_width {
        return spans.to_vec();
    }
    let fallback_style = spans.first().map_or(Style::default(), |span| span.style);
    if max_width == 1 {
        if let Some((symbol, style)) = first_grapheme(spans) {
            if str_display_width(&symbol) <= 1 {
                return vec![Span::styled(symbol, style)];
            }
        }
        return vec![Span::styled("…".to_string(), fallback_style)];
    }
    let budget = max_width - 1;
    let mut out = Vec::new();
    let mut used = 0usize;
    let mut ellipsis_style = fallback_style;
    'spans: for span in spans {
        let content = span.content.as_ref();
        let line = Line::raw(content);
        for grapheme in line.styled_graphemes(Style::default()) {
            let glyph_width = str_display_width(grapheme.symbol);
            if used.saturating_add(glyph_width) > budget {
                break 'spans;
            }
            push_span(&mut out, grapheme.symbol, span.style);
            used = used.saturating_add(glyph_width);
            ellipsis_style = span.style;
        }
    }
    push_span(&mut out, "…", ellipsis_style);
    out
}

fn truncate_header_spans(spans: &[Span<'static>], max_width: usize) -> Vec<Span<'static>> {
    if max_width == 0 {
        return Vec::new();
    }
    let total = spans_width(spans);
    if total <= max_width {
        return spans.to_vec();
    }
    if max_width == 1 {
        if let Some((symbol, style)) = first_grapheme(spans) {
            if str_display_width(&symbol) <= 1 {
                return vec![Span::styled(symbol, style)];
            }
        }
    }
    truncate_spans_end(spans, max_width)
}

fn is_non_success_status_label(text: &str) -> bool {
    [
        ToolPresentationStatus::Failed,
        ToolPresentationStatus::Cancelled,
        ToolPresentationStatus::OutcomeUnknown,
    ]
    .into_iter()
    .any(|status| crate::display::tool_status_label(status) == text)
}

/// Truncates a framed header while reserving room for an explicit non-success
/// status label when the normal end truncation would clip it.
fn truncate_framed_header(spans: &[Span<'static>], max_width: usize) -> Vec<Span<'static>> {
    if max_width == 0 {
        return Vec::new();
    }
    let normal = truncate_header_spans(spans, max_width);
    if spans_width(spans) <= max_width {
        return normal;
    }
    let Some(status_index) = spans
        .iter()
        .position(|span| is_non_success_status_label(span.content.as_ref()))
    else {
        return normal;
    };
    if max_width >= 2 && spans_width(&spans[..=status_index]) <= max_width - 1 {
        return normal;
    }
    let build = |suffix_start: usize| -> Option<Vec<Span<'static>>> {
        let suffix_width = spans_width(&spans[suffix_start..=status_index]);
        if suffix_width >= max_width {
            return None;
        }
        let prefix_budget = max_width - suffix_width;
        let prefix = &spans[..suffix_start];
        let mut out = if spans_width(prefix) <= prefix_budget {
            prefix.to_vec()
        } else {
            truncate_spans_end(prefix, prefix_budget)
        };
        if spans_width(&out) > prefix_budget {
            return None;
        }
        out.extend(spans[suffix_start..=status_index].iter().cloned());
        (spans_width(&out) <= max_width).then_some(out)
    };
    if let Some(separator_index) = status_index
        .checked_sub(1)
        .filter(|&index| spans[index].content.as_ref() == " · ")
    {
        if let Some(out) = build(separator_index) {
            return out;
        }
    }
    if let Some(out) = build(status_index) {
        return out;
    }
    normal
}

fn frame_top_line(header: &[Span<'static>], width: usize) -> Line<'static> {
    let border = border_style();
    let content = frame_header_text(header);
    let mut spans = Vec::new();
    // `┌─ ` aligns the title with an unframed header's title at surface column 3;
    // the trailing blank and corner need two further cells.
    if content.is_empty() || width < 6 {
        push_span(&mut spans, "┌", border);
        let fill = width.saturating_sub(2);
        if fill > 0 {
            push_span(&mut spans, &"─".repeat(fill), border);
        }
        push_span(&mut spans, "┐", border);
        return Line::from(spans);
    }
    let content_budget = width - 5;
    let truncated = truncate_framed_header(&content, content_budget);
    let used = spans_width(&truncated);
    push_span(&mut spans, "┌─", border);
    push_span(&mut spans, " ", Style::default());
    for span in truncated {
        push_span(&mut spans, span.content.as_ref(), span.style);
    }
    push_span(&mut spans, " ", Style::default());
    let fill = content_budget.saturating_sub(used);
    if fill > 0 {
        push_span(&mut spans, &"─".repeat(fill), border);
    }
    push_span(&mut spans, "┐", border);
    Line::from(spans)
}

fn frame_bottom_line(width: usize) -> Line<'static> {
    let border = border_style();
    let mut spans = Vec::new();
    push_span(&mut spans, "└", border);
    if width > 2 {
        push_span(&mut spans, &"─".repeat(width - 2), border);
    }
    push_span(&mut spans, "┘", border);
    Line::from(spans)
}

fn frame_body_line(
    spans: Vec<Span<'static>>,
    interior: usize,
    inner_padding: usize,
) -> Line<'static> {
    let border = border_style();
    let mut content = spans;
    if spans_width(&content) > interior {
        content = truncate_spans_end(&content, interior);
    }
    let content_width = spans_width(&content);
    let mut line = Vec::with_capacity(content.len() + 4);
    push_span(&mut line, "│", border);
    if inner_padding > 0 {
        push_span(&mut line, &" ".repeat(inner_padding), Style::default());
    }
    for span in content {
        push_span(&mut line, span.content.as_ref(), span.style);
    }
    let trailing = interior.saturating_sub(content_width) + inner_padding;
    if trailing > 0 {
        push_span(&mut line, &" ".repeat(trailing), Style::default());
    }
    push_span(&mut line, "│", border);
    Line::from(line)
}

/// Projects result Markdown rows into `(spans, logical_group)` pairs. Wrapped rows
/// of one Markdown source line or one table row share its group.
fn result_visual_rows(
    result: &RenderedBlock,
    width: usize,
    highlight: bool,
) -> Vec<(Vec<Span<'static>>, usize)> {
    let mut rows = Vec::new();
    if width == 0 {
        return rows;
    }
    let mut group = 0usize;
    for item in &result.rows {
        match item {
            Item::Line(row) => {
                let wrapped = wrap_row_visual_lines(row, width, highlight);
                for spans in wrapped {
                    rows.push((spans, group));
                }
                group += 1;
            }
            Item::Table(table) => {
                for row_index in 0..table.row_count() {
                    let mut emitted = false;
                    for row in table.layout_row(row_index, width) {
                        for text in wrap_str_verbatim(&row.text, width) {
                            rows.push((owned_row_spans(&row, text, highlight), group));
                            emitted = true;
                        }
                    }
                    if emitted {
                        group += 1;
                    }
                }
            }
        }
    }
    rows
}

fn frame_divider_line(width: usize) -> Line<'static> {
    let border = border_style();
    let mut spans = Vec::new();
    push_span(&mut spans, "├", border);
    if width > 2 {
        push_span(&mut spans, &"─".repeat(width - 2), border);
    }
    push_span(&mut spans, "┤", border);
    Line::from(spans)
}

fn render_framed(
    header: &[Span<'static>],
    segments: &[ToolResultSegmentBody<'_>],
    width: usize,
    highlight: bool,
    result_mode: ToolResultMode,
) -> Vec<ToolVisualRow> {
    if width == 0 {
        return Vec::new();
    }
    if width == 1 {
        return vec![
            ToolVisualRow {
                line: Line::from(Span::styled("┌", border_style())),
                source_line: 0,
                visual_row: 0,
                full_width: true,
            },
            ToolVisualRow {
                line: Line::from(Span::styled("└", border_style())),
                source_line: 1,
                visual_row: 0,
                full_width: true,
            },
        ];
    }
    let mut rows = vec![ToolVisualRow {
        line: frame_top_line(header, width),
        source_line: 0,
        visual_row: 0,
        full_width: true,
    }];
    // One space inside each vertical border where content still fits;
    // narrower frames shed the padding to keep the body usable. Dividers sit
    // strictly between adjacent segments and never consume segment budgets.
    let inner_padding = usize::from(width >= 5);
    let interior = width
        .saturating_sub(2)
        .saturating_sub(inner_padding.saturating_mul(2));
    let mut next_source_line = 1usize;
    if interior > 0 {
        for (index, segment) in segments.iter().enumerate() {
            if index > 0 {
                rows.push(ToolVisualRow {
                    line: frame_divider_line(width),
                    source_line: next_source_line,
                    visual_row: 0,
                    full_width: true,
                });
                next_source_line += 1;
            }
            let row_cap = body_row_cap(result_mode, segment.max_lines);
            let body = result_body_rows(segment.rendered, interior, highlight, row_cap)
                .into_iter()
                .map(|(spans, group)| (frame_body_line(spans, interior, inner_padding), group))
                .collect::<Vec<_>>();
            let body_rows = assign_body_anchors(body, next_source_line, true);
            if let Some(last) = body_rows.last() {
                next_source_line = last.source_line.saturating_add(1);
            }
            rows.extend(body_rows);
        }
    }
    rows.push(ToolVisualRow {
        line: frame_bottom_line(width),
        source_line: next_source_line,
        visual_row: 0,
        full_width: true,
    });
    rows
}

/// Keeps leading wrapped visual rows within `row_cap`, replacing overflow with
/// one explicit omission row inside the cap (including `row_cap == 1`).
fn shorten_result_rows(
    rows: Vec<(Vec<Span<'static>>, usize)>,
    row_cap: Option<usize>,
) -> Vec<(Vec<Span<'static>>, usize)> {
    let Some(cap) = row_cap else {
        return rows;
    };
    if cap == 0 || rows.len() <= cap {
        return rows;
    }
    let keep = cap.saturating_sub(1);
    let mut shortened = Vec::with_capacity(cap);
    shortened.extend(rows.into_iter().take(keep));
    let next_group = shortened
        .iter()
        .map(|(_, group)| *group)
        .max()
        .map_or(0, |group| group.saturating_add(1));
    shortened.push((
        vec![Span::styled(
            BRIEF_OMISSION_MARKER.to_string(),
            Style::default().fg(Color::DarkGray),
        )],
        next_group,
    ));
    shortened
}

#[derive(Clone)]
struct Unit {
    symbol: String,
    width: usize,
    actual: bool,
}

struct LayoutRow {
    units: Vec<Unit>,
    line_index: usize,
}

fn text_units(text: &str) -> Vec<Unit> {
    let line = Line::raw(text);
    line.styled_graphemes(Style::default())
        .map(|grapheme| {
            let width = str_display_width(grapheme.symbol);
            let actual = width > 0 && !grapheme.symbol.chars().all(char::is_whitespace);
            Unit {
                symbol: grapheme.symbol.to_string(),
                width,
                actual,
            }
        })
        .collect()
}

fn sanitize_preview_text(text: &str) -> String {
    let mut sanitized = String::with_capacity(text.len());
    for character in text.chars() {
        push_sanitized(&mut sanitized, character);
    }
    sanitized
}

fn preview_message_lines(message: &str) -> Vec<Vec<Unit>> {
    let mut lines = message
        .split('\n')
        .map(|line| text_units(&sanitize_preview_text(line)))
        .collect::<Vec<_>>();
    while lines.last().is_some_and(|line| line.is_empty()) {
        lines.pop();
    }
    lines
}

fn truncated_title_units(units: &[Unit], width: usize) -> (String, usize) {
    let total = units.iter().map(|unit| unit.width).sum::<usize>();
    if total <= width {
        let text = units.iter().map(|unit| unit.symbol.as_str()).collect();
        return (text, total);
    }
    if width == 0 {
        return (String::new(), 0);
    }
    let budget = width - 1;
    let mut text = String::new();
    let mut used = 0usize;
    for unit in units {
        if unit.width > 0 && used.saturating_add(unit.width) > budget {
            break;
        }
        text.push_str(&unit.symbol);
        used = used.saturating_add(unit.width);
    }
    text.push('…');
    used = used.saturating_add(1);
    (text, used)
}

fn layout_message(
    lines: &[Vec<Unit>],
    start: (usize, usize),
    capacities: &[usize],
    ellipsis: bool,
) -> Option<Vec<LayoutRow>> {
    if capacities.is_empty() {
        return None;
    }
    let (start_line, start_column) = start;
    let mut rows = vec![LayoutRow {
        units: Vec::new(),
        line_index: start_line,
    }];
    let mut row_index = 0usize;
    let mut used = 0usize;
    if ellipsis {
        if capacities[0] == 0 {
            return None;
        }
        used = 1;
    }
    for (line_index, line) in lines.iter().enumerate().skip(start_line) {
        let slice = if line_index == start_line {
            &line[start_column.min(line.len())..]
        } else {
            &line[..]
        };
        if line_index > start_line {
            if row_index + 1 >= capacities.len() {
                return None;
            }
            row_index += 1;
            rows.push(LayoutRow {
                units: Vec::new(),
                line_index,
            });
            used = 0;
        }
        for unit in slice {
            if unit.width > 0 && used.saturating_add(unit.width) > capacities[row_index] {
                if used == 0 {
                    return None;
                }
                if row_index + 1 >= capacities.len() {
                    return None;
                }
                row_index += 1;
                rows.push(LayoutRow {
                    units: Vec::new(),
                    line_index,
                });
                used = 0;
                if unit.width > capacities[row_index] {
                    return None;
                }
            }
            rows[row_index].units.push(unit.clone());
            used = used.saturating_add(unit.width);
        }
    }
    Some(rows)
}

fn rows_have_actual(rows: &[LayoutRow]) -> bool {
    rows.iter().flat_map(|row| row.units.iter()).any(|unit| unit.actual)
}

fn fit_message_suffix(
    lines: &[Vec<Unit>],
    positions: &[(usize, usize)],
    capacities: &[usize],
) -> Option<(Vec<LayoutRow>, bool)> {
    if positions.is_empty() {
        return None;
    }
    if let Some(rows) = layout_message(lines, positions[0], capacities, false) {
        if rows_have_actual(&rows) {
            return Some((rows, false));
        }
        return None;
    }
    let mut low = 1usize;
    let mut high = positions.len();
    while low < high {
        let middle = low + (high - low) / 2;
        if layout_message(lines, positions[middle], capacities, true).is_some() {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    if low >= positions.len() {
        return None;
    }
    let rows = layout_message(lines, positions[low], capacities, true)?;
    if !rows_have_actual(&rows) {
        return None;
    }
    Some((rows, true))
}

fn push_units_line(
    spans: &mut Vec<Span<'static>>,
    units: &[Unit],
    ellipsis: bool,
    style: Style,
) {
    if ellipsis {
        push_span(spans, "…", style);
    }
    for unit in units {
        push_span(spans, &unit.symbol, style);
    }
}

fn preview_lines(preview: &ToolPreview, width: usize) -> Vec<(Line<'static>, usize)> {
    if width == 0 {
        return Vec::new();
    }
    let max_rows = usize::from(preview.max_lines.clamp(1, 32));
    let title_units = text_units(&sanitize_preview_text(&preview.title));
    let title_style = preview_title_style();
    let (title_text, title_width) = truncated_title_units(&title_units, width);
    let has_title = !title_text.is_empty();
    let title_only = || {
        if has_title {
            vec![(
                Line::from(Span::styled(title_text.clone(), title_style)),
                0usize,
            )]
        } else {
            Vec::new()
        }
    };

    let message_lines = preview_message_lines(&preview.message);
    let positions = message_lines
        .iter()
        .enumerate()
        .flat_map(|(line_index, line)| (0..line.len()).map(move |column| (line_index, column)))
        .collect::<Vec<_>>();
    let has_message = positions
        .iter()
        .any(|&(line, column)| message_lines[line][column].actual);
    if !has_message {
        return title_only();
    }
    let message_style = preview_message_style();

    if !has_title {
        let capacities = vec![width; max_rows];
        if let Some((rows, clipped)) = fit_message_suffix(&message_lines, &positions, &capacities)
        {
            return rows
                .into_iter()
                .enumerate()
                .map(|(index, row)| {
                    let mut spans = Vec::new();
                    push_units_line(
                        &mut spans,
                        &row.units,
                        clipped && index == 0,
                        message_style,
                    );
                    (Line::from(spans), row.line_index + 1)
                })
                .collect();
        }
        return Vec::new();
    }

    if title_width.saturating_add(2) <= width {
        let available = width - title_width - 2;
        if available > 0 {
            let mut capacities = Vec::with_capacity(max_rows);
            capacities.push(available);
            capacities.extend(std::iter::repeat(width).take(max_rows.saturating_sub(1)));
            if let Some((rows, clipped)) =
                fit_message_suffix(&message_lines, &positions, &capacities)
            {
                let first_actual = rows
                    .iter()
                    .position(|row| row.units.iter().any(|unit| unit.actual));
                if first_actual == Some(0) {
                    let mut lines = Vec::with_capacity(rows.len());
                    let first_group = rows.first().map_or(1, |row| row.line_index + 1);
                    let first_row = rows.first().expect("nonempty preview rows");
                    let mut first = Vec::new();
                    push_span(&mut first, &title_text, title_style);
                    push_span(&mut first, ": ", title_style);
                    push_units_line(&mut first, &first_row.units, clipped, message_style);
                    lines.push((Line::from(first), first_group));
                    for row in rows.iter().skip(1) {
                        let mut spans = Vec::new();
                        push_units_line(&mut spans, &row.units, false, message_style);
                        lines.push((Line::from(spans), row.line_index + 1));
                    }
                    return lines;
                }
                if let Some(first_actual) = first_actual.filter(|&index| index > 0) {
                    let first_message_width = rows
                        .get(first_actual)
                        .map_or(0, |row| row.units.iter().map(|unit| unit.width).sum::<usize>());
                    let ellipsis_on_title = clipped
                        && first_message_width >= width
                        && title_width.saturating_add(1) <= width;
                    let ellipsis_on_message =
                        clipped && !ellipsis_on_title && first_message_width < width;
                    let mut title_spans = Vec::new();
                    push_span(&mut title_spans, &title_text, title_style);
                    if ellipsis_on_title {
                        push_span(&mut title_spans, "…", message_style);
                    }
                    let mut lines = Vec::with_capacity(rows.len() - first_actual + 1);
                    lines.push((Line::from(title_spans), 0usize));
                    for (index, row) in rows.into_iter().skip(first_actual).enumerate() {
                        let mut spans = Vec::new();
                        push_units_line(
                            &mut spans,
                            &row.units,
                            ellipsis_on_message && index == 0,
                            message_style,
                        );
                        lines.push((Line::from(spans), row.line_index + 1));
                    }
                    return lines;
                }
            }
        }
    }

    if max_rows >= 2 {
        let capacities = vec![width; max_rows - 1];
        if let Some((rows, clipped)) = fit_message_suffix(&message_lines, &positions, &capacities)
        {
            let mut lines = Vec::with_capacity(rows.len() + 1);
            lines.push((
                Line::from(Span::styled(title_text.clone(), title_style)),
                0usize,
            ));
            for (index, row) in rows.into_iter().enumerate() {
                let mut spans = Vec::new();
                push_units_line(
                    &mut spans,
                    &row.units,
                    clipped && index == 0,
                    message_style,
                );
                lines.push((Line::from(spans), row.line_index + 1));
            }
            return lines;
        }
    }

    title_only()
}

#[cfg(test)]
mod tests {
    use super::super::markdown;
    use super::*;
    use rcode_protocol::ToolPreviewKind;

    fn styled_header(parts: &[(&str, Style)]) -> StyledText {
        let mut header = StyledText::default();
        for (text, style) in parts {
            header.push(text, *style);
        }
        header.width = str_display_width(&header.text);
        header
    }

    fn sample_header() -> StyledText {
        let state = Style::default().fg(Color::Green);
        styled_header(&[
            ("✓", state),
            (" ", Style::default()),
            ("Read file", state.add_modifier(Modifier::BOLD)),
            (" · ", Style::default().fg(Color::DarkGray)),
            ("read", state.add_modifier(Modifier::BOLD)),
            (" · ", Style::default().fg(Color::DarkGray)),
            ("succeeded", state.add_modifier(Modifier::BOLD)),
        ])
    }

    fn markdown_result(source: &str) -> RenderedBlock {
        let lines = source.split('\n').collect::<Vec<_>>();
        markdown::render_block(&lines, Style::default(), &markdown::Carry::default(), false)
    }

    fn row_text(row: &ToolVisualRow) -> String {
        row.line
            .spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect()
    }

    fn line_width(line: &Line<'_>) -> usize {
        line.spans
            .iter()
            .map(|span| str_display_width(span.content.as_ref()))
            .sum()
    }

    fn preview(title: &str, message: &str, max_lines: u16) -> ToolPreview {
        ToolPreview {
            title: title.to_string(),
            message: message.to_string(),
            max_lines,
            kind: ToolPreviewKind::Status,
        }
    }

    fn assert_anchors(rows: &[ToolVisualRow]) {
        if rows.is_empty() {
            return;
        }
        assert_eq!((rows[0].source_line, rows[0].visual_row), (0, 0));
        let mut previous: Option<(usize, usize)> = None;
        for row in rows {
            let pair = (row.source_line, row.visual_row);
            if let Some(prior) = previous {
                assert!(prior < pair, "anchors out of order: {prior:?} -> {pair:?}");
                if prior.0 == pair.0 {
                    assert_eq!(pair.1, prior.1 + 1, "visual rows not contiguous");
                } else {
                    assert_eq!(pair.1, 0, "new source line must start at visual row 0");
                }
            }
            previous = Some(pair);
        }
    }

    #[test]
    fn framed_result_embeds_header_preserves_styles_and_contiguous_borders() {
        let header = sample_header();
        let surface_width = 40;
        let layout = TranscriptLayout::from_surface_width(surface_width);
        let project = |result: Option<&RenderedBlock>| {
            let body = result.map(|rendered| ToolResultSegmentBody {
                max_lines: None,
                rendered,
            });
            render_tool_layout(
                &header,
                None,
                ToolRenderProjection {
                    results: body.as_slice(),
                    result_mode: ToolResultMode::Full,
                    settled: result.is_some(),
                    rewritten: false,
                },
                layout,
                false,
            )
        };

        let unframed = project(None);
        assert_eq!(unframed.len(), 1);
        assert!(!unframed[0].full_width);
        let unframed_text = row_text(&unframed[0]);
        assert!(unframed_text.starts_with("✓ Read file · read · succeeded"));
        let title_offset = str_display_width(
            &unframed_text[..unframed_text.find("Read file").expect("unframed title")],
        );
        assert_eq!(title_offset, 2);
        // Ordinary rows start one cell inside the surface, so the unframed title
        // begins at surface column 3.
        assert_eq!(title_offset + 1, 3);
        let first = &unframed[0].line.spans[0];
        assert!(first.content.starts_with('✓'));
        assert_eq!(first.style.fg, Some(Color::Green));

        let result = markdown_result("first body line\n\nsecond paragraph");
        let rows = project(Some(&result));
        assert!(rows.len() >= 4);
        assert_anchors(&rows);
        for row in &rows {
            assert_eq!(line_width(&row.line), surface_width, "{}", row_text(row));
        }
        assert!(rows.iter().all(|row| row.full_width));
        let top = row_text(&rows[0]);
        assert_eq!(top, "┌─ Read file · read · succeeded ───────┐");
        let framed_title_bytes = top.find("Read file").expect("framed title");
        let framed_title = str_display_width(&top[..framed_title_bytes]);
        assert_eq!(framed_title, 3);
        assert_eq!(framed_title, title_offset + 1);
        assert!(
            top[..framed_title_bytes].ends_with("┌─ "),
            "one blank before the framed title: {top:?}"
        );
        assert!(top.ends_with(" ───────┐"), "one blank before the trailing rule: {top:?}");
        let leading = &rows[0].line.spans[0];
        assert!(leading.content.starts_with("┌─"));
        assert_eq!(leading.style, border_style());
        let trailing = rows[0].line.spans.last().expect("trailing frame span");
        assert!(trailing.content.ends_with('┐'));
        assert_eq!(trailing.style, border_style());
        let title_span = rows[0]
            .line
            .spans
            .iter()
            .find(|span| span.content.as_ref() == "Read file")
            .expect("title span");
        assert_eq!(title_span.style.fg, Some(Color::Green));
        assert!(title_span.style.add_modifier.contains(Modifier::BOLD));
        let status_span = rows[0]
            .line
            .spans
            .iter()
            .find(|span| span.content.as_ref() == "succeeded")
            .expect("status span");
        assert_eq!(status_span.style.fg, Some(Color::Green));
        assert!(status_span.style.add_modifier.contains(Modifier::BOLD));
        let separator_span = rows[0]
            .line
            .spans
            .iter()
            .find(|span| span.content.as_ref() == " · ")
            .expect("separator span");
        assert_eq!(separator_span.style.fg, Some(Color::DarkGray));

        let bottom = row_text(rows.last().expect("bottom row"));
        assert!(bottom.starts_with('└') && bottom.ends_with('┘'), "{bottom:?}");
        assert_eq!(bottom.chars().filter(|ch| *ch == '─').count(), 38);
        for row in &rows[1..rows.len() - 1] {
            let text = row_text(row);
            assert!(text.starts_with('│') && text.ends_with('│'), "{text:?}");
            assert_eq!(line_width(&row.line), surface_width);
        }
        let first_body = row_text(&rows[1]);
        assert!(first_body.starts_with("│ first body line"), "{first_body:?}");
        assert!(first_body.ends_with(" │"), "{first_body:?}");
        assert_eq!((rows[0].source_line, rows[0].visual_row), (0, 0));
        assert_eq!(rows[1].source_line, 1);
        assert_eq!(rows[1].visual_row, 0);
    }

    #[test]
    fn frame_inner_padding_is_shed_only_when_width_permits() {
        let header = sample_header();
        let result = markdown_result("b");
        let rows_at = |width: usize| render_tool(&header, None, Some(&result), width, false);

        let rows = rows_at(6);
        assert_eq!(row_text(&rows[0]), "┌─ R ┐");
        assert_eq!(line_width(&rows[0].line), 6);

        let rows = rows_at(5);
        assert_eq!(row_text(&rows[0]), "┌───┐");
        assert_eq!(row_text(&rows[1]), "│ b │");
        assert_eq!(line_width(&rows[1].line), 5);
        assert!(rows.iter().all(|row| row.full_width));

        let rows = rows_at(4);
        assert_eq!(row_text(&rows[0]), "┌──┐");
        assert_eq!(row_text(&rows[1]), "│b │");
        assert_eq!(line_width(&rows[1].line), 4);

        let rows = rows_at(3);
        assert_eq!(row_text(&rows[0]), "┌─┐");
        assert_eq!(row_text(&rows[1]), "│b│");
        assert_eq!(line_width(&rows[1].line), 3);

        let rows = rows_at(2);
        assert_eq!(rows.len(), 2, "no body fits at width 2");
        assert_eq!(row_text(&rows[0]), "┌┐");
        assert_eq!(row_text(&rows[1]), "└┘");

        let rows = rows_at(1);
        assert_eq!(row_text(&rows[0]), "┌");
        assert_eq!(row_text(&rows[1]), "└");
    }

    #[test]
    fn result_frames_instead_of_preview_and_no_result_stays_unframed() {
        let header = sample_header();
        let preview = preview("Thinking", "latest thought", 1);
        let unframed = render_tool(&header, Some(&preview), None, 40, false);
        let joined = unframed.iter().map(row_text).collect::<Vec<_>>().join("\n");
        assert!(!joined.contains('┌') && !joined.contains('│'));
        assert!(joined.contains("Thinking: latest thought"), "{joined:?}");
        assert_anchors(&unframed);

        let result = markdown_result("body");
        let framed = render_tool(&header, Some(&preview), Some(&result), 40, false);
        let joined = framed.iter().map(row_text).collect::<Vec<_>>().join("\n");
        assert!(!joined.contains("latest thought"));
        assert!(joined.contains('┌') && joined.contains('│') && joined.contains('└'));
        assert_anchors(&framed);
    }

    #[test]
    fn framed_markdown_uses_table_code_and_quote_layout() {
        let header = sample_header();
        let source = "# Heading\n\n> quoted text\n\n```rust\nlet answer = 42;\n```\n\n| A | B |\n|---|---|\n| left | right |";
        let result = markdown_result(source);
        let rows = render_tool(&header, None, Some(&result), 36, true);
        let texts = rows.iter().map(row_text).collect::<Vec<_>>();
        let joined = texts.join("\n");
        assert!(joined.contains("Heading"), "{joined}");
        assert!(joined.contains("quoted text"), "{joined}");
        assert!(joined.contains("let answer = 42;"), "{joined}");
        assert!(joined.contains('|'), "table row missing: {joined}");
        assert!(joined.contains("-+-"), "table separator missing: {joined}");
        assert!(rows.iter().all(|row| line_width(&row.line) <= 36));
        let top = row_text(&rows[0]);
        assert!(top.starts_with('┌') && top.ends_with('┐'), "{top:?}");
        let bottom = row_text(rows.last().expect("bottom row"));
        assert!(bottom.starts_with('└') && bottom.ends_with('┘'), "{bottom:?}");
        assert!(texts[1..texts.len() - 1]
            .iter()
            .all(|text| text.starts_with('│') && text.ends_with('│')));
        assert_anchors(&rows);
    }

    #[test]
    fn preview_colors_separator_and_single_line_hidden_message() {
        let header = sample_header();
        let rows = render_tool(&header, Some(&preview("Tool", "hello", 2)), None, 40, false);
        let preview_row = rows.last().expect("preview row");
        let text = row_text(preview_row);
        assert_eq!(text, "Tool: hello");
        let title_span = preview_row
            .line
            .spans
            .iter()
            .find(|span| span.content.starts_with("Tool"))
            .expect("title span");
        let message_span = preview_row
            .line
            .spans
            .iter()
            .find(|span| span.content.contains("hello"))
            .expect("message span");
        assert_eq!(title_span.style.fg, Some(Color::DarkGray));
        assert!(title_span.style.add_modifier.contains(Modifier::DIM));
        assert_ne!(title_span.style.fg, message_span.style.fg);
        assert_eq!(message_span.style.fg, Style::default().fg);

        let no_graph = render_tool(&header, Some(&preview("Title", "x", 1)), None, 7, false);
        assert_eq!(row_text(no_graph.last().expect("title only")), "Title");
        let one_graph = render_tool(&header, Some(&preview("Title", "x", 1)), None, 8, false);
        assert_eq!(row_text(one_graph.last().expect("colon row")), "Title: x");
        let clipped = render_tool(&header, Some(&preview("Title", "xyz", 1)), None, 9, false);
        assert_eq!(row_text(clipped.last().expect("clipped row")), "Title: …z");
        for rows in [&no_graph, &one_graph, &clipped] {
            assert_anchors(rows);
        }
    }

    #[test]
    fn preview_keeps_latest_rows_with_leading_ellipsis() {
        let header = sample_header();
        let message = "line1\nline2\nline3\nline4\nline5";
        let rows = render_tool(&header, Some(&preview("T", message, 3)), None, 10, false);
        let body = rows.iter().filter(|row| row.source_line >= 1).collect::<Vec<_>>();
        assert_eq!(body.len(), 3);
        let texts = body.iter().map(|row| row_text(row)).collect::<Vec<_>>();
        assert_eq!(texts.join("\n"), "T: …line3\nline4\nline5");
        assert_eq!((body[0].source_line, body[0].visual_row), (1, 0));
        assert_eq!((body[1].source_line, body[1].visual_row), (2, 0));
        assert_eq!((body[2].source_line, body[2].visual_row), (3, 0));
        assert_anchors(&rows);
    }

    #[test]
    fn preview_groups_wrapped_rows_under_one_source_line() {
        let header = sample_header();
        let message = "abcdefghijklmnopqrstuvwxyz";
        let rows = render_tool(&header, Some(&preview("T", message, 4)), None, 10, false);
        let body = rows.iter().filter(|row| row.source_line >= 1).collect::<Vec<_>>();
        assert_eq!(body.len(), 3);
        assert_eq!(row_text(body[0]), "T: abcdefg");
        assert_eq!(row_text(body[1]), "hijklmnopq");
        assert_eq!(row_text(body[2]), "rstuvwxyz");
        assert!(body.iter().all(|row| row.source_line == 1));
        assert_eq!(
            body.iter().map(|row| row.visual_row).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        assert_anchors(&rows);

        let clipped = render_tool(
            &header,
            Some(&preview("T", "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789", 3)),
            None,
            10,
            false,
        );
        let body = clipped
            .iter()
            .filter(|row| row.source_line >= 1)
            .collect::<Vec<_>>();
        assert_eq!(body.len(), 3);
        assert!(row_text(body[0]).starts_with("T: …"));
        assert!(row_text(body[2]).ends_with('9'));
        assert!(body.iter().all(|row| row.source_line == 1));
        assert_anchors(&clipped);
    }

    #[test]
    fn preview_wraps_multiline_sanitizes_controls_and_respects_budget() {
        let header = sample_header();
        let preview = preview(
            "Ti\x1btle\nx",
            "ok\x1b[31mred\tend\nline2\x00end",
            5,
        );
        let rows = render_tool(&header, Some(&preview), None, 50, false);
        let body = rows.iter().filter(|row| row.source_line >= 1).collect::<Vec<_>>();
        assert!(body.len() >= 2, "{:?}", body.iter().map(|row| row_text(row)).collect::<Vec<_>>());
        let joined = body.iter().map(|row| row_text(row)).collect::<Vec<_>>().join("\n");
        for row in &body {
            let text = row_text(row);
            assert!(!text.chars().any(is_terminal_control), "raw control: {text:?}");
        }
        assert!(joined.contains('␛'), "{joined:?}");
        assert!(joined.contains('␀'), "{joined:?}");
        assert!(joined.contains("line2"), "{joined:?}");
        assert!(joined.contains("    "), "tab expanded: {joined:?}");
        assert!(row_text(body[0]).contains('␊'), "title stays single-line: {joined:?}");
        assert_anchors(&rows);
    }

    #[test]
    fn narrow_wide_and_combining_text_stay_within_width() {
        let header = styled_header(&[
            ("✓", Style::default().fg(Color::Green)),
            (" ", Style::default()),
            ("漢字 e\u{301} ok", Style::default().fg(Color::Green)),
        ]);
        let result = markdown_result("漢字 e\u{301}\n\n| A | B |\n|---|---|\n| 漢 | 字 |");
        for width in 0..=8usize {
            let framed = render_tool(&header, None, Some(&result), width, false);
            if width == 0 {
                assert!(framed.is_empty());
                continue;
            }
            assert!(!framed.is_empty());
            for row in &framed {
                assert!(
                    line_width(&row.line) <= width,
                    "width {width}: {:?}",
                    row_text(row)
                );
            }
            assert_anchors(&framed);
            if width >= 2 {
                let top = row_text(&framed[0]);
                assert!(top.starts_with('┌') && top.ends_with('┐'), "{top:?}");
                let bottom = row_text(framed.last().expect("bottom"));
                assert!(bottom.starts_with('└') && bottom.ends_with('┘'), "{bottom:?}");
            } else {
                assert_eq!(row_text(&framed[0]), "┌");
                assert_eq!(row_text(framed.last().expect("bottom")), "└");
            }
        }

        let unframed = render_tool(&header, None, None, 4, false);
        for row in &unframed {
            assert!(line_width(&row.line) <= 4, "{:?}", row_text(row));
        }
        let joined = unframed.iter().map(row_text).collect::<Vec<_>>().join("");
        assert!(joined.contains('漢') && joined.contains('字'), "{joined:?}");
        assert!(joined.contains("e\u{301}"), "{joined:?}");
        assert_anchors(&unframed);

        for width in [0usize, 1, 2, 3] {
            let rows = render_tool(&header, Some(&preview("Tool", "漢字", 3)), None, width, false);
            if width == 0 {
                assert!(rows.is_empty());
                continue;
            }
            for row in &rows {
                assert!(line_width(&row.line) <= width, "preview width {width}: {:?}", row_text(row));
            }
            assert_anchors(&rows);
        }
    }

    #[test]
    fn result_resize_rewraps_and_keeps_anchor_order() {
        let header = sample_header();
        let result = markdown_result(
            "paragraph one two three four five six\n\n> quote line\n\n```\ncode line\n```",
        );
        let mut counts = Vec::new();
        for width in [12usize, 20, 40] {
            let rows = render_tool(&header, None, Some(&result), width, false);
            assert_anchors(&rows);
            assert!(rows.len() >= 3);
            for row in &rows {
                assert_eq!(line_width(&row.line), width, "{}", row_text(row));
            }
            let top = row_text(&rows[0]);
            assert!(top.starts_with('┌') && top.ends_with('┐'), "{top:?}");
            let bottom = row_text(rows.last().expect("bottom"));
            assert!(bottom.starts_with('└') && bottom.ends_with('┘'), "{bottom:?}");
            counts.push(rows.len());
        }
        assert!(counts[0] >= counts[1] && counts[1] >= counts[2], "{counts:?}");
    }

    #[test]
    fn framed_header_reserves_explicit_non_success_status_when_clipped() {
        let result = markdown_result("body");
        for (label, color) in [
            ("failed", Color::Red),
            ("cancelled", Color::Gray),
            ("outcome unknown", Color::Yellow),
        ] {
            let state = Style::default().fg(color);
            let header = styled_header(&[
                ("✗", state),
                (" ", Style::default()),
                (
                    "Long tool title that will not fit inside the frame",
                    state.add_modifier(Modifier::BOLD),
                ),
                (" · ", Style::default().fg(Color::DarkGray)),
                (label, state.add_modifier(Modifier::BOLD)),
                (" · ", Style::default().fg(Color::DarkGray)),
                ("summary", Style::default()),
            ]);
            let rows = render_tool(&header, None, Some(&result), 28, false);
            let top = row_text(&rows[0]);
            assert!(top.starts_with("┌─ "), "{top:?}");
            assert!(top.ends_with(" ┐"), "{top:?}");
            assert!(top.contains(label), "status {label:?} clipped: {top:?}");
            assert_eq!(line_width(&rows[0].line), 28);
            let leading = &rows[0].line.spans[0];
            assert_eq!(leading.content.as_ref(), "┌─");
            assert_eq!(leading.style, border_style());
            let trailing = rows[0].line.spans.last().expect("trailing frame span");
            assert!(trailing.content.ends_with('┐'));
            assert_eq!(trailing.style, border_style());
            let status_span = rows[0]
                .line
                .spans
                .iter()
                .find(|span| span.content.as_ref() == label)
                .expect("explicit status span");
            assert_eq!(status_span.style.fg, Some(color));
            assert!(status_span.style.add_modifier.contains(Modifier::BOLD));
            let title_span = rows[0]
                .line
                .spans
                .iter()
                .find(|span| span.content.as_ref().starts_with("Long"))
                .expect("title span");
            assert_eq!(title_span.style.fg, Some(color));
            assert!(title_span.style.add_modifier.contains(Modifier::BOLD));
            assert_anchors(&rows);
        }
    }

    #[test]
    fn preview_whitespace_first_row_keeps_following_text_unclipped() {
        let header = sample_header();
        let message = format!("{}12345678", " ".repeat(5));
        let rows = render_tool(&header, Some(&preview("T", &message, 2)), None, 8, false);
        let body = rows
            .iter()
            .filter(|row| row.source_line >= 1)
            .collect::<Vec<_>>();
        assert_eq!(body.len(), 2);
        let texts = body.iter().map(|row| row_text(row)).collect::<Vec<_>>();
        assert_eq!(texts[0], "T");
        assert!(!texts[0].contains(':'));
        assert_eq!(texts[1], "12345678");
        assert!(body.iter().all(|row| line_width(&row.line) <= 8));
        assert_anchors(&rows);
    }

    #[test]
    fn brief_mode_caps_visual_rows_with_ellipsis_within_cap_and_width() {
        let header = sample_header();
        let source = format!(
            "```\n{}\n```",
            (0..16).map(|index| format!("line {index:02}")).collect::<Vec<_>>().join("\n")
        );
        let result = markdown_result(&source);
        let project = |mode: ToolResultMode, max_lines: Option<u16>, width: usize| {
            let body = [ToolResultSegmentBody {
                max_lines,
                rendered: &result,
            }];
            render_tool_with(
                &header,
                None,
                ToolRenderProjection {
                    results: &body,
                    result_mode: mode,
                    settled: true,
                    rewritten: false,
                },
                width,
                false,
            )
        };

        let brief = project(ToolResultMode::Brief, None, 40);
        let body = &brief[1..brief.len() - 1];
        assert_eq!(body.len(), 4, "default brief cap is 4 body visual rows");
        assert!(row_text(&body[0]).contains("line 00"));
        assert!(!row_text(&body[2]).contains('…'));
        assert!(row_text(&body[3]).contains('…'), "{:?}", row_text(&body[3]));
        assert_anchors(&brief);

        let wide = project(ToolResultMode::Brief, None, 64);
        let body = &wide[1..wide.len() - 1];
        assert_eq!(body.len(), 4, "default brief cap is 4 body visual rows");
        assert!(!row_text(&body[2]).contains('…'));
        assert!(
            row_text(&body[3]).contains("... (enter `/toolresult full` to show more)"),
            "complete omission marker: {:?}",
            row_text(&body[3])
        );
        assert!(wide.iter().all(|row| line_width(&row.line) <= 64));
        assert_anchors(&wide);

        let explicit_six = project(ToolResultMode::Brief, Some(6), 40);
        let body = &explicit_six[1..explicit_six.len() - 1];
        assert_eq!(body.len(), 6, "explicit provider hint is preserved");
        assert!(row_text(&body[0]).contains("line 00"));
        assert!(!row_text(&body[4]).contains('…'));
        assert!(row_text(&body[5]).contains('…'), "{:?}", row_text(&body[5]));
        assert_anchors(&explicit_six);

        let single = project(ToolResultMode::Brief, Some(1), 40);
        let body = &single[1..single.len() - 1];
        assert_eq!(body.len(), 1, "cap 1 still fits the omission marker");
        assert!(row_text(&body[0]).contains('…'));
        assert_anchors(&single);

        let cap_three = project(ToolResultMode::Brief, Some(3), 40);
        let body = &cap_three[1..cap_three.len() - 1];
        assert_eq!(body.len(), 3);
        assert!(row_text(&body[2]).contains('…'));
        assert_anchors(&cap_three);

        let full = project(ToolResultMode::Full, Some(1), 40);
        let body = &full[1..full.len() - 1];
        assert_eq!(body.len(), 16);
        assert!(body.iter().all(|row| !row_text(row).contains('…')));
        assert_anchors(&full);

        for width in [8usize, 12, 24, 40] {
            for max_lines in [None, Some(1), Some(4)] {
                let rows = project(ToolResultMode::Brief, max_lines, width);
                let body = &rows[1..rows.len() - 1];
                let cap = usize::from(max_lines.unwrap_or(4));
                assert!(body.len() <= cap, "width {width}: capped body rows");
                assert!(body.len() >= 1);
                assert!(rows.iter().all(|row| line_width(&row.line) <= width));
                assert_anchors(&rows);
            }
        }
    }

    #[test]
    fn hidden_frames_suppress_results_and_stale_previews_while_rewrite_notice_stays_separate() {
        let header = sample_header();
        let stale_preview = preview("Working", "preview body", 2);
        let result = markdown_result("final body");
        let bodies = [ToolResultSegmentBody {
            max_lines: None,
            rendered: &result,
        }];
        let hidden = render_tool_with(
            &header,
            Some(&stale_preview),
            ToolRenderProjection {
                results: &bodies,
                result_mode: ToolResultMode::Hidden,
                settled: true,
                rewritten: true,
            },
            40,
            false,
        );
        let joined = hidden.iter().map(row_text).collect::<Vec<_>>().join("\n");
        assert!(joined.contains("Read file"), "{joined}");
        assert!(!joined.contains("final body"), "{joined}");
        assert!(!joined.contains("preview body"), "{joined}");
        assert!(!joined.contains('┌'), "{joined}");
        assert_eq!(
            hidden
                .iter()
                .filter(|row| row_text(row).contains("rewritten by hook"))
                .count(),
            1,
            "{joined}"
        );
        assert_anchors(&hidden);

        let running = render_tool_with(
            &header,
            Some(&stale_preview),
            ToolRenderProjection {
                results: &[],
                result_mode: ToolResultMode::Hidden,
                settled: false,
                rewritten: false,
            },
            40,
            false,
        );
        let joined = running.iter().map(row_text).collect::<Vec<_>>().join("\n");
        assert!(joined.contains("Working: preview body"), "{joined}");
        assert_anchors(&running);

        let suffix_only = render_tool_with(
            &header,
            Some(&stale_preview),
            ToolRenderProjection {
                results: &[],
                result_mode: ToolResultMode::Hidden,
                settled: true,
                rewritten: false,
            },
            40,
            false,
        );
        let joined = suffix_only
            .iter()
            .map(row_text)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(joined.contains("Read file"), "{joined}");
        assert!(!joined.contains("preview body"), "{joined}");

        let framed = render_tool_with(
            &header,
            None,
            ToolRenderProjection {
                results: &bodies,
                result_mode: ToolResultMode::Full,
                settled: true,
                rewritten: true,
            },
            24,
            false,
        );
        let bottom = framed.len().saturating_sub(2);
        assert!(row_text(&framed[bottom]).starts_with('└'));
        assert!(row_text(&framed[bottom + 1]).contains("rewritten by hook"));
        assert_anchors(&framed);

        let narrow = render_tool_with(
            &header,
            None,
            ToolRenderProjection {
                results: &bodies,
                result_mode: ToolResultMode::Hidden,
                settled: true,
                rewritten: true,
            },
            6,
            false,
        );
        assert!(narrow.iter().all(|row| line_width(&row.line) <= 6));
        let notice_rows = narrow
            .iter()
            .filter(|row| row_text(row).contains("rewri"))
            .collect::<Vec<_>>();
        assert_eq!(notice_rows.len(), 1, "rewrite notice stays one clipped row");
        let notice_text = row_text(notice_rows[0]);
        assert!(notice_text.starts_with("rewri"), "{notice_text:?}");
        assert!(notice_text.ends_with('…'), "{notice_text:?}");
        assert!(!notice_text.contains("hook"), "{notice_text:?}");
        assert_anchors(&narrow);
    }

    #[test]
    fn visible_body_reason_detection_respects_brief_clipping_wrapping_and_hidden_mode() {
        let reason = "permission denied";
        let layout = TranscriptLayout::uniform(40);
        let shows = |block: &RenderedBlock,
                     mode: ToolResultMode,
                     max_lines: Option<u16>,
                     layout: TranscriptLayout| {
            let bodies = [ToolResultSegmentBody { max_lines, rendered: block }];
            result_body_shows_reason(&bodies, mode, layout, false, reason)
        };

        let visible = markdown_result("```\npermission denied\nsecond line\n```");
        assert!(shows(&visible, ToolResultMode::Full, None, layout));
        assert!(shows(&visible, ToolResultMode::Brief, None, layout));
        assert!(!shows(&visible, ToolResultMode::Hidden, None, layout));

        let clipped = markdown_result("```\nline 00\nline 01\nline 02\nline 03\npermission denied\n```");
        assert!(!shows(&clipped, ToolResultMode::Brief, None, layout));
        assert!(shows(&clipped, ToolResultMode::Brief, Some(8), layout));
        assert!(shows(&clipped, ToolResultMode::Full, None, layout));

        let other = markdown_result("```\nother failure\n```");
        assert!(!shows(&other, ToolResultMode::Full, None, layout));

        let narrow = TranscriptLayout::uniform(12);
        let wrapped = markdown_result("permission denied");
        assert!(shows(&wrapped, ToolResultMode::Full, None, narrow));
        assert!(shows(&wrapped, ToolResultMode::Brief, None, narrow));

        assert!(!shows(
            &visible,
            ToolResultMode::Full,
            None,
            TranscriptLayout::uniform(1),
        ));
    }

    #[test]
    fn multi_segment_dividers_and_independent_brief_budgets_after_wrapping() {
        let header = sample_header();
        let first = markdown_result("first-a\nfirst-b\nfirst-c\nfirst-d\nfirst-e\nfirst-f");
        let second = markdown_result("second-0\nsecond-1\nsecond-2");
        let third = markdown_result("third-only");
        let bodies = [
            ToolResultSegmentBody {
                max_lines: None,
                rendered: &first,
            },
            ToolResultSegmentBody {
                max_lines: Some(2),
                rendered: &second,
            },
            ToolResultSegmentBody {
                max_lines: None,
                rendered: &third,
            },
        ];
        let project = |mode: ToolResultMode, bodies: &[ToolResultSegmentBody<'_>]| {
            render_tool_layout(
                &header,
                None,
                ToolRenderProjection {
                    results: bodies,
                    result_mode: mode,
                    settled: true,
                    rewritten: false,
                },
                TranscriptLayout::uniform(64),
                false,
            )
        };

        let brief = project(ToolResultMode::Brief, &bodies);
        let texts = brief.iter().map(row_text).collect::<Vec<_>>();
        assert!(texts[0].starts_with('┌'), "{texts:?}");
        assert!(texts.last().unwrap().starts_with('└'));
        let dividers = texts
            .iter()
            .enumerate()
            .filter(|(_, text)| text.starts_with('├') && text.ends_with('┤'))
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        assert_eq!(dividers.len(), 2, "{texts:?}");
        assert_eq!(dividers[0] - 1, 4, "default 4-row cap on segment 1: {texts:?}");
        assert!(texts[dividers[0] - 2].contains("first-c"), "{texts:?}");
        assert!(texts[dividers[0] - 1].contains("toolresult full"), "{texts:?}");
        assert!(!texts[..dividers[0]].iter().any(|t| t.contains("first-d")));
        assert!(texts[dividers[0] + 1].contains("second-0"));
        assert!(texts[dividers[1] - 1].contains("toolresult full"), "2-row cap keeps marker: {texts:?}");
        assert!(!texts[dividers[1] - 1].contains("second-1"));
        assert!(texts[dividers[1] + 1].contains("third-only"));
        assert!(!texts[dividers[1] + 1].contains('…'));
        assert_anchors(&brief);

        // A single rendered segment never gets a divider.
        let single = project(ToolResultMode::Brief, &bodies[2..]);
        assert!(!single.iter().any(|row| row_text(row).starts_with('├')));
        assert_anchors(&single);

        let full = project(ToolResultMode::Full, &bodies);
        let full_text = full.iter().map(row_text).collect::<Vec<_>>().join("\n");
        for needle in ["first-e", "first-f", "second-1", "second-2", "third-only"] {
            assert!(full_text.contains(needle), "full shows {needle}: {full_text}");
        }
        assert!(!full_text.contains('…'));

        let hidden = project(ToolResultMode::Hidden, &bodies);
        assert!(hidden.iter().all(|row| !row.full_width));
        assert_anchors(&hidden);
    }

    #[test]
    fn shell_command_and_output_segments_render_in_one_frame_with_shared_budget_rules() {
        let header = sample_header();
        let command = markdown_result(
            "```bash\nif [ \"$v\" = 1 ]; then\n  echo one\nfi\nprintf '%s\\n' tail\n```",
        );
        let output = markdown_result("```\nout-0\nout-1\nout-2\nout-3\nout-4\nout-5\nout-6\nout-7\nout-8\n```");
        let bodies = [
            ToolResultSegmentBody {
                max_lines: Some(4),
                rendered: &command,
            },
            ToolResultSegmentBody {
                max_lines: Some(8),
                rendered: &output,
            },
        ];
        let rows = render_tool_layout(
            &header,
            None,
            ToolRenderProjection {
                results: &bodies,
                result_mode: ToolResultMode::Brief,
                settled: true,
                rewritten: false,
            },
            TranscriptLayout::uniform(80),
            false,
        );
        let texts = rows.iter().map(row_text).collect::<Vec<_>>();
        let divider = texts.iter().position(|t| t.starts_with('├')).expect("divider");
        assert_eq!(divider - 1, 4, "command segment capped at 4 body rows: {texts:?}");
        assert_eq!(texts.len() - 1 - divider, 9, "8 output rows plus omission row: {texts:?}");
        assert!(texts[divider + 1].contains("out-0"));
        assert!(texts[divider + 7].contains("out-6"));
        assert!(texts[divider + 8].contains("toolresult full"), "{texts:?}");
        assert!(texts.iter().all(|t| t.len() > 0));
        assert_anchors(&rows);
    }
}
