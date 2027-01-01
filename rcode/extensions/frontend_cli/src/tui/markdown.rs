//! CommonMark + GFM projection for the TUI transcript (`CLI-API-07`, `CLI-ACC-19`).
//!
//! Comrak parses complete logical blocks; the projection emits styled display rows and
//! compact, lazily laid out tables. Syntect supplies scope-derived foreground colours and
//! text weights for known fenced languages only while syntax highlighting is enabled.
//! Fenced and indented code always keep a uniform code foreground. No row ever carries a
//! background colour or `REVERSED`.
//!
//! `<plain-text>` regions are masked into source-backed literal fragments before parsing
//! and restored afterwards, so Markdown syntax can never consume or normalize their
//! payload. Projected text is made terminal-inert after restoration and before measuring.

use std::sync::{Arc, LazyLock};

use comrak::nodes::{
    ListDelimType, ListType, NodeCodeBlock, NodeHtmlBlock, NodeList, NodeTable, NodeValue,
    TableAlignment,
};
use comrak::{parse_document, Arena, Node, Options};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use syntect::parsing::{
    ParseState, Scope, ScopeStack, SyntaxDefinition, SyntaxReference, SyntaxSet,
};

mod math;

const PLAIN_OPEN: &str = "<plain-text>";
const PLAIN_CLOSE: &str = "</plain-text>";
const CODE_COLOR: Color = Color::Cyan;
const TAB_WIDTH: usize = 4;
const REPLACEMENT: char = '\u{FFFD}';

/// Continuation state for a logical block whose leading source lines were evicted.
///
/// Parser context and lexer checkpoints survive eviction. At most one unfinished code
/// line may be retained temporarily until it is sealed; incomplete indentation is kept
/// as a compact column count. Spec: CLI-API-07, CLI-ACC-19.
#[derive(Clone, Default)]
pub(super) struct Carry {
    plain: bool,
    containers: Vec<ContainerCarry>,
    fence: Option<FenceCarry>,
    indented: bool,
    pending_fence: Option<PendingFence>,
    pending_code: Option<PendingCode>,
    pending_indent: Option<PendingIndent>,
    sealed_code: Option<SealedCode>,
    pending_delimiter: Option<PendingDelimiter>,
    pending_blanks: u8,
}

impl Carry {
    pub(super) fn has_pending_code(&self) -> bool {
        self.pending_code.is_some() || self.pending_indent.is_some()
    }
}

#[derive(Clone)]
struct PendingCode {
    raw: Arc<str>,
    plain_before: bool,
    delimiter_before: Option<PendingDelimiter>,
}
#[derive(Clone, Copy)]
struct PendingIndent {
    columns: usize,
    plain_before: bool,
    delimiter_before: Option<PendingDelimiter>,
}

#[derive(Clone)]
struct SealedCode {
    row: Option<Arc<Row>>,
    lexer_after: Option<LexerCarry>,
    plain_after: bool,
    closing: bool,
    outside_indent: Option<usize>,
    plain_before: bool,
    delimiter_before: Option<PendingDelimiter>,
}

#[derive(Clone)]
enum ContainerCarry {
    Quote,
    Item { list: NodeList, task: Option<bool> },
}

#[derive(Clone, Copy)]
struct PendingDelimiter {
    matched: u8,
    opening: bool,
    closing: bool,
}

enum DelimiterResume {
    Complete { consumed: usize, opening: bool },
    Partial(PendingDelimiter),
    Mismatch,
}

#[derive(Clone)]
struct FenceCarry {
    marker: u8,
    count: usize,
    offset: usize,
    lexer: Option<LexerCarry>,
    pending_info: Option<PendingFenceInfo>,
}

#[derive(Clone)]
struct PendingFence {
    marker: u8,
    count: usize,
    offset: usize,
}

#[derive(Clone)]
struct PendingFenceInfo {
    candidate: Option<LanguageCandidate>,
    started: bool,
    ended: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SyntaxSetKind {
    Default,
    Extended,
}

#[derive(Clone, Copy)]
enum LanguageCandidateSource {
    Alias(&'static str),
    SyntaxName(usize),
    Extension { syntax: usize, extension: usize },
}

#[derive(Clone, Copy)]
struct LanguageCandidate {
    source: LanguageCandidateSource,
    matched: usize,
}

#[derive(Clone)]
struct LexerCarry {
    syntax_set: SyntaxSetKind,
    state: ParseState,
    scopes: ScopeStack,
}

pub(super) struct RenderedBlock {
    pub(super) rows: Vec<Item>,
}

/// A projected block item. Tables stay compact until the viewport asks for a row.
#[derive(Clone, Debug)]
pub(super) enum Item {
    Line(Row),
    Table(Table),
}

#[derive(Clone, Debug)]
pub(super) struct RowSpan {
    pub(super) start: usize,
    pub(super) end: usize,
    pub(super) base: Style,
    pub(super) highlighted: Option<Style>,
}

#[derive(Clone, Debug)]
pub(super) struct QuotePrefix {
    pub(super) text: &'static str,
    pub(super) style: Style,
}

#[derive(Clone, Debug)]
pub(super) struct Row {
    pub(super) text: String,
    pub(super) spans: Vec<RowSpan>,
    pub(super) preserve_whitespace: bool,
    pub(super) quote_prefix: Vec<QuotePrefix>,
}

impl Row {
    fn new(preserve_whitespace: bool) -> Self {
        Self {
            text: String::new(),
            spans: Vec::new(),
            preserve_whitespace,
            quote_prefix: Vec::new(),
        }
    }

    pub(super) fn blank() -> Self {
        Self::new(false)
    }

    fn push(&mut self, text: &str, style: Style) {
        self.push_span(text, style, None);
    }

    fn push_span(&mut self, text: &str, base: Style, highlighted: Option<Style>) {
        if text.is_empty() {
            return;
        }
        let start = self.text.len();
        self.text.push_str(text);
        let end = self.text.len();
        if let Some(last) = self.spans.last_mut() {
            if last.end == start && last.base == base && last.highlighted == highlighted {
                last.end = end;
                return;
            }
        }
        self.spans.push(RowSpan {
            start,
            end,
            base,
            highlighted,
        });
    }

    pub(super) fn prepend_span(&mut self, text: &str, base: Style, highlighted: Option<Style>) {
        if text.is_empty() {
            return;
        }
        let shift = text.len();
        for span in &mut self.spans {
            span.start += shift;
            span.end += shift;
        }
        self.text.insert_str(0, text);
        if let Some(first) = self.spans.first_mut() {
            if first.start == shift && first.base == base && first.highlighted == highlighted {
                first.start = 0;
                return;
            }
        }
        self.spans.insert(
            0,
            RowSpan {
                start: 0,
                end: shift,
                base,
                highlighted,
            },
        );
    }

    /// Recolours the leading source bytes while preserving modifiers and any highlight style.
    pub(super) fn recolor_prefix(&mut self, prefix_len: usize, color: Color) {
        let mut end = prefix_len.min(self.text.len());
        while end > 0 && !self.text.is_char_boundary(end) {
            end -= 1;
        }
        if end == 0 {
            return;
        }
        let old = std::mem::take(&mut self.spans);
        let mut spans = Vec::with_capacity(old.len() + 1);
        for span in old {
            if span.start < end {
                let mid = span.end.min(end);
                if span.start < mid {
                    push_row_span(
                        &mut spans,
                        span.start,
                        mid,
                        span.base.fg(color),
                        span.highlighted,
                    );
                }
                if mid < span.end {
                    push_row_span(&mut spans, mid, span.end, span.base, span.highlighted);
                }
            } else {
                push_row_span(&mut spans, span.start, span.end, span.base, span.highlighted);
            }
        }
        self.spans = spans;
    }

    fn is_empty(&self) -> bool {
        self.text.is_empty()
    }

    /// Replaces terminal control characters with visible, inert equivalents.
    ///
    /// Runs after literal substitution and before any measuring or wrapping. Tabs are
    /// expanded to display whitespace; other C0/DEL/C1 controls become control pictures
    /// or a replacement glyph. Stored transcript source is never mutated.
    fn sanitize(&mut self) {
        if !self.text.chars().any(is_terminal_control) {
            return;
        }
        let text = std::mem::take(&mut self.text);
        let spans = std::mem::take(&mut self.spans);
        for span in spans {
            let mut sanitized = String::new();
            for character in text[span.start..span.end].chars() {
                push_sanitized(&mut sanitized, character);
            }
            self.push_span(&sanitized, span.base, span.highlighted);
        }
    }
}

fn is_terminal_control(character: char) -> bool {
    let code = character as u32;
    code < 0x20 || (0x7f..=0x9f).contains(&code)
}

fn push_sanitized(output: &mut String, character: char) {
    match character {
        '\t' => {
            for _ in 0..TAB_WIDTH {
                output.push(' ');
            }
        }
        character if is_terminal_control(character) => {
            let code = character as u32;
            if code < 0x20 {
                output.push(char::from_u32(0x2400 + code).unwrap_or(REPLACEMENT));
            } else if code == 0x7f {
                output.push('\u{2421}');
            } else {
                output.push(REPLACEMENT);
            }
        }
        character => output.push(character),
    }
}

fn push_row_span(
    spans: &mut Vec<RowSpan>,
    start: usize,
    end: usize,
    base: Style,
    highlighted: Option<Style>,
) {
    if start >= end {
        return;
    }
    if let Some(last) = spans.last_mut() {
        if last.end == start && last.base == base && last.highlighted == highlighted {
            last.end = end;
            return;
        }
    }
    spans.push(RowSpan {
        start,
        end,
        base,
        highlighted,
    });
}

fn append_row(target: &mut Row, source: Row) {
    for span in &source.spans {
        target.push_span(&source.text[span.start..span.end], span.base, span.highlighted);
    }
    target.preserve_whitespace |= source.preserve_whitespace;
}

fn copy_span_range(
    text: &str,
    spans: &[RowSpan],
    start: usize,
    end: usize,
    row: &mut Row,
    trim_space: &mut bool,
) {
    for span in spans {
        let mut start = span.start.max(start);
        let end = span.end.min(end);
        if start >= end {
            continue;
        }
        if *trim_space {
            *trim_space = false;
            if text[start..end].starts_with(' ') {
                start += 1;
            }
        }
        if start < end {
            row.push_span(&text[start..end], span.base, span.highlighted);
        }
    }
}

/// A compact GFM table. Cell text is projected but never padded until a viewport row is
/// requested; column padding is capped to the requested display width.
#[derive(Clone, Debug)]
pub(super) struct Table {
    base: Style,
    alignments: Vec<TableAlignment>,
    widths: Vec<usize>,
    rows: Vec<Vec<Vec<Row>>>,
    heights: Vec<usize>,
    first_prefix: Vec<(String, Style)>,
    prefix: Vec<(String, Style)>,
}

impl Table {
    pub(super) fn row_count(&self) -> usize {
        if self.rows.is_empty() {
            return 0;
        }
        self.heights.iter().sum::<usize>() + 1
    }

    pub(super) fn recolor_prefix(&mut self, prefix_len: usize, color: Color) {
        if let Some(row) = self
            .rows
            .first_mut()
            .and_then(|cells| cells.first_mut())
            .and_then(|rows| rows.first_mut())
        {
            row.recolor_prefix(prefix_len, color);
        }
    }

    pub(super) fn layout_row(&self, index: usize, width: usize) -> Vec<Row> {
        if self.rows.is_empty() {
            return Vec::new();
        }
        let header_height = self.heights[0];
        if index < header_height {
            return vec![self.layout_line(&self.rows[0], index, width, index == 0)];
        }
        let mut cursor = header_height;
        if index == cursor {
            return vec![self.separator(width)];
        }
        cursor += 1;
        for (row_index, cells) in self.rows.iter().enumerate().skip(1) {
            let height = self.heights[row_index];
            if index < cursor + height {
                return vec![self.layout_line(cells, index - cursor, width, false)];
            }
            cursor += height;
        }
        Vec::new()
    }

    fn add_prefix(&mut self, first: &str, rest: &str, style: Style) {
        if !first.is_empty() {
            self.first_prefix.insert(0, (first.to_string(), style));
        }
        if !rest.is_empty() {
            self.prefix.insert(0, (rest.to_string(), style));
        }
    }

    fn column_widths(&self, budget: usize) -> Vec<usize> {
        let natural = self.widths.iter().sum::<usize>();
        if natural == 0 || natural <= budget {
            return self.widths.clone();
        }
        self.widths
            .iter()
            .map(|width| width * budget / natural)
            .collect()
    }

    fn layout_line(&self, cells: &[Vec<Row>], line: usize, width: usize, first: bool) -> Row {
        let prefix = if first { &self.first_prefix } else { &self.prefix };
        let prefix_width = prefix
            .iter()
            .map(|(text, _)| display_width(text))
            .sum::<usize>();
        let separators = self.widths.len().saturating_sub(1) * 3;
        let budget = width.saturating_sub(prefix_width + separators);
        let column_widths = self.column_widths(budget);
        let mut row = Row::new(true);
        for (text, style) in prefix {
            row.push_span(text, *style, None);
        }
        for column in 0..self.widths.len() {
            if column > 0 {
                row.push(" | ", self.base);
            }
            let cell = cells.get(column).and_then(|lines| lines.get(line));
            let cell_width = cell.map_or(0, |cell| display_width(&cell.text));
            let padding = column_widths[column].saturating_sub(cell_width);
            let (left, right) = match self.alignments.get(column).copied() {
                Some(TableAlignment::Right) => (padding, 0),
                Some(TableAlignment::Center) => (padding / 2, padding - padding / 2),
                _ => (0, padding),
            };
            if left > 0 {
                row.push(&" ".repeat(left), self.base);
            }
            if let Some(cell) = cell {
                for span in &cell.spans {
                    row.push_span(
                        &cell.text[span.start..span.end],
                        span.base,
                        span.highlighted,
                    );
                }
            }
            if right > 0 {
                row.push(&" ".repeat(right), self.base);
            }
        }
        row
    }

    fn separator(&self, width: usize) -> Row {
        let prefix_width = self
            .prefix
            .iter()
            .map(|(text, _)| display_width(text))
            .sum::<usize>();
        let separators = self.widths.len().saturating_sub(1) * 3;
        let budget = width.saturating_sub(prefix_width + separators);
        let column_widths = self.column_widths(budget);
        let dim = self.base.add_modifier(Modifier::DIM);
        let mut row = Row::new(true);
        for (text, style) in &self.prefix {
            row.push_span(text, *style, None);
        }
        for (column, column_width) in column_widths.iter().enumerate() {
            if column > 0 {
                row.push("-+-", dim);
            }
            row.push(&"-".repeat(*column_width), dim);
        }
        row
    }
}

/// Advances continuation state across an evicted source prefix.
///
/// The prefix is re-parsed and complete code lines advance the lexer without building
/// display rows. An unfinished code line is shared until it can be sealed.
pub(super) fn advance_carry(discarded: &[&str], carry: &Carry, last_line_open: bool) -> Carry {
    if discarded.is_empty() {
        return carry.clone();
    }
    if let Some(sealed) = &carry.sealed_code {
        if let Some(indent) = sealed.outside_indent {
            let mut first = " ".repeat(indent);
            first.push_str(discarded[0]);
            let mut input = Vec::with_capacity(discarded.len());
            input.push(first.as_str());
            input.extend_from_slice(&discarded[1..]);
            let mut next = carry.clone();
            next.sealed_code = None;
            next.plain = sealed.plain_before;
            next.pending_delimiter = sealed.delimiter_before;
            return advance_carry(&input, &next, last_line_open);
        }
        let mut next = carry.clone();
        next.sealed_code = None;
        next.pending_code = None;
        next.plain = sealed.plain_after;
        next.pending_delimiter = None;
        next.pending_blanks = 0;
        if sealed.closing {
            next.fence = None;
            next.pending_fence = None;
        } else if let Some(fence) = &mut next.fence {
            fence.lexer = sealed.lexer_after.clone();
            fence.pending_info = None;
        }
        return if discarded.len() == 1 {
            next
        } else {
            advance_carry(&discarded[1..], &next, last_line_open)
        };
    }
    let pending_prefix = carry.pending_code.as_ref().map(|pending| pending.raw.clone())
        .or_else(|| carry.pending_indent.map(|pending| Arc::from(" ".repeat(pending.columns))));
    let joined = pending_prefix.map(|prefix| {
        let mut line = String::with_capacity(prefix.len() + discarded[0].len());
        line.push_str(&prefix);
        line.push_str(discarded[0]);
        line
    });
    let mut reconstructed = Vec::new();
    let input: &[&str] = if let Some(first) = &joined {
        reconstructed.push(first.as_str());
        reconstructed.extend_from_slice(&discarded[1..]);
        &reconstructed
    } else {
        discarded
    };
    let initial_plain = carry.pending_code.as_ref().map(|pending| pending.plain_before)
        .or_else(|| carry.pending_indent.map(|pending| pending.plain_before))
        .unwrap_or(carry.plain);
    let initial_delimiter = carry.pending_code.as_ref().map(|pending| pending.delimiter_before)
        .or_else(|| carry.pending_indent.map(|pending| pending.delimiter_before))
        .unwrap_or(carry.pending_delimiter);
    let resumed_delimiter = if joined.is_none() {
        initial_delimiter.map(|pending| resume_delimiter(pending, input[0]))
    } else {
        None
    };
    let masked = if carry.pending_code.is_none() && carry.pending_indent.is_none() {
        mask_plain(input, carry)
    } else {
        mask_plain_from(input, carry, initial_plain, initial_delimiter, select_sentinels(input))
    };
    let MaskedBlock {
        lines,
        open: plain,
        last_plain_before,
        last_delimiter_before,
        open_char,
        close_char,
        ..
    } = masked;
    let mut pending_delimiter = if last_line_open {
        match resumed_delimiter {
            Some(DelimiterResume::Partial(pending)) if input.len() == 1 => Some(pending),
            _ => pending_delimiter(input[input.len() - 1], plain),
        }
    } else {
        None
    };
    let scaffold = format!("{open_char}s{close_char}");
    let (source, _, fence_line, line_count) = source_with_prefix(carry, &lines, &scaffold, true);
    let arena = Arena::new();
    let root = parse_document(&arena, &source, &markdown_options());
    let leaf = last_leaf(root);
    let mut containers = container_context(leaf);
    let mut pending_code = None;
    let mut indented = false;
    let mut pending_indent = None;
    let mut fence = {
        let data = leaf.data();
        match &data.value {
            NodeValue::CodeBlock(code) if code.fenced && !code.closed => {
                let resume = if Some(data.sourcepos.start.line) == fence_line {
                    carry.fence.as_ref().and_then(|fence| fence.lexer.clone())
                } else {
                    None
                };
                let pending_info = if last_line_open && data.sourcepos.start.line == line_count {
                    Some(pending_fence_info(&code.info, &source))
                } else {
                    None
                };
                let unfinished_code = last_line_open && data.sourcepos.start.line < line_count;
                let literal = if unfinished_code {
                    pending_code = Some(PendingCode {
                        raw: Arc::from(input[input.len() - 1]),
                        plain_before: last_plain_before,
                        delimiter_before: last_delimiter_before,
                    });
                    complete_code_lines(&code.literal)
                } else {
                    code.literal.as_str()
                };
                let lexer = if pending_info.as_ref().is_some_and(|info| !info.ended) {
                    None
                } else {
                    advance_lexer(literal, &code.info, resume)
                };
                Some(FenceCarry {
                    marker: code.fence_char,
                    count: code.fence_length,
                    offset: code.fence_offset,
                    lexer,
                    pending_info,
                })
            }
            NodeValue::CodeBlock(code) if !code.fenced && data.sourcepos.end.line == line_count => {
                indented = true;
                if last_line_open {
                    pending_code = Some(PendingCode {
                        raw: Arc::from(input[input.len() - 1]),
                        plain_before: last_plain_before,
                        delimiter_before: last_delimiter_before,
                    });
                }
                None
            }
            _ => None,
        }
    };
    if !containers.is_empty() {
        let marker = format!("{open_char}q{close_char}");
        let (retained, fence_open) = probe_context(
            &source, leaf, &containers, fence.as_ref(), last_line_open, &marker,
        );
        containers.truncate(retained);
        if fence.is_some() && !fence_open {
            fence = None;
            pending_code = None;
        }
    }
    if pending_code.is_none() && last_line_open && !plain && fence.is_none() {
        let last = input[input.len() - 1];
        if !last.is_empty() && last.chars().all(char::is_whitespace) {
            pending_indent = Some(PendingIndent {
                columns: indentation_columns(last),
                plain_before: last_plain_before,
                delimiter_before: last_delimiter_before,
            });
        }
    }
    if pending_code.is_some() {
        pending_delimiter = None;
    }
    let pending_fence = if last_line_open && fence.is_none() {
        potential_pending_fence(&source, line_count).map(|(pending, context)| {
            containers = context;
            pending
        })
    } else {
        None
    };
    let trailing_blanks = discarded.iter().rev().take_while(|line| line.trim().is_empty()).count();
    let pending_blanks = if fence.is_none() && pending_fence.is_none() && !plain && !containers.is_empty() && trailing_blanks > 0 {
        let previous = if trailing_blanks == discarded.len() {
            usize::from(carry.pending_blanks)
        } else {
            0
        };
        (previous + trailing_blanks).min(2) as u8
    } else {
        0
    };
    Carry {
        plain,
        containers,
        fence,
        indented,
        pending_fence,
        pending_code,
        pending_indent,
        sealed_code: None,
        pending_delimiter,
        pending_blanks,
    }
}

fn complete_code_lines(literal: &str) -> &str {
    let without_last_newline = literal.strip_suffix('\n').unwrap_or(literal);
    let end = without_last_newline.rfind('\n').map_or(0, |index| index + 1);
    &literal[..end]
}

fn indentation_columns(text: &str) -> usize {
    text.chars().fold(0, |columns, character| {
        if character == '\t' {
            (columns / TAB_WIDTH + 1) * TAB_WIDTH
        } else {
            columns + 1
        }
    })
}

pub(super) fn render_block(
    lines: &[&str],
    base: Style,
    carry: &Carry,
    highlight: bool,
) -> RenderedBlock {
    if lines.is_empty() {
        return RenderedBlock { rows: Vec::new() };
    }
    let outside_pending = carry.sealed_code.as_ref().and_then(|sealed| {
        sealed.outside_indent.map(|indent| PendingCode {
            raw: Arc::from(" ".repeat(indent)),
            plain_before: sealed.plain_before,
            delimiter_before: sealed.delimiter_before,
        })
    });
    let indent_pending = carry.pending_indent.map(|pending| PendingCode {
        raw: Arc::from(" ".repeat(pending.columns)),
        plain_before: pending.plain_before,
        delimiter_before: pending.delimiter_before,
    });
    let pending = carry.pending_code.as_ref()
        .or(indent_pending.as_ref())
        .or(outside_pending.as_ref());
    let sealed = carry.sealed_code.as_ref().filter(|sealed| sealed.outside_indent.is_none());
    let joined = pending.map(|pending| {
        let mut line = String::with_capacity(pending.raw.len() + lines[0].len());
        line.push_str(&pending.raw);
        line.push_str(lines[0]);
        line
    });
    let mut reconstructed = Vec::new();
    let input: &[&str] = if sealed.is_some() {
        &lines[1..]
    } else if let Some(first) = &joined {
        reconstructed.push(first.as_str());
        reconstructed.extend_from_slice(&lines[1..]);
        &reconstructed
    } else {
        lines
    };
    let initial_plain = sealed.map(|sealed| sealed.plain_after)
        .or_else(|| pending.map(|pending| pending.plain_before))
        .unwrap_or(carry.plain);
    let initial_delimiter = if sealed.is_some() {
        None
    } else {
        pending.map_or(carry.pending_delimiter, |pending| pending.delimiter_before)
    };
    let mut mask_override = None;
    if sealed.is_some_and(|sealed| sealed.closing) {
        let mut context = carry.clone();
        context.fence = None;
        mask_override = Some(context);
    }
    let mask_carry = mask_override.as_ref().unwrap_or(carry);
    let masked = if pending.is_none() && sealed.is_none() {
        mask_plain(input, carry)
    } else {
        mask_plain_from(input, mask_carry, initial_plain, initial_delimiter, select_sentinels(input))
    };
    let MaskedBlock {
        lines: mut masked_lines,
        mut plain,
        open_char,
        close_char,
        ..
    } = masked;
    let scaffold = format!("{open_char}s{close_char}");
    let code_marker = format!("{open_char}c{close_char}");
    let mut emitted = vec![false; plain.len()];
    let hidden_code_prefix = pending.map(|pending| {
        hide_pending_fragments(&mut plain, pending.raw.len(), &mut emitted);
        pending_code_prefix(pending, carry, &masked_lines[0], &scaffold, open_char, close_char)
    });
    if let Some(sealed) = sealed {
        for fragment in &mut plain {
            fragment.line += 1;
        }
        let content = if sealed.closing {
            let fence = carry.fence.as_ref().expect("sealed code has a fence");
            std::iter::repeat(char::from(fence.marker)).take(fence.count).collect::<String>()
        } else {
            code_marker.clone()
        };
        masked_lines.insert(0, code_continuation_line(carry, &content));
    }
    let (mut source, mut synthetic_lines, mut fence_line, _) =
        source_with_prefix(carry, &masked_lines, &scaffold, true);
    source = protect_dollar_math_source(&source);
    let arena = Arena::new();
    let mut root = parse_document(&arena, &source, &markdown_options());
    if pending_opening(carry) && !fence_line.is_some_and(|line| has_fence_at_line(root, line)) {
        let (fallback, fallback_lines, fallback_fence, _) =
            source_with_prefix(carry, &masked_lines, &scaffold, false);
        source = protect_dollar_math_source(&fallback);
        synthetic_lines = fallback_lines;
        fence_line = fallback_fence;
        root = parse_document(&arena, &source, &markdown_options());
    }
    let pending_outside = pending.is_some() && !pending_line_is_code(root, fence_line, synthetic_lines + 1);
    let resume = carry.fence.as_ref().and_then(|fence| {
        fence.lexer.as_ref().filter(|_| {
            fence_line.is_some_and(|line| has_fence_at_line(root, line))
        }).cloned()
    });
    let mut renderer = Renderer {
        base,
        plain: &plain,
        highlight,
        resume,
        emitted,
        next_fragment: 0,
        synthetic_lines,
        hidden_code_prefix,
        indented_prefix: carry.indented,
        suppress_empty_code: pending.is_some() && !pending_outside && lines[0].is_empty(),
        pending_outside,
        sealed_code: sealed.cloned(),
        code_marker: &code_marker,
        open_char,
        close_char,
    };
    let mut items = renderer.render_blocks(root.children(), true);
    items.retain(|item| match item {
        Item::Line(row) => !row.text.contains(&scaffold),
        Item::Table(_) => true,
    });
    renderer.finish(&mut items);
    if let Some(sealed) = sealed {
        if sealed.closing {
            if let Some(row) = &sealed.row {
                items.insert(0, Item::Line((**row).clone()));
            }
        } else if let Some(index) = items.iter().position(|item| {
            matches!(item, Item::Line(row) if row.text.contains(&code_marker))
        }) {
            if let Some(row) = &sealed.row {
                items[index] = Item::Line((**row).clone());
            } else {
                items.remove(index);
            }
        }
    }
    RenderedBlock { rows: items }
}

/// Seals an evicted unfinished code line after its retained suffix has completed.
/// The cached row is display-only; the discarded raw prefix is released.
pub(super) fn seal_carry(lines: &[&str], base: Style, carry: &Carry) -> Carry {
    let promoted = carry.pending_indent.map(|indent| {
        let mut carry = carry.clone();
        carry.pending_code = Some(PendingCode {
            raw: Arc::from(" ".repeat(indent.columns)),
            plain_before: indent.plain_before,
            delimiter_before: indent.delimiter_before,
        });
        carry.pending_indent = None;
        carry
    });
    let carry = promoted.as_ref().unwrap_or(carry);
    let Some(pending) = &carry.pending_code else {
        return carry.clone();
    };
    if lines.is_empty() {
        return advance_carry(&[""], carry, false);
    }
    let mut joined = String::with_capacity(pending.raw.len() + lines[0].len());
    joined.push_str(&pending.raw);
    joined.push_str(lines[0]);
    let mut input = Vec::with_capacity(lines.len());
    input.push(joined.as_str());
    input.extend_from_slice(&lines[1..]);
    let sentinels = select_sentinels(&input);
    let MaskedBlock { lines: masked_lines, open_char, close_char, .. } = mask_plain_from(
        &input, carry, pending.plain_before, pending.delimiter_before, sentinels,
    );
    let scaffold = format!("{open_char}s{close_char}");
    let (source, synthetic_lines, fence_line, _) =
        source_with_prefix(carry, &masked_lines, &scaffold, true);
    let arena = Arena::new();
    let root = parse_document(&arena, &source, &markdown_options());
    let current_code = code_node_for_line(root, synthetic_lines + 1);
    let in_code = current_code.is_some()
        && pending_line_is_code(root, fence_line, synthetic_lines + 1);
    let (closing, lexer_after) = current_code.map(|node| {
        let data = node.data();
        match &data.value {
            NodeValue::CodeBlock(code) => {
                let closing = carry.fence.is_some()
                    && code.fenced
                    && code.closed
                    && data.sourcepos.end.line == synthetic_lines + 1;
                let first = code.literal.split_inclusive('\n').next().unwrap_or("");
                let resume = carry.fence.as_ref().and_then(|fence| fence.lexer.clone());
                (
                    closing,
                    if code.fenced && !closing {
                        advance_lexer(first, &code.info, resume)
                    } else {
                        None
                    },
                )
            }
            _ => (false, None),
        }
    }).unwrap_or((carry.fence.is_some(), None));
    let plain_after = mask_plain_from(
        &[joined.as_str()], carry, pending.plain_before, pending.delimiter_before, sentinels,
    ).open;
    let row = if closing || lines[0].is_empty() {
        None
    } else {
        render_block(lines, base, carry, true).rows.into_iter().find_map(|item| match item {
            Item::Line(row) => Some(Arc::new(row)),
            Item::Table(_) => None,
        })
    };
    let mut sealed = carry.clone();
    sealed.pending_code = None;
    sealed.pending_delimiter = None;
    sealed.plain = plain_after;
    sealed.indented = in_code && carry.fence.is_none();
    let outside_indent = (!in_code).then(|| pending.raw.bytes().fold(0, |column, byte| {
        if byte == b'\t' { (column / 4 + 1) * 4 } else { column + 1 }
    }));
    sealed.sealed_code = Some(SealedCode {
        row, lexer_after, plain_after, closing, outside_indent,
        plain_before: pending.plain_before,
        delimiter_before: pending.delimiter_before,
    });
    sealed
}

fn hide_pending_fragments(fragments: &mut [LiteralFragment<'_>], boundary: usize, emitted: &mut [bool]) {
    for (index, fragment) in fragments.iter_mut().enumerate() {
        if fragment.line != 0 {
            continue;
        }
        let end = fragment.source_offset + fragment.text.len();
        if end <= boundary {
            emitted[index] = true;
        } else if fragment.source_offset < boundary {
            let text = fragment.text;
            fragment.text = &text[boundary - fragment.source_offset..];
            fragment.source_offset = boundary;
        }
    }
}

fn pending_code_prefix(
    pending: &PendingCode,
    carry: &Carry,
    masked_line: &str,
    scaffold: &str,
    open_char: char,
    close_char: char,
) -> usize {
    let prefix = mask_plain_from(
        &[pending.raw.as_ref()], carry, pending.plain_before, pending.delimiter_before,
        (open_char, close_char),
    );
    let prefix_line = &prefix.lines[0];
    let mut prefix_end = prefix_line.len();
    if prefix.open {
        if let Some(start) = prefix_line.rfind(open_char) {
            let digits = &prefix_line[start + open_char.len_utf8()..];
            if digits.strip_suffix(close_char).is_some_and(|text| text.bytes().all(|byte| byte.is_ascii_digit())) {
                prefix_end = start;
            }
        }
    }
    let mut boundary = prefix_line.as_bytes()[..prefix_end].iter()
        .zip(masked_line.as_bytes())
        .take_while(|(left, right)| left == right)
        .count();
    while boundary > 0 && !masked_line.is_char_boundary(boundary) {
        boundary -= 1;
    }
    let marker = format!("{open_char}p{close_char}");
    let mut probe = String::with_capacity(masked_line.len() + marker.len());
    probe.push_str(&masked_line[..boundary]);
    probe.push_str(&marker);
    probe.push_str(&masked_line[boundary..]);
    let (source, _, fence_line, _) = source_with_prefix(carry, &[probe], scaffold, true);
    let arena = Arena::new();
    let root = parse_document(&arena, &source, &markdown_options());
    if let Some(node) = fence_line.and_then(|line| fence_node_at_line(root, line)) {
        let data = node.data();
        if let NodeValue::CodeBlock(code) = &data.value {
            if let Some(index) = code.literal.find(&marker) {
                let synthetic_prefix = if carry.indented { scaffold.len() + 1 } else { 0 };
                return index.saturating_sub(synthetic_prefix);
            }
        }
    }
    if let Some(node) = node_with_marker(root, &marker) {
        let data = node.data();
        if let NodeValue::CodeBlock(code) = &data.value {
            if let Some(index) = code.literal.find(&marker) {
                let synthetic_prefix = if carry.indented { scaffold.len() + 1 } else { 0 };
                return index.saturating_sub(synthetic_prefix);
            }
        }
    }
    let (source, _, fence_line, _) = source_with_prefix(carry, &[masked_line[..boundary].to_string()], scaffold, true);
    let arena = Arena::new();
    let root = parse_document(&arena, &source, &markdown_options());
    fence_line.and_then(|line| fence_node_at_line(root, line)).and_then(|node| {
        let data = node.data();
        match &data.value {
            NodeValue::CodeBlock(code) => Some(code.literal.split('\n').next().unwrap_or("").len()),
            _ => None,
        }
    }).unwrap_or(0)
}

fn code_continuation_line(carry: &Carry, content: &str) -> String {
    let mut line = String::new();
    for container in &carry.containers {
        match container {
            ContainerCarry::Quote => line.push_str("> "),
            ContainerCarry::Item { list, .. } => line.push_str(&" ".repeat(list.marker_offset + list.padding)),
        }
    }
    if let Some(fence) = &carry.fence {
        line.push_str(&" ".repeat(fence.offset));
    }
    if carry.indented && carry.fence.is_none() {
        line.push_str("    ");
    }
    line.push_str(content);
    line
}

fn trim_row_prefix(row: &mut Row, length: usize) {
    let mut start = length.min(row.text.len());
    while start > 0 && !row.text.is_char_boundary(start) {
        start -= 1;
    }
    if start == 0 {
        return;
    }
    let mut trimmed = Row::new(row.preserve_whitespace);
    let mut trim_space = false;
    copy_span_range(&row.text, &row.spans, start, row.text.len(), &mut trimmed, &mut trim_space);
    *row = trimmed;
}

/// Reconstruct only the Comrak container geometry needed to parse the retained tail.
fn synthetic_prefix(carry: &Carry, scaffold: &str, include_opening: bool) -> (Vec<String>, Option<usize>) {
    let mut lines = Vec::new();
    let mut continuation = String::new();
    if !carry.containers.is_empty() {
        let mut header = String::new();
        for container in &carry.containers {
            match container {
                ContainerCarry::Quote => {
                    header.push_str("> ");
                    continuation.push_str("> ");
                }
                ContainerCarry::Item { list, task } => {
                    header.push_str(&" ".repeat(list.marker_offset));
                    let marker = match list.list_type {
                        ListType::Bullet => char::from(list.bullet_char).to_string(),
                        ListType::Ordered => {
                            let delimiter = match list.delimiter {
                                ListDelimType::Paren => ')',
                                ListDelimType::Period => '.',
                            };
                            format!("{}{delimiter}", list.start)
                        }
                    };
                    header.push_str(&marker);
                    header.push_str(&" ".repeat(list.padding.saturating_sub(marker.len()).max(1)));
                    continuation.push_str(&" ".repeat(list.marker_offset + list.padding));
                    if let Some(checked) = task {
                        header.push_str(if *checked { "[x] " } else { "[ ] " });
                    }
                }
            }
        }
        header.push_str(scaffold);
        lines.push(header);
        for _ in 0..carry.pending_blanks {
            lines.push(String::new());
        }
    }
    if include_opening && carry.indented && carry.fence.is_none() {
        continuation.push_str("    ");
        continuation.push_str(scaffold);
        lines.push(continuation.clone());
    }
    let mut fence_line = None;
    if include_opening {
        if let Some(fence) = &carry.fence {
            continuation.push_str(&" ".repeat(fence.offset));
            continuation.extend(std::iter::repeat(char::from(fence.marker)).take(fence.count));
            if let Some(info) = &fence.pending_info {
                continuation.push(' ');
                if info.started {
                    if let Some(candidate) = info.candidate {
                        let token = match candidate.source {
                            LanguageCandidateSource::Alias(alias) => alias,
                            LanguageCandidateSource::SyntaxName(syntax) => {
                                syntax_set(SyntaxSetKind::Default).syntaxes()[syntax]
                                    .name
                                    .as_str()
                            }
                            LanguageCandidateSource::Extension { syntax, extension } => {
                                syntax_set(SyntaxSetKind::Default).syntaxes()[syntax]
                                    .file_extensions[extension]
                                    .as_str()
                            }
                        };
                        continuation.push_str(&token[..candidate.matched]);
                    } else {
                        continuation.push(REPLACEMENT);
                    }
                }
                if info.ended {
                    continuation.push(' ');
                }
            }
            lines.push(continuation);
            fence_line = Some(lines.len());
        } else if let Some(fence) = &carry.pending_fence {
            continuation.push_str(&" ".repeat(fence.offset));
            continuation.extend(std::iter::repeat(char::from(fence.marker)).take(fence.count));
            lines.push(continuation);
            fence_line = Some(lines.len());
        }
    }
    (lines, fence_line)
}

fn pending_opening(carry: &Carry) -> bool {
    carry.pending_fence.is_some()
        || carry.fence.as_ref().is_some_and(|fence| fence.pending_info.is_some())
}

fn source_with_prefix(
    carry: &Carry,
    lines: &[String],
    scaffold: &str,
    include_opening: bool,
) -> (String, usize, Option<usize>, usize) {
    let (prefix, fence_line) = synthetic_prefix(carry, scaffold, include_opening);
    let merge = include_opening && pending_opening(carry) && !lines.is_empty();
    let synthetic_lines = prefix.len() - usize::from(merge);
    let mut source = String::new();
    let mut line_count = 0;
    for line in &prefix {
        if line_count > 0 {
            source.push('\n');
        }
        source.push_str(line);
        line_count += 1;
    }
    for (index, line) in lines.iter().enumerate() {
        if !(merge && index == 0) {
            if line_count > 0 {
                source.push('\n');
            }
            line_count += 1;
        }
        source.push_str(line);
    }
    source.push('\n');
    (source, synthetic_lines, fence_line, line_count)
}

fn pending_fence_info(info: &str, source: &str) -> PendingFenceInfo {
    let token = info.split_whitespace().next().unwrap_or("");
    let started = !token.is_empty();
    let last_line = source.strip_suffix('\n').unwrap_or(source).rsplit('\n').next().unwrap_or("");
    let ended = started && (info.split_whitespace().nth(1).is_some()
        || last_line.chars().last().is_some_and(char::is_whitespace));
    let candidate = if started {
        LANGUAGE_ALIASES
            .iter()
            .find_map(|alias| {
                token_prefix_matches(alias.label, token).then_some(LanguageCandidate {
                    source: LanguageCandidateSource::Alias(alias.label),
                    matched: token.len(),
                })
            })
            .or_else(|| {
                syntax_set(SyntaxSetKind::Default)
                    .syntaxes()
                    .iter()
                    .enumerate()
                    .find_map(|(index, syntax)| {
                        if token_prefix_matches(&syntax.name, token) {
                            return Some(LanguageCandidate {
                                source: LanguageCandidateSource::SyntaxName(index),
                                matched: token.len(),
                            });
                        }
                        syntax.file_extensions.iter().enumerate().find_map(
                            |(extension, name)| {
                                token_prefix_matches(name, token).then_some(LanguageCandidate {
                                    source: LanguageCandidateSource::Extension {
                                        syntax: index,
                                        extension,
                                    },
                                    matched: token.len(),
                                })
                            },
                        )
                    })
            })
    } else {
        None
    };
    PendingFenceInfo { candidate, started, ended }
}

fn token_prefix_matches(candidate: &str, token: &str) -> bool {
    candidate.get(..token.len()).is_some_and(|prefix| prefix.eq_ignore_ascii_case(token))
}

fn potential_pending_fence(source: &str, line_count: usize) -> Option<(PendingFence, Vec<ContainerCarry>)> {
    let without_newline = source.strip_suffix('\n')?;
    let last = without_newline.rsplit('\n').next()?;
    let marker = *last.as_bytes().last()?;
    if marker != b'`' && marker != b'~' {
        return None;
    }
    let count = last.bytes().rev().take_while(|byte| *byte == marker).count();
    if count >= 3 {
        return None;
    }
    let mut trial = String::with_capacity(source.len() + 3 - count);
    trial.push_str(without_newline);
    trial.extend(std::iter::repeat(char::from(marker)).take(3 - count));
    trial.push('\n');
    let arena = Arena::new();
    let root = parse_document(&arena, &trial, &markdown_options());
    let leaf = last_leaf(root);
    let data = leaf.data();
    match &data.value {
        NodeValue::CodeBlock(code) if code.fenced && !code.closed && data.sourcepos.start.line == line_count => {
            Some((PendingFence { marker, count, offset: code.fence_offset }, container_context(leaf)))
        }
        _ => None,
    }
}

fn container_context(node: Node<'_>) -> Vec<ContainerCarry> {
    let mut containers = Vec::new();
    let mut current = Some(node);
    while let Some(node) = current {
        let parent = node.parent();
        let container = {
            let data = node.data();
            match &data.value {
                NodeValue::BlockQuote => Some(ContainerCarry::Quote),
                NodeValue::Item(list) => Some(ContainerCarry::Item { list: list.clone(), task: None }),
                NodeValue::TaskItem(task) => parent.and_then(|parent| {
                    let data = parent.data();
                    match &data.value {
                        NodeValue::List(list) => Some(ContainerCarry::Item {
                            list: list.clone(),
                            task: Some(task.symbol.is_some()),
                        }),
                        _ => None,
                    }
                }),
                _ => None,
            }
        };
        if let Some(container) = container {
            containers.push(container);
        }
        current = parent;
    }
    containers.reverse();
    containers
}

fn probe_context(
    source: &str,
    leaf: Node<'_>,
    containers: &[ContainerCarry],
    fence: Option<&FenceCarry>,
    last_line_open: bool,
    marker: &str,
) -> (usize, bool) {
    let mut context = Carry::default();
    context.containers = containers.to_vec();
    context.fence = fence.map(|fence| FenceCarry {
        marker: fence.marker,
        count: fence.count,
        offset: fence.offset,
        lexer: None,
        pending_info: None,
    });
    let continuation = code_continuation_line(&context, marker);
    let mut probe = String::with_capacity(source.len() + continuation.len() + 1);
    if last_line_open {
        probe.push_str(source.strip_suffix('\n').unwrap_or(source));
    } else {
        probe.push_str(source);
    }
    probe.push_str(&continuation);
    probe.push('\n');
    let arena = Arena::new();
    let root = parse_document(&arena, &probe, &markdown_options());
    let Some(found) = node_with_marker(root, marker) else {
        return (0, false);
    };
    let expected = container_positions(leaf);
    let actual = container_positions(found);
    let retained = expected.iter().zip(&actual).take_while(|(left, right)| left == right).count();
    let fence_open = fence.is_some() && {
        let original_line = leaf.data().sourcepos.start.line;
        fence_node_at_line(root, original_line).is_some_and(|node| {
            let data = node.data();
            match &data.value {
                NodeValue::CodeBlock(code) => code.literal.contains(marker) || code.info.contains(marker),
                _ => false,
            }
        })
    };
    (retained, fence_open)
}

fn container_positions(node: Node<'_>) -> Vec<(usize, usize, bool)> {
    let mut positions = Vec::new();
    let mut current = Some(node);
    while let Some(node) = current {
        let data = node.data();
        let quote = match &data.value {
            NodeValue::BlockQuote => Some(true),
            NodeValue::Item(_) | NodeValue::TaskItem(_) => Some(false),
            _ => None,
        };
        if let Some(quote) = quote {
            positions.push((data.sourcepos.start.line, data.sourcepos.start.column, quote));
        }
        current = node.parent();
    }
    positions.reverse();
    positions
}

fn node_with_marker<'a>(node: Node<'a>, marker: &str) -> Option<Node<'a>> {
    let contains = {
        let data = node.data();
        match &data.value {
            NodeValue::Text(text) => text.contains(marker),
            NodeValue::Raw(text) | NodeValue::FrontMatter(text) => text.contains(marker),
            NodeValue::Code(code) => code.literal.contains(marker),
            NodeValue::CodeBlock(code) => code.literal.contains(marker) || code.info.contains(marker),
            NodeValue::HtmlBlock(html) => html.literal.contains(marker),
            NodeValue::HtmlInline(html) => html.contains(marker),
            NodeValue::Link(link) | NodeValue::Image(link) => link.url.contains(marker) || link.title.contains(marker),
            _ => false,
        }
    };
    if contains {
        Some(node)
    } else {
        node.children().find_map(|child| node_with_marker(child, marker))
    }
}

fn markdown_options() -> Options<'static> {
    let mut options = Options::default();
    options.extension.table = true;
    options.extension.tasklist = true;
    options.extension.strikethrough = true;
    options.extension.autolink = true;
    options.extension.cjk_friendly_emphasis = true;
    options.extension.math_dollars = true;
    options
}

fn protect_dollar_math_source(source: &str) -> String {
    let mut output = String::with_capacity(source.len());
    let ends_with_newline = source.ends_with('\n');
    let body = source.strip_suffix('\n').unwrap_or(source);
    let mut fence: Option<(u8, usize)> = None;
    for (index, line) in body.split('\n').enumerate() {
        if index > 0 {
            output.push('\n');
        }
        let content = strip_quote_prefix(line);
        if fence.is_none() && is_indented_code(content) {
            output.push_str(line);
            continue;
        }
        if let Some((marker, minimum)) = fence {
            if let Some((candidate, count, rest)) = fence_marker(content) {
                if candidate == marker && count >= minimum && rest.trim().is_empty() {
                    fence = None;
                }
            }
            output.push_str(line);
            continue;
        }
        if let Some((marker, count, _)) = fence_marker(content) {
            fence = Some((marker, count));
            output.push_str(line);
            continue;
        }
        output.push_str(&protect_dollar_math_line(line));
    }
    if ends_with_newline {
        output.push('\n');
    }
    output
}

fn strip_quote_prefix(line: &str) -> &str {
    let mut rest = line;
    loop {
        let trimmed = rest.trim_start_matches(' ');
        let Some(after) = trimmed.strip_prefix('>') else {
            return rest;
        };
        rest = after.strip_prefix(' ').unwrap_or(after);
    }
}

fn is_indented_code(line: &str) -> bool {
    let mut columns = 0;
    for character in line.chars() {
        match character {
            ' ' => {
                columns += 1;
                if columns >= 4 {
                    return true;
                }
            }
            '\t' => return true,
            _ => return false,
        }
    }
    false
}

fn protect_dollar_math_line(line: &str) -> String {
    let bytes = line.as_bytes();
    let mut output = String::with_capacity(line.len());
    let mut cursor = 0;
    while cursor < bytes.len() {
        match bytes[cursor] {
            b'\\' => {
                output.push('\\');
                cursor += 1;
                if let Some(character) = line[cursor..].chars().next() {
                    output.push(character);
                    cursor += character.len_utf8();
                }
            }
            b'`' => {
                if let Some(end) = code_span_end(line, cursor) {
                    output.push_str(&line[cursor..end]);
                    cursor = end;
                } else {
                    output.push('`');
                    cursor += 1;
                }
            }
            b'<' => {
                if let Some(end) = angle_span_end(line, cursor) {
                    output.push_str(&line[cursor..end]);
                    cursor = end;
                } else {
                    output.push('<');
                    cursor += 1;
                }
            }
            b'$' => {
                let dollars = if bytes.get(cursor + 1) == Some(&b'$') {
                    2
                } else {
                    1
                };
                if let Some(close) = find_math_close(line, cursor, dollars) {
                    let end = close + dollars;
                    output.push_str(&line[cursor..end]);
                    cursor = end;
                } else {
                    for _ in 0..dollars {
                        output.push('\\');
                        output.push('$');
                    }
                    cursor += dollars;
                }
            }
            _ => {
                let character = line[cursor..]
                    .chars()
                    .next()
                    .expect("cursor is within line");
                output.push(character);
                cursor += character.len_utf8();
            }
        }
    }
    output
}

fn code_span_end(line: &str, start: usize) -> Option<usize> {
    let bytes = line.as_bytes();
    let run = bytes[start..].iter().take_while(|byte| **byte == b'`').count();
    let mut cursor = start + run;
    while cursor < bytes.len() {
        if bytes[cursor] == b'`' {
            let other = bytes[cursor..].iter().take_while(|byte| **byte == b'`').count();
            if other == run {
                return Some(cursor + other);
            }
            cursor += other;
        } else {
            cursor += 1;
        }
    }
    None
}

fn angle_span_end(line: &str, start: usize) -> Option<usize> {
    let rest = line.get(start + 1..)?;
    let first = *rest.as_bytes().first()?;
    if !(first.is_ascii_alphabetic() || first == b'/' || first == b'!' || first == b'?') {
        return None;
    }
    let offset = if let Some(comment) = rest.strip_prefix("!--") {
        comment.find("-->").map(|end| start + 1 + 3 + end + 3)
    } else {
        rest.find('>').map(|end| start + 1 + end + 1)
    }?;
    Some(offset)
}

fn find_math_close(line: &str, open: usize, dollars: usize) -> Option<usize> {
    let bytes = line.as_bytes();
    let mut cursor = open + dollars;
    if dollars == 1 && bytes.get(cursor).is_none_or(|byte| byte.is_ascii_whitespace()) {
        return None;
    }
    while cursor < bytes.len() {
        match bytes[cursor] {
            b'\\' => {
                let mut end = cursor;
                while end < bytes.len() && bytes[end] == b'\\' {
                    end += 1;
                }
                if end < bytes.len() && bytes[end] == b'$' && (end - cursor) % 2 == 1 {
                    cursor = end + 1;
                } else {
                    cursor = end;
                }
            }
            b'`' => {
                if code_span_end(line, cursor).is_some() {
                    return None;
                }
                cursor += 1;
            }
            b'<' => {
                if angle_span_end(line, cursor).is_some() {
                    return None;
                }
                cursor += 1;
            }
            b'$' => {
                if dollars == 1 {
                    if cursor <= open + 1 {
                        return None;
                    }
                    if bytes[cursor - 1].is_ascii_whitespace() {
                        return None;
                    }
                    if bytes.get(cursor + 1).is_some_and(|byte| byte.is_ascii_digit()) {
                        return None;
                    }
                    return Some(cursor);
                }
                if bytes.get(cursor + 1) == Some(&b'$') {
                    if cursor <= open + 2 {
                        return None;
                    }
                    return Some(cursor);
                }
                cursor += 1;
            }
            _ => cursor += 1,
        }
    }
    None
}

struct MaskedBlock<'a> {
    lines: Vec<String>,
    plain: Vec<LiteralFragment<'a>>,
    open: bool,
    last_plain_before: bool,
    last_delimiter_before: Option<PendingDelimiter>,
    open_char: char,
    close_char: char,
}

#[derive(Clone)]
struct LiteralFragment<'a> {
    text: &'a str,
    line: usize,
    source_offset: usize,
    break_after: bool,
}

fn mask_plain<'a>(lines: &[&'a str], carry: &Carry) -> MaskedBlock<'a> {
    mask_plain_from(
        lines,
        carry,
        carry.plain,
        carry.pending_delimiter,
        select_sentinels(lines),
    )
}

fn mask_plain_from<'a>(
    lines: &[&'a str],
    carry: &Carry,
    initial_plain: bool,
    initial_delimiter: Option<PendingDelimiter>,
    (open_char, close_char): (char, char),
) -> MaskedBlock<'a> {
    let mut masked_lines = Vec::with_capacity(lines.len());
    let mut plain_fragments = Vec::new();
    let mut plain = initial_plain;
    let mut last_plain_before = initial_plain;
    let mut last_delimiter_before = initial_delimiter;
    let mut fence = carry.fence.as_ref().map(|fence| (fence.marker, fence.count));

    let mut initial_skip = 0;
    if let (Some(pending), Some(first)) = (initial_delimiter, lines.first()) {
        if let DelimiterResume::Complete { consumed, opening } = resume_delimiter(pending, first) {
            initial_skip = consumed;
            plain = opening;
        }
    }
    for (line_index, &line) in lines.iter().enumerate() {
        if line_index + 1 == lines.len() {
            last_plain_before = if line_index == 0 { initial_plain } else { plain };
            last_delimiter_before = if line_index == 0 { initial_delimiter } else { None };
        }
        let source_skip = if line_index == 0 { initial_skip } else { 0 };
        let working = &line[source_skip..];
        let plain_at_start = plain;
        let fence_at_start = fence;
        let indentation = working.len() - working.trim_start_matches(' ').len();
        let escape_fence = !plain_at_start
            && fence_at_start.is_none()
            && indentation <= 3
            && fence_marker(working).is_some_and(|(_, _, rest)| {
                rest.starts_with(PLAIN_OPEN) || rest.starts_with(PLAIN_CLOSE)
            });

        if !plain_at_start && !escape_fence {
            if let Some((marker, minimum)) = fence {
                if let Some((candidate, count, rest)) = fence_marker(working) {
                    if candidate == marker && count >= minimum && rest.trim().is_empty() {
                        fence = None;
                    }
                }
            } else if let Some((marker, count, _)) = fence_marker(working) {
                fence = Some((marker, count));
            }
        }

        let mut output = String::with_capacity(working.len());
        let mut cursor = 0;
        if escape_fence {
            let (marker, count, rest) = fence_marker(working).expect("fence marker exists");
            let prefix_len = working.len() - rest.len() - count;
            output.push_str(&working[..prefix_len]);
            for _ in 0..count {
                output.push('\\');
                output.push(char::from(marker));
            }
            cursor = prefix_len + count;
        }
        let mut line_fragment = None;
        while cursor < working.len() {
            if plain {
                let remainder = &working[cursor..];
                if let Some(close_offset) = remainder.find(PLAIN_CLOSE) {
                    let end = cursor + close_offset;
                    if !(cursor == 0 && close_offset == 0) {
                        line_fragment = Some(push_fragment(
                            &mut output,
                            &mut plain_fragments,
                            &working[cursor..end],
                            line_index,
                            source_skip + cursor,
                            open_char,
                            close_char,
                        ));
                    }
                    cursor = end + PLAIN_CLOSE.len();
                    plain = false;
                } else {
                    line_fragment = Some(push_fragment(
                        &mut output,
                        &mut plain_fragments,
                        &working[cursor..],
                        line_index,
                        source_skip + cursor,
                        open_char,
                        close_char,
                    ));
                    cursor = working.len();
                }
                continue;
            }

            let remainder = &working[cursor..];
            let open_at = remainder.find(PLAIN_OPEN);
            let close_at = remainder.find(PLAIN_CLOSE);
            let marker = match (open_at, close_at) {
                (Some(open), Some(close)) if open <= close => Some((open, true)),
                (Some(_), Some(close)) => Some((close, false)),
                (Some(open), None) => Some((open, true)),
                (None, Some(close)) => Some((close, false)),
                (None, None) => None,
            };
            let Some((offset, opening)) = marker else {
                output.push_str(remainder);
                break;
            };
            output.push_str(&remainder[..offset]);
            if opening {
                cursor += offset + PLAIN_OPEN.len();
                plain = true;
                if cursor == working.len() {
                    line_fragment = Some(push_fragment(
                        &mut output,
                        &mut plain_fragments,
                        "",
                        line_index,
                        source_skip + cursor,
                        open_char,
                        close_char,
                    ));
                }
            } else {
                cursor += offset + PLAIN_CLOSE.len();
                plain = false;
            }
        }

        if plain {
            match line_fragment {
                Some(index) => {
                    if let Some(fragment) = plain_fragments.get_mut(index) {
                        fragment.break_after = true;
                    }
                }
                None => {
                    let index = plain_fragments.len();
                    plain_fragments.push(LiteralFragment {
                        text: "",
                        line: line_index,
                        source_offset: source_skip + working.len(),
                        break_after: true,
                    });
                    output.push(open_char);
                    output.push_str(&index.to_string());
                    output.push(close_char);
                }
            }
        }
        masked_lines.push(output);
    }

    MaskedBlock {
        lines: masked_lines,
        plain: plain_fragments,
        open: plain,
        last_plain_before,
        last_delimiter_before,
        open_char,
        close_char,
    }
}

fn select_sentinels(lines: &[&str]) -> (char, char) {
    let used = |character: char| {
        lines.iter().any(|line| {
            line.contains(character) || contains_numeric_reference(line, character)
        })
    };
    if !used('\u{E000}') && !used('\u{E001}') {
        return ('\u{E000}', '\u{E001}');
    }
    let mut picked = Vec::with_capacity(2);
    for range in [0xE000u32..=0xF8FF, 0xFDD0..=0xFDEF, 0xF0000..=0xFFFFD] {
        for code in range {
            if picked.len() == 2 {
                break;
            }
            if let Some(character) = char::from_u32(code) {
                if !used(character) {
                    picked.push(character);
                }
            }
        }
        if picked.len() == 2 {
            break;
        }
    }
    (
        picked.first().copied().unwrap_or('\u{E000}'),
        picked.get(1).copied().unwrap_or('\u{E001}'),
    )
}

fn contains_numeric_reference(text: &str, character: char) -> bool {
    let mut rest = text;
    while let Some(offset) = rest.find("&#") {
        let after = &rest[offset + 2..];
        let (radix, digits) = match after.strip_prefix('x').or_else(|| after.strip_prefix('X')) {
            Some(hex) => (16, hex),
            None => (10, after),
        };
        let count = digits.bytes().take_while(|byte| {
            if radix == 16 { byte.is_ascii_hexdigit() } else { byte.is_ascii_digit() }
        }).count();
        if count > 0 && digits.as_bytes().get(count) == Some(&b';')
            && u32::from_str_radix(&digits[..count], radix).ok() == Some(character as u32)
        {
            return true;
        }
        rest = after;
    }
    false
}

fn resume_delimiter(pending: PendingDelimiter, line: &str) -> DelimiterResume {
    let mut partial = PendingDelimiter {
        matched: pending.matched,
        opening: false,
        closing: false,
    };
    for (marker, opening, enabled) in [
        (PLAIN_OPEN, true, pending.opening),
        (PLAIN_CLOSE, false, pending.closing),
    ] {
        if !enabled {
            continue;
        }
        let suffix = &marker[usize::from(pending.matched)..];
        if line.starts_with(suffix) {
            return DelimiterResume::Complete { consumed: suffix.len(), opening };
        }
        if suffix.starts_with(line) {
            partial.matched = pending.matched + line.len() as u8;
            if opening { partial.opening = true; } else { partial.closing = true; }
        }
    }
    if partial.opening || partial.closing {
        DelimiterResume::Partial(partial)
    } else {
        DelimiterResume::Mismatch
    }
}

fn pending_delimiter(line: &str, plain: bool) -> Option<PendingDelimiter> {
    let mut pending = PendingDelimiter { matched: 0, opening: false, closing: false };
    for (marker, opening, enabled) in [
        (PLAIN_OPEN, true, !plain),
        (PLAIN_CLOSE, false, true),
    ] {
        if !enabled {
            continue;
        }
        for length in (1..marker.len()).rev() {
            if line.ends_with(&marker[..length]) {
                if length > usize::from(pending.matched) {
                    pending = PendingDelimiter { matched: length as u8, opening: false, closing: false };
                }
                if length == usize::from(pending.matched) {
                    if opening { pending.opening = true; } else { pending.closing = true; }
                }
                break;
            }
        }
    }
    (pending.matched > 0).then_some(pending)
}

fn push_fragment<'a>(
    output: &mut String,
    fragments: &mut Vec<LiteralFragment<'a>>,
    text: &'a str,
    line: usize,
    source_offset: usize,
    open_char: char,
    close_char: char,
) -> usize {
    let index = fragments.len();
    output.push(open_char);
    output.push_str(&index.to_string());
    output.push(close_char);
    fragments.push(LiteralFragment { text, line, source_offset, break_after: false });
    index
}


fn fence_marker(text: &str) -> Option<(u8, usize, &str)> {
    let text = text.trim_start();
    let marker = *text.as_bytes().first()?;
    if marker != b'`' && marker != b'~' {
        return None;
    }
    let count = text.bytes().take_while(|byte| *byte == marker).count();
    (count >= 3).then(|| (marker, count, &text[count..]))
}


fn last_leaf<'a>(node: Node<'a>) -> Node<'a> {
    match node.last_child() {
        Some(child) => last_leaf(child),
        None => node,
    }
}

fn has_fence_at_line(node: Node<'_>, line: usize) -> bool {
    fence_node_at_line(node, line).is_some()
}

fn fence_node_at_line<'a>(node: Node<'a>, line: usize) -> Option<Node<'a>> {
    {
        let data = node.data();
        if let NodeValue::CodeBlock(code) = &data.value {
            if code.fenced && data.sourcepos.start.line == line {
                return Some(node);
            }
        }
    }
    node.children().find_map(|child| fence_node_at_line(child, line))
}

fn pending_line_is_code(root: Node<'_>, fence_line: Option<usize>, source_line: usize) -> bool {
    if let Some(node) = fence_line.and_then(|line| fence_node_at_line(root, line)) {
        let data = node.data();
        return match &data.value {
            NodeValue::CodeBlock(code) => {
                (code.closed && data.sourcepos.end.line == source_line)
                    || (data.sourcepos.start.line < source_line
                        && data.sourcepos.end.line >= source_line)
            }
            _ => false,
        };
    }
    code_node_for_line(root, source_line).is_some()
}

fn code_node_for_line<'a>(node: Node<'a>, line: usize) -> Option<Node<'a>> {
    let data = node.data();
    if matches!(&data.value, NodeValue::CodeBlock(_))
        && data.sourcepos.start.line <= line
        && data.sourcepos.end.line >= line
    {
        return Some(node);
    }
    node.children().find_map(|child| code_node_for_line(child, line))
}

fn advance_lexer(
    literal: &str,
    info: &str,
    resume: Option<LexerCarry>,
) -> Option<LexerCarry> {
    let (syntax_set_kind, mut state, mut scopes) = match resume {
        Some(carry) => (carry.syntax_set, carry.state, carry.scopes),
        None => {
            let selected = syntax_for_info(info)?;
            (
                selected.set,
                ParseState::new(selected.syntax),
                ScopeStack::new(),
            )
        }
    };
    for raw in literal.split_inclusive('\n') {
        let ops = state.parse_line(raw, syntax_set(syntax_set_kind)).ok()?;
        for (_, op) in ops {
            let _ = scopes.apply(&op);
        }
    }
    Some(LexerCarry {
        syntax_set: syntax_set_kind,
        state,
        scopes,
    })
}

struct Renderer<'a> {
    plain: &'a [LiteralFragment<'a>],
    base: Style,
    highlight: bool,
    resume: Option<LexerCarry>,
    emitted: Vec<bool>,
    next_fragment: usize,
    synthetic_lines: usize,
    indented_prefix: bool,
    hidden_code_prefix: Option<usize>,
    suppress_empty_code: bool,
    pending_outside: bool,
    sealed_code: Option<SealedCode>,
    code_marker: &'a str,
    open_char: char,
    close_char: char,
}

impl Renderer<'_> {
    fn render_blocks<'a>(
        &mut self,
        nodes: impl Iterator<Item = Node<'a>>,
        separate: bool,
    ) -> Vec<Item> {
        let mut items = Vec::new();
        for node in nodes {
            let position = node.data().sourcepos;
            if self.synthetic_lines > 0 && position.end.line <= self.synthetic_lines {
                continue;
            }
            let before = position.start.line.saturating_sub(self.synthetic_lines + 1);
            items.extend(self.take_hidden_before(before).into_iter().map(Item::Line));
            let mut block = self.render_block(node);
            self.substitute_items(&mut block);
            if block.is_empty() {
                continue;
            }
            if separate && !items.is_empty() {
                items.push(Item::Line(Row::blank()));
            }
            items.extend(block);
        }
        items
    }

    fn render_block(&mut self, node: Node<'_>) -> Vec<Item> {
        let data = node.data();
        match &data.value {
            NodeValue::Document => self.render_blocks(node.children(), true),
            NodeValue::Paragraph => {
                let base = self.base;
                self.render_inlines(node.children(), base)
                    .into_iter()
                    .map(Item::Line)
                    .collect()
            }
            NodeValue::Heading(_) => {
                let style = self.base.add_modifier(Modifier::BOLD);
                self.render_inlines(node.children(), style)
                    .into_iter()
                    .map(Item::Line)
                    .collect()
            }
            NodeValue::CodeBlock(code) => self.render_code_block(&**code),
            NodeValue::HtmlBlock(html) => self.render_html_block(html),
            NodeValue::ThematicBreak(_) => {
                let mut row = Row::new(false);
                row.push("────────", self.base.add_modifier(Modifier::DIM));
                vec![Item::Line(row)]
            }
            NodeValue::BlockQuote => {
                let mut items = self.render_blocks(node.children(), true);
                let style = self.base.add_modifier(Modifier::DIM);
                for item in &mut items {
                    match item {
                        Item::Line(row) => {
                            row.quote_prefix.insert(0, QuotePrefix {
                                text: "│ ",
                                style,
                            });
                            row.prepend_span("│ ", style, None);
                        }
                        Item::Table(table) => table.add_prefix("│ ", "│ ", style),
                    }
                }
                items
            }
            NodeValue::List(list) => self.render_list(node, list),
            NodeValue::Item(_) | NodeValue::TaskItem(_) => {
                self.render_blocks(node.children(), false)
            }
            NodeValue::Table(table) => self.render_table(node, &**table),
            NodeValue::Raw(text) | NodeValue::FrontMatter(text) => {
                self.render_literal(text, self.base, true)
            }
            _ => {
                let children = node.children().collect::<Vec<_>>();
                if children.is_empty() {
                    Vec::new()
                } else {
                    self.render_blocks(children.into_iter(), true)
                }
            }
        }
    }

    fn render_list(&mut self, node: Node<'_>, list: &NodeList) -> Vec<Item> {
        let ordered = list.list_type == ListType::Ordered;
        let delimiter = match list.delimiter {
            ListDelimType::Paren => ')',
            ListDelimType::Period => '.',
        };
        let start = list.start;
        let tight = list.tight;
        let mut items = Vec::new();
        for (offset, child) in node.children().enumerate() {
            let synthetic_item = child.data().sourcepos.start.line <= self.synthetic_lines;
            let mut marker = if ordered {
                format!("{}{delimiter} ", start + offset)
            } else {
                "• ".to_string()
            };
            let task_marker = match &child.data().value {
                NodeValue::TaskItem(task) => {
                    Some(if task.symbol.is_some() { "[x] " } else { "[ ] " })
                }
                _ => None,
            };
            if let Some(task_marker) = task_marker {
                marker.push_str(task_marker);
            }
            let mut item_items = self.render_blocks(child.children(), !tight);
            if item_items.is_empty() {
                if synthetic_item {
                    continue;
                }
                item_items.push(Item::Line(Row::new(false)));
            }
            if !tight && !items.is_empty() {
                items.push(Item::Line(Row::blank()));
            }
            let indent = " ".repeat(Span::raw(marker.as_str()).width());
            let mut first = !synthetic_item;
            for item in &mut item_items {
                match item {
                    Item::Line(row) => {
                        let prefix = if first { marker.as_str() } else { indent.as_str() };
                        row.prepend_span(prefix, self.base, None);
                        first = false;
                    }
                    Item::Table(table) => {
                        if first {
                            table.add_prefix(&marker, &indent, self.base);
                        } else {
                            table.add_prefix(&indent, &indent, self.base);
                        }
                        first = false;
                    }
                }
            }
            items.extend(item_items);
        }
        items
    }

    fn render_table(&mut self, node: Node<'_>, table: &NodeTable) -> Vec<Item> {
        let mut rows: Vec<Vec<Vec<Row>>> = Vec::new();
        for row in node.children() {
            let mut cells = Vec::new();
            for cell in row.children() {
                let base = self.base;
                let mut cell_rows = self.render_inlines(cell.children(), base);
                self.substitute_rows(&mut cell_rows);
                for row in &mut cell_rows {
                    row.sanitize();
                }
                if cell_rows.is_empty() {
                    cell_rows.push(Row::new(false));
                }
                cells.push(cell_rows);
            }
            rows.push(cells);
        }
        if rows.is_empty() {
            return Vec::new();
        }
        let columns = rows
            .iter()
            .map(Vec::len)
            .max()
            .unwrap_or(0)
            .max(table.alignments.len());
        if columns == 0 {
            return Vec::new();
        }
        let mut widths = vec![1usize; columns];
        for cells in &rows {
            for (column, cell) in cells.iter().enumerate() {
                for row in cell {
                    widths[column] = widths[column].max(display_width(&row.text));
                }
            }
        }
        let heights = rows
            .iter()
            .map(|cells| cells.iter().map(Vec::len).max().unwrap_or(0).max(1))
            .collect();
        vec![Item::Table(Table {
            base: self.base,
            alignments: table.alignments.clone(),
            widths,
            rows,
            heights,
            first_prefix: Vec::new(),
            prefix: Vec::new(),
        })]
    }

    fn render_code_block(&mut self, code: &NodeCodeBlock) -> Vec<Item> {
        let mut resume = if code.fenced { self.resume.take() } else { None };
        let skip_prefix = std::mem::take(&mut self.pending_outside);
        let hidden_prefix = if skip_prefix { None } else { self.hidden_code_prefix.take() };
        let sealed = self.sealed_code.take();
        let indented_prefix = !code.fenced && std::mem::take(&mut self.indented_prefix);
        let suppress_empty = !skip_prefix && std::mem::take(&mut self.suppress_empty_code);
        let code_style = self.base.fg(CODE_COLOR);
        let mut rows = self.hidden_literal_rows(&[&code.info])
            .into_iter().map(Item::Line).collect::<Vec<_>>();
        let mut literal = if indented_prefix {
            code.literal.split_once('\n').map_or("", |(_, rest)| rest)
        } else {
            code.literal.as_str()
        };
        if let Some(sealed) = sealed.filter(|sealed| !sealed.closing) {
            let mut row = Row::new(true);
            row.push_span(self.code_marker, code_style, None);
            rows.push(Item::Line(row));
            resume = sealed.lexer_after;
            literal = literal.split_once('\n').map_or("", |(_, rest)| rest);
        }
        if literal.is_empty() {
            return rows;
        }
        let tokens = if code.fenced && self.highlight {
            highlight_code(literal, &code.info, resume)
        } else {
            None
        };
        if let Some(lines) = tokens {
            for (index, segments) in lines.into_iter().enumerate() {
                let mut row = Row::new(true);
                for (text, syntax) in segments {
                    let highlighted = token_style(code_style, syntax);
                    row.push_span(&text, code_style, Some(highlighted));
                }
                if index == 0 {
                    if let Some(length) = hidden_prefix {
                        trim_row_prefix(&mut row, length);
                    }
                }
                if !(index == 0 && suppress_empty && row.is_empty()) {
                    rows.push(Item::Line(row));
                }
            }
            return rows;
        }
        for (index, line) in split_lines(literal).into_iter().enumerate() {
            let mut row = Row::new(true);
            row.push_span(line, code_style, None);
            if index == 0 {
                if let Some(length) = hidden_prefix {
                    trim_row_prefix(&mut row, length);
                }
            }
            if !(index == 0 && suppress_empty && row.is_empty()) {
                rows.push(Item::Line(row));
            }
        }
        rows
    }

    fn render_html_block(&mut self, html: &NodeHtmlBlock) -> Vec<Item> {
        self.render_literal(&html.literal, self.base, true)
    }

    fn render_literal(&self, text: &str, style: Style, preserve: bool) -> Vec<Item> {
        if text.is_empty() {
            return Vec::new();
        }
        split_lines(text)
            .into_iter()
            .map(|line| {
                let mut row = Row::new(preserve);
                row.push_span(line, style, None);
                Item::Line(row)
            })
            .collect()
    }

    fn render_inlines<'a>(
        &mut self,
        nodes: impl Iterator<Item = Node<'a>>,
        style: Style,
    ) -> Vec<Row> {
        let mut rows = vec![Row::new(false)];
        for node in nodes {
            self.render_inline_node(node, &mut rows, style);
        }
        rows
    }

    fn render_inline_node(&mut self, node: Node<'_>, rows: &mut Vec<Row>, style: Style) {
        match &node.data().value {
            NodeValue::Text(text) => self.push_text(last_row(rows), text, style),
            NodeValue::SoftBreak | NodeValue::LineBreak => rows.push(Row::new(false)),
            NodeValue::Code(code) => {
                let code_style = style.fg(CODE_COLOR);
                self.push_text(last_row(rows), &code.literal, code_style);
            }
            NodeValue::Math(math) => {
                let projected = if math.dollar_math && !math.display_math {
                    math::project(&math.literal)
                } else {
                    None
                };
                if let Some(projected) = projected {
                    self.push_text(last_row(rows), &projected, style);
                } else {
                    let delimiter = if math.display_math { "$$" } else { "$" };
                    let mut literal =
                        String::with_capacity(math.literal.len() + delimiter.len() * 2);
                    literal.push_str(delimiter);
                    literal.push_str(&math.literal);
                    literal.push_str(delimiter);
                    self.push_text(last_row(rows), &literal, style);
                }
            }
            NodeValue::HtmlInline(html) => self.push_text(last_row(rows), html, style),
            NodeValue::Strong(_) => {
                for child in node.children() {
                    self.render_inline_node(child, rows, style.add_modifier(Modifier::BOLD));
                }
            }
            NodeValue::Emph(_) => {
                for child in node.children() {
                    self.render_inline_node(child, rows, style.add_modifier(Modifier::ITALIC));
                }
            }
            NodeValue::Strikethrough(_) => {
                for child in node.children() {
                    self.render_inline_node(
                        child,
                        rows,
                        style.add_modifier(Modifier::CROSSED_OUT),
                    );
                }
            }
            NodeValue::Link(link) => {
                for child in node.children() {
                    self.render_inline_node(
                        child,
                        rows,
                        style.add_modifier(Modifier::UNDERLINED),
                    );
                }
                let mut hidden = self.hidden_literal_rows(&[&link.url, &link.title]).into_iter();
                if let Some(first) = hidden.next() {
                    let row = last_row(rows);
                    if !row.is_empty() && !first.is_empty() {
                        self.push_text(row, " ", self.base);
                    }
                    append_row(row, first);
                }
                rows.extend(hidden);
            }
            NodeValue::Image(link) => {
                let mut label = self.render_inlines(node.children(), style);
                if !link.url.is_empty() {
                    let label_is_empty = label.iter().all(Row::is_empty);
                    let target = if label_is_empty {
                        link.url.clone()
                    } else {
                        format!(" ({})", link.url)
                    };
                    self.push_text(last_row(&mut label), &target, self.base);
                }
                self.substitute_rows(&mut label);
                let mut label = label.into_iter();
                if let Some(first) = label.next() {
                    append_row(last_row(rows), first);
                }
                rows.extend(label);
            }
            NodeValue::Raw(text) => self.push_text(last_row(rows), text, style),
            _ => {
                for child in node.children() {
                    self.render_inline_node(child, rows, style);
                }
            }
        }
    }

    fn push_text(&self, row: &mut Row, text: &str, style: Style) {
        row.push_span(text, style, None);
    }

    fn find_token(&self, text: &str, from: usize) -> Option<(usize, usize, usize)> {
        if from >= text.len() {
            return None;
        }
        let mut search = from;
        while let Some(offset) = text[search..].find(self.open_char) {
            let start = search + offset;
            let digits_start = start + self.open_char.len_utf8();
            let remainder = &text[digits_start..];
            let Some(close_offset) = remainder.find(self.close_char) else {
                return None;
            };
            if let Ok(index) = remainder[..close_offset].parse::<usize>() {
                if index < self.plain.len() {
                    return Some((
                        index,
                        start,
                        digits_start + close_offset + self.close_char.len_utf8(),
                    ));
                }
            }
            search = digits_start;
        }
        None
    }

    /// Emits source-backed fragments from non-displayed Markdown fields in source order.
    fn hidden_literal_rows(&mut self, texts: &[&str]) -> Vec<Row> {
        let mut rows = Vec::new();
        let mut current = Row::new(true);
        let mut found = false;
        let mut pushed = false;
        for text in texts {
            let mut cursor = 0;
            while let Some((index, _, end)) = self.find_token(text, cursor) {
                cursor = end;
                if self.emitted[index] {
                    continue;
                }
                self.emitted[index] = true;
                found = true;
                let fragment = &self.plain[index];
                current.push_span(fragment.text, self.base, None);
                if fragment.break_after {
                    rows.push(current);
                    current = Row::new(true);
                    pushed = true;
                }
            }
        }
        if !current.is_empty() || (found && !pushed) {
            rows.push(current);
        }
        rows
    }

    fn take_hidden_before(&mut self, line: usize) -> Vec<Row> {
        let mut rows = Vec::new();
        let mut current: Option<Row> = None;
        while let Some(fragment) = self.plain.get(self.next_fragment) {
            if fragment.line >= line {
                break;
            }
            let index = self.next_fragment;
            self.next_fragment += 1;
            if self.emitted[index] {
                if let Some(row) = current.take() {
                    rows.push(row);
                }
                continue;
            }
            self.emitted[index] = true;
            let row = current.get_or_insert_with(|| Row::new(true));
            row.push_span(fragment.text, self.base, None);
            if fragment.break_after {
                if let Some(row) = current.take() {
                    rows.push(row);
                }
            }
        }
        if let Some(row) = current {
            rows.push(row);
        }
        rows
    }

    fn substitute_items(&mut self, items: &mut Vec<Item>) {
        if self.plain.is_empty() {
            return;
        }
        let mut projected = Vec::with_capacity(items.len());
        for item in std::mem::take(items) {
            match item {
                Item::Line(row) => projected.extend(self.expand_row(row).into_iter().map(Item::Line)),
                Item::Table(table) => projected.push(Item::Table(table)),
            }
        }
        *items = projected;
    }

    fn expand_row(&mut self, row: Row) -> Vec<Row> {
        if !row.text.contains(self.open_char) {
            return vec![row];
        }
        let mut rows = Vec::new();
        let mut current = Row::new(row.preserve_whitespace);
        let mut cursor = 0;
        let mut pushed = false;
        let mut trim_space = false;
        while let Some((index, start, end)) = self.find_token(&row.text, cursor) {
            copy_span_range(
                &row.text,
                &row.spans,
                cursor,
                start,
                &mut current,
                &mut trim_space,
            );
            if self.emitted[index] {
                cursor = end;
                continue;
            }
            self.emitted[index] = true;
            let break_after = {
                let fragment = &self.plain[index];
                if !fragment.text.is_empty() {
                    current.push_span(&fragment.text, self.base, None);
                }
                current.preserve_whitespace = true;
                fragment.break_after
            };
            cursor = end;
            if break_after {
                rows.push(current);
                pushed = true;
                current = Row::new(true);
                trim_space = true;
            }
        }
        copy_span_range(
            &row.text,
            &row.spans,
            cursor,
            row.text.len(),
            &mut current,
            &mut trim_space,
        );
        if !current.is_empty() || !pushed {
            rows.push(current);
        }
        rows
    }

    fn substitute_rows(&mut self, rows: &mut Vec<Row>) {
        if self.plain.is_empty() || rows.is_empty() {
            return;
        }
        let taken = std::mem::take(rows);
        for row in taken {
            rows.extend(self.expand_row(row));
        }
    }

    fn leftover_rows(&self) -> Vec<Row> {
        let mut rows = Vec::new();
        let mut current: Option<Row> = None;
        for (index, fragment) in self.plain.iter().enumerate() {
            if self.emitted[index] {
                if let Some(row) = current.take() {
                    rows.push(row);
                }
                continue;
            }
            if current.is_none() {
                current = Some(Row::new(true));
            }
            if let Some(row) = current.as_mut() {
                row.preserve_whitespace = true;
                if !fragment.text.is_empty() {
                    row.push_span(&fragment.text, self.base, None);
                }
            }
            if fragment.break_after {
                if let Some(row) = current.take() {
                    rows.push(row);
                }
            }
        }
        if let Some(row) = current.take() {
            rows.push(row);
        }
        rows
    }

    fn finish(&mut self, items: &mut Vec<Item>) {
        let mut out = Vec::with_capacity(items.len());
        for item in items.drain(..) {
            match item {
                Item::Line(row) => {
                    out.extend(self.expand_row(row).into_iter().map(Item::Line));
                }
                Item::Table(table) => out.push(Item::Table(table)),
            }
        }
        out.extend(self.leftover_rows().into_iter().map(Item::Line));
        for item in &mut out {
            if let Item::Line(row) = item {
                row.sanitize();
            }
        }
        *items = out;
    }
}

fn last_row(rows: &mut Vec<Row>) -> &mut Row {
    if rows.is_empty() {
        rows.push(Row::new(false));
    }
    rows.last_mut().expect("row exists")
}

fn split_lines(text: &str) -> Vec<&str> {
    let mut lines = text.split('\n').collect::<Vec<_>>();
    if text.ends_with('\n') {
        lines.pop();
    }
    lines
}

fn display_width(text: &str) -> usize {
    Span::raw(text).width()
}

fn token_style(base: Style, syntax: Option<Style>) -> Style {
    let Some(syntax) = syntax else {
        return base;
    };
    let mut style = base;
    if let Some(foreground) = syntax.fg {
        style = style.fg(foreground);
    }
    style.add_modifier(syntax.add_modifier)
}

#[derive(Clone, Copy)]
struct ScopeStyle {
    scope: Scope,
    style: Style,
}

const BABEL_ARROW_PARAMETERS: &str = r"(\((?>(?>[^()]+)|\g<-1>)*\))";
const BABEL_ARROW_PARAMETERS_COMPAT: &str = r"(\((?:[^()]|\([^()]*\))*\))";

fn load_babel_syntax() -> Option<SyntaxDefinition> {
    let upstream = include_str!("../../assets/syntaxes/JavaScriptBabel.sublime-syntax");
    if !upstream.contains(BABEL_ARROW_PARAMETERS) {
        return None;
    }

    // Syntect 5.3.0's regex backend cannot compile Sublime's recursive subroutine call.
    // Bound that arrow-parameter lookahead to one nested parenthesis level; the grammar's
    // ordinary parameter contexts still tokenize the matched parameters, while JSX rules
    // and expression contexts remain unchanged. Keep the vendored source verbatim.
    let compatible = upstream.replace(
        BABEL_ARROW_PARAMETERS,
        BABEL_ARROW_PARAMETERS_COMPAT,
    );
    if compatible.contains(r"\g<-1>") {
        return None;
    }
    let isolated = compatible.replacen("scope: source.js\n", "scope: source.js.jsx\n", 1);
    if isolated == compatible {
        return None;
    }

    let mut syntax = SyntaxDefinition::load_from_str(&isolated, true, None).ok()?;
    if !syntax
        .file_extensions
        .iter()
        .any(|extension| extension.eq_ignore_ascii_case("jsx"))
    {
        return None;
    }
    syntax
        .file_extensions
        .retain(|extension| extension.eq_ignore_ascii_case("jsx"));
    Some(syntax)
}

/// Minimal original TOML grammar for approval previews (`CLI-API-03`).
///
/// Syntect's default set has no TOML grammar; this small subset covers table headers, keys,
/// strings, comments, booleans and numbers without adding an external asset dependency.
const TOML_SYNTAX: &str = r#"%YAML 1.2
---
name: TOML
file_extensions:
  - toml
scope: source.toml
contexts:
  main:
    - match: '#.*$'
      scope: comment.line.number-sign.toml
    - match: '^\s*(\[\[?[^]]+\]\]?)'
      captures:
        1: entity.name.tag.toml
    - match: '^\s*([A-Za-z0-9_.-]+)(?=\s*=)'
      captures:
        1: variable.other.key.toml
    - match: '"'
      scope: punctuation.definition.string.begin.toml
      push:
        - meta_scope: string.quoted.double.toml
        - match: '\\.'
          scope: constant.character.escape.toml
        - match: '"'
          scope: punctuation.definition.string.end.toml
          pop: true
    - match: "'"
      scope: punctuation.definition.string.begin.toml
      push:
        - meta_scope: string.quoted.single.toml
        - match: "'"
          scope: punctuation.definition.string.end.toml
          pop: true
    - match: '\b(true|false)\b'
      scope: constant.language.boolean.toml
    - match: '\b[+-]?[0-9][0-9_]*(\.[0-9_]+)?([eE][+-]?[0-9]+)?\b'
      scope: constant.numeric.toml
"#;

fn load_toml_syntax() -> Option<SyntaxDefinition> {
    SyntaxDefinition::load_from_str(TOML_SYNTAX, true, None).ok()
}

static DEFAULT_SYNTAX_SET: LazyLock<SyntaxSet> = LazyLock::new(|| {
    let mut builder = SyntaxSet::load_defaults_newlines().into_builder();
    if let Some(toml) = load_toml_syntax() {
        builder.add(toml);
    }
    builder.build()
});

static EXTENDED_SYNTAX_SET: LazyLock<SyntaxSet> = LazyLock::new(|| {
    let mut builder = SyntaxSet::load_defaults_newlines().into_builder();
    for source in [
        include_str!("../../assets/syntaxes/TypeScript.sublime-syntax"),
        include_str!("../../assets/syntaxes/TypeScriptReact.sublime-syntax"),
    ] {
        let syntax = SyntaxDefinition::load_from_str(source, true, None)
            .expect("bundled TypeScript syntax is valid");
        builder.add(syntax);
    }
    if let Some(babel) = load_babel_syntax() {
        builder.add(babel);
    }
    builder.build()
});

static SCOPE_STYLES: LazyLock<Vec<ScopeStyle>> = LazyLock::new(|| {
    let definitions = [
        (
            "comment",
            Style::default().fg(Color::DarkGray).add_modifier(Modifier::DIM),
        ),
        ("keyword", Style::default().fg(Color::Magenta)),
        ("storage", Style::default().fg(Color::Magenta)),
        ("string", Style::default().fg(Color::Green)),
        ("constant.numeric", Style::default().fg(Color::Yellow)),
        ("constant", Style::default().fg(Color::Yellow)),
        (
            "entity.name.function",
            Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
        ),
        (
            "support.function",
            Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
        ),
        ("entity.name.class", Style::default().fg(Color::LightCyan)),
        ("entity.name.type", Style::default().fg(Color::LightCyan)),
        ("support.type", Style::default().fg(Color::LightCyan)),
        ("entity.name.tag", Style::default().fg(Color::Blue)),
        ("entity.name.selector", Style::default().fg(Color::Blue)),
        (
            "entity.other.attribute-name",
            Style::default().fg(Color::Yellow),
        ),
        ("variable", Style::default().fg(Color::Blue)),
        ("markup.bold", Style::default().add_modifier(Modifier::BOLD)),
        (
            "markup.italic",
            Style::default().add_modifier(Modifier::ITALIC),
        ),
        ("invalid", Style::default().fg(Color::Red)),
        ("markup.inserted", Style::default().fg(Color::Green)),
        ("markup.deleted", Style::default().fg(Color::Red)),
        ("markup.changed", Style::default().fg(Color::Yellow)),
    ];
    definitions
        .into_iter()
        .filter_map(|(name, style)| {
            Scope::new(name)
                .ok()
                .map(|scope| ScopeStyle { scope, style })
        })
        .collect()
});

#[derive(Clone, Copy, PartialEq, Eq)]
enum LanguageTarget {
    NameScope { name: &'static str, scope: &'static str },
    Name(&'static str),
    Token(&'static str),
    TokenFallback {
        first: &'static str,
        second: &'static str,
        name: &'static str,
    },
}

#[derive(Clone, Copy)]
struct LanguageAlias {
    label: &'static str,
    set: SyntaxSetKind,
    target: LanguageTarget,
}

#[derive(Clone, Copy)]
struct SelectedSyntax {
    set: SyntaxSetKind,
    syntax: &'static SyntaxReference,
}

const TYPESCRIPT_TARGET: LanguageTarget = LanguageTarget::NameScope {
    name: "TypeScript",
    scope: "source.ts",
};
const TSX_TARGET: LanguageTarget = LanguageTarget::NameScope {
    name: "TypeScriptReact",
    scope: "source.tsx",
};
const JSX_TARGET: LanguageTarget = LanguageTarget::Name("JavaScript (Babel)");
const JAVASCRIPT_TARGET: LanguageTarget = LanguageTarget::NameScope {
    name: "JavaScript",
    scope: "source.js",
};
const C_TARGET: LanguageTarget = LanguageTarget::NameScope {
    name: "C",
    scope: "source.c",
};
const CPP_TARGET: LanguageTarget = LanguageTarget::NameScope {
    name: "C++",
    scope: "source.c++",
};
const SHELL_TARGET: LanguageTarget = LanguageTarget::TokenFallback {
    first: "bash",
    second: "sh",
    name: "Shell Script",
};
const BATCH_TARGET: LanguageTarget = LanguageTarget::NameScope {
    name: "Batch File",
    scope: "source.dosbatch",
};
const POWERSHELL_TARGET: LanguageTarget = LanguageTarget::NameScope {
    name: "PowerShell",
    scope: "source.powershell",
};
const ZSH_TARGET: LanguageTarget = LanguageTarget::Token("zsh");
const FISH_TARGET: LanguageTarget = LanguageTarget::Token("fish");

static LANGUAGE_ALIASES: &[LanguageAlias] = &[
    LanguageAlias { label: "ts", set: SyntaxSetKind::Extended, target: TYPESCRIPT_TARGET },
    LanguageAlias { label: "mts", set: SyntaxSetKind::Extended, target: TYPESCRIPT_TARGET },
    LanguageAlias { label: "cts", set: SyntaxSetKind::Extended, target: TYPESCRIPT_TARGET },
    LanguageAlias { label: "typescript", set: SyntaxSetKind::Extended, target: TYPESCRIPT_TARGET },
    LanguageAlias { label: "tsx", set: SyntaxSetKind::Extended, target: TSX_TARGET },
    LanguageAlias { label: "typescriptreact", set: SyntaxSetKind::Extended, target: TSX_TARGET },
    LanguageAlias { label: "jsx", set: SyntaxSetKind::Extended, target: JSX_TARGET },
    LanguageAlias { label: "javascriptreact", set: SyntaxSetKind::Extended, target: JSX_TARGET },
    LanguageAlias { label: "babel", set: SyntaxSetKind::Extended, target: JSX_TARGET },
    LanguageAlias { label: "js", set: SyntaxSetKind::Default, target: JAVASCRIPT_TARGET },
    LanguageAlias { label: "javascript", set: SyntaxSetKind::Default, target: JAVASCRIPT_TARGET },
    LanguageAlias { label: "mjs", set: SyntaxSetKind::Default, target: JAVASCRIPT_TARGET },
    LanguageAlias { label: "cjs", set: SyntaxSetKind::Default, target: JAVASCRIPT_TARGET },
    LanguageAlias { label: "c", set: SyntaxSetKind::Default, target: C_TARGET },
    LanguageAlias { label: "h", set: SyntaxSetKind::Default, target: C_TARGET },
    LanguageAlias { label: "cpp", set: SyntaxSetKind::Default, target: CPP_TARGET },
    LanguageAlias { label: "c++", set: SyntaxSetKind::Default, target: CPP_TARGET },
    LanguageAlias { label: "cc", set: SyntaxSetKind::Default, target: CPP_TARGET },
    LanguageAlias { label: "cxx", set: SyntaxSetKind::Default, target: CPP_TARGET },
    LanguageAlias { label: "hh", set: SyntaxSetKind::Default, target: CPP_TARGET },
    LanguageAlias { label: "hpp", set: SyntaxSetKind::Default, target: CPP_TARGET },
    LanguageAlias { label: "hxx", set: SyntaxSetKind::Default, target: CPP_TARGET },
    LanguageAlias { label: "sh", set: SyntaxSetKind::Default, target: SHELL_TARGET },
    LanguageAlias { label: "bash", set: SyntaxSetKind::Default, target: SHELL_TARGET },
    LanguageAlias { label: "shell", set: SyntaxSetKind::Default, target: SHELL_TARGET },
    LanguageAlias { label: "shellscript", set: SyntaxSetKind::Default, target: SHELL_TARGET },
    LanguageAlias { label: "zsh", set: SyntaxSetKind::Default, target: ZSH_TARGET },
    LanguageAlias { label: "fish", set: SyntaxSetKind::Default, target: FISH_TARGET },
    LanguageAlias { label: "bat", set: SyntaxSetKind::Default, target: BATCH_TARGET },
    LanguageAlias { label: "batch", set: SyntaxSetKind::Default, target: BATCH_TARGET },
    LanguageAlias { label: "cmd", set: SyntaxSetKind::Default, target: BATCH_TARGET },
    LanguageAlias { label: "dosbatch", set: SyntaxSetKind::Default, target: BATCH_TARGET },
    LanguageAlias { label: "powershell", set: SyntaxSetKind::Default, target: POWERSHELL_TARGET },
    LanguageAlias { label: "pwsh", set: SyntaxSetKind::Default, target: POWERSHELL_TARGET },
    LanguageAlias { label: "ps1", set: SyntaxSetKind::Default, target: POWERSHELL_TARGET },
    LanguageAlias { label: "py", set: SyntaxSetKind::Default, target: LanguageTarget::Token("python") },
    LanguageAlias { label: "python3", set: SyntaxSetKind::Default, target: LanguageTarget::Token("python") },
    LanguageAlias { label: "golang", set: SyntaxSetKind::Default, target: LanguageTarget::Token("go") },
    LanguageAlias { label: "toml", set: SyntaxSetKind::Default, target: LanguageTarget::Name("TOML") },
];

fn syntax_set(kind: SyntaxSetKind) -> &'static SyntaxSet {
    match kind {
        SyntaxSetKind::Default => &DEFAULT_SYNTAX_SET,
        SyntaxSetKind::Extended => &EXTENDED_SYNTAX_SET,
    }
}

fn syntax_by_name_or_scope(
    set_kind: SyntaxSetKind,
    name: &str,
    scope: &str,
) -> Option<&'static SyntaxReference> {
    let set = syntax_set(set_kind);
    set.find_syntax_by_name(name).or_else(|| {
        Scope::new(scope)
            .ok()
            .and_then(|scope| set.find_syntax_by_scope(scope))
    })
}

fn language_alias(label: &str) -> Option<&'static LanguageAlias> {
    LANGUAGE_ALIASES
        .iter()
        .find(|alias| label.eq_ignore_ascii_case(alias.label))
}

fn syntax_for_target(
    set_kind: SyntaxSetKind,
    target: LanguageTarget,
) -> Option<&'static SyntaxReference> {
    let set = syntax_set(set_kind);
    match target {
        LanguageTarget::NameScope { name, scope } => {
            syntax_by_name_or_scope(set_kind, name, scope)
        }
        LanguageTarget::Name(name) => set.find_syntax_by_name(name),
        LanguageTarget::Token(token) => set.find_syntax_by_token(token),
        LanguageTarget::TokenFallback { first, second, name } => set
            .find_syntax_by_token(first)
            .or_else(|| set.find_syntax_by_token(second))
            .or_else(|| set.find_syntax_by_name(name)),
    }
}

fn syntax_for_alias(alias: &LanguageAlias) -> Option<SelectedSyntax> {
    Some(SelectedSyntax {
        set: alias.set,
        syntax: syntax_for_target(alias.set, alias.target)?,
    })
}

fn syntax_for_info(info: &str) -> Option<SelectedSyntax> {
    let label = info.split_whitespace().next()?;
    if let Some(alias) = language_alias(label) {
        // Shell dialect fences resolve through the same mapping and bash fallback
        // as approval shell highlighting (`CLI-API-03`, `CLI-API-10`).
        if is_shell_dialect_target(alias.target) {
            return shell_syntax(label);
        }
        return syntax_for_alias(alias);
    }
    let set = SyntaxSetKind::Default;
    Some(SelectedSyntax {
        set,
        syntax: syntax_set(set).find_syntax_by_token(label)?,
    })
}


fn scope_styles() -> &'static [ScopeStyle] {
    &SCOPE_STYLES
}

fn scope_style(stack: &ScopeStack) -> Option<Style> {
    for scope in stack.as_slice().iter().rev() {
        for candidate in scope_styles() {
            if candidate.scope.is_prefix_of(*scope) {
                return Some(candidate.style);
            }
        }
    }
    None
}

fn highlight_with_syntax(
    literal: &str,
    selected: Option<SelectedSyntax>,
    resume: Option<LexerCarry>,
) -> Option<Vec<Vec<(String, Option<Style>)>>> {
    let (syntax_set_kind, mut parse_state, mut stack) = match resume {
        Some(carry) => (carry.syntax_set, carry.state, carry.scopes),
        None => {
            let selected = selected?;
            (
                selected.set,
                ParseState::new(selected.syntax),
                ScopeStack::new(),
            )
        }
    };
    let mut result = Vec::new();
    for raw in literal.split_inclusive('\n') {
        let without_newline = raw.strip_suffix('\n').unwrap_or(raw);
        let display = without_newline.strip_suffix('\r').unwrap_or(without_newline);
        let ops = parse_state
            .parse_line(raw, syntax_set(syntax_set_kind))
            .ok()?;
        let mut segments = Vec::new();
        let mut position = 0;
        for (offset, op) in ops {
            let end = offset.min(display.len());
            if end > position {
                segments.push((display[position..end].to_string(), scope_style(&stack)));
            }
            let _ = stack.apply(&op);
            position = end;
        }
        if position < display.len() {
            segments.push((display[position..].to_string(), scope_style(&stack)));
        }
        result.push(segments);
    }
    Some(result)
}

fn highlight_code(
    literal: &str,
    info: &str,
    resume: Option<LexerCarry>,
) -> Option<Vec<Vec<(String, Option<Style>)>>> {
    let selected = if resume.is_none() {
        Some(syntax_for_info(info)?)
    } else {
        None
    };
    highlight_with_syntax(literal, selected, resume)
}

fn is_shell_dialect_target(target: LanguageTarget) -> bool {
    matches!(target, LanguageTarget::TokenFallback { .. })
        || target == BATCH_TARGET
        || target == POWERSHELL_TARGET
        || target == ZSH_TARGET
        || target == FISH_TARGET
}

fn shell_syntax(shell_type: &str) -> Option<SelectedSyntax> {
    if let Some(alias) = language_alias(shell_type.trim())
        .filter(|alias| is_shell_dialect_target(alias.target))
    {
        if let Some(selected) = syntax_for_alias(alias) {
            return Some(selected);
        }
    }
    let set = SyntaxSetKind::Default;
    Some(SelectedSyntax {
        set,
        syntax: syntax_for_target(set, SHELL_TARGET)?,
    })
}

/// Highlights an untrusted shell command for an approval display without interpreting controls.
///
/// Spec: CLI-API-03
pub(crate) fn highlight_shell(command: &str, shell_type: &str) -> Vec<Line<'static>> {
    let code_style = Style::default().fg(CODE_COLOR);
    let tokens = shell_syntax(shell_type)
        .and_then(|selected| highlight_with_syntax(command, Some(selected), None));
    let mut rows = match tokens {
        Some(lines) => {
            let mut rows = Vec::new();
            for segments in lines {
                let mut row = Row::new(true);
                for (text, syntax) in segments {
                    let highlighted = token_style(code_style, syntax);
                    row.push_span(&text, code_style, Some(highlighted));
                }
                rows.push(row);
            }
            rows
        }
        None => split_lines(command)
            .into_iter()
            .map(|line| {
                let mut row = Row::new(true);
                row.push_span(line, code_style, None);
                row
            })
            .collect(),
    };
    if rows.is_empty() {
        rows.push(Row::new(true));
    }
    rows.into_iter()
        .map(|mut row| {
            row.sanitize();
            line_from_row(&row)
        })
        .collect()
}

/// Highlights untrusted file preview content for an approval display without interpreting
/// controls (`CLI-API-03`).
///
/// `token` is a language alias, syntax token or file extension; `None`, an unknown token or
/// disabled highlighting uses the plain fallback. Content first receives the shared reversible
/// preview encoding (LF preserved, other controls as `\u{..}`, literal `\` doubled); every `\n`
/// segment (including empty and trailing lines) becomes one row so whitespace and empty content
/// stay visible.
pub(crate) fn highlight_preview(
    content: &str,
    token: Option<&str>,
    highlight: bool,
) -> Vec<Line<'static>> {
    let encoded = crate::approval::display_preview_text(content);
    let code_style = Style::default().fg(CODE_COLOR);
    let selected = if highlight {
        token
            .and_then(syntax_for_info)
            .filter(|selected| selected.syntax.name != "Plain Text")
    } else {
        None
    };
    if let Some(selected) = selected {
        if let Some(lines) = highlight_preview_with_syntax(&encoded, selected, code_style) {
            return lines;
        }
    }
    encoded
        .split('\n')
        .map(|raw| Line::raw(raw.to_string()))
        .collect()
}

fn highlight_preview_with_syntax(
    content: &str,
    selected: SelectedSyntax,
    base: Style,
) -> Option<Vec<Line<'static>>> {
    let set_kind = selected.set;
    let mut parse_state = ParseState::new(selected.syntax);
    let mut stack = ScopeStack::new();
    let mut rows = Vec::new();
    for raw in content.split('\n') {
        let line = format!("{raw}\n");
        let ops = parse_state.parse_line(&line, syntax_set(set_kind)).ok()?;
        let mut row = Row::new(true);
        let mut position = 0usize;
        for (offset, op) in ops {
            let end = offset.min(raw.len());
            if end > position {
                let style = token_style(base, scope_style(&stack));
                row.push_span(&raw[position..end], base, Some(style));
            }
            let _ = stack.apply(&op);
            position = end;
        }
        if position < raw.len() {
            let style = token_style(base, scope_style(&stack));
            row.push_span(&raw[position..], base, Some(style));
        }
        rows.push(line_from_row(&row));
    }
    Some(rows)
}

/// Plain terminal-safe segment block for `TextFormat::Plain` tool results (no Markdown parsing).
pub(super) fn plain_block(text: &str, base: Style) -> RenderedBlock {
    let encoded = crate::approval::display_preview_text(text);
    let rows = encoded
        .split('\n')
        .map(|line| {
            let mut row = Row::new(true);
            row.push(line, base);
            row.sanitize();
            Item::Line(row)
        })
        .collect();
    RenderedBlock { rows }
}

/// Sanitized Markdown lines for `TextFormat::Markdown` approval preview content.
pub(super) fn render_markdown_preview(content: &str, highlight: bool) -> Vec<Line<'static>> {
    let lines = content.lines().collect::<Vec<_>>();
    let block = render_block(&lines, Style::default(), &Carry::default(), highlight);
    let mut output = Vec::new();
    for item in block.rows {
        match item {
            Item::Line(mut row) => {
                row.sanitize();
                output.push(line_from_row(&row));
            }
            Item::Table(table) => {
                let prefix_width = table
                    .prefix
                    .iter()
                    .map(|(text, _)| display_width(text))
                    .sum::<usize>();
                let width = table
                    .widths
                    .iter()
                    .sum::<usize>()
                    .saturating_add(table.widths.len().saturating_sub(1) * 3)
                    .saturating_add(prefix_width)
                    .saturating_add(8)
                    .max(1);
                for row_index in 0..table.row_count() {
                    for mut row in table.layout_row(row_index, width) {
                        row.sanitize();
                        output.push(line_from_row(&row));
                    }
                }
            }
        }
    }
    if output.is_empty() {
        output.push(Line::raw(String::new()));
    }
    output
}

fn line_from_row(row: &Row) -> Line<'static> {
    if row.spans.is_empty() {
        return Line::raw(String::new());
    }
    Line::from(
        row.spans
            .iter()
            .map(|span| {
                let style = span.highlighted.unwrap_or(span.base);
                Span::styled(row.text[span.start..span.end].to_string(), style)
            })
            .collect::<Vec<_>>(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markdown_preview_keeps_original_escapes_and_sanitizes_controls_after_render() {
        let lines = render_markdown_preview(
            "`C:\\tools\\bin` and \\*literal\\* and plain C:\\dir\u{1b}[2J\u{7}",
            false,
        );
        let texts: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.content.as_ref()).collect())
            .collect();
        let joined = texts.join("\n");
        assert!(joined.contains(r"C:\tools\bin"), "{joined}");
        assert!(joined.contains("*literal*"), "{joined}");
        assert!(joined.contains(r"C:\dir"), "{joined}");
        assert!(!joined.contains(r"C:\\tools") && !joined.contains(r"C:\\dir"), "{joined}");
        assert!(!joined.contains('\u{1b}') && !joined.contains('\u{7}'), "{joined}");
    }

    fn line_rows(block: &RenderedBlock) -> Vec<Row> {
        block
            .rows
            .iter()
            .filter_map(|item| match item {
                Item::Line(row) => Some(row.clone()),
                Item::Table(_) => None,
            })
            .collect()
    }

    fn text_rows(block: &RenderedBlock) -> Vec<String> {
        line_rows(block).into_iter().map(|row| row.text).collect()
    }

    fn span(row: &Row, needle: &str) -> Option<RowSpan> {
        row.spans
            .iter()
            .find(|span| row.text[span.start..span.end].contains(needle))
            .cloned()
    }

    #[test]
    fn code_keeps_uniform_foreground_and_tokens_only_when_enabled() {
        let lines = &["```rust", "let name = \"value\";", "```", "", "    indented"];
        let plain = render_block(lines, Style::default(), &Carry::default(), false);
        let rows = line_rows(&plain);
        for needle in ["let name", "indented"] {
            let row = rows
                .iter()
                .find(|row| row.text.contains(needle))
                .expect("code row");
            let span = span(row, needle).expect("code span");
            assert_eq!(span.base.fg, Some(CODE_COLOR));
            assert!(span.highlighted.is_none());
        }

        let highlighted = render_block(lines, Style::default(), &Carry::default(), true);
        let rows = line_rows(&highlighted);
        let row = rows
            .iter()
            .find(|row| row.text.contains("let"))
            .expect("highlighted code row");
        let keyword = span(row, "let").expect("keyword span");
        assert_eq!(keyword.base.fg, Some(CODE_COLOR));
        let highlighted_style = keyword.highlighted.expect("token style");
        assert_ne!(highlighted_style.fg, Some(CODE_COLOR));
        assert!(highlighted_style.bg.is_none());
        assert!(!highlighted_style.add_modifier.contains(Modifier::REVERSED));

        let unknown = render_block(
            &["```unknownlang", "raw", "```"],
            Style::default(),
            &Carry::default(),
            true,
        );
        let row = line_rows(&unknown)
            .into_iter()
            .find(|row| row.text == "raw")
            .expect("unknown language row");
        let span = row.spans.first().expect("unknown token");
        assert_eq!(span.base.fg, Some(CODE_COLOR));
        assert!(span.highlighted.is_none());
    }

    #[test]
    fn shell_fence_language_tags_resolve_like_approval_shell_dialects() {
        // Tags emitted by shell result display provenance plus common aliases.
        for (tag, dialect) in [
            ("bash", "bash"),
            ("bash", "sh"),
            ("bash", "shell"),
            ("bash", "unknown"),
            ("zsh", "zsh"),
            ("fish", "fish"),
            ("bat", "bat"),
            ("bat", "cmd"),
            ("powershell", "powershell"),
            ("powershell", "pwsh"),
        ] {
            let fence = syntax_for_info(tag).expect("fence grammar selected");
            let approval = shell_syntax(dialect).expect("approval grammar selected");
            assert_eq!(
                fence.syntax.scope, approval.syntax.scope,
                "tag {tag} vs dialect {dialect}"
            );
            assert!(fence.set == approval.set, "tag {tag} vs dialect {dialect}");
        }
        assert!(syntax_for_info("").is_none(), "bare output fence has no grammar");
    }

    #[test]
    fn shell_highlight_uses_shell_grammar_and_falls_back_for_unknown_types() {
        let command = "if [ \"$value\" ]; then echo 'ok'; fi";
        let bash = highlight_shell(command, "bash");
        assert_eq!(bash.len(), 1);
        let text = bash[0]
            .spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect::<String>();
        assert_eq!(text, command);
        let keyword = bash[0]
            .spans
            .iter()
            .find(|span| span.content.contains("if"))
            .expect("bash keyword");
        assert_eq!(keyword.style.fg, Some(Color::Magenta));
        assert!(keyword.style.bg.is_none());
        assert!(!keyword.style.add_modifier.contains(Modifier::REVERSED));

        for shell_type in [
            "sh",
            "shell",
            "zsh",
            "fish",
            "unknown",
            "python",
            "rust",
            "powershell",
            "pwsh",
            "ps1",
        ] {
            let fallback = highlight_shell(command, shell_type);
            assert_eq!(fallback.len(), bash.len(), "{shell_type}");
            for (left, right) in fallback.iter().zip(&bash) {
                assert_eq!(left.spans.len(), right.spans.len(), "{shell_type}");
                for (left, right) in left.spans.iter().zip(&right.spans) {
                    assert_eq!(left.content, right.content, "{shell_type}");
                    assert_eq!(left.style, right.style, "{shell_type}");
                }
            }
        }
        for shell_type in ["bat", "batch", "cmd", "dosbatch"] {
            let selected = shell_syntax(shell_type).expect("batch grammar is available");
            assert_eq!(selected.syntax.name, "Batch File", "{shell_type}");
        }
        for shell_type in [
            "bash",
            "sh",
            "zsh",
            "fish",
            "powershell",
            "pwsh",
            "ps1",
            "unknown",
            "python",
            "rust",
        ] {
            let selected = shell_syntax(shell_type).expect("shell grammar is available");
            assert_eq!(
                selected.syntax.name, "Bourne Again Shell (bash)",
                "{shell_type}"
            );
        }
    }

    #[test]
    fn shell_highlight_preserves_layout_and_inerts_controls() {
        let command = "echo\talpha\x1b[31mred\na\n";
        let lines = highlight_shell(command, "bash");
        assert_eq!(lines.len(), 2);
        let rendered = |line: &Line<'_>| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        };
        assert_eq!(rendered(&lines[0]), "echo    alpha\u{241b}[31mred");
        assert_eq!(rendered(&lines[1]), "a");
        for line in &lines {
            for span in &line.spans {
                assert!(!span.content.chars().any(is_terminal_control));
                assert!(span.style.bg.is_none());
                assert!(!span.style.add_modifier.contains(Modifier::REVERSED));
            }
        }
        assert_eq!(highlight_shell("", "bash").len(), 1);
    }

    fn highlighted_token_style(language: &str, code: &str, needle: &str) -> Style {
        let info = format!("```{language}");
        let block = render_block(
            &[info.as_str(), code, "```"],
            Style::default(),
            &Carry::default(),
            true,
        );
        let row = line_rows(&block)
            .into_iter()
            .find(|row| row.text.contains(needle))
            .unwrap_or_else(|| panic!("missing {needle:?} in {language} code"));
        span(&row, needle)
            .and_then(|span| span.highlighted)
            .unwrap_or_else(|| panic!("missing syntax style for {needle:?} in {language}"))
    }

    #[test]
    fn diff_fence_highlights_added_and_removed_lines() {
        let block = render_block(
            &[
                "```diff",
                "@@ -1,3 +1,3 @@",
                " 1|a",
                "-2|old",
                "+2|new",
                " 3|c",
                "@@ -1 +1 @@",
                "-old line",
                "+new line",
                "```",
            ],
            Style::default(),
            &Carry::default(),
            true,
        );
        let rows = line_rows(&block);
        let added = rows
            .iter()
            .find(|row| row.text.contains("new line"))
            .expect("added diff row");
        let removed = rows
            .iter()
            .find(|row| row.text.contains("old line"))
            .expect("removed diff row");
        let added_style = span(added, "new line")
            .and_then(|span| span.highlighted)
            .expect("added diff line style");
        let removed_style = span(removed, "old line")
            .and_then(|span| span.highlighted)
            .expect("removed diff line style");
        assert_eq!(added_style.fg, Some(Color::Green));
        assert_eq!(removed_style.fg, Some(Color::Red));
        assert!(added_style.bg.is_none());
        assert!(removed_style.bg.is_none());
        let numbered_added = rows
            .iter()
            .find(|row| row.text.contains("+2|new"))
            .expect("numbered added diff row");
        let numbered_removed = rows
            .iter()
            .find(|row| row.text.contains("-2|old"))
            .expect("numbered removed diff row");
        let numbered_added_style = span(numbered_added, "+2|new")
            .and_then(|span| span.highlighted)
            .expect("numbered added diff line style");
        let numbered_removed_style = span(numbered_removed, "-2|old")
            .and_then(|span| span.highlighted)
            .expect("numbered removed diff line style");
        assert_eq!(numbered_added_style.fg, Some(Color::Green));
        assert_eq!(numbered_removed_style.fg, Some(Color::Red));
        assert!(numbered_added_style.bg.is_none());
        assert!(numbered_removed_style.bg.is_none());
    }

    #[test]
    fn mainstream_fences_receive_scope_styles_and_keep_terminal_safe_styles() {
        let examples = [
            ("rust", "fn main() {}", "fn"),
            ("python", "def greet(name): return \"hi\"", "def"),
            ("javascript", "const answer = \"ok\";", "const"),
            ("bash", "if [ \"$value\" ]; then echo 'ok'; fi", "if"),
            ("go", "func main() {}", "func"),
            ("java", "class Example {}", "class"),
            ("c", "int main(void) { return 0; }", "return"),
            ("cpp", "namespace sample { class Example {}; }", "namespace"),
            ("sql", "SELECT value FROM example;", "SELECT"),
            ("json", "{\"ready\": true}", "ready"),
            ("html", "<div class=\"box\">content</div>", "div"),
            ("css", ".card { color: red; }", "color"),
        ];
        for (language, code, token) in examples {
            let style = highlighted_token_style(language, code, token);
            assert_ne!(style.fg, Some(CODE_COLOR), "{language} token was not highlighted");
            assert!(style.bg.is_none(), "{language} token has a background");
            assert!(
                !style.add_modifier.contains(Modifier::REVERSED),
                "{language} token is reversed"
            );
        }

        assert_eq!(
            highlighted_token_style("rust", "let text = \"value\";", "value").fg,
            Some(Color::Green)
        );
        assert_eq!(
            highlighted_token_style("html", "<div class=\"box\"></div>", "div").fg,
            Some(Color::Blue)
        );
        assert_eq!(
            highlighted_token_style("html", "<div class=\"box\"></div>", "class").fg,
            Some(Color::Yellow)
        );
        assert_eq!(
            highlighted_token_style("html", "<script>const value = 1;</script>", "const").fg,
            Some(Color::Magenta),
            "HTML keeps its embedded JavaScript grammar"
        );
        assert_eq!(
            highlighted_token_style("cpp", "namespace sample {}", "namespace").fg,
            Some(Color::Magenta)
        );
        assert_eq!(
            highlighted_token_style("c", "namespace sample {}", "namespace").fg,
            Some(CODE_COLOR),
            "the C alias selects C rather than the colliding C++ grammar"
        );
    }

    #[test]
    fn typescript_and_react_fence_aliases_use_their_own_grammars() {
        let typescript = concat!(
            "interface User { name: string; }\n",
            "function greet(user: User): string { return user.name; }"
        );

        for language in ["js", "javascript", "mjs", "cjs"] {
            assert_eq!(
                highlighted_token_style(language, "const value = \"ok\";", "const").fg,
                Some(Color::Magenta),
                "{language} retains the JavaScript grammar"
            );
        }
        for language in ["ts", "mts", "cts", "typescript"] {
            assert_eq!(
                highlighted_token_style(language, typescript, "interface").fg,
                Some(Color::Magenta),
                "{language} uses TypeScript keyword scopes"
            );
            assert_eq!(
                highlighted_token_style(language, typescript, "User").fg,
                Some(Color::LightCyan),
                "{language} uses TypeScript type scopes"
            );
            assert_eq!(
                highlighted_token_style(language, typescript, "string").fg,
                Some(Color::LightCyan),
                "{language} highlights typed parameters and return types"
            );
        }

        let react = "const element = <Widget value=\"ok\" />";
        for language in ["tsx", "typescriptreact", "jsx", "javascriptreact"] {
            for (token, color) in [
                ("const", Color::Magenta),
                ("Widget", Color::Blue),
                ("value", Color::Yellow),
            ] {
                let style = highlighted_token_style(language, react, token);
                assert_eq!(style.fg, Some(color), "{language} highlights {token}");
                assert!(style.bg.is_none(), "{language} {token} has a background");
                assert!(
                    !style.add_modifier.contains(Modifier::REVERSED),
                    "{language} {token} is reversed"
                );
            }
        }
    }

    #[test]
    fn evicted_typescript_fence_carry_resumes_its_alias_lexer() {
        let carry = advance_carry(
            &["```ts", "/* open"],
            &Carry::default(),
            false,
        );
        let block = render_block(
            &["comment */", "interface User { name: string; }", "```"],
            Style::default(),
            &carry,
            true,
        );
        let rows = line_rows(&block);
        let comment = rows
            .iter()
            .find_map(|row| span(row, "comment"))
            .expect("continued TypeScript comment");
        assert_eq!(
            comment.highlighted.expect("comment syntax style").fg,
            Some(Color::DarkGray)
        );
        let keyword = rows
            .iter()
            .find_map(|row| span(row, "interface"))
            .expect("continued TypeScript interface");
        assert_eq!(
            keyword.highlighted.expect("interface syntax style").fg,
            Some(Color::Magenta)
        );
    }

    #[test]
    fn literal_payload_survives_links_code_spans_and_definitions_once() {
        let block = render_block(
            &["[label <plain-text>keep _this_</plain-text>](<plain-text>target</plain-text>)"],
            Style::default(),
            &Carry::default(),
            false,
        );
        let rows = line_rows(&block);
        let text = rows
            .iter()
            .map(|row| row.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(text.matches("keep _this_").count(), 1, "{text:?}");
        assert_eq!(text.matches("target").count(), 1, "{text:?}");
        let literal = rows
            .iter()
            .find_map(|row| span(row, "keep _this_"))
            .expect("literal span");
        assert!(!literal.base.add_modifier.contains(Modifier::ITALIC));
        assert!(!literal.base.add_modifier.contains(Modifier::UNDERLINED));
        let target = rows
            .iter()
            .find_map(|row| span(row, "target"))
            .expect("destination literal");
        assert!(!target.base.add_modifier.contains(Modifier::UNDERLINED));

        let code = render_block(
            &["`<plain-text>  a", "b  </plain-text>`"],
            Style::default(),
            &Carry::default(),
            false,
        );
        assert_eq!(text_rows(&code), vec!["  a", "b  "]);

        let definition = render_block(
            &["[unused]: <plain-text>hidden</plain-text>", "", "text"],
            Style::default(),
            &Carry::default(),
            false,
        );
        let text = text_rows(&definition).join("\n");
        assert_eq!(text.matches("hidden").count(), 1, "{text:?}");
        assert!(text.contains("text"), "{text:?}");
        assert!(text.find("hidden") < text.find("text"), "{text:?}");

        let reference = render_block(
            &["[id]: <plain-text>target</plain-text>", "", "one [id] two [id]"],
            Style::default(),
            &Carry::default(),
            false,
        );
        let text = text_rows(&reference).join("\n");
        assert_eq!(text.matches("target").count(), 1, "{text:?}");
        assert!(text.find("target") < text.find("one"), "{text:?}");

        let images = render_block(
            &["[id]: <plain-text>target</plain-text>", "", "![one][id] ![two][id]"],
            Style::default(),
            &Carry::default(),
            false,
        );
        let text = text_rows(&images).join("\n");
        assert_eq!(text.matches("target").count(), 1, "{text:?}");

        let title = render_block(
            &["[label](url \"<plain-text>a", "b</plain-text>\") tail"],
            Style::default(),
            &Carry::default(),
            false,
        );
        assert_eq!(text_rows(&title), vec!["label a", "b tail"]);
    }

    #[test]
    fn literal_payload_keeps_blank_lines_inside_fences() {
        let block = render_block(
            &["```", "<plain-text>a", "", "b</plain-text>", "```"],
            Style::default(),
            &Carry::default(),
            true,
        );
        assert_eq!(text_rows(&block), vec!["a", "", "b"]);
    }

    #[test]
    fn literal_fence_info_precedes_code_without_inheriting_styles() {
        let block = render_block(
            &["```rust <plain-text>note</plain-text>", "let value = 1;", "```"],
            Style::default(),
            &Carry::default(),
            true,
        );
        assert_eq!(text_rows(&block), vec!["note", "let value = 1;"]);
        let rows = line_rows(&block);
        assert_ne!(span(&rows[0], "note").expect("literal").base.fg, Some(CODE_COLOR));
        let keyword = span(&rows[1], "let").expect("keyword");
        assert_eq!(keyword.base.fg, Some(CODE_COLOR));
        assert_eq!(keyword.highlighted.expect("syntax").fg, Some(Color::Magenta));
    }

    #[test]
    fn terminal_controls_are_projected_inertly() {
        let source = "<plain-text>a\tb\u{1b}[31mred\u{7f}\u{9b}z</plain-text>";
        let block = render_block(&[source], Style::default(), &Carry::default(), false);
        let text = text_rows(&block).join("\n");
        assert!(!text.chars().any(is_terminal_control), "{text:?}");
        assert!(text.contains("a    b"), "{text:?}");
        assert!(text.contains('\u{241b}'), "{text:?}");
        assert!(text.contains('\u{2421}'), "{text:?}");
        assert!(text.contains("[31mred"), "{text:?}");
        assert!(text.contains('\u{FFFD}'), "{text:?}");
        assert_eq!(source, "<plain-text>a\tb\u{1b}[31mred\u{7f}\u{9b}z</plain-text>");
    }

    #[test]
    fn nested_fence_carry_advances_the_lexer_and_false_fences_do_not() {
        let carry = advance_carry(&["> ```rust", "> let x = 1; /* start"], &Carry::default(), false);
        assert!(carry.fence.is_some(), "blockquote fence is open");
        let block = render_block(
            &["> still comment */", "> let y = 2;", "> ```"],
            Style::default(),
            &carry,
            true,
        );
        let rows = line_rows(&block);
        assert_eq!(
            rows.iter().map(|row| row.text.as_str()).collect::<Vec<_>>(),
            vec!["│ still comment */", "│ let y = 2;"]
        );
        let comment = rows
            .iter()
            .find_map(|row| span(row, "still comment"))
            .expect("comment continuation");
        let comment_style = comment.highlighted.expect("comment token style");
        assert!(comment_style.add_modifier.contains(Modifier::DIM));
        assert_eq!(comment_style.fg, Some(Color::DarkGray));
        let keyword = rows
            .iter()
            .find_map(|row| span(row, "let"))
            .expect("keyword continuation");
        assert_eq!(
            keyword.highlighted.expect("keyword token style").fg,
            Some(Color::Magenta)
        );

        let indented = advance_carry(&["    ```rust", "    let x = 1;"], &Carry::default(), false);
        assert!(indented.fence.is_none(), "indented code is not a fence");
        assert!(!indented.plain);
    }

    #[test]
    fn quoted_fence_closes_on_unquoted_blank_but_accepts_partial_marker() {
        let fence = advance_carry(&["> ```rust"], &Carry::default(), false);
        let after_blank = advance_carry(&[""], &fence, false);
        assert!(after_blank.fence.is_none());
        let after = render_block(&["**after**"], Style::default(), &after_blank, false);
        assert_eq!(text_rows(&after), vec!["after"]);
        assert!(span(&line_rows(&after)[0], "after").expect("markdown").base.add_modifier.contains(Modifier::BOLD));

        let pending = advance_carry(&["  "], &fence, true);
        assert!(pending.has_pending_code());
        let source = ["> /* comment */", "> ```"];
        let before = render_block(&source, Style::default(), &pending, true);
        assert_eq!(text_rows(&before), vec!["│ /* comment */"]);
        let sealed = seal_carry(&source, Style::default(), &pending);
        assert!(!sealed.has_pending_code());
        assert_eq!(text_rows(&before), text_rows(&render_block(&source, Style::default(), &sealed, true)));
    }

    #[test]
    fn sealed_quote_exit_preserves_indentation_and_new_fence_context() {
        let fence = advance_carry(&["> ```rust"], &Carry::default(), false);
        let pending = advance_carry(&["  "], &fence, true);
        let source = ["  value", "    more", "after"];
        let before = render_block(&source, Style::default(), &pending, true);
        let row = line_rows(&before).into_iter().find(|row| row.text == "value").expect("indented code");
        assert_eq!(span(&row, "value").expect("code").base.fg, Some(CODE_COLOR));
        let sealed = seal_carry(&source, Style::default(), &pending);
        assert!(!sealed.has_pending_code());
        let after = render_block(&source, Style::default(), &sealed, true);
        assert_eq!(text_rows(&before), text_rows(&after));

        let source = ["```rust", "let value = 1;", "```"];
        let before = render_block(&source, Style::default(), &pending, true);
        let sealed = seal_carry(&source, Style::default(), &pending);
        let after = render_block(&source, Style::default(), &sealed, true);
        assert_eq!(text_rows(&before), text_rows(&after));
        let row = line_rows(&after).into_iter().find(|row| row.text.contains("let value")).expect("new fence");
        assert_eq!(span(&row, "let").expect("keyword").highlighted.expect("style").fg, Some(Color::Magenta));
    }

    #[test]
    fn list_container_survives_eviction_before_its_fence() {
        let list = advance_carry(&["123. earlier"], &Carry::default(), false);
        let fence = advance_carry(&["     ```rust"], &list, false);
        assert!(fence.fence.is_some());
        let carry = advance_carry(&["     /* start"], &fence, false);
        let block = render_block(
            &["     still comment */", "     let value = 1;", "     ```", "after"],
            Style::default(),
            &carry,
            true,
        );
        let rows = line_rows(&block);
        let comment = rows.iter().find_map(|row| span(row, "still comment")).expect("comment");
        assert_eq!(comment.highlighted.expect("comment style").fg, Some(Color::DarkGray));
        assert!(rows.iter().any(|row| row.text.contains("after")));
        assert!(!rows.iter().any(|row| row.text.contains("```")));
    }

    #[test]
    fn evicted_open_fence_marker_and_language_continue_without_replaying_prefix() {
        let marker = advance_carry(&["``"], &Carry::default(), true);
        assert!(marker.pending_fence.is_some());
        let opener = advance_carry(&["`ru"], &marker, true);
        assert!(opener.fence.as_ref().is_some_and(|fence| fence.pending_info.is_some()));
        let block = render_block(
            &["st", "let value = 1;", "```", "after"],
            Style::default(),
            &opener,
            true,
        );
        let rows = line_rows(&block);
        let keyword = rows.iter().find_map(|row| span(row, "let")).expect("keyword");
        assert_eq!(keyword.highlighted.expect("token style").fg, Some(Color::Magenta));
        assert!(!rows.iter().any(|row| row.text.contains("```")));
        assert!(rows.iter().any(|row| row.text.contains("after")));

        let marker = advance_carry(&["``"], &Carry::default(), true);
        let opener = advance_carry(&["`javascriptrea"], &marker, true);
        let jsx = "const element = <Widget value=\"ok\" />";
        let carried = render_block(
            &["ct", jsx, "```"],
            Style::default(),
            &opener,
            true,
        );
        let uninterrupted = render_block(
            &["```javascriptreact", jsx, "```"],
            Style::default(),
            &Carry::default(),
            true,
        );
        assert_eq!(text_rows(&carried), text_rows(&uninterrupted));
        let attribute = line_rows(&carried)
            .iter()
            .find_map(|row| span(row, "value"))
            .and_then(|span| span.highlighted)
            .expect("carried JSX attribute style");
        assert_eq!(
            attribute,
            highlighted_token_style("javascriptreact", jsx, "value"),
            "the split alias carries the same JSX attribute grammar"
        );
        assert_eq!(attribute.fg, Some(Color::Yellow));
        assert!(attribute.bg.is_none());
        assert!(!attribute.add_modifier.contains(Modifier::REVERSED));

        let ended = advance_carry(&["``"], &Carry::default(), false);
        assert!(ended.pending_fence.is_none());
    }

    #[test]
    fn evicted_open_line_continues_split_literal_delimiters_only_when_open() {
        let open = advance_carry(&["<plain-"], &Carry::default(), true);
        let middle = advance_carry(&["te"], &open, true);
        let literal = render_block(
            &["xt>**literal**</plain-text>"],
            Style::default(),
            &middle,
            false,
        );
        assert_eq!(text_rows(&literal), vec!["**literal**"]);
        let row = line_rows(&literal).remove(0);
        assert!(!span(&row, "literal").expect("literal").base.add_modifier.contains(Modifier::BOLD));

        let ended = advance_carry(&["<plain-"], &Carry::default(), false);
        let ordinary = render_block(
            &["text>**literal**</plain-text>"],
            Style::default(),
            &ended,
            false,
        );
        let rows = line_rows(&ordinary);
        assert!(rows.iter().any(|row| row.text.contains("text>")));
        assert!(rows.iter().find_map(|row| span(row, "literal")).expect("markdown").base.add_modifier.contains(Modifier::BOLD));

        let closing = advance_carry(&["<plain-text>earlier</plain-"], &Carry::default(), true);
        let after = render_block(&["text>**after**"], Style::default(), &closing, false);
        let rows = line_rows(&after);
        assert!(rows.iter().find_map(|row| span(row, "after")).expect("markdown").base.add_modifier.contains(Modifier::BOLD));
    }

    #[test]
    fn sentinels_do_not_collide_with_source_or_numeric_entities() {
        let block = render_block(
            &["\u{e000}0\u{e001} &#xE002;0&#xE003; <plain-text>secret</plain-text>"],
            Style::default(),
            &Carry::default(),
            false,
        );
        let text = text_rows(&block).join("\n");
        assert!(text.contains("\u{e000}0\u{e001}"), "{text:?}");
        assert!(text.contains("\u{e002}0\u{e003}"), "{text:?}");
        assert_eq!(text.matches("secret").count(), 1, "{text:?}");
    }

    #[test]
    fn plain_carry_continues_until_the_closing_delimiter() {
        let carry = advance_carry(&["<plain-text>a", "**literal**"], &Carry::default(), false);
        assert!(carry.plain);
        let block = render_block(
            &["c</plain-text>", "**after**"],
            Style::default(),
            &carry,
            false,
        );
        assert_eq!(text_rows(&block), vec!["c", "after"]);
        let rows = line_rows(&block);
        let literal = span(&rows[0], "c").expect("literal continuation");
        assert!(!literal.base.add_modifier.contains(Modifier::BOLD));
        let after = span(&rows[1], "after").expect("markdown after close");
        assert!(after.base.add_modifier.contains(Modifier::BOLD));
    }

    #[test]
    fn inline_images_stay_at_their_inline_position() {
        let block = render_block(
            &["a ![alt](img.png) b ![two](two.png)"],
            Style::default(),
            &Carry::default(),
            false,
        );
        assert_eq!(
            text_rows(&block),
            vec!["a alt (img.png) b two (two.png)"]
        );
    }

    #[test]
    fn unfinished_code_line_uses_full_lexer_context_and_seals_without_prefix() {
        let fence = advance_carry(&["```rust"], &Carry::default(), false);
        let pending = advance_carry(&["/"], &fence, true);
        assert!(pending.has_pending_code());
        let source = ["* ongoing", "still comment */", "let value = 1;", "```"];
        let before = render_block(&source, Style::default(), &pending, true);
        let before_rows = line_rows(&before);
        assert_eq!(before_rows[0].text, "* ongoing");
        let comment = span(&before_rows[0], "ongoing").expect("continued comment");
        assert_eq!(comment.highlighted.expect("comment style").fg, Some(Color::DarkGray));
        let continuation = before_rows.iter().find_map(|row| span(row, "still comment")).expect("comment continuation");
        assert_eq!(continuation.highlighted.expect("comment style").fg, Some(Color::DarkGray));

        let sealed = seal_carry(&source, Style::default(), &pending);
        assert!(!sealed.has_pending_code());
        let after = render_block(&source, Style::default(), &sealed, true);
        assert_eq!(text_rows(&before), text_rows(&after));
        let after_rows = line_rows(&after);
        assert_eq!(span(&after_rows[0], "ongoing").expect("comment").highlighted.expect("style").fg, Some(Color::DarkGray));
        let plain = render_block(&source, Style::default(), &sealed, false);
        let plain_rows = line_rows(&plain);
        assert_eq!(span(&plain_rows[0], "ongoing").expect("plain code").base.fg, Some(CODE_COLOR));

        let advanced = advance_carry(&["* ongoing"], &sealed, false);
        let remainder = render_block(&source[1..], Style::default(), &advanced, true);
        let rows = line_rows(&remainder);
        assert_eq!(span(&rows[0], "still comment").expect("continued comment").highlighted.expect("style").fg, Some(Color::DarkGray));
    }

    #[test]
    fn unfinished_code_literal_never_replays_evicted_payload() {
        let fence = advance_carry(&["```rust"], &Carry::default(), false);
        let pending = advance_carry(&["let x = <plain-text>a"], &fence, true);
        let source = ["b</plain-text>;", "```"];
        let before = render_block(&source, Style::default(), &pending, true);
        assert_eq!(text_rows(&before), vec!["b;"]);
        let rows = line_rows(&before);
        assert_ne!(span(&rows[0], "b").expect("literal").base.fg, Some(CODE_COLOR));
        let sealed = seal_carry(&source, Style::default(), &pending);
        assert!(!sealed.has_pending_code());
        assert_eq!(text_rows(&before), text_rows(&render_block(&source, Style::default(), &sealed, true)));
    }

    #[test]
    fn unfinished_closing_fence_seals_without_displaying_evicted_marker() {
        let fence = advance_carry(&["```rust"], &Carry::default(), false);
        let pending = advance_carry(&["``"], &fence, true);
        let source = ["`", "**after**"];
        let before = render_block(&source, Style::default(), &pending, true);
        let sealed = seal_carry(&source, Style::default(), &pending);
        assert!(!sealed.has_pending_code());
        let after = render_block(&source, Style::default(), &sealed, true);
        assert_eq!(text_rows(&before), text_rows(&after));
        assert_eq!(text_rows(&after), vec!["after"]);
        let row = line_rows(&after).remove(0);
        assert!(span(&row, "after").expect("markdown").base.add_modifier.contains(Modifier::BOLD));
    }

    #[test]
    fn indented_code_continues_and_seals_without_replaying_evicted_prefix() {
        let pending = advance_carry(&["    /"], &Carry::default(), true);
        assert!(pending.has_pending_code());
        let source = ["* ongoing */", "    let value = 1;"];
        let before = render_block(&source, Style::default(), &pending, true);
        assert_eq!(text_rows(&before), vec!["* ongoing */", "let value = 1;"]);
        let rows = line_rows(&before);
        assert_eq!(span(&rows[0], "*").expect("visible suffix").base.fg, Some(CODE_COLOR));
        assert_eq!(span(&rows[1], "let").expect("indented code").base.fg, Some(CODE_COLOR));

        let sealed = seal_carry(&source, Style::default(), &pending);
        assert!(!sealed.has_pending_code());
        let after = render_block(&source, Style::default(), &sealed, true);
        assert_eq!(text_rows(&before), text_rows(&after));

        let advanced = advance_carry(&[source[0]], &sealed, false);
        let continuation = render_block(&source[1..], Style::default(), &advanced, true);
        assert_eq!(text_rows(&continuation), vec!["let value = 1;"]);
        assert_eq!(
            span(&line_rows(&continuation)[0], "let").expect("continued indented code").base.fg,
            Some(CODE_COLOR),
        );
    }

    #[test]
    fn partial_indentation_is_compact_and_can_open_an_indented_block() {
        let pending = advance_carry(&["  "], &Carry::default(), true);
        assert!(pending.has_pending_code());
        let source = ["  let value = 1;"];
        let block = render_block(&source, Style::default(), &pending, true);
        assert_eq!(text_rows(&block), vec!["let value = 1;"]);
        assert_eq!(
            span(&line_rows(&block)[0], "let").expect("indented code").base.fg,
            Some(CODE_COLOR),
        );

        let sealed = seal_carry(&source, Style::default(), &pending);
        assert!(!sealed.has_pending_code());
        assert_eq!(
            text_rows(&render_block(&source, Style::default(), &sealed, true)),
            vec!["let value = 1;"],
        );
    }

    #[test]
    fn tables_stay_compact_and_cap_layout_padding() {
        let block = render_block(
            &["| Name | Value |", "| --- | --- |", "| alpha | beta |"],
            Style::default(),
            &Carry::default(),
            false,
        );
        let Item::Table(table) = &block.rows[0] else {
            panic!("table item expected");
        };
        assert_eq!(table.row_count(), 3);
        assert_eq!(table.rows[0][1][0].text, "Value");
        assert_eq!(table.rows[1][1][0].text, "beta");
        let wide = table.layout_row(0, 80);
        assert_eq!(wide.len(), 1);
        assert!(wide[0].text.contains("Name"));
        assert!(wide[0].text.contains(" | "));
        let narrow = table.layout_row(2, 6);
        assert!(!narrow[0].text.ends_with(' '));
    }

    #[test]
    fn cjk_emphasis_projects_strong_adjacent_to_cjk_and_quotes() {
        let block = render_block(
            &["我记得话题是**“绕地球的绳子”**: 中文**「重点」**后文 和 (括号)**加粗**结尾"],
            Style::default(),
            &Carry::default(),
            false,
        );
        let row = line_rows(&block).remove(0);
        assert_eq!(
            row.text,
            "我记得话题是“绕地球的绳子”: 中文「重点」后文 和 (括号)加粗结尾"
        );
        for (needle, bold) in [
            ("“绕地球的绳子”", true),
            ("「重点」", true),
            ("加粗", true),
            ("后文", false),
        ] {
            let item = span(&row, needle).unwrap_or_else(|| panic!("missing {needle:?}"));
            assert_eq!(
                item.base.add_modifier.contains(Modifier::BOLD),
                bold,
                "{needle:?}"
            );
        }
    }

    #[test]
    fn dollar_math_preserves_unsupported_currency_escapes_and_code() {
        let block = render_block(
            &[
                "unsupported $\\unknown{x}$ and incomplete $\\frac{1}{$",
                "display $$\\frac{1}{2}$$ and currency $5 and $10",
                "escaped \\$C = 2\\pi r\\$ and code `$C = 2\\pi r$`",
                "price $5 and `$x$`",
                "$C = 2\\pi",
                "r$",
            ],
            Style::default(),
            &Carry::default(),
            false,
        );
        assert_eq!(
            text_rows(&block),
            vec![
                "unsupported $\\unknown{x}$ and incomplete $\\frac{1}{$",
                "display $$\\frac{1}{2}$$ and currency $5 and $10",
                "escaped $C = 2\\pi r$ and code $C = 2\\pi r$",
                "price $5 and $x$",
                "$C = 2\\pi",
                "r$",
            ]
        );
        let rows = line_rows(&block);
        let code = rows[2]
            .spans
            .iter()
            .find(|span| {
                rows[2].text[span.start..span.end].contains("$C = 2\\pi r$")
                    && span.base.fg == Some(CODE_COLOR)
            })
            .expect("code math stays literal");
        assert_eq!(&rows[2].text[code.start..code.end], "$C = 2\\pi r$");
        let code = rows[3]
            .spans
            .iter()
            .find(|span| {
                &rows[3].text[span.start..span.end] == "$x$"
                    && span.base.fg == Some(CODE_COLOR)
            })
            .expect("currency does not swallow the code span");
        assert_eq!(&rows[3].text[code.start..code.end], "$x$");
    }

    #[test]
    fn screenshot_markdown_live_stream_matches_replay() {
        use crate::config::CliConfig;
        use crate::surface::OutputKind;
        use rcode_protocol::{DialogMessage, SessionId, TurnId};

        type Model = super::super::TuiModel;
        let styles = |model: &Model, width: usize| {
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

        let chunks = [
            "> 我记得上一轮思考的话题是*",
            "*“绕地球的绳子”**: 由于 $C = 2\\",
            "pi r$ 是线性关系, 半径增量 $\\Delta r = \\frac{1}{",
            "2\\pi} \\approx 0.16$ 米, 与 $R^{1/",
            "3}$ 成正比.",
        ];
        let config = CliConfig::default();
        let session = SessionId::new("markdown-screenshot-session");
        let turn = TurnId::new("markdown-screenshot-turn");
        let mut live = Model::new(&config);
        live.focus_session(Some(&session));
        for chunk in chunks {
            live.push_turn_for_session(
                Some(&session),
                &turn,
                OutputKind::Content,
                chunk,
                true,
            );
        }
        live.finish_turn_stream_for_session(Some(&session), &turn);
        live.finish_session_block(Some(&session));

        let mut replay = Model::new(&config);
        replay.focus_session(Some(&session));
        let message = DialogMessage::assistant(chunks.concat(), Vec::new(), 1);
        replay.seed_session_history(&session, std::slice::from_ref(&message));

        let live_styles = styles(&live, 400);
        assert_eq!(live_styles, styles(&replay, 400));
        let rendered = live_styles
            .iter()
            .flatten()
            .map(|(text, _)| text.as_str())
            .collect::<String>();
        assert!(
            rendered.contains(
                "我记得上一轮思考的话题是“绕地球的绳子”: 由于 C = 2π r 是线性关系, 半径增量 Δ r = 1/(2π) ≈ 0.16 米, 与 R^(1/3) 成正比."
            ),
            "{rendered:?}"
        );
        assert!(live_styles.iter().flatten().any(|(text, style)| {
            text.contains("绕地球的绳子")
                && style.add_modifier.contains(Modifier::BOLD)
        }));
        assert!(!rendered.contains("$C ="));
        assert!(!rendered.contains("\\Delta"));
    }
}
