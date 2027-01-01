//! Read range selection and streaming UTF-8 scanning.
//!
//! Selection is one-based and inclusive: source lines are selected first (LF breaks lines,
//! CRLF counts as one break, and a trailing LF creates no phantom final line), then Unicode
//! scalar positions are applied relative to the selected line text including its original line
//! endings. Without any explicit bound the first `default_read_chars` source characters are returned
//! (`0` disables only this default cap).
//!
//! Spec: TOOL-API-04

use crate::policy;
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::FileApprovalPreview;
use serde_json::{Map, Value};
use std::io::ErrorKind;

/// Maximum source characters returned when no explicit bound was requested.
pub(crate) const DEFAULT_READ_CHARS: usize = 8_000;

/// Leading marker of the default-omission continuation hint.
pub(crate) const OMISSION_HINT_MARKER: &str = "\n\n[omitted content:";

/// Builds the default-omission continuation hint reporting full source totals.
///
/// Spec: TOOL-API-04
pub(crate) fn omission_hint(total_lines: u64, total_chars: u64) -> String {
    format!(
        "{OMISSION_HINT_MARKER} file has {total_lines} lines and {total_chars} characters; \
         use start_line and end_line to select lines (1-based inclusive), then start_char and end_char \
         for Unicode scalar positions relative to those lines]"
    )
}

/// Parsed optional read bounds.
///
/// Spec: TOOL-API-04
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReadSelection {
    start_line: Option<u64>,
    end_line: Option<u64>,
    start_char: Option<u64>,
    end_char: Option<u64>,
}

impl ReadSelection {
    /// Parses and validates the four optional positive integer bounds from a arguments object.
    ///
    /// Unrelated keys are ignored. Non-integer, non-positive, and reversed bounds are rejected.
    ///
    /// Spec: TOOL-API-04
    #[cfg(test)]
    pub(crate) fn parse(input: &Value) -> CoreResult<Self> {
        let object = input.as_object().ok_or_else(|| {
            policy::tool_error("read arguments must be a JSON object")
        })?;
        Self::parse_object(object)
    }

    /// Parses and validates bounds from an already-typed arguments map.
    ///
    /// Spec: TOOL-API-04
    pub(crate) fn parse_object(object: &Map<String, Value>) -> CoreResult<Self> {
        let start_line = positive_bound(object, "start_line")?;
        let end_line = positive_bound(object, "end_line")?;
        let start_char = positive_bound(object, "start_char")?;
        let end_char = positive_bound(object, "end_char")?;
        if let (Some(start), Some(end)) = (start_line, end_line) {
            if start > end {
                return Err(policy::tool_error(
                    "parameter 'start_line' must not exceed 'end_line'",
                ));
            }
        }
        if let (Some(start), Some(end)) = (start_char, end_char) {
            if start > end {
                return Err(policy::tool_error(
                    "parameter 'start_char' must not exceed 'end_char'",
                ));
            }
        }
        Ok(Self {
            start_line,
            end_line,
            start_char,
            end_char,
        })
    }

    /// Builds the display-only approval preview for this parsed selection.
    ///
    /// Spec: PROTO-API-04, TOOL-API-04
    pub(crate) fn approval_preview(&self, default_read_chars: usize) -> FileApprovalPreview {
        FileApprovalPreview::Read {
            start_line: self.start_line,
            end_line: self.end_line,
            start_char: self.start_char,
            end_char: self.end_char,
            default_read_chars,
            content: None,
        }
    }

    /// Whether any explicit bound was supplied (bypassing only the default character cap).
    ///
    /// Spec: TOOL-API-04
    pub(crate) fn is_explicit(&self) -> bool {
        self.start_line.is_some()
            || self.end_line.is_some()
            || self.start_char.is_some()
            || self.end_char.is_some()
    }

    /// Whether an explicit line bound was supplied.
    ///
    /// Spec: TOOL-API-04
    pub(crate) fn has_line_bounds(&self) -> bool {
        self.start_line.is_some() || self.end_line.is_some()
    }

    /// Applies this selection to in-memory source text.
    ///
    /// Spec: TOOL-API-04
    pub(crate) fn select(&self, text: &str, default_read_chars: usize) -> SelectedText {
        let mut scanner = SelectionScanner::new(*self, None, default_read_chars);
        scanner.push_str(text);
        scanner.finish_text()
    }

    /// Applies this selection to in-memory source text, rejecting explicit bounds outside the
    /// available line or character range instead of clamping or returning an empty slice.
    ///
    /// Spec: TOOL-API-04, PROTO-API-16
    pub(crate) fn select_exact(&self, text: &str, default_read_chars: usize) -> CoreResult<SelectedText> {
        if !self.is_explicit() {
            return Ok(self.select(text, default_read_chars));
        }
        let line_selection = Self {
            start_line: self.start_line,
            end_line: self.end_line,
            start_char: None,
            end_char: None,
        };
        let mut scanner = SelectionScanner::new(line_selection, Some(0), default_read_chars);
        scanner.push_str(text);
        let _ = scanner.finish_inner()?;
        let total_lines = scanner.total_lines;
        let selected_chars = scanner.active_chars_seen;
        if let Some(start) = self.start_line {
            if start > total_lines {
                return Err(out_of_range_error("start_line", start, total_lines, "lines"));
            }
        }
        if let Some(end) = self.end_line {
            if end > total_lines {
                return Err(out_of_range_error("end_line", end, total_lines, "lines"));
            }
        }
        if let Some(start) = self.start_char {
            if start > selected_chars {
                return Err(out_of_range_error(
                    "start_char",
                    start,
                    selected_chars,
                    "characters in the selected lines",
                ));
            }
        }
        if let Some(end) = self.end_char {
            if end > selected_chars {
                return Err(out_of_range_error(
                    "end_char",
                    end,
                    selected_chars,
                    "characters in the selected lines",
                ));
            }
        }
        Ok(self.select(text, default_read_chars))
    }

    /// Creates a streaming scanner that retains at most `capture_chars` selected scalars.
    ///
    /// Spec: TOOL-API-04
    pub(crate) fn scanner(&self, capture_chars: Option<usize>, default_read_chars: usize) -> SelectionScanner {
        SelectionScanner::new(*self, capture_chars, default_read_chars)
    }
}

fn out_of_range_error(name: &str, value: u64, limit: u64, unit: &str) -> CoreError {
    policy::tool_error(format!(
        "read range is out of bounds: {name} {value} exceeds the available {limit} {unit}"
    ))
}

fn positive_bound(object: &Map<String, Value>, name: &str) -> CoreResult<Option<u64>> {
    match object.get(name) {
        None => Ok(None),
        Some(Value::Number(number)) => match number.as_u64() {
            Some(value) if value > 0 => Ok(Some(value)),
            _ => Err(policy::tool_error(format!(
                "parameter '{name}' must be a positive integer"
            ))),
        },
        Some(_) => Err(policy::tool_error(format!(
            "parameter '{name}' must be a positive integer"
        ))),
    }
}

/// One selected source line fragment rendered with its absolute one-based source line number.
///
/// `text` excludes the line ending; `complete` is true only when the full source line content
/// was selected (never for a partial line or the default-cap cut tail).
///
/// Spec: TOOL-API-04
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SelectedLine {
    pub(crate) number: u32,
    pub(crate) text: String,
    pub(crate) complete: bool,
}

/// Result of applying a [`ReadSelection`] to source text.
///
/// Spec: TOOL-API-04
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SelectedText {
    /// Exact selected slice, preserving original text including CRLF line endings.
    pub(crate) text: String,
    /// Selected line fragments with absolute source line numbers.
    pub(crate) lines: Vec<SelectedLine>,
    /// Total source lines in the complete input.
    pub(crate) total_lines: u64,
    /// Total Unicode scalar values in the complete input.
    pub(crate) total_chars: u64,
    /// Number of clamped source lines in the effective line selection range.
    pub(crate) line_range_count: u64,
    /// True when the captured default character limit omitted content with no explicit bound.
    pub(crate) default_clipped: bool,
    /// True when the streaming capture scalar budget omitted selected characters.
    pub(crate) capture_clipped: bool,
    /// Continuation hint for default omission, including its leading blank line separator.
    pub(crate) hint: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CharKind {
    Content,
    Ending,
}

/// Streaming UTF-8 scanner that applies a [`ReadSelection`] with bounded retained text.
///
/// Totals always cover the complete source; only selected text up to the optional scalar
/// budget is retained. Invalid UTF-8 fails with an invalid-data error.
///
/// Spec: TOOL-API-04
pub(crate) struct SelectionScanner {
    start_line: u64,
    end_line: u64,
    start_char: u64,
    end_char: u64,
    explicit: bool,
    default_limit: Option<u64>,
    capture_limit: Option<usize>,
    captured_chars: usize,
    capturing: bool,
    capture_clipped: bool,
    total_chars: u64,
    total_lines: u64,
    active_chars_seen: u64,
    line_started: bool,
    line_active: bool,
    line_number: u64,
    line_content_chars: u64,
    line_included_content: u64,
    line_selected_any: bool,
    line_lf_selected: bool,
    line_capture_cut: bool,
    line_fragment: String,
    pending_cr: bool,
    text: String,
    lines: Vec<SelectedLine>,
    utf8_pending: Vec<u8>,
}

impl SelectionScanner {
    /// Creates a scanner for one parsed selection and optional retained-text scalar budget.
    ///
    /// Spec: TOOL-API-04
    pub(crate) fn new(selection: ReadSelection, capture_chars: Option<usize>, default_read_chars: usize) -> Self {
        Self {
            start_line: selection.start_line.unwrap_or(1),
            end_line: selection.end_line.unwrap_or(u64::MAX),
            start_char: selection.start_char.unwrap_or(1),
            end_char: selection.end_char.unwrap_or(u64::MAX),
            explicit: selection.is_explicit(),
            default_limit: (default_read_chars > 0).then(|| default_read_chars as u64),
            capture_limit: capture_chars,
            captured_chars: 0,
            capturing: true,
            capture_clipped: false,
            total_chars: 0,
            total_lines: 0,
            active_chars_seen: 0,
            line_started: false,
            line_active: false,
            line_number: 0,
            line_content_chars: 0,
            line_included_content: 0,
            line_selected_any: false,
            line_lf_selected: false,
            line_capture_cut: false,
            line_fragment: String::new(),
            pending_cr: false,
            text: String::new(),
            lines: Vec::new(),
            utf8_pending: Vec::new(),
        }
    }

    /// Feeds one valid UTF-8 string chunk.
    ///
    /// Spec: TOOL-API-04
    pub(crate) fn push_str(&mut self, text: &str) {
        for character in text.chars() {
            if self.pending_cr {
                if character == '\n' {
                    self.pending_cr = false;
                    self.process_char('\r', CharKind::Ending);
                    self.process_char('\n', CharKind::Ending);
                    continue;
                }
                self.pending_cr = false;
                self.process_char('\r', CharKind::Content);
            }
            match character {
                '\r' => self.pending_cr = true,
                '\n' => self.process_char('\n', CharKind::Ending),
                _ => self.process_char(character, CharKind::Content),
            }
        }
    }

    /// Feeds bytes with incremental strict UTF-8 decoding.
    ///
    /// Spec: TOOL-API-04
    pub(crate) fn push_bytes(&mut self, bytes: &[u8]) -> CoreResult<()> {
        if !self.utf8_pending.is_empty() {
            let mut combined = std::mem::take(&mut self.utf8_pending);
            combined.extend_from_slice(bytes);
            return self.push_utf8(&combined);
        }
        self.push_utf8(bytes)
    }

    fn push_utf8(&mut self, bytes: &[u8]) -> CoreResult<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        match std::str::from_utf8(bytes) {
            Ok(text) => {
                self.push_str(text);
                Ok(())
            }
            Err(error) => {
                let valid = error.valid_up_to();
                let error_len = error.error_len();
                if valid > 0 {
                    let text = std::str::from_utf8(&bytes[..valid]).expect("valid UTF-8 prefix");
                    self.push_str(text);
                }
                if error_len.is_some() {
                    return Err(invalid_utf8());
                }
                self.utf8_pending.extend_from_slice(&bytes[valid..]);
                Ok(())
            }
        }
    }

    /// Completes a text-only scan (no pending UTF-8 bytes are possible).
    ///
    /// Spec: TOOL-API-04
    pub(crate) fn finish_text(mut self) -> SelectedText {
        self.finish_inner().expect("string input contains valid UTF-8")
    }

    /// Completes a byte-stream scan, rejecting a trailing incomplete UTF-8 sequence.
    ///
    /// Spec: TOOL-API-04
    pub(crate) fn finish(mut self) -> CoreResult<SelectedText> {
        if !self.utf8_pending.is_empty() {
            return Err(invalid_utf8());
        }
        self.finish_inner()
    }

    fn finish_inner(&mut self) -> CoreResult<SelectedText> {
        if self.pending_cr {
            self.pending_cr = false;
            self.process_char('\r', CharKind::Content);
        }
        if !self.utf8_pending.is_empty() {
            return Err(invalid_utf8());
        }
        if self.line_started {
            self.finalize_line();
        }
        let default_clipped = !self.explicit
            && self.default_limit.is_some_and(|limit| self.total_chars > limit);
        let hint = default_clipped.then(|| omission_hint(self.total_lines, self.total_chars));
        let line_range_count = if self.total_lines == 0 || self.start_line > self.total_lines {
            0
        } else {
            let end = self.end_line.min(self.total_lines);
            end.saturating_sub(self.start_line).saturating_add(1)
        };
        Ok(SelectedText {
            text: std::mem::take(&mut self.text),
            lines: std::mem::take(&mut self.lines),
            total_lines: self.total_lines,
            total_chars: self.total_chars,
            line_range_count,
            default_clipped,
            capture_clipped: self.capture_clipped,
            hint,
        })
    }

    fn process_char(&mut self, character: char, kind: CharKind) {
        self.total_chars = self.total_chars.saturating_add(1);
        if !self.line_started {
            self.line_started = true;
            self.total_lines = self.total_lines.saturating_add(1);
            self.line_number = self.total_lines;
            self.line_active =
                self.line_number >= self.start_line && self.line_number <= self.end_line;
            self.line_content_chars = 0;
            self.line_included_content = 0;
            self.line_selected_any = false;
            self.line_lf_selected = false;
            self.line_capture_cut = false;
            self.line_fragment.clear();
        }
        if self.line_active {
            let position = self.active_chars_seen.saturating_add(1);
            self.active_chars_seen = position;
            let within_bounds = position >= self.start_char
                && position <= self.end_char
                && (self.explicit || self.default_limit.is_none_or(|limit| position <= limit));
            if kind == CharKind::Content {
                self.line_content_chars = self.line_content_chars.saturating_add(1);
            }
            if within_bounds {
                self.line_selected_any = true;
                if kind == CharKind::Content {
                    self.line_included_content = self.line_included_content.saturating_add(1);
                } else if character == '\n' {
                    self.line_lf_selected = true;
                }
                if self.capturing {
                    let fits = self.capture_limit.is_none_or(|limit| self.captured_chars < limit);
                    if fits {
                        self.captured_chars += 1;
                        self.text.push(character);
                        if kind == CharKind::Content {
                            self.line_fragment.push(character);
                        }
                    } else {
                        self.capturing = false;
                        self.capture_clipped = true;
                        self.line_capture_cut = true;
                    }
                } else {
                    self.line_capture_cut = true;
                }
            }
        }
        if kind == CharKind::Ending && character == '\n' {
            self.finalize_line();
        }
    }

    fn finalize_line(&mut self) {
        if self.line_active
            && self.line_selected_any
            && (!self.line_capture_cut || !self.line_fragment.is_empty())
        {
            let complete = !self.line_capture_cut
                && if self.line_content_chars > 0 {
                    self.line_included_content == self.line_content_chars
                } else {
                    self.line_lf_selected
                };
            let number = u32::try_from(self.line_number).unwrap_or(u32::MAX);
            let text = std::mem::take(&mut self.line_fragment);
            self.lines.push(SelectedLine {
                number,
                text,
                complete,
            });
        }
        self.line_started = false;
        self.line_active = false;
        self.line_content_chars = 0;
        self.line_included_content = 0;
        self.line_selected_any = false;
        self.line_lf_selected = false;
        self.line_capture_cut = false;
        self.line_fragment.clear();
    }
}

pub(super) fn invalid_utf8() -> CoreError {
    CoreError::Io(std::io::Error::new(
        ErrorKind::InvalidData,
        "file content is not valid UTF-8",
    ))
}

#[cfg(test)]
mod tests {
    use super::{omission_hint, ReadSelection, DEFAULT_READ_CHARS};
    use serde_json::json;

    fn selection(value: serde_json::Value) -> ReadSelection {
        ReadSelection::parse(&value).expect("valid selection")
    }

    #[test]
    fn parse_accepts_missing_and_positive_bounds_and_rejects_invalid() {
        assert!(!selection(json!({ "path": "a.txt" })).is_explicit());
        let explicit = selection(json!({
            "path": "a.txt",
            "start_line": 2,
            "end_line": 3,
            "start_char": 4,
            "end_char": 5
        }));
        assert!(explicit.is_explicit());
        assert!(explicit.has_line_bounds());

        for invalid in [
            json!({ "start_line": 0 }),
            json!({ "end_line": 0 }),
            json!({ "start_char": 0 }),
            json!({ "end_char": 0 }),
            json!({ "start_line": -1 }),
            json!({ "start_line": 1.5 }),
            json!({ "start_char": "1" }),
            json!({ "end_char": true }),
            json!({ "start_line": 3, "end_line": 2 }),
            json!({ "start_char": 4, "end_char": 2 }),
        ] {
            assert!(ReadSelection::parse(&invalid).is_err(), "{invalid}");
        }
        assert!(ReadSelection::parse(&json!([1, 2, 3])).is_err());
    }

    #[test]
    fn lines_then_scalars_preserve_crlf_and_relative_positions() {
        let text = "αβγ\r\nδεζ\r\nηθι";
        let line_two = selection(json!({ "start_line": 2, "end_line": 2 }));
        let selected = line_two.select(text, DEFAULT_READ_CHARS);
        assert_eq!(selected.text, "δεζ\r\n");
        assert_eq!(selected.total_lines, 3);
        assert_eq!(selected.total_chars, 13);
        assert_eq!(selected.line_range_count, 1);
        assert_eq!(selected.lines.len(), 1);
        assert_eq!(selected.lines[0].number, 2);
        assert_eq!(selected.lines[0].text, "δεζ");
        assert!(selected.lines[0].complete);

        let relative = selection(json!({
            "start_line": 2, "end_line": 2, "start_char": 2, "end_char": 2
        }));
        assert_eq!(relative.select(text, DEFAULT_READ_CHARS).text, "ε");

        let crlf = selection(json!({
            "start_line": 1, "end_line": 2, "start_char": 4, "end_char": 5
        }));
        let selected = crlf.select(text, DEFAULT_READ_CHARS);
        assert_eq!(selected.text, "\r\n");
        assert_eq!(selected.lines.len(), 1);
        assert_eq!(selected.lines[0].number, 1);
        assert_eq!(selected.lines[0].text, "");
        assert!(!selected.lines[0].complete);

        let partial = selection(json!({
            "start_line": 1, "end_line": 1, "end_char": 4
        }));
        assert_eq!(partial.select(text, DEFAULT_READ_CHARS).text, "αβγ\r");

        let across = selection(json!({
            "start_line": 1, "end_line": 2, "start_char": 6, "end_char": 7
        }));
        assert_eq!(across.select(text, DEFAULT_READ_CHARS).text, "δε");

        let past_eof = selection(json!({ "start_line": 4 }));
        let selected = past_eof.select(text, DEFAULT_READ_CHARS);
        assert_eq!(selected.text, "");
        assert!(selected.lines.is_empty());
        assert_eq!(selected.line_range_count, 0);

        let past_char = selection(json!({ "start_char": 14 }));
        assert_eq!(past_char.select(text, DEFAULT_READ_CHARS).text, "");

        let last_line = selection(json!({ "start_line": 3 }));
        assert_eq!(last_line.select(text, DEFAULT_READ_CHARS).text, "ηθι");
    }

    #[test]
    fn empty_source_and_clamping_follow_no_phantom_line_rules() {
        let empty = selection(json!({})).select("", DEFAULT_READ_CHARS);
        assert_eq!(empty.text, "");
        assert_eq!(empty.total_lines, 0);
        assert_eq!(empty.total_chars, 0);
        assert!(empty.lines.is_empty());

        let text = "one\ntwo\nthree\n";
        assert_eq!(
            selection(json!({ "start_line": 2, "end_line": 99 }))
                .select(text, DEFAULT_READ_CHARS)
                .text,
            "two\nthree\n"
        );
        assert_eq!(
            selection(json!({ "start_line": 3 })).select(text, DEFAULT_READ_CHARS).text,
            "three\n"
        );
        assert_eq!(
            selection(json!({ "start_line": 99 })).select(text, DEFAULT_READ_CHARS).text,
            ""
        );
        let all = selection(json!({ "start_line": 1 })).select(text, DEFAULT_READ_CHARS);
        assert_eq!(all.total_lines, 3);
        assert_eq!(all.lines.len(), 3);
        assert!(all.lines.iter().all(|line| line.complete));
    }

    #[test]
    fn default_cap_omits_tail_with_totals_hint_and_partial_line_complete_false() {
        let mut text = "a".repeat(DEFAULT_READ_CHARS);
        text.push_str("tail");
        text.push('\n');
        text.push_str("second\n");
        let selected = selection(json!({})).select(&text, DEFAULT_READ_CHARS);
        assert!(selected.default_clipped);
        assert_eq!(selected.text, "a".repeat(DEFAULT_READ_CHARS));
        assert_eq!(selected.text.chars().count(), DEFAULT_READ_CHARS);
        assert_eq!(selected.total_lines, 2);
        assert_eq!(selected.total_chars, DEFAULT_READ_CHARS as u64 + 12);
        assert_eq!(selected.hint, Some(omission_hint(2, DEFAULT_READ_CHARS as u64 + 12)));
        assert_eq!(selected.lines.len(), 1);
        assert_eq!(selected.lines[0].number, 1);
        assert!(!selected.lines[0].complete);

        let explicit = selection(json!({ "start_char": 1 })).select(&text, DEFAULT_READ_CHARS);
        assert!(!explicit.default_clipped);
        assert_eq!(explicit.text, text);
        assert!(explicit.hint.is_none());
    }

    #[test]
    fn streaming_bytes_retain_totals_bounded_text_and_validate_utf8() {
        let text = "αβγ\r\nδεζ\r\nηθι";
        let expected = selection(json!({ "start_line": 2, "end_line": 2 })).select(text, DEFAULT_READ_CHARS);
        let range = selection(json!({ "start_line": 2, "end_line": 2 }));
        let mut scanner = range.scanner(Some(2), DEFAULT_READ_CHARS);
        for chunk in text.as_bytes().chunks(1) {
            scanner.push_bytes(chunk).expect("valid UTF-8 chunk");
        }
        let streamed = scanner.finish().expect("complete stream");
        assert_eq!(streamed.total_lines, expected.total_lines);
        assert_eq!(streamed.total_chars, expected.total_chars);
        assert_eq!(streamed.text, "δε");
        assert!(streamed.capture_clipped);
        assert_eq!(streamed.line_range_count, 1);
        assert_eq!(streamed.lines.len(), 1);
        assert!(!streamed.lines[0].complete);

        let mut exact = range.scanner(Some(5), DEFAULT_READ_CHARS);
        exact.push_str(text);
        let exact = exact.finish_text();
        assert_eq!(exact.text, "δεζ\r\n");
        assert!(!exact.capture_clipped);
        assert!(exact.lines[0].complete);

        let mut unicode = selection(json!({ "start_char": 1 })).scanner(Some(3), DEFAULT_READ_CHARS);
        for chunk in "😀e\u{301}尾".as_bytes().chunks(1) {
            unicode.push_bytes(chunk).expect("valid UTF-8 chunk");
        }
        let unicode = unicode.finish().expect("complete stream");
        assert_eq!(unicode.text, "😀e\u{301}");
        assert!(unicode.capture_clipped);
        assert!(!unicode.lines[0].complete);

        let mut invalid = selection(json!({})).scanner(None, DEFAULT_READ_CHARS);
        invalid.push_bytes(b"ok\xff").expect_err("invalid byte");
        let mut trailing = selection(json!({})).scanner(None, DEFAULT_READ_CHARS);
        trailing.push_bytes(&[0xce]).expect("incomplete code point waits");
        assert!(trailing.finish().is_err());
    }

    #[test]
    fn custom_and_zero_default_caps_and_preview_use_captured_value() {
        let text = "abcdefghij\n";
        let custom = selection(json!({})).select(text, 4);
        assert!(custom.default_clipped);
        assert_eq!(custom.text, "abcd");
        assert_eq!(custom.hint, Some(omission_hint(1, 11)));

        let zero = selection(json!({})).select(text, 0);
        assert!(!zero.default_clipped);
        assert_eq!(zero.text, text);
        assert!(zero.hint.is_none());

        let zero_explicit = selection(json!({ "start_char": 2, "end_char": 5 })).select(text, 0);
        assert_eq!(zero_explicit.text, "bcde");
        assert!(!zero_explicit.default_clipped);

        assert_eq!(
            selection(json!({})).approval_preview(12_000),
            rcode_protocol::FileApprovalPreview::Read {
                start_line: None,
                end_line: None,
                start_char: None,
                end_char: None,
                default_read_chars: 12_000,
                content: None,
            }
        );
        assert_eq!(
            selection(json!({})).approval_preview(0),
            rcode_protocol::FileApprovalPreview::Read {
                start_line: None,
                end_line: None,
                start_char: None,
                end_char: None,
                default_read_chars: 0,
                content: None,
            }
        );
    }
}
