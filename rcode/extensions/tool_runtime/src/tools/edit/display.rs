//! Typed, bounded semantic display observations for confirmed edit effects.
//!
//! Spec: TOOL-API-04, PROTO-API-13

use omp_diff::{HunkLine, HunkRows, diff_line_tokens, line_tokens_str, structured_patch_hunk_rows};
use omp_edit::{FileOp, StagedFile};
use rcode_protocol::TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

const HUNK_CONTEXT_LINES: u32 = 3;
const MAX_EXTRA_BYTES: usize = TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES;

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EditObservation {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) files: Vec<DisplayFile>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) rejections: Vec<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub(super) truncated: bool,
    /// Trusted actual virtual-aware file-tool dispatch provenance for this invocation.
    ///
    /// Spec: PROTO-API-13, TOOL-API-06
    #[serde(default, rename = "virtual", skip_serializing_if = "is_false")]
    pub(super) virtual_dispatch: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DisplayFile {
    pub(super) path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) move_to: Option<String>,
    pub(super) operation: DisplayOperation,
    pub(super) hunks: Vec<DisplayHunk>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum DisplayOperation {
    Create,
    Update,
    Delete,
    Move,
}

impl DisplayOperation {
    fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Update => "update",
            Self::Delete => "delete",
            Self::Move => "move",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DisplayHunk {
    pub(super) old_start: u32,
    pub(super) old_lines: u32,
    pub(super) new_start: u32,
    pub(super) new_lines: u32,
    pub(super) lines: Vec<DisplayLine>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum DisplayLine {
    Context { text: String },
    Removed { text: String },
    Added { text: String },
    Eof,
}

/// Builds bounded confirmed display observations while effects commit.
pub(super) struct EditDisplay {
    observation: EditObservation,
    files_len: Option<usize>,
    diagnostics_bytes: usize,
    diagnostics_open: bool,
    content_closed: bool,
    omitted_confirmed: bool,
}

impl Default for EditDisplay {
    fn default() -> Self {
        Self {
            observation: EditObservation::default(),
            files_len: None,
            diagnostics_bytes: 0,
            diagnostics_open: true,
            content_closed: false,
            omitted_confirmed: false,
        }
    }
}

impl EditDisplay {
    pub(super) fn has_observation(&self) -> bool {
        !self.observation.files.is_empty() || self.omitted_confirmed
    }

    pub(super) fn into_extra(self) -> Option<Map<String, Value>> {
        encode_extra(self.observation, self.omitted_confirmed)
    }

    /// Records trusted actual virtual/mixed dispatch provenance for this invocation.
    ///
    /// Spec: PROTO-API-13, TOOL-API-06
    pub(super) fn mark_virtual(&mut self) {
        self.observation.virtual_dispatch = true;
    }

    pub(super) fn record(&mut self, file: &StagedFile) {
        self.collect_diagnostics(file);
        if file.op == FileOp::Noop {
            return;
        }
        if self.content_closed {
            self.omitted_confirmed = true;
            return;
        }
        let operation = if file.move_to.is_some() {
            DisplayOperation::Move
        } else {
            match file.op {
                FileOp::Create => DisplayOperation::Create,
                FileOp::Update => DisplayOperation::Update,
                FileOp::Delete => DisplayOperation::Delete,
                FileOp::Noop => return,
            }
        };
        let path = file.display.clone();
        let move_to = file.move_to.as_ref().map(|value| value.display.clone());
        let (before, after) = match file.op {
            FileOp::Create => ("", file.after.as_str()),
            FileOp::Delete => (file.before.as_str(), ""),
            FileOp::Update | FileOp::Noop => (file.before.as_str(), file.after.as_str()),
        };
        self.push_file(path, move_to, operation, before, after);
    }

    /// Records only the confirmed destination write after a move whose source removal failed.
    pub(super) fn record_destination(
        &mut self,
        file: &StagedFile,
        destination: &str,
        destination_existed: bool,
        destination_before: &str,
    ) {
        self.collect_diagnostics(file);
        if self.content_closed {
            self.omitted_confirmed = true;
            return;
        }
        let operation = if destination_existed {
            DisplayOperation::Update
        } else {
            DisplayOperation::Create
        };
        let before = if destination_existed {
            destination_before
        } else {
            ""
        };
        self.push_file(
            destination.to_string(),
            None,
            operation,
            before,
            file.after.as_str(),
        );
    }

    fn collect_diagnostics(&mut self, file: &StagedFile) {
        for warning in &file.warnings {
            if !warning.is_empty() {
                self.push_diagnostic(warning, true);
            }
        }
        if let Some(rejection) = file.rejection.as_deref().filter(|value| !value.is_empty()) {
            self.push_diagnostic(rejection, false);
        }
    }

    fn push_file(
        &mut self,
        path: String,
        move_to: Option<String>,
        operation: DisplayOperation,
        before: &str,
        after: &str,
    ) {
        let candidate_len = file_prefix_len(&path, move_to.as_deref(), operation) + 2;
        let candidate_files_len = match self.files_len {
            Some(current) => current + 1 + candidate_len,
            None => 2 + candidate_len,
        };
        if top_level_len(
            Some(candidate_files_len),
            None,
            None,
            self.observation.truncated,
            self.observation.virtual_dispatch,
        ) > MAX_EXTRA_BYTES
        {
            self.observation.truncated = true;
            self.omitted_confirmed = true;
            self.content_closed = true;
            return;
        }
        self.observation.files.push(DisplayFile {
            path,
            move_to,
            operation,
            hunks: Vec::new(),
        });
        self.files_len = Some(candidate_files_len);
        if before == after {
            return;
        }
        let old_tokens = line_tokens_str(before);
        let new_tokens = line_tokens_str(after);
        let runs = diff_line_tokens(&old_tokens, &new_tokens);
        for hunk in structured_patch_hunk_rows(
            Some(HUNK_CONTEXT_LINES),
            &old_tokens,
            &new_tokens,
            &runs,
        ) {
            if self.content_closed {
                self.omitted_confirmed = true;
                break;
            }
            self.push_hunk(hunk);
        }
    }

    fn push_diagnostic(&mut self, text: &str, warning: bool) {
        if !self.diagnostics_open {
            return;
        }
        if self.diagnostics_bytes.saturating_add(text.len()) > MAX_EXTRA_BYTES {
            self.diagnostics_open = false;
            self.observation.truncated = true;
            return;
        }
        self.diagnostics_bytes += text.len();
        if warning {
            self.observation.warnings.push(text.to_string());
        } else {
            self.observation.rejections.push(text.to_string());
        }
    }

    fn push_hunk(&mut self, hunk: HunkRows<'_, str>) {
        let HunkRows {
            old_start,
            old_lines,
            new_start,
            new_lines,
            lines,
        } = hunk;
        let empty_hunk_len = hunk_prefix_len(old_start, old_lines, new_start, new_lines) + 2;
        let has_hunks = self
            .observation
            .files
            .last()
            .is_some_and(|file| !file.hunks.is_empty());
        let delta = empty_hunk_len + usize::from(has_hunks);
        let files_len = self.files_len.expect("edit display file exists");
        if top_level_len(
            Some(files_len + delta),
            None,
            None,
            self.observation.truncated,
            self.observation.virtual_dispatch,
        ) > MAX_EXTRA_BYTES
        {
            self.observation.truncated = true;
            self.omitted_confirmed = true;
            self.content_closed = true;
            return;
        }
        let file = self
            .observation
            .files
            .last_mut()
            .expect("edit display file exists");
        file.hunks.push(DisplayHunk {
            old_start,
            old_lines,
            new_start,
            new_lines,
            lines: Vec::new(),
        });
        self.files_len = Some(files_len + delta);

        for line in lines {
            if self.content_closed {
                break;
            }
            let (fixed, text) = line_fixed_and_text(&line);
            let quoted = text.map_or(0, json_string_len);
            let line_len = fixed + quoted;
            let hunk_has_lines = self
                .observation
                .files
                .last()
                .and_then(|file| file.hunks.last())
                .is_some_and(|hunk| !hunk.lines.is_empty());
            let comma = usize::from(hunk_has_lines);
            let files_len = self.files_len.expect("edit display hunk exists");
            if top_level_len(
                Some(files_len + comma + line_len),
                None,
                None,
                self.observation.truncated,
                self.observation.virtual_dispatch,
            ) <= MAX_EXTRA_BYTES
            {
                let file = self
                    .observation
                    .files
                    .last_mut()
                    .expect("edit display file exists");
                let hunk = file.hunks.last_mut().expect("edit display hunk exists");
                hunk.lines.push(to_display_line(&line, None));
                self.files_len = Some(files_len + comma + line_len);
                continue;
            }
            self.observation.truncated = true;
            self.omitted_confirmed = true;
            if let Some(text) = text {
                let empty_total = top_level_len(
                    Some(files_len + comma + fixed + 2),
                    None,
                    None,
                    true,
                    self.observation.virtual_dispatch,
                );
                if empty_total <= MAX_EXTRA_BYTES {
                    let extra_budget = MAX_EXTRA_BYTES - empty_total;
                    let (prefix, used) = prefix_for_extra_budget(text, extra_budget);
                    let prefix_len = fixed + 2 + used;
                    let file = self
                        .observation
                        .files
                        .last_mut()
                        .expect("edit display file exists");
                    let hunk = file.hunks.last_mut().expect("edit display hunk exists");
                    hunk.lines.push(to_display_line(&line, Some(prefix)));
                    self.files_len = Some(files_len + comma + prefix_len);
                }
            }
            self.content_closed = true;
            let drop_empty_hunk = self
                .observation
                .files
                .last()
                .and_then(|file| file.hunks.last())
                .is_some_and(|hunk| hunk.lines.is_empty());
            if drop_empty_hunk {
                let file = self
                    .observation
                    .files
                    .last_mut()
                    .expect("edit display file exists");
                let hunk = file.hunks.pop().expect("edit display hunk exists");
                let removed = hunk_len(&hunk) + usize::from(!file.hunks.is_empty());
                self.files_len = Some(self.files_len.expect("edit display file exists") - removed);
            }
            break;
        }
    }
}

fn line_fixed_and_text<'a>(line: &HunkLine<'a, str>) -> (usize, Option<&'a str>) {
    match line {
        HunkLine::Context(text) => (26, Some(*text)),
        HunkLine::Removed(text) => (26, Some(*text)),
        HunkLine::Added(text) => (24, Some(*text)),
        HunkLine::NoNewlineAtEof => (14, None),
    }
}

fn to_display_line(line: &HunkLine<'_, str>, prefix: Option<&str>) -> DisplayLine {
    let text = |value: &&str| prefix.unwrap_or(*value).to_string();
    match line {
        HunkLine::Context(value) => DisplayLine::Context { text: text(value) },
        HunkLine::Removed(value) => DisplayLine::Removed { text: text(value) },
        HunkLine::Added(value) => DisplayLine::Added { text: text(value) },
        HunkLine::NoNewlineAtEof => DisplayLine::Eof,
    }
}

fn prefix_for_extra_budget(text: &str, budget: usize) -> (&str, usize) {
    // Bound only the single oversized stored line prefix so its rendered diff block (line
    // marker + fence + language tag + closing fence) and `[truncated]` suffix fit the exact
    // PROTO segment scalar cap. Ordinary 512 KiB extra rows keep natural whole rows.
    let max_line_scalars = max_stored_line_scalars();
    let mut used = 0usize;
    let mut end = 0usize;
    let mut scalars = 0usize;
    for character in text.chars() {
        if scalars >= max_line_scalars {
            break;
        }
        let cost = escaped_char_len(character);
        if used.saturating_add(cost) > budget {
            break;
        }
        used += cost;
        end += character.len_utf8();
        scalars += 1;
        if used == budget {
            break;
        }
    }
    (&text[..end], used)
}

fn max_stored_line_scalars() -> usize {
    // Derived dynamically from the exact framing the renderer wraps around the body: opening
    // fence + tag + newline, closing newline + fence, the added-row `+` prefix and the trailing
    // `\n\n[truncated]` suffix. Hunk line texts carry no trailing newline, so `fenced_block`
    // always inserts the closing newline counted in `close`.
    let open = "```diff\n".chars().count();
    let close = "\n```".chars().count();
    let line_marker = "+".chars().count();
    let suffix = "\n\n[truncated]".chars().count();
    rcode_protocol::TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS
        - open
        - close
        - line_marker
        - suffix
}

fn escaped_char_len(character: char) -> usize {
    match character {
        '"' | '\\' | '\u{08}' | '\u{0c}' | '\n' | '\r' | '\t' => 2,
        value if (value as u32) < 0x20 => 6,
        value => value.len_utf8(),
    }
}

fn json_string_len(value: &str) -> usize {
    let mut len = 2usize;
    for &byte in value.as_bytes() {
        len += match byte {
            b'"' | b'\\' | 0x08 | 0x0c | 0x0a | 0x0d | 0x09 => 2,
            0x00..=0x1f => 6,
            _ => 1,
        };
    }
    len
}

fn u32_len(mut value: u32) -> usize {
    let mut len = 1usize;
    while value >= 10 {
        value /= 10;
        len += 1;
    }
    len
}

fn array_len_of<T>(items: &[T], measure: impl Fn(&T) -> usize) -> Option<usize> {
    if items.is_empty() {
        return None;
    }
    let mut sum = 0usize;
    for item in items {
        sum = sum.saturating_add(measure(item));
    }
    Some(2 + sum + items.len() - 1)
}

fn line_len(line: &DisplayLine) -> usize {
    match line {
        DisplayLine::Context { text } | DisplayLine::Removed { text } => {
            26 + json_string_len(text)
        }
        DisplayLine::Added { text } => 24 + json_string_len(text),
        DisplayLine::Eof => 14,
    }
}

fn hunk_prefix_len(old_start: u32, old_lines: u32, new_start: u32, new_lines: u32) -> usize {
    62 + u32_len(old_start) + u32_len(old_lines) + u32_len(new_start) + u32_len(new_lines)
}

fn hunk_len(hunk: &DisplayHunk) -> usize {
    hunk_prefix_len(
        hunk.old_start,
        hunk.old_lines,
        hunk.new_start,
        hunk.new_lines,
    ) + array_len_of(&hunk.lines, line_len).unwrap_or(2)
}

fn file_prefix_len(path: &str, move_to: Option<&str>, operation: DisplayOperation) -> usize {
    let mut len = 31 + json_string_len(path) + json_string_len(operation.as_str());
    if let Some(move_to) = move_to {
        len += 11 + json_string_len(move_to);
    }
    len
}

fn file_len(file: &DisplayFile) -> usize {
    file_prefix_len(&file.path, file.move_to.as_deref(), file.operation)
        + array_len_of(&file.hunks, hunk_len).unwrap_or(2)
}

fn top_level_len(
    files: Option<usize>,
    warnings: Option<usize>,
    rejections: Option<usize>,
    truncated: bool,
    virtual_dispatch: bool,
) -> usize {
    let mut count = 0usize;
    let mut sum = 0usize;
    if let Some(len) = files {
        count += 1;
        sum += 7 + 1 + len;
    }
    if let Some(len) = warnings {
        count += 1;
        sum += 10 + 1 + len;
    }
    if let Some(len) = rejections {
        count += 1;
        sum += 12 + 1 + len;
    }
    if truncated {
        count += 1;
        sum += 11 + 1 + 4;
    }
    if virtual_dispatch {
        count += 1;
        sum += 9 + 1 + 4;
    }
    2 + sum + count.saturating_sub(1)
}

/// Enforces the compact JSON bound including escaping without serializing candidates repeatedly.
fn encode_extra(
    mut observation: EditObservation,
    allow_empty_truncated: bool,
) -> Option<Map<String, Value>> {
    let had_files = !observation.files.is_empty();
    let allow_empty = allow_empty_truncated || had_files;
    if !had_files && !observation.virtual_dispatch && !(allow_empty && observation.truncated) {
        return None;
    }
    let mut files_len = array_len_of(&observation.files, file_len);
    let mut warnings_len =
        array_len_of(&observation.warnings, |warning| json_string_len(warning));
    let mut rejections_len =
        array_len_of(&observation.rejections, |rejection| json_string_len(rejection));
    let mut total = top_level_len(
        files_len,
        warnings_len,
        rejections_len,
        observation.truncated,
        observation.virtual_dispatch,
    );
    if total > MAX_EXTRA_BYTES {
        observation.truncated = true;
        total = top_level_len(
            files_len,
            warnings_len,
            rejections_len,
            true,
            observation.virtual_dispatch,
        );

        while total > MAX_EXTRA_BYTES {
            let Some(file_index) = observation
                .files
                .iter()
                .rposition(|file| !file.hunks.is_empty())
            else {
                break;
            };
            let hunk_index = observation.files[file_index].hunks.len() - 1;
            let line_count = observation.files[file_index].hunks[hunk_index].lines.len();
            if line_count == 0 {
                let file = &mut observation.files[file_index];
                let hunk = file.hunks.pop().expect("edit display hunk exists");
                let removed = hunk_len(&hunk) + usize::from(!file.hunks.is_empty());
                files_len = Some(files_len.expect("files length") - removed);
                total -= removed;
                continue;
            }
            let last_line_len = line_len(
                observation.files[file_index].hunks[hunk_index]
                    .lines
                    .last()
                    .expect("hunk line exists"),
            );
            let excess = total - MAX_EXTRA_BYTES;
            let max_line_len = last_line_len.saturating_sub(excess);
            let partial = {
                let line = observation.files[file_index].hunks[hunk_index]
                    .lines
                    .last()
                    .expect("hunk line exists");
                match line {
                    DisplayLine::Context { text } | DisplayLine::Removed { text } => {
                        partial_line(text, 26, max_line_len)
                    }
                    DisplayLine::Added { text } => partial_line(text, 24, max_line_len),
                    DisplayLine::Eof => None,
                }
            };
            if let Some((prefix, new_len)) = partial {
                let line = observation.files[file_index].hunks[hunk_index]
                    .lines
                    .last_mut()
                    .expect("hunk line exists");
                match line {
                    DisplayLine::Context { text }
                    | DisplayLine::Removed { text }
                    | DisplayLine::Added { text } => *text = prefix,
                    DisplayLine::Eof => {}
                }
                files_len = Some(files_len.expect("files length") - last_line_len + new_len);
                total = total - last_line_len + new_len;
                continue;
            }
            if line_count == 1 {
                let file = &mut observation.files[file_index];
                let hunk = file.hunks.pop().expect("edit display hunk exists");
                let removed = hunk_len(&hunk) + usize::from(!file.hunks.is_empty());
                files_len = Some(files_len.expect("files length") - removed);
                total -= removed;
            } else {
                let file = &mut observation.files[file_index];
                let hunk = &mut file.hunks[hunk_index];
                hunk.lines.pop();
                let removed = last_line_len + 1;
                files_len = Some(files_len.expect("files length") - removed);
                total -= removed;
            }
        }

        while total > MAX_EXTRA_BYTES {
            if let Some(warning) = observation.warnings.pop() {
                let len = json_string_len(&warning);
                warnings_len = if observation.warnings.is_empty() {
                    None
                } else {
                    Some(warnings_len.expect("warnings length") - 1 - len)
                };
                total = top_level_len(
                    files_len,
                    warnings_len,
                    rejections_len,
                    true,
                    observation.virtual_dispatch,
                );
                continue;
            }
            if let Some(rejection) = observation.rejections.pop() {
                let len = json_string_len(&rejection);
                rejections_len = if observation.rejections.is_empty() {
                    None
                } else {
                    Some(rejections_len.expect("rejections length") - 1 - len)
                };
                total = top_level_len(
                    files_len,
                    warnings_len,
                    rejections_len,
                    true,
                    observation.virtual_dispatch,
                );
                continue;
            }
            break;
        }

        while total > MAX_EXTRA_BYTES && !observation.files.is_empty() {
            let file = observation.files.pop().expect("edit display file exists");
            let len = file_len(&file);
            files_len = if observation.files.is_empty() {
                None
            } else {
                Some(files_len.expect("files length") - 1 - len)
            };
            total = top_level_len(
                files_len,
                warnings_len,
                rejections_len,
                true,
                observation.virtual_dispatch,
            );
        }
    }
    if observation.files.is_empty() && !observation.virtual_dispatch && !(allow_empty && observation.truncated) {
        return None;
    }
    let value = serde_json::to_value(&observation).ok()?;
    let encoded_len = serde_json::to_vec(&value).ok()?.len();
    if encoded_len > MAX_EXTRA_BYTES {
        return None;
    }
    match value {
        Value::Object(map) => Some(map),
        _ => None,
    }
}

fn partial_line(text: &str, fixed: usize, max_line_len: usize) -> Option<(String, usize)> {
    if text.is_empty() || max_line_len < fixed + 2 {
        return None;
    }
    let extra_budget = max_line_len - fixed - 2;
    let (prefix, used) = prefix_for_extra_budget(text, extra_budget);
    if prefix.len() >= text.len() {
        return None;
    }
    let new_len = fixed + 2 + used;
    Some((prefix.to_string(), new_len))
}

/// Parses a persisted provider observation; unknown or malformed fields are rejected.
pub(super) fn decode_extra(extra: &Map<String, Value>) -> Option<EditObservation> {
    let observation: EditObservation =
        serde_json::from_value(Value::Object(extra.clone())).ok()?;
    if observation
        .files
        .iter()
        .any(|file| file.path.is_empty() || file.move_to.as_deref() == Some(""))
    {
        return None;
    }
    Some(observation)
}

#[cfg(test)]
mod tests {
    use super::{decode_extra, EditDisplay};

    #[test]
    fn virtual_only_observation_encodes_and_decodes_provenance() {
        let mut display = EditDisplay::default();
        display.mark_virtual();
        let extra = display.into_extra().expect("virtual provenance extra");
        assert_eq!(extra.get("virtual"), Some(&serde_json::Value::Bool(true)));
        let decoded = decode_extra(&extra).expect("valid observation");
        assert!(decoded.virtual_dispatch);
        assert!(decoded.files.is_empty());
    }

    #[test]
    fn disk_only_empty_observation_omits_extra() {
        assert!(EditDisplay::default().into_extra().is_none());
    }
}
