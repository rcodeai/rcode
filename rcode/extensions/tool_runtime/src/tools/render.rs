//! Shared display-only Markdown helpers for built-in tool result projections.
//!
//! Spec: TOOL-API-04, PROTO-API-13

use rcode_protocol::ToolResultDisplay;
use std::num::NonZeroU16;

/// Default advisory visual-row hint for built-in tool result Markdown.
const DEFAULT_RESULT_MAX_LINES: u16 = 8;

const DIFF_LANGUAGE: &str = "diff";

/// Builds a Markdown result with the default advisory line hint and no header suffix.
pub(crate) fn markdown_result(markdown: String) -> ToolResultDisplay {
    ToolResultDisplay {
        markdown,
        max_lines: NonZeroU16::new(DEFAULT_RESULT_MAX_LINES),
        header_suffix: None,
    }
}

/// Wraps literal text in a backtick fence longer than any backtick run in the body, so the
/// body can never close or inject the fence. Empty text has no fenced display.
///
/// Spec: TOOL-API-04, PROTO-API-13
pub(crate) fn fenced_literal_markdown(text: &str) -> Option<String> {
    if text.is_empty() {
        return None;
    }
    Some(fenced_block("", text))
}

/// Formats requested file content as an additions-only fenced diff. Every content line is
/// prefixed with `+`; blank lines become a bare `+`, and a trailing newline does not add an
/// extra empty added line. Reusable for future edit-file result projections.
///
/// Spec: TOOL-API-04, PROTO-API-13
pub(crate) fn additions_only_diff_markdown(content: &str) -> Option<String> {
    if content.is_empty() {
        return None;
    }
    let trimmed = content.strip_suffix('\n').unwrap_or(content);
    let mut body = String::with_capacity(content.len() + trimmed.split('\n').count());
    for (index, line) in trimmed.split('\n').enumerate() {
        if index > 0 {
            body.push('\n');
        }
        body.push('+');
        body.push_str(line);
    }
    Some(fenced_block(DIFF_LANGUAGE, &body))
}

fn fenced_block(language: &str, body: &str) -> String {
    let fence_length = longest_backtick_run(body).saturating_add(1).max(3);
    let fence = "`".repeat(fence_length);
    let mut markdown =
        String::with_capacity(body.len() + fence_length * 2 + language.len() + 2);
    markdown.push_str(&fence);
    markdown.push_str(language);
    markdown.push('\n');
    markdown.push_str(body);
    if !body.ends_with('\n') {
        markdown.push('\n');
    }
    markdown.push_str(&fence);
    markdown
}

fn longest_backtick_run(text: &str) -> usize {
    let mut longest = 0;
    let mut run = 0;
    for byte in text.bytes() {
        if byte == b'`' {
            run += 1;
            longest = longest.max(run);
        } else {
            run = 0;
        }
    }
    longest
}

#[cfg(test)]
mod tests {
    use super::{additions_only_diff_markdown, fenced_literal_markdown};

    #[test]
    fn literal_fence_escapes_backtick_runs() {
        assert_eq!(
            fenced_literal_markdown("before\n```\nafter").as_deref(),
            Some("````\nbefore\n```\nafter\n````")
        );
        assert_eq!(
            fenced_literal_markdown("````inline````").as_deref(),
            Some("`````\n````inline````\n`````")
        );
    }

    #[test]
    fn literal_fence_preserves_blank_lines_and_trailing_newline() {
        assert_eq!(fenced_literal_markdown(""), None);
        assert_eq!(
            fenced_literal_markdown("\n").as_deref(),
            Some("```\n\n```")
        );
        assert_eq!(
            fenced_literal_markdown("a\n\nb\n").as_deref(),
            Some("```\na\n\nb\n```")
        );
        assert_eq!(
            fenced_literal_markdown("  \n").as_deref(),
            Some("```\n  \n```")
        );
    }

    #[test]
    fn diff_marks_blank_lines_and_escapes_fences() {
        assert_eq!(
            additions_only_diff_markdown("a\n\n```b\n").as_deref(),
            Some("````diff\n+a\n+\n+```b\n````")
        );
    }

    #[test]
    fn diff_handles_trailing_newlines_and_empty_content() {
        assert_eq!(additions_only_diff_markdown(""), None);
        assert_eq!(
            additions_only_diff_markdown("\n").as_deref(),
            Some("```diff\n+\n```")
        );
        assert_eq!(
            additions_only_diff_markdown("a\nb\n").as_deref(),
            Some("```diff\n+a\n+b\n```")
        );
        assert_eq!(
            additions_only_diff_markdown("a\n\n").as_deref(),
            Some("```diff\n+a\n+\n```")
        );
        assert_eq!(
            additions_only_diff_markdown("plain").as_deref(),
            Some("```diff\n+plain\n```")
        );
    }
}
