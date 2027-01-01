//! Shared display-only helpers for built-in tool presentation and result projections.
//!
//! Spec: TOOL-API-04, PROTO-API-13

use std::path::{Component, Path, MAIN_SEPARATOR};

const DIFF_LANGUAGE: &str = "diff";

/// Provider-extra key recording that a disk `read` clipped content with its own bound.
///
/// Spec: TOOL-API-04, PROTO-API-13
pub(crate) const READ_FILE_CLIPPED_EXTRA: &str = "clipped";

/// Whether accepted provider extra reports trusted disk `read` clipping.
///
/// The executor uses this trusted, output-independent observation to mark the result as
/// truncated rather than inferring clipping from the rendered text.
///
/// Spec: TOOL-API-04, PROTO-API-13
pub(crate) fn read_extra_clipped(
    extra: Option<&serde_json::Map<String, serde_json::Value>>,
) -> bool {
    extra.is_some_and(|extra| {
        extra.get(READ_FILE_CLIPPED_EXTRA) == Some(&serde_json::Value::Bool(true))
    })
}

/// Projects one parsed path field into a compact display target.
///
/// Syntactic URI targets (`prefix://suffix` under Protocol URI-candidate and scheme syntax,
/// honoring Windows drive precedence and including reserved or unregistered prefixes) retain the
/// original prefix and the first two and last slash-separated suffix segments, with `…` replacing
/// omitted middle segments when there are more than three suffix segments; URIs with at most
/// three suffix segments are unchanged.
///
/// Disk targets preserve the full basename. At most one parent component is kept, with a leading
/// `…` when earlier directories are omitted, and components are joined with the native path
/// separator. Leading `.` components are ignored; control characters are escaped so the result
/// is safe for single-line display. No filesystem access or path resolution is performed.
///
/// Spec: TOOL-API-04, PROTO-API-13
pub(crate) fn compact_path(path: &str) -> String {
    if path.is_empty() {
        return String::new();
    }
    if let Some((prefix, suffix)) = syntactic_uri_parts(path) {
        return compact_uri(path, prefix, suffix);
    }
    let mut prefix: Option<String> = None;
    let mut has_root = false;
    let mut segments: Vec<String> = Vec::new();
    for component in Path::new(path).components() {
        match component {
            Component::Prefix(value) => {
                prefix = Some(escape_controls(&value.as_os_str().to_string_lossy()));
            }
            Component::RootDir => has_root = true,
            Component::CurDir => {}
            Component::ParentDir => segments.push("..".to_string()),
            Component::Normal(value) => {
                segments.push(escape_controls(&value.to_string_lossy()));
            }
        }
    }
    if segments.is_empty() {
        if let Some(prefix) = prefix {
            let mut output = prefix;
            if has_root {
                output.push(MAIN_SEPARATOR);
            }
            return output;
        }
        if has_root {
            return MAIN_SEPARATOR.to_string();
        }
        return escape_controls(path);
    }
    let mut output = String::new();
    let basename = segments.pop().expect("compact path has a basename");
    let parent = segments.pop();
    if let Some(parent) = parent {
        if segments.is_empty() {
            if let Some(prefix) = &prefix {
                output.push_str(prefix);
                if has_root {
                    output.push(MAIN_SEPARATOR);
                }
            } else if has_root {
                output.push(MAIN_SEPARATOR);
            }
        } else {
            output.push('…');
            output.push(MAIN_SEPARATOR);
        }
        output.push_str(&parent);
        output.push(MAIN_SEPARATOR);
        output.push_str(&basename);
    } else {
        if let Some(prefix) = prefix {
            output.push_str(&prefix);
            if has_root {
                output.push(MAIN_SEPARATOR);
            }
        } else if has_root {
            output.push(MAIN_SEPARATOR);
        }
        output.push_str(&basename);
    }
    output
}

fn syntactic_uri_parts(path: &str) -> Option<(&str, &str)> {
    let bytes = path.as_bytes();
    // Windows drive paths take precedence over URI candidates, so `C://x` stays a disk path.
    if bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'/' | b'\\')
    {
        return None;
    }
    let colon = path.find(':')?;
    let prefix = &path[..colon];
    if !valid_uri_scheme(prefix) {
        return None;
    }
    let suffix = path[colon + 1..].strip_prefix("//")?;
    Some((prefix, suffix))
}

fn valid_uri_scheme(prefix: &str) -> bool {
    let mut bytes = prefix.bytes();
    bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic())
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'))
}

fn compact_uri(path: &str, prefix: &str, suffix: &str) -> String {
    let mut segments = suffix.split('/');
    let first = segments.next().unwrap_or_default();
    let Some(second) = segments.next() else {
        return escape_controls(path);
    };
    let Some(_) = segments.next() else {
        return escape_controls(path);
    };
    let Some(mut last) = segments.next() else {
        return escape_controls(path);
    };
    for segment in segments {
        last = segment;
    }
    let mut output =
        String::with_capacity(prefix.len() + first.len() + second.len() + last.len() + 9);
    output.push_str(prefix);
    output.push_str("://");
    output.push_str(&escape_controls(first));
    output.push('/');
    output.push_str(&escape_controls(second));
    output.push_str("/…/");
    output.push_str(&escape_controls(last));
    output
}

/// Appends requested line and character bounds to a compact read target.
///
/// Line bounds use `:` and character bounds use `@`; equal endpoints collapse to one value and
/// an omitted endpoint stays open with a bare `-`. Bounds come only from positive integer fields
/// of the original arguments object and never alter the projected path.
///
/// Spec: TOOL-API-04, PROTO-API-13
pub(crate) fn read_target(path: &str, input: &serde_json::Value) -> String {
    let mut target = compact_path(path);
    if target.is_empty() {
        return target;
    }
    if let Some(range) = bound_range(input, "start_line", "end_line") {
        target.push(':');
        target.push_str(&range);
    }
    if let Some(range) = bound_range(input, "start_char", "end_char") {
        target.push('@');
        target.push_str(&range);
    }
    target
}

fn bound_range(input: &serde_json::Value, start_key: &str, end_key: &str) -> Option<String> {
    let object = input.as_object()?;
    let start = positive_bound(object.get(start_key));
    let end = positive_bound(object.get(end_key));
    match (start, end) {
        (None, None) => None,
        (Some(start), Some(end)) if start == end => Some(start.to_string()),
        (Some(start), Some(end)) => Some(format!("{start}-{end}")),
        (Some(start), None) => Some(format!("{start}-")),
        (None, Some(end)) => Some(format!("-{end}")),
    }
}

fn positive_bound(value: Option<&serde_json::Value>) -> Option<u64> {
    value
        .and_then(serde_json::Value::as_u64)
        .filter(|value| *value > 0)
}

fn escape_controls(value: &str) -> String {
    if !value.chars().any(is_display_control) {
        return value.to_string();
    }
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        if is_display_control(character) {
            escaped.extend(character.escape_default());
        } else {
            escaped.push(character);
        }
    }
    escaped
}

fn is_display_control(character: char) -> bool {
    character.is_control() || matches!(character, '\u{2028}' | '\u{2029}')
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

/// Wraps an already-marked diff body in a literal-safe `diff` fence bounded to `max_chars`
/// Unicode scalars on the complete block. When clipping is needed, an explicit omission marker
/// and the closing fence are pre-budgeted inside the cap.
pub(crate) fn bounded_diff_fence(body: &str, max_chars: usize) -> String {
    bounded_fenced_block(DIFF_LANGUAGE, body, max_chars)
}

/// Formats requested file content as an additions-only fenced diff bounded to `max_chars`
/// Unicode scalars including both delimiters and any omission marker. Every content line is
/// prefixed with `+`; blank lines become a bare `+`, and a trailing newline does not add an
/// extra empty added line. Empty content has no fenced display.
///
/// Spec: TOOL-API-04, PROTO-API-13
pub(crate) fn additions_only_diff_markdown(content: &str, max_chars: usize) -> Option<String> {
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
    Some(bounded_fenced_block(DIFF_LANGUAGE, &body, max_chars))
}

fn bounded_fenced_block(language: &str, body: &str, max_chars: usize) -> String {
    let full = fenced_block(language, body);
    if full.chars().count() <= max_chars {
        return full;
    }
    let mut offsets: Vec<usize> = body.char_indices().map(|(index, _)| index).collect();
    offsets.push(body.len());
    let assemble = |count: usize| -> String {
        let prefix = &body[..offsets[count]];
        let fence = "`".repeat(longest_backtick_run(prefix).saturating_add(1).max(3));
        format!("{fence}{language}\n{prefix}\n[truncated]\n{fence}")
    };
    let fits = |count: usize| -> bool { assemble(count).chars().count() <= max_chars };
    let mut low = 0;
    let mut high = offsets.len() - 1;
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if fits(mid) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    assemble(low)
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
    use super::{
        additions_only_diff_markdown, bounded_diff_fence, compact_path, fenced_literal_markdown,
        read_extra_clipped, read_target, READ_FILE_CLIPPED_EXTRA,
    };
    use std::path::MAIN_SEPARATOR;

    fn native(parts: &[&str]) -> String {
        let mut output = String::new();
        for (index, part) in parts.iter().enumerate() {
            if index > 0 {
                output.push(MAIN_SEPARATOR);
            }
            output.push_str(part);
        }
        output
    }

    fn joined_path(parts: &[&str]) -> String {
        native(parts)
    }

    fn elided_path(parts: &[&str]) -> String {
        format!("…{MAIN_SEPARATOR}{}", native(parts))
    }

    #[test]
    fn compact_path_preserves_basename_and_short_parent_native_separators() {
        assert_eq!(compact_path(""), "");
        assert_eq!(compact_path("main.rs"), "main.rs");
        assert_eq!(
            compact_path(&joined_path(&["src", "main.rs"])),
            joined_path(&["src", "main.rs"])
        );
        assert_eq!(
            compact_path(&joined_path(&["a", "b", "src", "main.rs"])),
            elided_path(&["src", "main.rs"])
        );
        assert_eq!(
            compact_path(&format!("{MAIN_SEPARATOR}src{MAIN_SEPARATOR}main.rs")),
            format!("{MAIN_SEPARATOR}src{MAIN_SEPARATOR}main.rs")
        );
        assert_eq!(
            compact_path(&format!(
                "{MAIN_SEPARATOR}a{MAIN_SEPARATOR}src{MAIN_SEPARATOR}main.rs"
            )),
            elided_path(&["src", "main.rs"])
        );
        assert_eq!(
            compact_path(&format!("{MAIN_SEPARATOR}main.rs")),
            format!("{MAIN_SEPARATOR}main.rs")
        );
        assert_eq!(
            compact_path(&format!(".{MAIN_SEPARATOR}src{MAIN_SEPARATOR}main.rs")),
            joined_path(&["src", "main.rs"])
        );
        assert_eq!(
            compact_path(&joined_path(&["..", "main.rs"])),
            joined_path(&["..", "main.rs"])
        );
        assert_eq!(
            compact_path(&format!("a{MAIN_SEPARATOR}{MAIN_SEPARATOR}src{MAIN_SEPARATOR}main.rs")),
            elided_path(&["src", "main.rs"])
        );
        assert_eq!(
            compact_path(&format!("{MAIN_SEPARATOR}")),
            MAIN_SEPARATOR.to_string()
        );
        assert_eq!(compact_path("."), ".");
    }

    #[test]
    fn compact_path_keeps_complete_multibyte_basename() {
        let basename = "很长的入口文件名称.rs";
        let path = joined_path(&["a", "b", "目录", basename]);
        assert_eq!(
            compact_path(&path),
            elided_path(&["目录", basename])
        );
        let relative = joined_path(&["源", basename]);
        assert_eq!(compact_path(&relative), relative);
    }

    #[test]
    fn compact_path_escapes_controls_without_splitting_text() {
        let path = format!("dir{MAIN_SEPARATOR}line\nbreak\t{MAIN_SEPARATOR}end\u{1b}[2J.txt");
        assert_eq!(
            compact_path(&path),
            format!(
                "…{MAIN_SEPARATOR}line\\nbreak\\t{MAIN_SEPARATOR}end\\u{{1b}}[2J.txt"
            )
        );
        let safe = compact_path("目录/入口文件.rs");
        assert!(!safe.chars().any(char::is_control));
    }

    #[test]
    fn compact_path_projects_syntactic_uri_titles() {
        assert_eq!(
            compact_path("mem://project/docs/archive/notes/today.md"),
            "mem://project/docs/…/today.md"
        );
        assert_eq!(
            compact_path("mem://project/today.md"),
            "mem://project/today.md"
        );
        assert_eq!(compact_path("mem://today.md"), "mem://today.md");
        assert_eq!(compact_path("mem://"), "mem://");
        assert_eq!(
            compact_path("mem://one/two/three"),
            "mem://one/two/three"
        );
        assert_eq!(
            compact_path("mem://one/two/three/four"),
            "mem://one/two/…/four"
        );
        assert_eq!(
            compact_path("mem://one/two/three/four/five"),
            "mem://one/two/…/five"
        );
        assert_eq!(
            compact_path("HTTPS://example.com/a/b/c/d"),
            "HTTPS://example.com/a/…/d"
        );
        assert_eq!(
            compact_path("HTTPS://example.com/a/b/c"),
            "HTTPS://example.com/a/…/c"
        );
        assert_eq!(
            compact_path("HTTPS://example.com/a/b"),
            "HTTPS://example.com/a/b"
        );
        assert_eq!(
            compact_path("file:///home/user/docs/notes.txt"),
            "file:///home/…/notes.txt"
        );
        assert_eq!(
            compact_path("x-custom+1.0://a/b/c/d"),
            "x-custom+1.0://a/b/…/d"
        );
        assert_eq!(compact_path("mem://project/docs/"), "mem://project/docs/");
    }

    #[test]
    fn read_target_appends_line_and_character_bounds() {
        use serde_json::json;
        assert_eq!(read_target("src/main.rs", &json!({})), "src/main.rs");
        assert_eq!(
            read_target("src/main.rs", &json!({ "start_line": 10 })),
            "src/main.rs:10-"
        );
        assert_eq!(
            read_target("src/main.rs", &json!({ "end_line": 20 })),
            "src/main.rs:-20"
        );
        assert_eq!(
            read_target(
                "src/main.rs",
                &json!({ "start_line": 10, "end_line": 20 })
            ),
            "src/main.rs:10-20"
        );
        assert_eq!(
            read_target(
                "src/main.rs",
                &json!({ "start_line": 10, "end_line": 10 })
            ),
            "src/main.rs:10"
        );
        assert_eq!(
            read_target(
                "src/main.rs",
                &json!({ "start_char": 301, "end_char": 600 })
            ),
            "src/main.rs@301-600"
        );
        assert_eq!(
            read_target("src/main.rs", &json!({ "start_char": 301 })),
            "src/main.rs@301-"
        );
        assert_eq!(
            read_target("src/main.rs", &json!({ "end_char": 600 })),
            "src/main.rs@-600"
        );
        assert_eq!(
            read_target(
                "src/main.rs",
                &json!({ "start_char": 301, "end_char": 301 })
            ),
            "src/main.rs@301"
        );
        assert_eq!(
            read_target(
                "src/main.rs",
                &json!({
                    "start_line": 10,
                    "end_line": 10,
                    "start_char": 301,
                    "end_char": 600
                })
            ),
            "src/main.rs:10@301-600"
        );
        assert_eq!(
            read_target(
                "mem://project/docs/archive/notes/today.md",
                &json!({ "start_line": 2, "end_line": 4, "start_char": 5 })
            ),
            "mem://project/docs/…/today.md:2-4@5-"
        );
    }

    #[test]
    fn read_target_ignores_invalid_bounds_and_escapes_paths() {
        use serde_json::json;
        assert_eq!(
            read_target("", &json!({ "start_line": 3, "end_char": 9 })),
            ""
        );
        assert_eq!(
            read_target(
                "dir/line\nbreak.rs",
                &json!({
                    "start_line": 0,
                    "end_line": -3,
                    "start_char": "5",
                    "end_char": 1.5
                })
            ),
            compact_path("dir/line\nbreak.rs")
        );
        assert_eq!(
            read_target("src/main.rs", &json!(["not", "an", "object"])),
            "src/main.rs"
        );
    }

    #[test]
    fn read_extra_clipping_requires_trusted_true_flag() {
        use serde_json::{json, Map, Value};
        let mut extra = Map::new();
        assert!(!read_extra_clipped(None));
        assert!(!read_extra_clipped(Some(&extra)));
        extra.insert(READ_FILE_CLIPPED_EXTRA.to_string(), Value::Bool(false));
        assert!(!read_extra_clipped(Some(&extra)));
        extra.insert(READ_FILE_CLIPPED_EXTRA.to_string(), Value::Bool(true));
        assert!(read_extra_clipped(Some(&extra)));
        let mut other = Map::new();
        other.insert("unrelated".to_string(), json!(true));
        assert!(!read_extra_clipped(Some(&other)));
    }

    #[test]
    fn compact_path_honors_windows_drive_precedence_before_uri_projection() {
        assert_eq!(
            compact_path("C://project/docs/archive/notes/today.md"),
            elided_path(&["notes", "today.md"])
        );
        assert_eq!(
            compact_path("c://one/two/three/four"),
            elided_path(&["three", "four"])
        );
    }

    #[test]
    fn compact_path_escapes_controls_in_uri_titles() {
        assert_eq!(
            compact_path("mem://pro\nject/docs/archive/end\u{1b}[2J.txt"),
            "mem://pro\\nject/docs/…/end\\u{1b}[2J.txt"
        );
        assert_eq!(
            compact_path("mem://a/line\nbreak.txt"),
            "mem://a/line\\nbreak.txt"
        );
        let rendered = compact_path("mem://pro\u{2028}ject/docs/end\t.txt");
        assert!(!rendered.chars().any(char::is_control));
        assert!(!rendered.contains('\u{2028}'));
        assert_eq!(rendered, "mem://pro\\u{2028}ject/docs/end\\t.txt");
    }

    #[cfg(windows)]
    #[test]
    fn compact_path_uses_windows_native_separators_and_drive_roots() {
        assert_eq!(
            compact_path(r"C:\Users\me\project\src\main.rs"),
            r"…\src\main.rs"
        );
        assert_eq!(compact_path(r"C:\Users\me\src\main.rs"), r"…\src\main.rs");
        assert_eq!(compact_path(r"C:\src\main.rs"), r"C:\src\main.rs");
        assert_eq!(compact_path(r"C:\main.rs"), r"C:\main.rs");
        assert_eq!(compact_path(r"C:/Users/me/src/main.rs"), r"…\src\main.rs");
        assert_eq!(compact_path(r"C://Users/me/src/main.rs"), r"…\src\main.rs");
        assert_eq!(compact_path(r"C://src/main.rs"), r"C:\src\main.rs");
        assert_eq!(compact_path(r"src/main.rs"), r"src\main.rs");
        assert_eq!(compact_path(r"src\main.rs"), r"src\main.rs");
    }

    #[test]
    fn diff_fence_wraps_marked_body_without_caption_or_blank_row() {
        let max = rcode_protocol::TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS;
        assert_eq!(bounded_diff_fence(" a\n-b\n+c\n", max), "```diff\n a\n-b\n+c\n```");
        assert_eq!(
            bounded_diff_fence("--- a\n+++ b\n```\n+x\n", max),
            "````diff\n--- a\n+++ b\n```\n+x\n````"
        );
    }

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
            additions_only_diff_markdown("a\n\n```b\n", rcode_protocol::TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS).as_deref(),
            Some("````diff\n+a\n+\n+```b\n````")
        );
    }

    #[test]
    fn diff_handles_trailing_newlines_and_empty_content() {
        assert_eq!(additions_only_diff_markdown("", rcode_protocol::TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS), None);
        assert_eq!(
            additions_only_diff_markdown("\n", rcode_protocol::TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS).as_deref(),
            Some("```diff\n+\n```")
        );
        assert_eq!(
            additions_only_diff_markdown("a\nb\n", rcode_protocol::TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS).as_deref(),
            Some("```diff\n+a\n+b\n```")
        );
        assert_eq!(
            additions_only_diff_markdown("a\n\n", rcode_protocol::TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS).as_deref(),
            Some("```diff\n+a\n+\n```")
        );
        assert_eq!(
            additions_only_diff_markdown("plain", rcode_protocol::TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS).as_deref(),
            Some("```diff\n+plain\n```")
        );
    }

    #[test]
    fn oversized_unicode_diffs_keep_marker_and_closing_fence_within_cap() {
        let budget = rcode_protocol::TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS;
        let suffix = "\n\n[truncated]";
        let overhead = "```diff\n".chars().count()
            + "\n```".chars().count()
            + "+".chars().count()
            + suffix.chars().count();
        let stored = "😀".repeat(budget - overhead);
        let body = format!("+{stored}");
        let fitted = bounded_diff_fence(&body, budget - suffix.chars().count());
        assert_eq!(fitted, format!("```diff\n+{stored}\n```"));
        assert_eq!(format!("{fitted}{suffix}").chars().count(), budget);

        let clipped = bounded_diff_fence(&body, fitted.chars().count() - 1);
        assert!(clipped.chars().count() <= fitted.chars().count() - 1);
        assert!(clipped.contains("[truncated]"));
        assert_eq!(clipped.lines().next(), fitted.lines().next());
        assert_eq!(clipped.lines().last(), fitted.lines().last());

        let write = additions_only_diff_markdown(&"😀".repeat(70_000), 65_535).expect("write diff");
        assert!(write.chars().count() <= 65_535);
        let first = write.lines().next().expect("opening fence");
        let fence_len = first.bytes().take_while(|b| *b == b'`').count();
        assert!(fence_len >= 3 && first[fence_len..].starts_with("diff"));
        assert!(write.contains("[truncated]"));
        assert_eq!(write.lines().last(), Some("`".repeat(fence_len).as_str()));
    }
}
