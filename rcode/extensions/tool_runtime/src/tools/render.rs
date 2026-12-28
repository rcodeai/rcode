//! Shared display-only helpers for built-in tool presentation and result projections.
//!
//! Spec: TOOL-API-04, PROTO-API-13

use std::path::{Component, Path, MAIN_SEPARATOR};

const DIFF_LANGUAGE: &str = "diff";

/// Projects one parsed path field into a compact display title.
///
/// Syntactic URI targets (`prefix://suffix` under Protocol URI-candidate and scheme syntax,
/// honoring Windows drive precedence and including reserved or unregistered prefixes) retain the
/// original prefix and the first and last slash-separated suffix segments, with `…` replacing
/// omitted middle segments; URIs with at most two suffix segments are unchanged.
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
    let Some(_) = segments.next() else {
        return escape_controls(path);
    };
    let Some(mut last) = segments.next() else {
        return escape_controls(path);
    };
    for segment in segments {
        last = segment;
    }
    let mut output = String::with_capacity(prefix.len() + first.len() + last.len() + 8);
    output.push_str(prefix);
    output.push_str("://");
    output.push_str(&escape_controls(first));
    output.push_str("/…/");
    output.push_str(&escape_controls(last));
    output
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

/// Wraps an already-marked diff body in the shared literal-safe `diff` fence. The fence is
/// longer than any backtick run in the body, so diff content can never close or inject it; the
/// result has no leading caption or blank row.
///
/// Spec: TOOL-API-04, PROTO-API-13
pub(crate) fn diff_fence(body: &str) -> String {
    fenced_block(DIFF_LANGUAGE, body)
}

/// Formats requested file content as an additions-only fenced diff. Every content line is
/// prefixed with `+`; blank lines become a bare `+`, and a trailing newline does not add an
/// extra empty added line. Empty content has no fenced display.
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
    Some(diff_fence(&body))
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
        additions_only_diff_markdown, compact_path, diff_fence, fenced_literal_markdown,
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
            "mem://project/…/today.md"
        );
        assert_eq!(
            compact_path("mem://project/today.md"),
            "mem://project/today.md"
        );
        assert_eq!(compact_path("mem://today.md"), "mem://today.md");
        assert_eq!(compact_path("mem://"), "mem://");
        assert_eq!(
            compact_path("HTTPS://example.com/a/b/c"),
            "HTTPS://example.com/…/c"
        );
        assert_eq!(
            compact_path("file:///home/user/docs/notes.txt"),
            "file:///…/notes.txt"
        );
        assert_eq!(
            compact_path("x-custom+1.0://a/b/c/d"),
            "x-custom+1.0://a/…/d"
        );
        assert_eq!(compact_path("mem://project/docs/"), "mem://project/…/");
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
            "mem://pro\\nject/…/end\\u{1b}[2J.txt"
        );
        assert_eq!(
            compact_path("mem://a/line\nbreak.txt"),
            "mem://a/line\\nbreak.txt"
        );
        let rendered = compact_path("mem://pro\u{2028}ject/docs/end\t.txt");
        assert!(!rendered.chars().any(char::is_control));
        assert!(!rendered.contains('\u{2028}'));
        assert_eq!(rendered, "mem://pro\\u{2028}ject/…/end\\t.txt");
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
        assert_eq!(diff_fence(" a\n-b\n+c\n"), "```diff\n a\n-b\n+c\n```");
        assert_eq!(
            diff_fence("--- a\n+++ b\n```\n+x\n"),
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
