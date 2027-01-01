//! Private, terminal-safe approval presentation shared by the plain and TUI surfaces.

use rcode_protocol::{
    ApprovalOperation, ApprovalRequest, FileApprovalPreview, FileOperation, ShellOperationKind,
};
use std::borrow::Cow;
use std::path::Path;

pub(crate) fn quoted(value: &str) -> String {
    let mut result = String::from("\"");
    for ch in value.chars() {
        result.extend(ch.escape_default());
    }
    result.push('"');
    result
}

pub(crate) fn quoted_path(path: &Path) -> String {
    let mut result = String::from("\"");
    for byte in path.as_os_str().as_encoded_bytes() {
        match *byte {
            b'\\' => result.push_str("\\\\"),
            b'"' => result.push_str("\\\""),
            0x20..=0x7e => result.push(*byte as char),
            byte => result.push_str(&format!("\\x{byte:02x}")),
        }
    }
    result.push('"');
    result
}

/// Escapes control characters so terminal sequences stay inert while printable Unicode stays
/// verbatim.
#[cfg_attr(not(feature = "tui"), allow(dead_code))]
pub(crate) fn display_text(value: &str) -> String {
    let mut result = String::with_capacity(value.len());
    for ch in value.chars() {
        if ch.is_control() {
            result.extend(ch.escape_default());
        } else {
            result.push(ch);
        }
    }
    result
}

/// Terminal-safe display form of a path for layouts that do not quote their own values.
#[cfg_attr(not(feature = "tui"), allow(dead_code))]
pub(crate) fn display_path(path: &Path) -> String {
    display_text(&path.to_string_lossy())
}

/// Reversibly escapes preview text: preserves `\n`, escapes other controls as Rust Unicode escapes
/// (for example `\u{1b}`, `\u{9}`, `\u{d}`), and doubles literal backslashes so escapes stay
/// unambiguous. Printable Unicode stays verbatim.
pub(crate) fn display_preview_text(value: &str) -> String {
    let mut result = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\n' => result.push('\n'),
            '\\' => result.push_str("\\\\"),
            ch if ch.is_control() => result.extend(ch.escape_unicode()),
            ch => result.push(ch),
        }
    }
    result
}

/// Descriptive label and raw preview body for one display-only file approval preview.
///
/// `Read` distinguishes the default selection from explicit inclusive bounds, `EditPreimage`
/// identifies the pre-edit read, and `Write`/`Edit` describe submitted content or instructions
/// rather than an applied result. Callers escape the returned body inertly and preserve line
/// breaks.
pub(crate) fn file_preview_text(preview: &FileApprovalPreview) -> (&'static str, Cow<'_, str>) {
    match preview {
        FileApprovalPreview::Read {
            start_line,
            end_line,
            start_char,
            end_char,
            default_read_chars,
            content,
        } => {
            let bounds = [
                ("start_line", *start_line),
                ("end_line", *end_line),
                ("start_char", *start_char),
                ("end_char", *end_char),
            ];
            let present: Vec<String> = bounds
                .into_iter()
                .filter_map(|(name, value)| value.map(|value| format!("{name} {value}")))
                .collect();
            if present.is_empty() {
                let body = if let Some(content) = content {
                    Cow::Borrowed(content.text.as_str())
                } else {
                    match *default_read_chars {
                        8000 => Cow::Borrowed("First 8,000 characters"),
                        0 => Cow::Borrowed(
                            "Default character cap is disabled; full default selection is bounded by the output budget",
                        ),
                        count => Cow::Owned(format!("First {count} characters")),
                    }
                };
                ("Read (default selection)", body)
            } else {
                let body = if let Some(content) = content {
                    Cow::Borrowed(content.text.as_str())
                } else {
                    Cow::Owned(format!("Inclusive bounds: {}", present.join(", ")))
                };
                ("Read (explicit range)", body)
            }
        }
        FileApprovalPreview::EditPreimage => (
            "Edit preimage",
            Cow::Borrowed("Full read of the current file before editing"),
        ),
        FileApprovalPreview::Write { content } => ("Proposed write", Cow::Borrowed(content.as_str())),
        FileApprovalPreview::Edit { mode, changes } => (
            "Proposed edit",
            Cow::Owned(format!("Mode: {mode}\n{changes}")),
        ),
    }
}

/// English label for the action awaiting file approval.
pub(crate) fn file_operation_label(action: FileOperation) -> &'static str {
    match action {
        FileOperation::Read => "Read",
        FileOperation::Write => "Write",
        FileOperation::Edit => "Edit",
    }
}

pub(crate) fn describe(request: &ApprovalRequest) -> String {
    let mut text = match &request.operation {
        ApprovalOperation::Shell {
            kind,
            target,
            args,
            cwd,
            command,
            shell_type,
        } => describe_shell(
            request, *kind, target, args, cwd, command, shell_type,
        ),
        ApprovalOperation::File {
            action,
            workspace_root,
            path,
            resolved_path,
            destination,
            resolved_destination,
        } => describe_file(
            request,
            *action,
            workspace_root,
            path,
            resolved_path,
            destination.as_deref(),
            resolved_destination.as_deref(),
        ),
        ApprovalOperation::VirtualFile { action, path, destination } => {
            let mut text = format!(
                "Virtual file approval\nSession: {}\nAgent: {}\nTurn: {}\nCall: {}\nDescription: {}\nOperation: {}\nVirtual path: {}",
                quoted(&request.session_id.0),
                quoted(&request.agent_id.0),
                quoted(&request.turn_id.0),
                quoted(&request.call_id),
                quoted(&request.description),
                file_operation_label(*action),
                quoted(path),
            );
            if let Some(destination) = destination {
                text.push_str("\nVirtual destination: ");
                text.push_str(&quoted(destination));
            }
            text
        }
        ApprovalOperation::McpTool {
            server_id,
            tool_name,
            reference,
            binding_version,
        } => {
            format!(
                "MCP tool approval\nSession: {}\nAgent: {}\nTurn: {}\nCall: {}\nDescription: {}\nServer: {}\nTool: {}\nReference: {}\nBinding version: {}\nScope: Grants only this single MCP tool call once (no filesystem, shell or server-enable authority).",
                quoted(&request.session_id.0),
                quoted(&request.agent_id.0),
                quoted(&request.turn_id.0),
                quoted(&request.call_id),
                quoted(&request.description),
                quoted(server_id),
                quoted(tool_name),
                quoted(reference),
                binding_version,
            )
        }
    };
    if let Some(preview) = &request.preview {
        let (label, body) = file_preview_text(preview);
        text.push_str("\nPreview: ");
        text.push_str(label);
        text.push('\n');
        text.push_str(&display_preview_text(&body));
    }
    text
}

fn describe_shell(
    request: &ApprovalRequest,
    kind: ShellOperationKind,
    target: &str,
    args: &[String],
    cwd: &Path,
    command: &str,
    shell_type: &str,
) -> String {
    let mut text = format!(
        "Shell approval\nSession: {}\nAgent: {}\nTurn: {}\nCall: {}\nDescription: {}\nCommand: {}\nDialect: {}\nOperation: {:?}\nTarget: {}\nDirectory: {}\nArguments:",
        quoted(&request.session_id.0),
        quoted(&request.agent_id.0),
        quoted(&request.turn_id.0),
        quoted(&request.call_id),
        quoted(&request.description),
        quoted(command),
        quoted(shell_type),
        kind,
        quoted(target),
        quoted_path(cwd),
    );
    if args.is_empty() {
        text.push_str(" (none)");
    } else {
        for arg in args {
            text.push_str("\n  ");
            text.push_str(&quoted(arg));
        }
    }
    text
}

fn describe_file(
    request: &ApprovalRequest,
    action: FileOperation,
    workspace_root: &Path,
    path: &Path,
    resolved_path: &Path,
    destination: Option<&Path>,
    resolved_destination: Option<&Path>,
) -> String {
    let mut text = format!(
        "File approval\nSession: {}\nAgent: {}\nTurn: {}\nCall: {}\nDescription: {}\nOperation: {}\nWorkspace: {}\nPath: {}\nResolved path: {}",
        quoted(&request.session_id.0),
        quoted(&request.agent_id.0),
        quoted(&request.turn_id.0),
        quoted(&request.call_id),
        quoted(&request.description),
        file_operation_label(action),
        quoted_path(workspace_root),
        quoted_path(path),
        quoted_path(resolved_path),
    );
    if let Some(destination) = destination {
        text.push_str("\nDestination: ");
        text.push_str(&quoted_path(destination));
    }
    if let Some(resolved_destination) = resolved_destination {
        text.push_str("\nResolved destination: ");
        text.push_str(&quoted_path(resolved_destination));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{AgentId, SessionId, TurnId};

    #[test]
    fn virtual_approval_is_inert_and_never_describes_disk_paths() {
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
            preview: Some(FileApprovalPreview::Read {
                start_line: None,
                end_line: None,
                start_char: None,
                end_char: None,
                default_read_chars: 8000,
                content: None,
            }),
        };
        let rendered = describe(&request);
        assert!(rendered.contains("Virtual path: \"notes://source\\u{1b}[2J\""));
        assert!(rendered.contains("Virtual destination: \"notes://destination\""));
        assert!(rendered.contains("Preview: Read (default selection)\nFirst 8,000 characters"));
        assert!(!rendered.contains('\u{1b}'));
        assert!(!rendered.contains("Workspace:"));
        assert!(!rendered.contains("Resolved"));
    }

    #[test]
    fn mcp_tool_approval_is_inert_and_has_no_disk_paths_or_broad_grant() {
        let request = ApprovalRequest {
            request_id: "request".into(),
            session_id: SessionId::new("session"),
            agent_id: AgentId::new("agent"),
            turn_id: TurnId::new("turn"),
            call_id: "call".into(),
            description: "call remote tool".into(),
            operation: ApprovalOperation::McpTool {
                server_id: "srv\u{1b}[2J".into(),
                tool_name: "search".into(),
                reference: "mcp://tools/0123456789abcdef0123456789abcdef".into(),
                binding_version: 42,
            },
            preview: None,
        };
        let rendered = describe(&request);
        assert!(rendered.starts_with("MCP tool approval\n"));
        assert!(rendered.contains("Server: \"srv\\u{1b}[2J\""), "{rendered}");
        assert!(rendered.contains("Tool: \"search\""), "{rendered}");
        assert!(
            rendered.contains("Reference: \"mcp://tools/0123456789abcdef0123456789abcdef\""),
            "{rendered}"
        );
        assert!(rendered.contains("Binding version: 42"), "{rendered}");
        assert!(rendered.contains("single MCP tool call once"), "{rendered}");
        assert!(!rendered.contains('\u{1b}'));
        assert!(!rendered.contains("Workspace:"));
        assert!(!rendered.contains("Resolved"));
    }

    fn file_request(preview: Option<FileApprovalPreview>) -> ApprovalRequest {
        ApprovalRequest {
            request_id: "request".into(),
            session_id: SessionId::new("session"),
            agent_id: AgentId::new("agent"),
            turn_id: TurnId::new("turn"),
            call_id: "call".into(),
            description: "change a file".into(),
            operation: ApprovalOperation::File {
                action: FileOperation::Edit,
                workspace_root: "/workspace".into(),
                path: "notes.txt".into(),
                resolved_path: "/workspace/notes.txt".into(),
                destination: None,
                resolved_destination: None,
            },
            preview,
        }
    }

    #[test]
    fn preview_labels_distinguish_read_ranges_preimage_and_submitted_edits() {
        assert_eq!(
            file_preview_text(&FileApprovalPreview::Read {
                start_line: None,
                end_line: None,
                start_char: None,
                end_char: None,
                default_read_chars: 8000,
                content: None,
            }),
            ("Read (default selection)", Cow::Borrowed("First 8,000 characters"))
        );
        let legacy: FileApprovalPreview =
            serde_json::from_str(r#"{"kind":"read"}"#).expect("legacy read preview decodes");
        assert_eq!(
            file_preview_text(&legacy),
            ("Read (default selection)", Cow::Borrowed("First 8,000 characters"))
        );
        for count in [12500, 0] {
            let custom = FileApprovalPreview::Read {
                start_line: None,
                end_line: None,
                start_char: None,
                end_char: None,
                default_read_chars: count,
                content: None,
            };
            let request = file_request(Some(custom));
            let (label, body) =
                file_preview_text(request.preview.as_ref().expect("read preview"));
            assert_eq!(label, "Read (default selection)");
            assert!(!body.contains("8,000"), "{body}");
            assert!(!body.contains("First 0 characters"), "{body}");
            if count == 12500 {
                assert!(body.contains("12500"), "{body}");
            } else {
                assert!(body.contains("disabled"), "{body}");
            }
            let described = describe(&request);
            assert!(described.contains(body.as_ref()), "{described}");
            assert!(!described.contains("8,000"), "{described}");
        }
        let read = FileApprovalPreview::Read {
            start_line: Some(2),
            end_line: Some(5),
            start_char: None,
            end_char: Some(9),
            default_read_chars: 12500,
            content: None,
        };
        let (label, body) = file_preview_text(&read);
        assert_eq!(label, "Read (explicit range)");
        assert_eq!(
            body.as_ref(),
            "Inclusive bounds: start_line 2, end_line 5, end_char 9"
        );
        assert_eq!(
            file_preview_text(&FileApprovalPreview::EditPreimage),
            (
                "Edit preimage",
                Cow::Borrowed("Full read of the current file before editing"),
            )
        );
        assert_eq!(
            file_preview_text(&FileApprovalPreview::Write {
                content: "new\ncontent".into(),
            }),
            ("Proposed write", Cow::Borrowed("new\ncontent"))
        );
        let edit = FileApprovalPreview::Edit {
            mode: "replace".into(),
            changes: "--- a\n+++ b".into(),
        };
        let (label, body) = file_preview_text(&edit);
        assert_eq!(label, "Proposed edit");
        assert_eq!(body.as_ref(), "Mode: replace\n--- a\n+++ b");
    }

    #[test]
    fn read_content_replaces_body_keeps_label_and_escapes_controls() {
        use rcode_protocol::{ApprovalPreviewContent, TextFormat};
        for (format, raw) in [
            (TextFormat::Plain, "**literal** # hash\nctrl\u{1b}\tend"),
            (TextFormat::Markdown, "**bold** body\nline2"),
        ] {
            let text = raw.to_string();
            let preview = FileApprovalPreview::Read {
                start_line: None,
                end_line: None,
                start_char: None,
                end_char: None,
                default_read_chars: 12500,
                content: Some(ApprovalPreviewContent {
                    format,
                    text: text.clone(),
                }),
            };
            let (label, body) = file_preview_text(&preview);
            assert_eq!(label, "Read (default selection)");
            assert_eq!(body.as_ref(), text);
            let described = describe(&file_request(Some(preview)));
            assert!(described.contains(&format!(
                "Preview: Read (default selection)\n{}",
                display_preview_text(&text)
            )));
            assert!(!described.contains("8,000"));
            assert!(!described.contains('\u{1b}'));
            assert!(!described.contains('\t'));

            let explicit = FileApprovalPreview::Read {
                start_line: Some(3),
                end_line: Some(6),
                start_char: None,
                end_char: None,
                default_read_chars: 0,
                content: Some(ApprovalPreviewContent { format, text: text.clone() }),
            };
            let (label, body) = file_preview_text(&explicit);
            assert_eq!(label, "Read (explicit range)");
            assert_eq!(body.as_ref(), text);
        }
        let absent = FileApprovalPreview::Read {
            start_line: None,
            end_line: None,
            start_char: None,
            end_char: None,
            default_read_chars: 8000,
            content: None,
        };
        let value = serde_json::to_value(&absent).expect("serialize read preview");
        assert!(value.get("content").is_none());
    }

    #[test]
    fn describe_prints_complete_preview_escaping_controls_but_keeping_lines() {
        let request = file_request(Some(FileApprovalPreview::Write {
            content: "line one\n\tline\\u{1b}[31mtwo\r\nend\r".into(),
        }));
        let rendered = describe(&request);
        let expected =
            "Preview: Proposed write\nline one\n\\u{9}line\\\\u{1b}[31mtwo\\u{d}\nend\\u{d}";
        assert!(rendered.contains(expected));
        assert!(!rendered.contains('\u{1b}'));
        assert!(!rendered.contains('\t'));
        assert!(!rendered.contains('\r'));
        assert!(rendered.contains("Operation: Edit"));
        assert!(rendered.contains("Path: \"notes.txt\""));

        let explicit = file_request(Some(FileApprovalPreview::Edit {
            mode: "patch".into(),
            changes: "@@ -1 +1 @@\n-old\n+new".into(),
        }));
        let rendered = describe(&explicit);
        assert!(rendered.contains("Preview: Proposed edit\nMode: patch\n@@ -1 +1 @@\n-old\n+new"));
        assert!(!rendered.contains("Applied"));
    }
}
