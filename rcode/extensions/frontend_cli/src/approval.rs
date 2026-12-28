//! Private, terminal-safe approval presentation shared by the plain and TUI surfaces.

use rcode_protocol::{
    ApprovalOperation, ApprovalRequest, FileOperation, ShellOperationKind,
};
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

/// English label for the action awaiting file approval.
pub(crate) fn file_operation_label(action: FileOperation) -> &'static str {
    match action {
        FileOperation::Read => "Read",
        FileOperation::Write => "Write",
        FileOperation::Edit => "Edit",
    }
}

pub(crate) fn describe(request: &ApprovalRequest) -> String {
    match &request.operation {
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
    }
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
        };
        let rendered = describe(&request);
        assert!(rendered.contains("Virtual path: \"notes://source\\u{1b}[2J\""));
        assert!(rendered.contains("Virtual destination: \"notes://destination\""));
        assert!(!rendered.contains('\u{1b}'));
        assert!(!rendered.contains("Workspace:"));
        assert!(!rendered.contains("Resolved"));
    }
}
