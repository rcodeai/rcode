//! Private, terminal-safe shell approval presentation.

use rcode_protocol::ShellApprovalRequest;

pub(crate) fn quoted(value: &str) -> String {
    let mut result = String::from("\"");
    for ch in value.chars() {
        result.extend(ch.escape_default());
    }
    result.push('"');
    result
}

pub(crate) fn quoted_path(path: &std::path::Path) -> String {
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

pub(crate) fn describe(request: &ShellApprovalRequest) -> String {
    let mut text = format!(
        "Shell approval\nSession: {}\nAgent: {}\nTurn: {}\nCall: {}\nDescription: {}\nCommand: {}\nDialect: {}\nOperation: {:?}\nTarget: {}\nDirectory: {}\nArguments:",
        quoted(&request.session_id.0),
        quoted(&request.agent_id.0),
        quoted(&request.turn_id.0),
        quoted(&request.call_id),
        quoted(&request.description),
        quoted(&request.command),
        quoted(&request.shell_type),
        request.kind,
        quoted(&request.target),
        quoted_path(&request.cwd),
    );
    if request.args.is_empty() {
        text.push_str(" (none)");
    } else {
        for arg in &request.args {
            text.push_str("\n  ");
            text.push_str(&quoted(arg));
        }
    }
    text
}
