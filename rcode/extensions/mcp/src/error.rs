//! Value-free fixed error surface for MCP (`MCP-API-01`, `MCP-ERR-01`, `MCP-INV-07`).

use rcode_core::CoreError;

/// Fixed 2-line error message with zero interpolation of URLs, paths, env,
/// headers, Vault names, bodies, or secrets.
pub const FIXED_ERROR_MESSAGE: &str =
    "MCP operation is unavailable or rejected.\nCheck server configuration and enablement, then try again.";

/// Fixed 2-line failure message for unsupported MRTR `InputRequiredResult` replies (`MCP-API-02`).
pub const INPUT_REQUIRED_MESSAGE: &str =
    "MCP input-required results are unsupported.\nNo inputResponses continuation or replay was sent.";

/// Fixed value-free advisory text embedded in `MCP-ERR-01` outcome-unknown results (`MCP-INV-06`).
pub const OUTCOME_UNKNOWN_MESSAGE: &str =
    "MCP tool call outcome is unknown after transport handoff; check side effects before any manual retry.";

/// Fixed value-free `CoreError::External` (`mcp`, 2-line message) (`MCP-INV-07`).
pub fn fixed_error() -> CoreError {
    CoreError::External {
        extension: "mcp".to_string(),
        message: FIXED_ERROR_MESSAGE.to_string(),
    }
}

/// Constructs `CoreError::External` from one of this module's fixed 2-line static messages only.
pub fn fixed_message_error(message: &'static str) -> CoreError {
    debug_assert_eq!(message.lines().count(), 2);
    CoreError::External {
        extension: "mcp".to_string(),
        message: message.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_errors_are_two_lines_and_value_free() {
        for core in [
            fixed_error(),
            fixed_message_error(INPUT_REQUIRED_MESSAGE),
        ] {
            match core {
                CoreError::External { extension, message } => {
                    assert_eq!(extension, "mcp");
                    assert_eq!(message.lines().count(), 2);
                    for forbidden in ["://", "/", "\\", "=", "Bearer", "vault", "http"] {
                        assert!(!message.contains(forbidden), "unexpected {forbidden} in message");
                    }
                }
                other => panic!("expected External error, got {other:?}"),
            }
        }
    }
}
