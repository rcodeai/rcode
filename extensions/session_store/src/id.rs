//! Strict path-safe identifier validation (`STR-API-03`, `STR-EXC-03`).
//!
//! `SessionId` / `AgentId` values become single filesystem path components in the JSONL
//! layout, so only `[A-Za-z0-9._-]` is accepted and the traversal components `.` / `..` are
//! rejected before any path is derived.

use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{AgentId, SessionId};

/// Validates a session identifier before any path derivation.
pub(crate) fn validate_session_id(session_id: &SessionId) -> CoreResult<()> {
    validate_component("session", &session_id.0)
}

/// Validates an agent identifier before any path derivation.
pub(crate) fn validate_agent_id(agent_id: &AgentId) -> CoreResult<()> {
    validate_component("agent", &agent_id.0)
}

fn validate_component(kind: &str, value: &str) -> CoreResult<()> {
    let safe = !value.is_empty()
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
    if safe {
        Ok(())
    } else {
        Err(CoreError::Config(format!(
            "invalid {kind} id {value:?}: ids must be non-empty path components containing only \
             [A-Za-z0-9._-] (path traversal is rejected)"
        )))
    }
}
