//! Trusted runtime volatile-tail projection helpers for provider adapters.
//!
//! Runtime attaches non-canonical volatile tail messages strictly after the canonical prefix and
//! after request hooks and canonical projection, tagging each entry with
//! `extra[VOLATILE_TAIL_KEY] = true`. Adapters include that trailing tail in one outgoing wire
//! request while excluding it from canonical native-continuation prefix fingerprints and never
//! serializing its marker.
//!
//! Spec: PROTO-API-01, PROTO-API-05, LLM-API-03, SPM-INV-02

use crate::external;
use rcode_core::CoreResult;
use rcode_protocol::{DialogMessage, Role, PROVIDER_CONTINUATION_KEY, VOLATILE_TAIL_KEY};
use serde_json::Value;

/// Whether `message` carries the trusted runtime volatile-tail marker.
pub(crate) fn is_volatile_tail(message: &DialogMessage) -> bool {
    message.extra.get(VOLATILE_TAIL_KEY).and_then(Value::as_bool) == Some(true)
}

/// Returns the canonical prefix length, excluding the trailing trusted volatile tail.
///
/// The marker is trusted only as a contiguous trailing suffix attached after the canonical
/// prefix. A marked entry before later canonical history, a non-notice role, tool-call fields, or
/// reserved native continuation metadata on a tail entry fails closed before dispatch.
pub(crate) fn canonical_prefix_len(
    provider_id: &str,
    messages: &[DialogMessage],
) -> CoreResult<usize> {
    let Some(first_tail) = messages.iter().position(is_volatile_tail) else {
        return Ok(messages.len());
    };
    for message in &messages[first_tail..] {
        if !is_volatile_tail(message) {
            return Err(external(format!(
                "{provider_id} received a volatile tail entry before later canonical history"
            )));
        }
        if message.extra.contains_key(PROVIDER_CONTINUATION_KEY) {
            return Err(external(format!(
                "{provider_id} received provider-native continuation on a volatile tail entry"
            )));
        }
        if !matches!(message.role, Role::System | Role::User) {
            return Err(external(format!(
                "{provider_id} received a volatile tail entry that is not a user or system notice"
            )));
        }
        if !message.tool_calls.is_empty() || message.tool_call_id.is_some() {
            return Err(external(format!(
                "{provider_id} received tool-call fields on a volatile tail entry"
            )));
        }
    }
    Ok(first_tail)
}

/// Builds the labelled user notice used when a non-positional provider projects a volatile
/// `Role::System` tail entry at its tail position instead of hoisting it into the system prompt.
pub(crate) fn labelled_system_notice(content: &str) -> String {
    format!("[Volatile runtime notice]\n{content}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::ToolCallRequest;
    use serde_json::json;

    fn tail(role: Role, content: &str) -> DialogMessage {
        let mut message = match role {
            Role::System => DialogMessage::system(content, 2),
            Role::User => DialogMessage::user(content, 2),
            Role::Assistant => DialogMessage::assistant(content, Vec::new(), 2),
            Role::Tool => DialogMessage::tool_result(
                &rcode_protocol::ToolCallResult {
                    call_id: "call".to_string(),
                    name: "tool".to_string(),
                    output: content.to_string(),
                    is_error: false,
                    truncated: false,
                    images: Vec::new(),
                },
                2,
            ),
        };
        message.id = None;
        message.extra.insert(VOLATILE_TAIL_KEY.to_string(), json!(true));
        message
    }

    #[test]
    fn trailing_marker_is_excluded_from_canonical_prefix() {
        let messages = vec![
            DialogMessage::user("canonical", 1),
            tail(Role::System, "notice"),
            tail(Role::User, "reminder"),
        ];
        assert_eq!(canonical_prefix_len("provider", &messages).unwrap(), 1);
        assert_eq!(
            labelled_system_notice("notice"),
            "[Volatile runtime notice]\nnotice"
        );
    }

    #[test]
    fn forged_or_malformed_volatile_tail_fails_closed() {
        let mid_history = vec![
            tail(Role::System, "early"),
            DialogMessage::user("later canonical", 3),
        ];
        assert!(canonical_prefix_len("provider", &mid_history).is_err());

        let mut with_continuation = tail(Role::User, "reminder");
        with_continuation
            .extra
            .insert(PROVIDER_CONTINUATION_KEY.to_string(), json!({}));
        assert!(canonical_prefix_len(
            "provider",
            &[DialogMessage::user("canonical", 1), with_continuation]
        )
        .is_err());

        let mut with_tool_call = tail(Role::User, "reminder");
        with_tool_call.tool_calls.push(ToolCallRequest {
            id: "call".to_string(),
            name: "tool".to_string(),
            arguments: serde_json::Map::new(),
        });
        assert!(canonical_prefix_len(
            "provider",
            &[DialogMessage::user("canonical", 1), with_tool_call]
        )
        .is_err());

        assert!(canonical_prefix_len(
            "provider",
            &[
                DialogMessage::user("canonical", 1),
                tail(Role::Assistant, "assistant"),
            ]
        )
        .is_err());
    }
}
