//! Pure validation and projection helpers for persisted tool-call history.
//!
//! Spec: PROTO-API-05

use crate::{
    DialogMessage, Role, ToolCallRequest, TOOL_RESULT_IS_ERROR_KEY, TOOL_RESULT_OUTCOME_KEY,
    TOOL_RESULT_OUTCOME_UNKNOWN,
};
use serde_json::Value;
use std::collections::HashSet;

/// Reserved `DialogMessage.extra` key carrying canonical turn-injection provenance.
///
/// Spec: PROTO-API-05
pub(crate) const TURN_INJECTION_KEY: &str = "turn_injection";
/// Internal provider-facing key set only by runtime projection for non-positional providers.
///
/// Spec: PROTO-API-05
pub(crate) const TURN_INJECTION_PROJECTED_KEY: &str = "turn_injection_projected";
const TURN_INJECTION_PROJECTED_SYSTEM: &str = "system";

/// Recovers the canonical system-injection content from a valid runtime-projected user notice.
///
/// The runtime projects marked canonical system injections to labelled user notices for
/// non-positional providers at the same positions. Shared native-prefix and active-suffix helpers
/// canonicalize only that exact valid shape; unrelated roles and legacy messages are unchanged.
/// No allocation is performed.
///
/// Spec: PROTO-API-05
pub(crate) fn projected_system_injection_content(
    message: &DialogMessage,
) -> Option<&str> {
    if message.role != Role::User
        || !message.tool_calls.is_empty()
        || message.tool_call_id.is_some()
        || message
            .extra
            .get(TURN_INJECTION_PROJECTED_KEY)
            .and_then(Value::as_str)
            != Some(TURN_INJECTION_PROJECTED_SYSTEM)
    {
        return None;
    }
    let marker = match message.extra.get(TURN_INJECTION_KEY) {
        Some(Value::Object(marker)) if marker.len() == 2 => marker,
        _ => return None,
    };
    let id = marker.get("id")?.as_str()?;
    let source_id = marker.get("source_id")?.as_str()?;
    let content = message.content.strip_prefix("[Turn injection ")?;
    let content = content.strip_prefix(id)?;
    let content = content.strip_prefix(" from ")?;
    let content = content.strip_prefix(source_id)?;
    content.strip_prefix("]\n")
}

/// Returns the first message in the active suffix of unsettled assistant tool batches.
///
/// A user message or an assistant message without tool calls settles preceding history.
/// Valid runtime-projected system injection notices keep their canonical system role and never
/// settle the active suffix. This helper does not validate tool-call/result pairing; callers must
/// validate history separately with `validate_tool_history`.
pub fn active_tool_history_start(messages: &[DialogMessage]) -> usize {
    messages
        .iter()
        .rposition(|message| {
            if projected_system_injection_content(message).is_some()
                || crate::domain::is_volatile_tail_message(message)
            {
                return false;
            }
            message.role == Role::User
                || (message.role == Role::Assistant && message.tool_calls.is_empty())
        })
        .map_or(0, |index| index + 1)
}

/// Validates the structure of persisted assistant tool-call batches and their results.
pub fn validate_tool_history(messages: &[DialogMessage]) -> Result<(), String> {
    let mut index = 0usize;
    while index < messages.len() {
        let message = &messages[index];
        if crate::domain::is_volatile_tail_message(message) {
            return Err("volatile tail entries are not part of canonical history".to_string());
        }
        if message.role != Role::Tool
            && (message.extra.contains_key(TOOL_RESULT_IS_ERROR_KEY)
                || message.extra.contains_key(TOOL_RESULT_OUTCOME_KEY))
        {
            return Err("tool-result markers are reserved for tool history messages".to_string());
        }
        if message.role == Role::Tool {
            return Err(format!("unmatched tool result at history message {index}"));
        }
        if message.tool_calls.is_empty() {
            index += 1;
            continue;
        }
        if message.role != Role::Assistant {
            return Err(format!("non-assistant history message {index} contains tool calls"));
        }
        validate_tool_calls(&message.tool_calls)?;

        for (call_index, call) in message.tool_calls.iter().enumerate() {
            let result_index = index + call_index + 1;
            let Some(result) = messages.get(result_index) else {
                return Err(format!(
                    "tool-call batch from history message {index} is missing ordered results"
                ));
            };
            if result.role != Role::Tool {
                return Err(format!(
                    "tool-call batch from history message {index} is missing an ordered tool result"
                ));
            }
            if result
                .extra
                .get(TOOL_RESULT_IS_ERROR_KEY)
                .is_some_and(|value| !value.is_boolean())
            {
                return Err(format!(
                    "tool result at history message {result_index} has a malformed '{TOOL_RESULT_IS_ERROR_KEY}' marker"
                ));
            }
            if !result.tool_calls.is_empty() {
                return Err(format!(
                    "tool result at history message {result_index} contains tool calls"
                ));
            }
            if result.tool_call_id.as_deref() != Some(call.id.as_str()) {
                return Err(format!(
                    "tool result at history message {result_index} does not match its assistant call"
                ));
            }
            if let Some(outcome) = result.extra.get(TOOL_RESULT_OUTCOME_KEY) {
                if outcome.as_str() != Some(TOOL_RESULT_OUTCOME_UNKNOWN)
                    || result
                        .extra
                        .get(TOOL_RESULT_IS_ERROR_KEY)
                        .and_then(Value::as_bool)
                        != Some(true)
                {
                    return Err(format!(
                        "tool result at history message {result_index} has a malformed '{TOOL_RESULT_OUTCOME_KEY}' marker"
                    ));
                }
            }
        }
        index += message.tool_calls.len() + 1;
    }
    Ok(())
}

/// Returns the validated history prefix retained for a child conversation.
pub fn child_history_prefix<'a>(
    messages: &'a [DialogMessage],
    active_call_ids: Option<&[String]>,
) -> Result<&'a [DialogMessage], String> {
    let Some(active_call_ids) = active_call_ids else {
        validate_tool_history(messages)?;
        return Ok(messages);
    };

    if active_call_ids.is_empty() {
        return Err("active tool-call ID list must not be empty".to_string());
    }
    let Some(active_message) = messages.last() else {
        return Err("active tool-call batch has no trailing assistant message".to_string());
    };
    if active_message.role != Role::Assistant || active_message.tool_calls.is_empty() {
        return Err("active tool-call batch must be the trailing assistant message".to_string());
    }
    if active_message.extra.contains_key(TOOL_RESULT_IS_ERROR_KEY)
        || active_message.extra.contains_key(TOOL_RESULT_OUTCOME_KEY)
    {
        return Err("tool-result markers are not valid on the active assistant message".to_string());
    }

    validate_tool_calls(&active_message.tool_calls)?;
    let mut ids = HashSet::with_capacity(active_call_ids.len());
    for id in active_call_ids {
        if id.is_empty() {
            return Err("active tool-call ID list contains an empty ID".to_string());
        }
        if !ids.insert(id.as_str()) {
            return Err("active tool-call ID list contains duplicate IDs".to_string());
        }
    }
    if active_message.tool_calls.len() != active_call_ids.len()
        || active_message
            .tool_calls
            .iter()
            .zip(active_call_ids)
            .any(|(call, id)| call.id != *id)
    {
        return Err("active tool-call IDs do not match the trailing assistant batch".to_string());
    }

    let prefix = &messages[..messages.len() - 1];
    validate_tool_history(prefix)?;
    Ok(prefix)
}

fn validate_tool_calls(calls: &[ToolCallRequest]) -> Result<(), String> {
    let mut ids = HashSet::with_capacity(calls.len());
    for call in calls {
        if call.id.is_empty() || call.name.is_empty() {
            return Err("tool-call batch contains an empty call ID or name".to_string());
        }
        if !ids.insert(call.id.as_str()) {
            return Err("tool-call batch contains duplicate call IDs".to_string());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn marked_system_injection(content: &str, timestamp_ms: u64) -> DialogMessage {
        let mut message = DialogMessage::system(content, timestamp_ms);
        message.extra.insert(
            TURN_INJECTION_KEY.to_string(),
            json!({"id": "injection-1", "source_id": "cli"}),
        );
        message
    }

    fn projected_system_injection(content: &str, timestamp_ms: u64) -> DialogMessage {
        let mut message = DialogMessage::user(
            format!("[Turn injection injection-1 from cli]\n{content}"),
            timestamp_ms,
        );
        message.extra.insert(
            TURN_INJECTION_KEY.to_string(),
            json!({"id": "injection-1", "source_id": "cli"}),
        );
        message
            .extra
            .insert(TURN_INJECTION_PROJECTED_KEY.to_string(), json!("system"));
        message
    }

    #[test]
    fn injection_active_suffix_matches_canonical_for_projected_system_notices() {
        let tool_call = ToolCallRequest {
            id: "call_active".to_string(),
            name: "shell".to_string(),
            arguments: serde_json::Map::new(),
        };
        let tool_result = DialogMessage::tool_result(
            &crate::ToolCallResult {
                call_id: "call_active".to_string(),
                name: "shell".to_string(),
                output: "output".to_string(),
                is_error: false,
                truncated: false,
                images: Vec::new(),
            },
            3,
        );
        let canonical = vec![
            DialogMessage::user("input", 1),
            DialogMessage::assistant("", vec![tool_call], 2),
            tool_result,
            marked_system_injection("late system injection", 4),
        ];
        let projected = vec![
            canonical[0].clone(),
            canonical[1].clone(),
            canonical[2].clone(),
            projected_system_injection("late system injection", 4),
        ];
        assert_eq!(
            projected_system_injection_content(&canonical[3]),
            None,
            "canonical system injections keep their system role"
        );
        assert_eq!(
            projected_system_injection_content(&projected[3]),
            Some("late system injection")
        );
        assert_eq!(
            active_tool_history_start(&projected),
            active_tool_history_start(&canonical),
            "projected system notices do not close the active suffix"
        );
        assert_eq!(active_tool_history_start(&projected), 1);

        let canonical_user_injection = {
            let mut message = DialogMessage::user("real user input", 5);
            message
                .extra
                .insert(TURN_INJECTION_KEY.to_string(), json!({"id": "injection-2", "source_id": "rpc"}));
            message
        };
        let mut with_user_injection = projected.clone();
        with_user_injection.push(canonical_user_injection);
        assert_eq!(active_tool_history_start(&with_user_injection), 5);
    }

    #[test]
    fn injection_active_suffix_ignores_malformed_projected_markers() {
        let mut malformed = DialogMessage::user(
            "[Turn injection injection-1 from cli]\nlate system injection",
            2,
        );
        malformed
            .extra
            .insert(TURN_INJECTION_KEY.to_string(), json!({"id": "injection-1"}));
        malformed
            .extra
            .insert(TURN_INJECTION_PROJECTED_KEY.to_string(), json!("system"));
        let messages = vec![
            DialogMessage::user("input", 1),
            DialogMessage::assistant("", vec![ToolCallRequest { id: "call".to_string(), name: "shell".to_string(), arguments: serde_json::Map::new() }], 2),
            DialogMessage::tool_result(&crate::ToolCallResult { call_id: "call".to_string(), name: "shell".to_string(), output: "out".to_string(), is_error: false, truncated: false, images: Vec::new() }, 3),
            malformed,
        ];
        assert_eq!(projected_system_injection_content(&messages[3]), None);
        assert_eq!(active_tool_history_start(&messages), 4);
    }
}
