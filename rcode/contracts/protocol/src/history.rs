//! Pure validation and projection helpers for persisted tool-call history.
//!
//! Spec: PROTO-API-05

use crate::{
    DialogMessage, Role, ToolCallRequest, TOOL_RESULT_IS_ERROR_KEY, TOOL_RESULT_OUTCOME_KEY,
    TOOL_RESULT_OUTCOME_UNKNOWN,
};
use serde_json::Value;
use std::collections::HashSet;

/// Returns the first message in the active suffix of unsettled assistant tool batches.
///
/// A user message or an assistant message without tool calls settles preceding history.
/// This helper does not validate tool-call/result pairing; callers must validate history
/// separately with `validate_tool_history`.
pub fn active_tool_history_start(messages: &[DialogMessage]) -> usize {
    messages
        .iter()
        .rposition(|message| {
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
