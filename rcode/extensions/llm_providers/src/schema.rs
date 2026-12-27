//! Lossless `ToolDefinition` → JSON Schema translation and shared tool-call/termination mapping.
//!
//! Spec: LLM-API-03, PROTO-API-04

use crate::external;
use rcode_core::CoreResult;
#[cfg(any(feature = "anthropic", feature = "openai-compat"))]
use rcode_protocol::FinishReason;
use rcode_protocol::{ToolCallRequest, ToolDefinition};
use serde_json::{Map, Value};

/// Builds a provider JSON Schema object for one tool definition, including the Protocol-projected
/// reserved top-level `description` and optional `bgtask` arguments (`LLM-API-03`, `PROTO-API-04`).
pub(crate) fn tool_json_schema(tool: &ToolDefinition) -> Value {
    rcode_protocol::tool_json_schema(tool)
}

/// Validates completed tool-call IDs for one response (`LLM-API-03`).
///
/// Streaming fragments may omit the ID, but every fully assembled call must carry a
/// non-empty ID and no two calls in the same response may share one.
pub(crate) fn validate_tool_call_ids(
    provider_id: &str,
    tool_calls: &[ToolCallRequest],
) -> CoreResult<()> {
    for (index, call) in tool_calls.iter().enumerate() {
        if call.id.is_empty() {
            return Err(external(format!(
                "{provider_id} returned a completed tool call without a non-empty id"
            )));
        }
        if let Some(prior) = tool_calls[..index]
            .iter()
            .position(|previous| previous.id.as_str() == call.id.as_str())
        {
            return Err(external(format!(
                "{provider_id} returned duplicate tool call id '{}' for calls #{prior} and #{index}",
                call.id
            )));
        }
    }
    Ok(())
}

/// Parses tool-call argument JSON into the protocol's structured object form.
///
/// Empty/whitespace argument text (common for zero-argument tools) maps to an empty object.
/// Explicit JSON `null` and every other non-object JSON value return `CoreError::External`
/// (`LLM-API-03`).
#[cfg(any(feature = "openai", feature = "openai-compat"))]
pub(crate) fn parse_arguments_json(
    provider_id: &str,
    tool_name: &str,
    raw: &str,
) -> CoreResult<Map<String, Value>> {
    if raw.trim().is_empty() {
        return Ok(Map::new());
    }
    let value: Value = serde_json::from_str(raw).map_err(|error| {
        external(format!(
            "{provider_id} returned invalid JSON arguments for tool '{tool_name}': {error}"
        ))
    })?;
    arguments_from_value(provider_id, tool_name, value)
}

/// Converts an already-parsed, explicitly supplied provider argument value into a structured
/// object. Missing values are handled by callers as an empty object; explicit `null` is a
/// non-object JSON value and is rejected (`LLM-API-03`).
#[cfg(any(feature = "openai", feature = "openai-compat"))]
pub(crate) fn arguments_from_value(
    provider_id: &str,
    tool_name: &str,
    value: Value,
) -> CoreResult<Map<String, Value>> {
    match value {
        Value::Object(arguments) => Ok(arguments),
        other => Err(external(format!(
            "{provider_id} returned non-object JSON arguments for tool '{tool_name}': got {}",
            json_kind(&other)
        ))),
    }
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
pub(crate) fn json_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a numeric value",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

#[cfg(any(feature = "anthropic", feature = "openai-compat"))]
/// Maps OpenAI/Anthropic wire termination reasons onto the protocol `FinishReason`.
pub(crate) fn map_finish_reason(reason: Option<&str>, has_tool_calls: bool) -> FinishReason {
    match reason {
        Some("stop" | "end_turn" | "stop_sequence" | "pause_turn") => FinishReason::Stop,
        Some("length" | "max_tokens") => FinishReason::MaxTokens,
        Some("tool_calls" | "function_call" | "tool_use") => FinishReason::ToolCalls,
        Some("content_filter" | "refusal") => FinishReason::Error,
        _ if has_tool_calls => FinishReason::ToolCalls,
        _ => FinishReason::Stop,
    }
}
