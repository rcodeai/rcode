//! Canonical turn-injection marker helpers for the Anthropic adapter.
//!
//! Anthropic receives runtime-projected labelled user notices for system injections, and its
//! shared protocol helpers (`native_continuation_prefix_bytes`, `active_tool_history_start`)
//! canonicalize those projected notices. This module only formats direct canonical marked system
//! messages as the same labelled notice at their original position instead of hoisting them into
//! the top-level system prompt. The marker itself is never serialized to any provider wire format.
//!
//! Spec: PROTO-API-05, LLM-API-03

use rcode_protocol::{DialogMessage, Role};
use serde_json::Value;

/// Reserved `DialogMessage.extra` key carrying canonical injection provenance.
pub(crate) const TURN_INJECTION_KEY: &str = "turn_injection";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TurnInjectionMarker<'a> {
    pub(crate) id: &'a str,
    pub(crate) source_id: &'a str,
}

/// Parses a well-formed canonical turn-injection marker.
pub(crate) fn marker(message: &DialogMessage) -> Option<TurnInjectionMarker<'_>> {
    let object = match message.extra.get(TURN_INJECTION_KEY) {
        Some(Value::Object(object)) => object,
        _ => return None,
    };
    if object.len() != 2 {
        return None;
    }
    let id = object.get("id")?.as_str()?;
    let source_id = object.get("source_id")?.as_str()?;
    Some(TurnInjectionMarker { id, source_id })
}

/// Shared labelled-notice convention for canonical system injections.
pub(crate) fn labelled_system_notice(id: &str, source_id: &str, content: &str) -> String {
    format!("[Turn injection {id} from {source_id}]\n{content}")
}

/// Returns the labelled notice for a canonical marked system message, preserving its position.
pub(crate) fn canonical_system_notice(message: &DialogMessage) -> Option<String> {
    if message.role != Role::System
        || !message.tool_calls.is_empty()
        || message.tool_call_id.is_some()
    {
        return None;
    }
    let marker = marker(message)?;
    Some(labelled_system_notice(
        marker.id,
        marker.source_id,
        &message.content,
    ))
}
