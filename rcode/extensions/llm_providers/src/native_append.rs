//! Shared native tool append ledger validation and wire block encoding (`PROTO-API-05`, `LLM-API-03`).
//!
//! No model allowlist and no closed endpoint URL allowlist: built-in mechanism support comes
//! solely from explicit per-entry `native_tool_append` config opt-in on supported adapter kinds.

#![allow(dead_code)]

use crate::external;
use crate::schema::tool_json_schema;
use crate::volatile_tail::canonical_prefix_len;
use rcode_core::CoreResult;
use rcode_protocol::{
    LlmRequest, NativeContinuationDialect, NativeToolAppend, NativeToolAppendCapability,
    NATIVE_COMPACTION_KEY,
};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::{json, Value};
use std::collections::HashSet;

pub(crate) const ANTHROPIC_PINNED_VERSION: &str = "2026-10-21";
pub(crate) const ANTHROPIC_APPEND_BETA: &str = "inline-tools-2026-09-15";

/// Validates the full append ledger against adapter capability and resolved physical URL.
/// Returns the canonical message prefix length (excluding trailing volatile tail entries).
pub(crate) fn validate_ledger(
    provider_id: &str,
    req: &LlmRequest,
    cap: Option<&NativeToolAppendCapability>,
    expected_dialect: NativeContinuationDialect,
    resolved_endpoint: &str,
) -> CoreResult<usize> {
    let canonical_len = canonical_prefix_len(provider_id, &req.messages)?;
    if req.native_tool_appends.is_empty() {
        return Ok(canonical_len);
    }
    if req.extra.contains_key(NATIVE_COMPACTION_KEY)
        && expected_dialect != NativeContinuationDialect::OpenaiResponses
    {
        return Err(external(format!(
            "{provider_id} cannot combine native tool appends with native compaction"
        )));
    }
    let cap = cap.ok_or_else(|| {
        external(format!(
            "{provider_id} native tool append ledger requires an opted-in adapter capability"
        ))
    })?;
    if cap.dialect != expected_dialect || cap.endpoint != resolved_endpoint {
        return Err(external(format!(
            "{provider_id} native tool append capability does not match the resolved dialect or endpoint"
        )));
    }

    let base_names: HashSet<&str> = req.tools.iter().map(|tool| tool.name.as_str()).collect();
    let mut introduced: HashSet<&str> = HashSet::new();
    let mut previous_boundary = 0usize;
    for (index, entry) in req.native_tool_appends.iter().enumerate() {
        if entry.before_message == 0
            || entry.before_message > canonical_len
            || (index > 0 && entry.before_message <= previous_boundary)
        {
            return Err(external(format!(
                "{provider_id} native tool append boundaries must be strictly ascending in 1..=canonical message count"
            )));
        }
        previous_boundary = entry.before_message;

        if !cap.supports_remove && !entry.remove.is_empty() {
            return Err(external(format!(
                "{provider_id} native tool append mechanism does not support tool removal"
            )));
        }

        let mut entry_add = HashSet::new();
        for tool in &entry.add {
            if tool.name.is_empty() {
                return Err(external(format!(
                    "{provider_id} native tool append definition has an empty name"
                )));
            }
            let name = tool.name.as_str();
            if !entry_add.insert(name) {
                return Err(external(format!(
                    "{provider_id} native tool append entry has duplicate add names"
                )));
            }
            if base_names.contains(name) {
                return Err(external(format!(
                    "{provider_id} native tool append add name collides with base tools"
                )));
            }
            if entry.remove.iter().any(|removed| removed == name) {
                return Err(external(format!(
                    "{provider_id} native tool append entry has overlapping add and remove names"
                )));
            }
            if introduced.contains(name) && !cap.supports_replace {
                return Err(external(format!(
                    "{provider_id} native tool append mechanism does not support replacing an earlier tool"
                )));
            }
        }
        for name in &entry.remove {
            if name.is_empty() {
                return Err(external(format!(
                    "{provider_id} native tool append remove name is empty"
                )));
            }
        }
        for tool in &entry.add {
            introduced.insert(tool.name.as_str());
        }
    }
    Ok(canonical_len)
}

/// Canonicalizes the headers that define an Anthropic lineage scope across advertisement,
/// preflight, complete and stream paths (`LLM-API-03`): opted-in traffic always binds the
/// pinned wire version (including an empty ledger), and only the volatile append-only beta
/// token is normalized out because it merely marks append-bearing requests of that lineage.
/// Every other header value stays bound to the scope.
pub(crate) fn canonicalize_anthropic_scope_headers(headers: &mut HeaderMap, opted_in: bool) {
    if opted_in {
        headers.insert(
            HeaderName::from_static("anthropic-version"),
            HeaderValue::from_static(ANTHROPIC_PINNED_VERSION),
        );
    }
    let Some(existing) = headers
        .get("anthropic-beta")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
    else {
        return;
    };
    let remaining = existing
        .split(',')
        .map(str::trim)
        .filter(|token| !token.is_empty() && *token != ANTHROPIC_APPEND_BETA)
        .collect::<Vec<_>>()
        .join(",");
    if remaining.is_empty() {
        headers.remove("anthropic-beta");
    } else if let Ok(value) = HeaderValue::from_str(&remaining) {
        headers.insert(HeaderName::from_static("anthropic-beta"), value);
    }
}

/// Applies pinned Anthropic version and merged append beta headers (`LLM-API-03`).
pub(crate) fn apply_anthropic_headers(
    headers: &mut HeaderMap,
    opted_in: bool,
    has_ledger: bool,
) -> CoreResult<()> {
    if opted_in {
        headers.insert(
            HeaderName::from_static("anthropic-version"),
            HeaderValue::from_static(ANTHROPIC_PINNED_VERSION),
        );
    }
    if has_ledger {
        let mut tokens: Vec<String> = headers
            .get("anthropic-beta")
            .and_then(|value| value.to_str().ok())
            .map(|existing| {
                existing
                    .split(',')
                    .map(str::trim)
                    .filter(|token| !token.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        if !tokens.iter().any(|token| token == ANTHROPIC_APPEND_BETA) {
            tokens.push(ANTHROPIC_APPEND_BETA.to_string());
        }
        let merged = tokens.join(",");
        let value = HeaderValue::from_str(&merged).map_err(|_| {
            external("anthropic-beta header value is invalid")
        })?;
        headers.insert(HeaderName::from_static("anthropic-beta"), value);
    }
    Ok(())
}

/// Standalone Anthropic `role: "system"` inline tool-change message for one ledger entry.
pub(crate) fn anthropic_ledger_message(entry: &NativeToolAppend) -> Value {
    let mut blocks = Vec::with_capacity(entry.add.len() + entry.remove.len());
    for tool in &entry.add {
        blocks.push(json!({
            "type": "tool_addition",
            "tool": {
                "type": "tool_definition",
                "definition": {
                    "name": tool.name,
                    "description": tool.description,
                    "input_schema": tool_json_schema(tool),
                },
            },
        }));
    }
    for name in &entry.remove {
        blocks.push(json!({
            "type": "tool_removal",
            "tool": {
                "type": "tool_reference",
                "name": name,
            },
        }));
    }
    json!({
        "role": "system",
        "content": blocks,
    })
}

/// OpenAI Responses additive `additional_tools` input item for one ledger entry.
pub(crate) fn openai_additional_tools_item(entry: &NativeToolAppend) -> Value {
    let tools: Vec<Value> = entry
        .add
        .iter()
        .map(|tool| {
            json!({
                "type": "function",
                "name": tool.name,
                "description": tool.description,
                "parameters": tool_json_schema(tool),
                "strict": false,
            })
        })
        .collect();
    json!({
        "type": "additional_tools",
        "role": "developer",
        "tools": tools,
    })
}

#[cfg(all(
    test,
    feature = "anthropic",
    feature = "openai",
    feature = "openai-compat"
))]
mod tests {
    use super::*;
    use crate::config::{validate_config, ProviderEntryConfig, LlmProvidersConfig};
    use rcode_protocol::{ToolDefinition, NATIVE_COMPACTION_KEY};
    use serde_json::json;

    fn tool(name: &str) -> ToolDefinition {
        ToolDefinition {
            name: name.to_string(),
            description: format!("{name} desc"),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn entry(before_message: usize, add: &[&str], remove: &[&str]) -> NativeToolAppend {
        NativeToolAppend {
            before_message,
            add: add.iter().map(|name| tool(name)).collect(),
            remove: remove.iter().map(|name| name.to_string()).collect(),
        }
    }

    fn cap(endpoint: &str, replace: bool, remove: bool) -> NativeToolAppendCapability {
        NativeToolAppendCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            endpoint: endpoint.to_string(),
            supports_replace: replace,
            supports_remove: remove,
        }
    }

    fn base_req() -> LlmRequest {
        LlmRequest {
            provider: "p".to_string(),
            model: "any-model".to_string(),
            system_prompt: None,
            messages: vec![
                rcode_protocol::DialogMessage::user("u1", 1),
                rcode_protocol::DialogMessage::assistant("a1", Vec::new(), 2),
                rcode_protocol::DialogMessage::user("u2", 3),
            ],
            tools: vec![tool("base_tool")],
            native_tool_appends: Vec::new(),
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: None,
            extra: Default::default(),
        }
    }

    // Spec: LLM-ACC-19(a)
    #[test]
    fn native_tool_append_config_opt_in_rules() {
        for kind in ["anthropic", "openai", "openai_compat", "deepseek_responses"] {
            for value in [None, Some(false)] {
                let mut entry_json = json!({"kind": kind});
                if kind == "openai_compat" {
                    entry_json["base_url"] = json!("http://127.0.0.1:8080/v1");
                }
                if let Some(value) = value {
                    entry_json["native_tool_append"] = json!(value);
                }
                let parsed: ProviderEntryConfig =
                    serde_json::from_value(entry_json).expect("valid entry serde");
                assert!(!parsed.native_tool_append);
                let cfg = LlmProvidersConfig {
                    providers: [("p".to_string(), parsed)].into_iter().collect(),
                    ..Default::default()
                };
                assert!(validate_config(&cfg).is_ok(), "{kind} false must validate");
            }
        }
        for kind in ["anthropic", "openai"] {
            let parsed: ProviderEntryConfig =
                serde_json::from_value(json!({"kind": kind, "native_tool_append": true})).unwrap();
            assert!(parsed.native_tool_append);
            let cfg = LlmProvidersConfig {
                providers: [("p".to_string(), parsed)].into_iter().collect(),
                ..Default::default()
            };
            assert!(validate_config(&cfg).is_ok(), "{kind} opt-in accepted");
        }
        for chat_protocol in [None, Some("generic"), Some("deepseek"), Some("kimi")] {
            let mut entry_json =
                json!({"kind": "openai_compat", "base_url": "http://127.0.0.1:8080/v1", "native_tool_append": true});
            if let Some(protocol) = chat_protocol {
                entry_json["chat_protocol"] = json!(protocol);
            }
            let parsed: ProviderEntryConfig = serde_json::from_value(entry_json).unwrap();
            let cfg = LlmProvidersConfig {
                providers: [("p".to_string(), parsed)].into_iter().collect(),
                ..Default::default()
            };
            let err = validate_config(&cfg).expect_err("openai_compat opt-in rejected");
            assert_eq!(err.field(), "native_tool_append");
        }
        let ds: ProviderEntryConfig = serde_json::from_value(
            json!({"kind": "deepseek_responses", "native_tool_append": true}),
        )
        .unwrap();
        let cfg = LlmProvidersConfig {
            providers: [("ds".to_string(), ds)].into_iter().collect(),
            ..Default::default()
        };
        assert!(validate_config(&cfg).is_err());
        // Non-boolean native_tool_append fails strict serde.
        assert!(serde_json::from_value::<ProviderEntryConfig>(
            json!({"kind": "anthropic", "native_tool_append": "true"})
        )
        .is_err());
    }

    // Spec: LLM-ACC-19(e), PROTO-API-05
    #[test]
    fn ledger_validation_enforces_boundaries_flags_and_endpoint() {
        let endpoint = "http://127.0.0.1:9090/custom/messages";
        let allowed = cap(endpoint, true, true);
        let mut req = base_req();
        req.native_tool_appends = vec![entry(1, &["x"], &[]), entry(3, &["y"], &["x"])];
        assert_eq!(
            validate_ledger(
                "p",
                &req,
                Some(&allowed),
                NativeContinuationDialect::AnthropicMessages,
                endpoint,
            )
            .unwrap(),
            3
        );

        for bad_boundary in [0usize, 4] {
            let mut bad = req.clone();
            bad.native_tool_appends = vec![entry(bad_boundary, &["x"], &[])];
            assert!(validate_ledger(
                "p",
                &bad,
                Some(&allowed),
                NativeContinuationDialect::AnthropicMessages,
                endpoint,
            )
            .is_err());
        }
        let mut non_ascending = req.clone();
        non_ascending.native_tool_appends = vec![entry(2, &["a"], &[]), entry(2, &["b"], &[])];
        assert!(validate_ledger(
            "p",
            &non_ascending,
            Some(&allowed),
            NativeContinuationDialect::AnthropicMessages,
            endpoint,
        )
        .is_err());

        // Endpoint mismatch, missing capability, and base-tool collision fail closed.
        assert!(validate_ledger(
            "p",
            &req,
            Some(&allowed),
            NativeContinuationDialect::AnthropicMessages,
            "http://127.0.0.1:9090/other",
        )
        .is_err());
        assert!(validate_ledger(
            "p",
            &req,
            None,
            NativeContinuationDialect::AnthropicMessages,
            endpoint,
        )
        .is_err());
        let mut collision = req.clone();
        collision.native_tool_appends = vec![entry(1, &["base_tool"], &[])];
        assert!(validate_ledger(
            "p",
            &collision,
            Some(&allowed),
            NativeContinuationDialect::AnthropicMessages,
            endpoint,
        )
        .is_err());
        let mut overlap = req.clone();
        overlap.native_tool_appends = vec![entry(1, &["dup"], &["dup"])];
        assert!(validate_ledger(
            "p",
            &overlap,
            Some(&allowed),
            NativeContinuationDialect::AnthropicMessages,
            endpoint,
        )
        .is_err());

        let additive_only = cap(endpoint, false, false);
        let mut remove_req = req.clone();
        remove_req.native_tool_appends = vec![entry(1, &[], &["gone"])];
        assert!(validate_ledger(
            "p",
            &remove_req,
            Some(&additive_only),
            NativeContinuationDialect::AnthropicMessages,
            endpoint,
        )
        .is_err());
        let mut replace_req = req.clone();
        replace_req.native_tool_appends =
            vec![entry(1, &["repeat"], &[]), entry(3, &["repeat"], &[])];
        assert!(validate_ledger(
            "p",
            &replace_req,
            Some(&additive_only),
            NativeContinuationDialect::AnthropicMessages,
            endpoint,
        )
        .is_err());

        let mut compacted = req.clone();
        compacted.extra.insert(NATIVE_COMPACTION_KEY.to_string(), json!({}));
        assert!(validate_ledger(
            "p",
            &compacted,
            Some(&allowed),
            NativeContinuationDialect::AnthropicMessages,
            endpoint,
        )
        .is_err());
        let openai_cap = NativeToolAppendCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            endpoint: endpoint.to_string(),
            supports_replace: false,
            supports_remove: false,
        };
        let mut openai_compacted = req.clone();
        openai_compacted.native_tool_appends = vec![entry(3, &["post_compact_tool"], &[])];
        openai_compacted.extra.insert(NATIVE_COMPACTION_KEY.to_string(), json!({}));
        assert!(validate_ledger(
            "p",
            &openai_compacted,
            Some(&openai_cap),
            NativeContinuationDialect::OpenaiResponses,
            endpoint,
        )
        .is_ok());
        // Plain HTTP on non-default port is accepted without scheme/port allowlists.
        assert!(endpoint.starts_with("http://"));
    }

    #[test]
    fn anthropic_header_pin_and_beta_merge() {
        let mut opted = HeaderMap::new();
        apply_anthropic_headers(&mut opted, true, false).unwrap();
        assert_eq!(
            opted.get("anthropic-version").unwrap(),
            ANTHROPIC_PINNED_VERSION
        );
        assert!(opted.get("anthropic-beta").is_none());

        let mut beta = HeaderMap::new();
        beta.insert("anthropic-beta", HeaderValue::from_static("existing-beta"));
        apply_anthropic_headers(&mut beta, true, true).unwrap();
        let merged = beta.get("anthropic-beta").unwrap().to_str().unwrap();
        assert!(merged.contains("existing-beta"));
        assert!(merged.contains(ANTHROPIC_APPEND_BETA));
        assert_eq!(beta.get("anthropic-version").unwrap(), ANTHROPIC_PINNED_VERSION);

        let mut non_opted = HeaderMap::new();
        non_opted.insert(
            "anthropic-version",
            HeaderValue::from_static("2023-06-01"),
        );
        apply_anthropic_headers(&mut non_opted, false, false).unwrap();
        assert_eq!(non_opted.get("anthropic-version").unwrap(), "2023-06-01");
        assert!(non_opted.get("anthropic-beta").is_none());
    }

    #[test]
    fn anthropic_scope_canonicalization_pins_version_and_excludes_append_beta_only() {
        let mut empty = HeaderMap::new();
        empty.insert("anthropic-version", HeaderValue::from_static("2023-06-01"));
        empty.insert("anthropic-beta", HeaderValue::from_static("existing-beta"));
        let mut appended = empty.clone();
        apply_anthropic_headers(&mut appended, true, true).unwrap();
        canonicalize_anthropic_scope_headers(&mut empty, true);
        canonicalize_anthropic_scope_headers(&mut appended, true);
        assert_eq!(empty, appended);
        assert_eq!(
            empty.get("anthropic-version").unwrap(),
            ANTHROPIC_PINNED_VERSION
        );
        assert_eq!(
            empty.get("anthropic-beta").unwrap().to_str().unwrap(),
            "existing-beta"
        );

        let mut other_beta = empty.clone();
        other_beta.insert("anthropic-beta", HeaderValue::from_static("other-beta"));
        assert_ne!(empty, other_beta);

        let mut only_append_beta = HeaderMap::new();
        only_append_beta.insert(
            "anthropic-beta",
            HeaderValue::from_static(ANTHROPIC_APPEND_BETA),
        );
        canonicalize_anthropic_scope_headers(&mut only_append_beta, true);
        assert!(only_append_beta.get("anthropic-beta").is_none());
    }
}

