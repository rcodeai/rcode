//! `AGT-ACC-40` / `AGT-ACC-44`: synchronous validation of `[[agent_runtime.system_prompts]]`
//! and `time_context` through `HOOK_CONFIG_VALIDATE`, plus legacy prompt config compatibility.

mod common;

use common::{within, Harness};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{ConfigDocument, ConfigReloadStatus, CoreError, CoreResult};
use serde_json::{json, Value};

fn reload_doc(section: Value) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert("agent_runtime".to_string(), section);
    document
}

fn nested_not(depth: usize, leaf: Value) -> Value {
    if depth == 0 {
        leaf
    } else {
        json!({ "not": nested_not(depth - 1, leaf) })
    }
}

fn rule(id: &str, kind: &str, text: &str) -> Value {
    json!({ "id": id, "kind": kind, "text": text })
}

async fn propose(
    harness: &Harness,
    document: ConfigDocument,
) -> CoreResult<rcode_core::ConfigReloadOutcome> {
    harness
        .config_source
        .propose_reload(&harness.root, document)
        .await
}

#[test]
fn system_prompt_and_time_context_defaults_and_legacy_fields() {
    let default = serde_json::to_value(AgentRuntimeConfig::default())
        .expect("default agent runtime config serializes");
    assert_eq!(default["system_prompts"], json!([]));
    assert_eq!(default["time_context"], json!("date"));

    let partial: AgentRuntimeConfig = serde_json::from_value(json!({
        "default_model": "gpt-4o",
        "system_prompt": "Legacy prompt",
        "roles": {
            "reviewer": { "description": "Reviews", "system_prompt": "Role prompt" }
        }
    }))
    .expect("partial section with legacy prompts deserializes");
    assert!(partial.system_prompts.is_empty());
    assert_eq!(
        serde_json::to_value(&partial).expect("serialize")["time_context"],
        json!("date")
    );
    assert_eq!(partial.system_prompt.as_deref(), Some("Legacy prompt"));
    assert_eq!(
        partial.roles["reviewer"].system_prompt.as_deref(),
        Some("Role prompt")
    );

    let unknown_rule_field = serde_json::from_value::<AgentRuntimeConfig>(json!({
        "system_prompts": [{
            "id": "rule",
            "kind": "context",
            "text": "text",
            "unknown": true
        }]
    }))
    .expect_err("unknown rule field must fail deserialization");
    assert!(unknown_rule_field.to_string().contains("unknown"));
}

#[tokio::test]
async fn valid_system_prompt_rules_and_time_context_are_accepted() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _providers, _tools| {})
            .await;
        let valid_rules = json!([
            {
                "id": "rule-generic",
                "kind": "generic_rules",
                "order": -2,
                "placement": "static_prefix",
                "text": "Generic rule",
                "enabled_if": true
            },
            {
                "id": "rule-custom",
                "kind": "my_kind",
                "order": 5,
                "placement": "turn_volatile",
                "text": "Volatile rule",
                "enabled": false,
                "enabled_if": null,
                "when": {
                    "role": "reviewer",
                    "agent_kind": "subagent",
                    "provider": "p",
                    "model": "m",
                    "thinking_level": "high",
                    "tool_enabled": "read",
                    "has_directory": true,
                    "all": [
                        { "role": "reviewer" },
                        { "any": [{ "model": "m" }, { "not": { "provider": "x" } }] }
                    ]
                }
            },
            { "id": "rule-int-zero", "kind": "context", "text": "zero", "enabled_if": 0 },
            { "id": "rule-int-negative", "kind": "context", "text": "relative", "enabled_if": -7 },
            { "id": "rule-str-true", "kind": "context", "text": "t", "enabled_if": "true" },
            { "id": "rule-str-false", "kind": "context", "text": "f", "enabled_if": "false" },
            { "id": "rule-str-negative", "kind": "context", "text": "i", "enabled_if": "-42" },
            { "id": "rule-str-zero", "kind": "context", "text": "z", "enabled_if": "0" },
            {
                "id": "rule-depth-four",
                "kind": "context",
                "text": "depth four",
                "when": nested_not(4, json!({ "role": "reviewer" }))
            }
        ]);
        let applied = propose(
            &harness,
            reload_doc(json!({ "system_prompts": valid_rules, "time_context": "off" })),
        )
        .await
        .expect("valid system_prompts and time_context must be accepted");
        assert_eq!(applied.status, ConfigReloadStatus::Applied);
        assert!(applied.pending_paths.is_empty());
        let active = harness
            .root
            .config()
            .section_or_default::<AgentRuntimeConfig>("agent_runtime")
            .expect("active agent runtime config");
        assert_eq!(active.system_prompts.len(), 9);
        assert_eq!(active.system_prompts[0].id, "rule-generic");
        assert_eq!(active.system_prompts[1].kind, "my_kind");
        assert_eq!(active.system_prompts[1].placement, "turn_volatile");
        assert!(!active.system_prompts[1].enabled);
        assert_eq!(
            serde_json::to_value(&active).expect("serialize active")["time_context"],
            json!("off")
        );

        for mode in ["date", "turn", "off"] {
            let applied = propose(&harness, reload_doc(json!({ "time_context": mode })))
                .await
                .expect("valid time_context is accepted");
            assert_eq!(applied.status, ConfigReloadStatus::Applied);
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn invalid_system_prompt_rules_and_time_context_are_rejected_completely() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _providers, _tools| {})
            .await;
        let active_version = harness.root.config().version();

        let rules = |value: Value| reload_doc(json!({ "system_prompts": value }));
        let one_rule = |rule: Value| rules(json!([rule]));

        let invalid: Vec<(ConfigDocument, &str, &str)> = vec![
            (
                reload_doc(json!({ "system_prompts": "not-an-array" })),
                "system_prompts",
                "invalid_type",
            ),
            (rules(json!(["not-an-object"])), "system_prompts", "invalid_type"),
            (
                one_rule(json!({ "kind": "context", "text": "missing id" })),
                "system_prompts",
                "prompt_rule_id",
            ),
            (
                one_rule(json!({ "id": "missing-kind", "text": "missing kind" })),
                "system_prompts",
                "prompt_rule_kind",
            ),
            (
                one_rule(json!({ "id": "missing-text", "kind": "context" })),
                "system_prompts",
                "prompt_rule_text",
            ),
            (
                one_rule(json!({
                    "id": "unknown-field",
                    "kind": "context",
                    "text": "text",
                    "bogus": true
                })),
                "system_prompts",
                "unknown_field",
            ),
            (
                rules(json!([
                    rule("duplicate", "context", "first"),
                    rule("duplicate", "context", "second")
                ])),
                "system_prompts",
                "prompt_rule_duplicate",
            ),
            (one_rule(rule("", "context", "text")), "system_prompts", "prompt_rule_id"),
            (
                one_rule(rule("Upper", "context", "text")),
                "system_prompts",
                "prompt_rule_id",
            ),
            (
                one_rule(rule("-leading", "context", "text")),
                "system_prompts",
                "prompt_rule_id",
            ),
            (
                one_rule(rule("has/slash", "context", "text")),
                "system_prompts",
                "prompt_rule_id",
            ),
            (
                one_rule(rule(&"a".repeat(65), "context", "text")),
                "system_prompts",
                "prompt_rule_id",
            ),
            (
                one_rule(rule("bad-kind", "Bad", "text")),
                "system_prompts",
                "prompt_rule_kind",
            ),
            (
                one_rule(rule("bad-kind-space", "bad kind", "text")),
                "system_prompts",
                "prompt_rule_kind",
            ),
            (
                one_rule(rule("bad-kind-punct", "bad!", "text")),
                "system_prompts",
                "prompt_rule_kind",
            ),
            (
                one_rule(rule("bad-kind-underscore", "_leading", "text")),
                "system_prompts",
                "prompt_rule_kind",
            ),
            (
                rules(json!([{
                    "id": "bad-placement",
                    "kind": "context",
                    "placement": "volatile",
                    "text": "text"
                }])),
                "system_prompts",
                "prompt_rule_placement",
            ),
            (
                rules(json!([{
                    "id": "bad-placement-case",
                    "kind": "context",
                    "placement": "STATIC_PREFIX",
                    "text": "text"
                }])),
                "system_prompts",
                "prompt_rule_placement",
            ),
            (one_rule(rule("blank-text", "context", "")), "system_prompts", "prompt_rule_text"),
            (
                one_rule(rule("whitespace-text", "context", "  \n\t ")),
                "system_prompts",
                "prompt_rule_text",
            ),
            (
                one_rule(json!({
                    "id": "unknown-when",
                    "kind": "context",
                    "text": "text",
                    "when": { "bogus": true }
                })),
                "system_prompts",
                "prompt_rule_when",
            ),
            (
                one_rule(json!({
                    "id": "wrong-when-type",
                    "kind": "context",
                    "text": "text",
                    "when": { "role": 5 }
                })),
                "system_prompts",
                "prompt_rule_when",
            ),
            (
                one_rule(json!({
                    "id": "empty-all",
                    "kind": "context",
                    "text": "text",
                    "when": { "all": [] }
                })),
                "system_prompts",
                "prompt_rule_when",
            ),
            (
                one_rule(json!({
                    "id": "empty-any",
                    "kind": "context",
                    "text": "text",
                    "when": { "any": [] }
                })),
                "system_prompts",
                "prompt_rule_when",
            ),
            (
                one_rule(json!({
                    "id": "invalid-agent-kind",
                    "kind": "context",
                    "text": "text",
                    "when": { "agent_kind": "root" }
                })),
                "system_prompts",
                "prompt_rule_when",
            ),
            (
                one_rule(json!({
                    "id": "blank-tool-enabled",
                    "kind": "context",
                    "text": "text",
                    "when": { "tool_enabled": "   " }
                })),
                "system_prompts",
                "prompt_rule_when",
            ),
            (
                one_rule(json!({
                    "id": "depth-five",
                    "kind": "context",
                    "text": "text",
                    "when": nested_not(5, json!({ "role": "reviewer" }))
                })),
                "system_prompts",
                "prompt_rule_when",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-float",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": 1.0
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-fraction",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": 0.5
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-u64-overflow",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": 9223372036854775808_u64
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-leading-space",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": " true"
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-trailing-space",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": "true "
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-yes",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": "yes"
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-decimal-string",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": "1.0"
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-plus",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": "+1"
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-exponent",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": "1e3"
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-empty",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": ""
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-overflow",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": "9223372036854775808"
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-negative-overflow",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": "-9223372036854775809"
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-array",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": [true]
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                one_rule(json!({
                    "id": "enabled-if-object",
                    "kind": "context",
                    "text": "text",
                    "enabled_if": { "value": true }
                })),
                "system_prompts",
                "prompt_rule_enabled_if",
            ),
            (
                reload_doc(json!({ "time_context": "local" })),
                "time_context",
                "invalid_value",
            ),
            (
                reload_doc(json!({ "time_context": 5 })),
                "time_context",
                "invalid_type",
            ),
        ];

        for (document, field, code) in invalid {
            let error = propose(&harness, document)
                .await
                .expect_err("invalid system_prompts/time_context must be rejected");
            match error {
                CoreError::ConfigReloadRejected { reason } => {
                    assert_eq!(reason.owner(), "agent_runtime");
                    assert_eq!(reason.field(), field, "unexpected field for {reason}");
                    assert_eq!(reason.code(), code, "unexpected code for {reason}");
                    assert!(!reason.guidance().is_empty());
                }
                other => panic!("unexpected rejection error: {other:?}"),
            }
            assert_eq!(harness.root.config().version(), active_version);
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn rejected_system_prompt_rule_diagnostics_do_not_leak_values() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _providers, _tools| {})
            .await;
        let active_version = harness.root.config().version();
        let secret_text = "SECRET-PROMPT-TEXT-0123456789";
        let secret_id = "secret-rule-id-9876543210";
        let document = reload_doc(json!({
            "system_prompts": [{
                "id": secret_id,
                "kind": "context",
                "text": secret_text,
                "enabled_if": "yes"
            }]
        }));
        let error = propose(&harness, document)
            .await
            .expect_err("invalid enabled_if must be rejected");
        match error {
            CoreError::ConfigReloadRejected { reason } => {
                assert_eq!(reason.owner(), "agent_runtime");
                assert_eq!(reason.field(), "system_prompts");
                assert_eq!(reason.code(), "prompt_rule_enabled_if");
                let rendered = reason.to_string();
                assert!(!rendered.contains(secret_text));
                assert!(!rendered.contains(secret_id));
            }
            other => panic!("unexpected rejection error: {other:?}"),
        }
        assert_eq!(harness.root.config().version(), active_version);
        harness.stop().await;
    })
    .await;
}
