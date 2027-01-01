//! Configuration redaction and serialization tests (`LLM-API-02`, `LLM-ACC-01`).

use rcode_llm_providers::{
    ApiKeySource, LlmProvidersConfig, PromptCacheConfig, ProviderEntryConfig, ProviderSettings,
    ThinkingSource,
};
use secrecy::SecretString;
use serde_json::json;
use std::collections::HashMap;

#[test]
fn usage_cache_interval_defaults_and_accepts_zero() {
    let default: LlmProvidersConfig = serde_json::from_value(json!({})).unwrap();
    assert_eq!(default.usage_cache_secs, 60);
    let disabled: LlmProvidersConfig =
        serde_json::from_value(json!({ "usage_cache_secs": 0 })).unwrap();
    assert_eq!(disabled.usage_cache_secs, 0);
}

#[test]
fn api_key_source_debug_redacts_secret_material() {
    let secret = ApiKeySource::Secret(SecretString::from("sk-live-very-secret".to_string()));
    let rendered = format!("{secret:?}");
    assert!(rendered.contains("[REDACTED]"));
    assert!(!rendered.contains("sk-live"));
    assert!(!rendered.contains("very-secret"));

    let env = ApiKeySource::Env("OPENAI_API_KEY".to_string());
    let rendered = format!("{env:?}");
    assert!(rendered.contains("OPENAI_API_KEY"));
    assert!(rendered.contains("Env"));

    let env_then_secret = ApiKeySource::EnvThenSecret {
        env: "CUSTOM_API_KEY".to_string(),
        secret: SecretString::from("inline-fallback-secret".to_string()),
    };
    let rendered = format!("{env_then_secret:?}");
    assert!(rendered.contains("EnvThenSecret"));
    assert!(rendered.contains("CUSTOM_API_KEY"));
    assert!(rendered.contains("[REDACTED]"));
    assert!(!rendered.contains("inline-fallback-secret"));
}

#[test]
fn provider_settings_debug_redacts_keys_and_header_values() {
    let settings = ProviderSettings {
        base_url: "https://example.invalid/v1?token=query-secret".to_string(),
        chat_protocol: Some("deepseek".to_string()),
        thinking_source: ThinkingSource::LiveFirst,
        native_context_scope: Some("private-native-scope".to_string()),
        api_key: Some(ApiKeySource::Secret(SecretString::from(
            "sk-inline-secret".to_string(),
        ))),
        default_timeout_ms: Some(30_000),
        default_max_retries: Some(2),
        extra_headers: HashMap::from([
            ("authorization".to_string(), "Bearer header-secret".to_string()),
            ("x-request-id".to_string(), "visible-name".to_string()),
        ]),
        native_tool_append: false,
    };
    let rendered = format!("{settings:?}");
    assert!(rendered.contains("[REDACTED]"));
    assert!(rendered.contains("deepseek"));
    assert!(!rendered.contains("private-native-scope"));
    assert!(rendered.contains("authorization"));
    assert!(rendered.contains("x-request-id"));
    assert!(!rendered.contains("sk-inline-secret"));
    assert!(!rendered.contains("header-secret"));
    assert!(!rendered.contains("visible-name"));
}

#[test]
fn provider_entry_debug_redacts_inline_api_key() {
    let api_key = "inline-provider-secret";
    let entry = ProviderEntryConfig {
        kind: "openai".to_string(),
        thinking_source: None,
        chat_protocol: None,
        native_context_scope: Some("private-entry-scope".to_string()),
        prompt_cache: Some(PromptCacheConfig {
            scope: "private-prompt-cache-scope".to_string(),
            explicit_writes: false,
        }),
        auto_discover: None,
        models: Vec::new(),
        base_url: None,
        api_key_env: None,
        api_key: Some(api_key.to_string()),
        default_timeout_ms: None,
        default_max_retries: None,
        extra_headers: HashMap::new(),
        native_tool_append: false,
    };
    let rendered = format!("{entry:?}");
    assert!(rendered.contains("[REDACTED]"));
    assert!(!rendered.contains("private-entry-scope"));
    assert!(!rendered.contains(api_key));
    assert!(!rendered.contains("private-prompt-cache-scope"));
}

#[test]
fn configuration_snapshots_store_env_names_not_plaintext_secrets() {
    let config = LlmProvidersConfig {
        providers: HashMap::from([
            (
                "openai".to_string(),
                ProviderEntryConfig {
                    kind: "openai".to_string(),
                    chat_protocol: None,
                    thinking_source: None,
                    native_context_scope: None,
                    prompt_cache: None,
                    auto_discover: None,
                    models: Vec::new(),
                    base_url: None,
                    api_key_env: Some("OPENAI_API_KEY".to_string()),
                    api_key: None,
                    default_timeout_ms: Some(30_000),
                    default_max_retries: Some(2),
                    extra_headers: HashMap::from([(
                        "x-org".to_string(),
                        "acme".to_string(),
                    )]),
                    native_tool_append: false,
                },
            ),
            (
                "local".to_string(),
                ProviderEntryConfig {
                    kind: "openai_compat".to_string(),
                    chat_protocol: Some("generic".to_string()),
                    thinking_source: None,
                    native_context_scope: Some("local-account-scope".to_string()),
                    prompt_cache: None,
                    auto_discover: None,
                    models: Vec::new(),
                    base_url: Some("http://127.0.0.1:11434/v1".to_string()),
                    api_key_env: None,
                    api_key: None,
                    default_timeout_ms: None,
                    default_max_retries: None,
                    extra_headers: HashMap::new(),
                    native_tool_append: false,
                },
            ),
        ]),
        ..Default::default()
    };
    let serialized = serde_json::to_value(&config).expect("serialize provider config");
    assert_eq!(
        serialized["providers"]["openai"]["api_key_env"],
        json!("OPENAI_API_KEY")
    );
    assert_eq!(
        serialized["providers"]["openai"]["default_timeout_ms"],
        json!(30_000)
    );
    assert_eq!(
        serialized["providers"]["local"]["chat_protocol"],
        json!("generic")
    );
    assert_eq!(
        serialized["providers"]["local"]["native_context_scope"],
        json!("local-account-scope")
    );
    assert_eq!(
        serialized["providers"]["local"]["base_url"],
        json!("http://127.0.0.1:11434/v1")
    );
    assert!(!serialized.to_string().contains("sk-"));

    let roundtrip: LlmProvidersConfig =
        serde_json::from_value(serialized).expect("deserialize provider config");
    assert_eq!(
        roundtrip.providers["openai"].api_key_env.as_deref(),
        Some("OPENAI_API_KEY")
    );
    assert_eq!(roundtrip.providers["local"].kind, "openai_compat");
    assert_eq!(
        roundtrip.providers["local"].base_url.as_deref(),
        Some("http://127.0.0.1:11434/v1")
    );
    assert_eq!(roundtrip.providers["local"].chat_protocol.as_deref(), Some("generic"));
    assert_eq!(
        roundtrip.providers["local"].native_context_scope.as_deref(),
        Some("local-account-scope")
    );
}

#[test]
fn provider_entry_defaults_missing_inline_api_key() {
    let entry: ProviderEntryConfig =
        serde_json::from_value(json!({"kind": "openai"})).expect("deserialize old config");
    assert!(entry.api_key.is_none());
    assert!(entry.chat_protocol.is_none());
    assert_eq!(entry.thinking_source, None);
    assert!(entry.native_context_scope.is_none());
    let serialized = serde_json::to_value(&entry).expect("serialize old provider config");
    assert!(serialized.get("chat_protocol").is_none());
    assert!(serialized.get("native_context_scope").is_none());
    assert!(serialized.get("thinking_source").is_none());
}

#[test]
fn provider_model_thinking_levels_round_trip_custom_tokens_exactly() {
    let entry: ProviderEntryConfig = serde_json::from_value(json!({
        "kind": "openai",
        "models": [{
            "id": "model",
            "thinking_levels": ["low", "vendor_effort", "LOW"]
        }]
    }))
    .expect("deserialize custom model thinking levels");
    assert_eq!(
        entry.models[0].thinking_levels,
        Some(vec![
            rcode_protocol::ThinkingLevel::Low,
            rcode_protocol::ThinkingLevel::Custom("vendor_effort".to_string()),
            rcode_protocol::ThinkingLevel::Custom("LOW".to_string()),
        ])
    );

    let serialized = serde_json::to_value(&entry).expect("serialize custom model thinking levels");
    assert_eq!(
        serialized["models"][0]["thinking_levels"],
        json!(["low", "vendor_effort", "LOW"])
    );
}

#[test]
fn thinking_source_configuration_defaults_and_round_trips_supported_values() {
    assert_eq!(ThinkingSource::default(), ThinkingSource::LiveFirst);

    let legacy: ProviderEntryConfig =
        serde_json::from_value(json!({"kind": "openai"})).expect("deserialize old config");
    assert_eq!(legacy.thinking_source, None);
    let null: ProviderEntryConfig = serde_json::from_value(json!({
        "kind": "openai",
        "thinking_source": null
    }))
    .expect("deserialize null policy");
    assert_eq!(null.thinking_source, None);

    for (value, expected) in [
        ("live_first", ThinkingSource::LiveFirst),
        ("prefer_summary", ThinkingSource::PreferSummary),
    ] {
        let entry: ProviderEntryConfig = serde_json::from_value(json!({
            "kind": "openai",
            "thinking_source": value
        }))
        .expect("deserialize supported policy");
        assert_eq!(entry.thinking_source, Some(expected));
        assert_eq!(
            serde_json::to_value(&entry).expect("serialize policy")["thinking_source"],
            json!(value)
        );
    }

    for invalid in ["live", "LiveFirst", "summary", ""] {
        assert!(
            serde_json::from_value::<ProviderEntryConfig>(json!({
                "kind": "openai",
                "thinking_source": invalid
            }))
            .is_err(),
            "unsupported policy must be rejected: {invalid}"
        );
    }
}

#[test]
fn prompt_cache_configuration_is_optional_strict_and_defaults_writes_off() {
    let legacy: ProviderEntryConfig =
        serde_json::from_value(json!({"kind": "openai"})).expect("deserialize old config");
    assert!(legacy.prompt_cache.is_none());

    let default_policy: ProviderEntryConfig = serde_json::from_value(json!({
        "kind": "openai",
        "base_url": "https://api.openai.com/v1",
        "api_key_env": "OPENAI_API_KEY",
        "extra_headers": { "x-client-name": "rcode" },
        "prompt_cache": { "scope": "account-route-a" }
    }))
    .expect("deserialize prompt-cache config");
    let policy = default_policy.prompt_cache.expect("configured policy");
    assert_eq!(policy.scope, "account-route-a");
    assert!(!policy.explicit_writes);
    assert_eq!(
        default_policy.base_url.as_deref(),
        Some("https://api.openai.com/v1")
    );
    assert_eq!(
        default_policy.api_key_env.as_deref(),
        Some("OPENAI_API_KEY")
    );
    assert_eq!(
        default_policy.extra_headers.get("x-client-name").map(String::as_str),
        Some("rcode")
    );

    let explicit_policy: ProviderEntryConfig = serde_json::from_value(json!({
        "kind": "anthropic",
        "prompt_cache": { "scope": "account-route-b", "explicit_writes": true }
    }))
    .expect("deserialize explicit-write policy");
    assert!(
        explicit_policy
            .prompt_cache
            .expect("configured policy")
            .explicit_writes
    );

    for invalid in [
        json!({"kind": "openai", "prompt_cache": {}}),
        json!({
            "kind": "openai",
            "prompt_cache": { "scope": "account-route-a", "unknown": true }
        }),
        json!({"kind": "openai", "prompt_cache": ["account-route-a"]}),
        json!({"kind": "openai", "prompt_cache": ["account-route-a", true]}),
    ] {
        assert!(
            serde_json::from_value::<ProviderEntryConfig>(invalid).is_err(),
            "invalid prompt-cache config must be rejected"
        );
    }
}

