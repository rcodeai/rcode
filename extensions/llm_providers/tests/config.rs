//! Configuration redaction and serialization tests (`LLM-API-02`, `LLM-ACC-01`).

use rcode_llm_providers::{ApiKeySource, LlmProvidersConfig, ProviderEntryConfig, ProviderSettings};
use secrecy::SecretString;
use serde_json::json;
use std::collections::HashMap;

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
}

#[test]
fn provider_settings_debug_redacts_keys_and_header_values() {
    let settings = ProviderSettings {
        base_url: "https://example.invalid/v1?token=query-secret".to_string(),
        api_key: Some(ApiKeySource::Secret(SecretString::from(
            "sk-inline-secret".to_string(),
        ))),
        default_timeout_ms: Some(30_000),
        default_max_retries: Some(2),
        extra_headers: HashMap::from([
            ("authorization".to_string(), "Bearer header-secret".to_string()),
            ("x-request-id".to_string(), "visible-name".to_string()),
        ]),
    };
    let rendered = format!("{settings:?}");
    assert!(rendered.contains("[REDACTED]"));
    assert!(rendered.contains("authorization"));
    assert!(rendered.contains("x-request-id"));
    assert!(!rendered.contains("sk-inline-secret"));
    assert!(!rendered.contains("header-secret"));
    assert!(!rendered.contains("visible-name"));
}

#[test]
fn configuration_snapshots_store_env_names_not_plaintext_secrets() {
    let config = LlmProvidersConfig {
        providers: HashMap::from([
            (
                "openai".to_string(),
                ProviderEntryConfig {
                    kind: "openai".to_string(),
                    base_url: None,
                    api_key_env: Some("OPENAI_API_KEY".to_string()),
                    default_timeout_ms: Some(30_000),
                    default_max_retries: Some(2),
                    extra_headers: HashMap::from([(
                        "x-org".to_string(),
                        "acme".to_string(),
                    )]),
                },
            ),
            (
                "local".to_string(),
                ProviderEntryConfig {
                    kind: "openai_compat".to_string(),
                    base_url: Some("http://127.0.0.1:11434/v1".to_string()),
                    api_key_env: None,
                    default_timeout_ms: None,
                    default_max_retries: None,
                    extra_headers: HashMap::new(),
                },
            ),
        ]),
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
}
