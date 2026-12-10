//! Redacted credential sources plus hot-reloadable provider configuration validation.
//!
//! Spec: LLM-API-02, LLM-EXC-03, LLM-ACC-01

use crate::CONFIG_NAMESPACE;
use rcode_core::{CoreError, CoreResult, DurationResolver, DurationUnit};
use secrecy::{ExposeSecret, SecretString};
use serde::de::{self, MapAccess, Visitor};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt;

/// Native millisecond duration field resolved before ordinary numeric serde.
const DEFAULT_TIMEOUT_FIELD: &str = "default_timeout_ms";

/// Injectable environment-variable lookup so tests never mutate process-global env
/// (`CTR-INV-07`).
pub trait EnvSource: Send + Sync {
    /// Returns the value of `name`, or `None` when it is unset or empty.
    fn get(&self, name: &str) -> Option<String>;
}

/// Production environment lookup (`std::env`), read lazily at request time.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemEnv;

impl EnvSource for SystemEnv {
    fn get(&self, name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|value| !value.is_empty())
    }
}

/// Redacted credential source for one configured provider.
///
/// `Debug` never exposes secret material: secrets render as `[REDACTED]` and environment
/// references render only the variable name (`LLM-ACC-01`, `CTR-INV-06`).
#[derive(Clone)]
pub enum ApiKeySource {
    /// Reads the API key from the named environment variable at request time.
    Env(String),
    /// In-memory secret never persisted or serialized (`secrecy::SecretString`).
    Secret(SecretString),
    /// Prefers the named environment variable, falling back to the in-memory secret.
    EnvThenSecret { env: String, secret: SecretString },
}

impl fmt::Debug for ApiKeySource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Env(name) => f.debug_tuple("Env").field(name).finish(),
            Self::Secret(_) => f.write_str("Secret([REDACTED])"),
            Self::EnvThenSecret { env, .. } => f
                .debug_struct("EnvThenSecret")
                .field("env", env)
                .field("secret", &"[REDACTED]")
                .finish(),
        }
    }
}

impl ApiKeySource {
    /// Returns the environment-variable name backing this source, when any.
    pub(crate) fn env_name(&self) -> Option<&str> {
        match self {
            Self::Env(name) => Some(name),
            Self::EnvThenSecret { env, .. } => Some(env),
            Self::Secret(_) => None,
        }
    }

    /// Materializes the credential value for the `Authorization`/`x-api-key` header.
    ///
    /// The returned string is request-scoped and is never logged, formatted, or serialized.
    pub(crate) fn resolve(&self, env: &dyn EnvSource) -> Option<String> {
        match self {
            Self::Env(name) => env.get(name),
            Self::Secret(secret) => Some(secret.expose_secret().to_owned()),
            Self::EnvThenSecret { env: name, secret } => env
                .get(name)
                .or_else(|| Some(secret.expose_secret().to_owned())),
        }
    }
}

/// Optional provider-scoped prompt-cache policy.
///
/// The scope is a nonsecret label for one upstream account and route authority.
#[derive(Clone, serde::Serialize)]
pub struct PromptCacheConfig {
    pub scope: String,
    pub explicit_writes: bool,
}

impl<'de> serde::Deserialize<'de> for PromptCacheConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct PromptCacheConfigVisitor;

        impl<'de> Visitor<'de> for PromptCacheConfigVisitor {
            type Value = PromptCacheConfig;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a prompt-cache object with named fields")
            }

            fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
            where
                M: MapAccess<'de>,
            {
                let mut scope = None;
                let mut explicit_writes = None;
                while let Some(field) = map.next_key::<String>()? {
                    match field.as_str() {
                        "scope" => {
                            if scope.is_some() {
                                return Err(de::Error::duplicate_field("scope"));
                            }
                            scope = Some(map.next_value()?);
                        }
                        "explicit_writes" => {
                            if explicit_writes.is_some() {
                                return Err(de::Error::duplicate_field("explicit_writes"));
                            }
                            explicit_writes = Some(map.next_value()?);
                        }
                        _ => {
                            return Err(de::Error::unknown_field(
                                &field,
                                &["scope", "explicit_writes"],
                            ));
                        }
                    }
                }

                Ok(PromptCacheConfig {
                    scope: scope.ok_or_else(|| de::Error::missing_field("scope"))?,
                    explicit_writes: explicit_writes.unwrap_or_default(),
                })
            }
        }

        deserializer.deserialize_map(PromptCacheConfigVisitor)
    }
}

impl fmt::Debug for PromptCacheConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PromptCacheConfig")
            .field("scope", &"[REDACTED]")
            .field("explicit_writes", &self.explicit_writes)
            .finish()
    }
}

/// One provider registration entry inside the `"llm_providers"` namespace.
///
/// Spec: LLM-API-02
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct ProviderEntryConfig {
    /// Wire protocol kind: `"openai"`, `"anthropic"`, `"openai_compat"`, or `"deepseek_responses"`.
    pub kind: String,
    /// Explicit Chat Completions dialect for `openai_compat`; omission means `generic`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_protocol: Option<String>,
    /// Optional nonsecret routing/account identity used to scope native continuation.
    /// Omission disables native continuation; the label is intentionally absent from `Debug`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_context_scope: Option<String>,
    /// Optional provider prompt-cache policy; omission keeps existing wire behavior.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_cache: Option<PromptCacheConfig>,
    /// Single canonical base URL (endpoint path is appended by the adapter). `None` uses the
    /// kind's built-in default; `"openai_compat"` requires an explicit value.
    #[serde(default)]
    pub base_url: Option<String>,
    /// Environment variable holding the API key.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Inline API key used only when the selected environment variable is unset or empty.
    #[serde(default)]
    pub api_key: Option<String>,
    /// Provider-level timeout fallback used when a request leaves `timeout_ms` as `None`.
    /// A positive request value overrides it; `Some(0)` disables any deadline.
    #[serde(default)]
    pub default_timeout_ms: Option<u64>,
    /// Provider-level retry fallback used when a request leaves `max_retries` as `None`.
    /// A request value overrides it; `Some(0)` disables retries.
    #[serde(default)]
    pub default_max_retries: Option<u32>,
    /// Additional default request headers; values are redacted from `Debug` output.
    #[serde(default)]
    pub extra_headers: HashMap<String, String>,
}

impl fmt::Debug for ProviderEntryConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names: Vec<&str> = self.extra_headers.keys().map(String::as_str).collect();
        f.debug_struct("ProviderEntryConfig")
            .field("kind", &self.kind)
            .field("base_url", &self.base_url.as_deref().map(redacted_url))
            .field("api_key_env", &self.api_key_env)
            .field("chat_protocol", &self.chat_protocol)
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("default_timeout_ms", &self.default_timeout_ms)
            .field("default_max_retries", &self.default_max_retries)
            .field("extra_header_names", &header_names)
            .field("prompt_cache", &self.prompt_cache)
            .finish()
    }
}

/// Strips userinfo, query, and fragment from a URL before it appears in diagnostics
/// (`LLM-EXC-03`, `CTR-INV-06`).
fn redacted_url(base_url: &str) -> String {
    match reqwest::Url::parse(base_url) {
        Ok(mut url) => {
            let _ = url.set_username("");
            let _ = url.set_password(None);
            url.set_query(None);
            url.set_fragment(None);
            url.to_string()
        }
        Err(_) => "<invalid-url>".to_string(),
    }
}

/// Root `"llm_providers"` configuration section (`LLM-API-02`).
///
/// Provider configuration, including inline credentials, is retained in snapshots; inline
/// credentials are redacted from `Debug` output and diagnostics (`CTR-INV-06`).
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct LlmProvidersConfig {
    #[serde(default)]
    pub providers: HashMap<String, ProviderEntryConfig>,
}

/// Construction settings shared by the concrete provider adapters.
///
/// `Debug` redacts the credential and every configured header value (`LLM-ACC-01`).
#[derive(Clone, Default)]
pub struct ProviderSettings {
    pub base_url: String,
    /// Explicit Chat Completions dialect for `openai_compat`; omission means `generic`.
    pub chat_protocol: Option<String>,
    /// Optional nonsecret identity scope; intentionally omitted from `Debug` output.
    pub native_context_scope: Option<String>,
    pub api_key: Option<ApiKeySource>,
    /// Used only when the request's `timeout_ms` is `None`; absent means no deadline.
    pub default_timeout_ms: Option<u64>,
    /// Used only when the request's `max_retries` is `None`; absent means no retries.
    pub default_max_retries: Option<u32>,
    pub extra_headers: HashMap<String, String>,
}

impl fmt::Debug for ProviderSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names: Vec<&str> = self.extra_headers.keys().map(String::as_str).collect();
        f.debug_struct("ProviderSettings")
            .field("base_url", &redacted_url(&self.base_url))
            .field("chat_protocol", &self.chat_protocol)
            .field("api_key", &self.api_key)
            .field("default_timeout_ms", &self.default_timeout_ms)
            .field("default_max_retries", &self.default_max_retries)
            .field("extra_header_names", &header_names)
            .finish()
    }
}

/// Default environment-variable fallback for a built-in provider kind (`LLM-API-02`).
pub(crate) fn default_api_key_env(kind: &str) -> Option<&'static str> {
    match kind {
        "openai" => Some("OPENAI_API_KEY"),
        "anthropic" => Some("ANTHROPIC_API_KEY"),
        "deepseek_responses" => Some("DEEPSEEK_API_KEY"),
        _ => None,
    }
}

/// Built-in base URL fallback; `"openai_compat"` intentionally has none.
pub(crate) fn default_base_url(kind: &str) -> Option<&'static str> {
    match kind {
        "openai" => Some("https://api.openai.com/v1"),
        "anthropic" => Some("https://api.anthropic.com/v1"),
        "deepseek_responses" => Some("https://api.deepseek.com"),
        _ => None,
    }
}

/// Whether the compiled feature set can serve `kind` (`LLM-API-01`).
pub(crate) fn kind_enabled(kind: &str) -> bool {
    match kind {
        "openai" => cfg!(feature = "openai"),
        "anthropic" => cfg!(feature = "anthropic"),
        "openai_compat" => cfg!(feature = "openai-compat"),
        "deepseek_responses" => cfg!(feature = "openai-compat"),
        _ => false,
    }
}

fn known_kind(kind: &str) -> bool {
    matches!(kind, "openai" | "anthropic" | "openai_compat" | "deepseek_responses")
}

/// Validates the whole `"llm_providers"` section, returning a human-readable rejection reason.
///
/// Spec: LLM-API-01 (hook `config.validate`), LLM-ACC-04
pub(crate) fn validate_config(config: &LlmProvidersConfig) -> Result<(), String> {
    // Deterministic validation order so the reported reason is reproducible.
    let mut entries: Vec<(&String, &ProviderEntryConfig)> = config.providers.iter().collect();
    entries.sort_by(|left, right| left.0.cmp(right.0));
    for (provider_id, entry) in entries {
        if provider_id.trim().is_empty() {
            return Err("provider ids must not be empty".to_string());
        }
        let kind = entry.kind.as_str();
        if !known_kind(kind) {
            return Err(format!(
                "provider '{provider_id}': unsupported kind '{kind}'; expected openai, anthropic, openai_compat, or deepseek_responses"
            ));
        }
        if !kind_enabled(kind) {
            return Err(format!(
                "provider '{provider_id}': kind '{kind}' is not enabled in this build"
            ));
        }
        if entry.chat_protocol.is_some() && kind != "openai_compat" {
            return Err(format!(
                "provider '{provider_id}': chat_protocol is only valid for kind \"openai_compat\""
            ));
        }
        if let Some(chat_protocol) = entry.chat_protocol.as_deref() {
            if !matches!(chat_protocol, "generic" | "deepseek" | "kimi") {
                return Err(format!(
                    "provider '{provider_id}': unsupported chat_protocol '{chat_protocol}'; expected \"generic\", \"deepseek\", or \"kimi\""
                ));
            }
        }
        if entry
            .native_context_scope
            .as_deref()
            .is_some_and(|scope| scope.trim().is_empty())
        {
            return Err(format!(
                "provider '{provider_id}': native_context_scope must not be empty"
            ));
        }
        if entry
            .prompt_cache
            .as_ref()
            .is_some_and(|policy| policy.scope.trim().is_empty())
        {
            return Err(format!(
                "provider '{provider_id}': prompt_cache.scope must not be empty"
            ));
        }

        match &entry.base_url {
            Some(base_url) => validate_base_url(provider_id, base_url)?,
            None if kind == "openai_compat" => {
                return Err(format!(
                    "provider '{provider_id}': kind \"openai_compat\" requires an explicit base_url"
                ));
            }
            None => {}
        }
        if entry.default_timeout_ms == Some(0) {
            return Err(format!(
                "provider '{provider_id}': default_timeout_ms must be greater than zero"
            ));
        }
        if let Some(name) = &entry.api_key_env {
            if name.trim().is_empty() {
                return Err(format!("provider '{provider_id}': api_key_env must not be empty"));
            }
        }
        if let Some(api_key) = &entry.api_key {
            if api_key.trim().is_empty() {
                return Err(format!("provider '{provider_id}': api_key must not be empty"));
            }
        }
        for (name, value) in &entry.extra_headers {
            reqwest::header::HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
                format!("provider '{provider_id}': invalid extra header name '{name}'")
            })?;
            reqwest::header::HeaderValue::from_str(value).map_err(|_| {
                format!(
                    "provider '{provider_id}': invalid value for extra header '{name}'"
                )
            })?;
        }
    }
    Ok(())
}

/// Validates one base URL as an absolute `http`/`https` endpoint (`LLM-ACC-04`).
pub(crate) fn validate_base_url(provider_id: &str, base_url: &str) -> Result<(), String> {
    let url = reqwest::Url::parse(base_url).map_err(|error| {
        format!("provider '{provider_id}': invalid base_url: {error}")
    })?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(format!(
            "provider '{provider_id}': base_url must use the http or https scheme"
        ));
    }
    if url.host_str().is_none() {
        return Err(format!(
            "provider '{provider_id}': base_url is missing a host"
        ));
    }
    Ok(())
}

/// Resolves every configured entry's owner-static duration field over the raw section before
/// ordinary numeric deserialization. The snapshot itself is never mutated.
pub(crate) fn resolve_section(
    snapshot: &rcode_core::ConfigSnapshot,
) -> CoreResult<LlmProvidersConfig> {
    let Some(section) = snapshot.raw_section(CONFIG_NAMESPACE) else {
        return Ok(LlmProvidersConfig::default());
    };
    let mut resolved = section.clone();
    if let Some(providers) = resolved
        .get_mut("providers")
        .and_then(Value::as_object_mut)
    {
        let resolver = DurationResolver::new(DurationUnit::Milliseconds);
        for entry in providers.values_mut() {
            let Some(entry) = entry.as_object_mut() else {
                continue;
            };
            let Some(value) = entry.get(DEFAULT_TIMEOUT_FIELD) else {
                continue;
            };
            // Explicit `null` remains `None`; only supplied values are resolved.
            if value.is_null() {
                continue;
            }
            let milliseconds = resolver
                .resolve(value, DEFAULT_TIMEOUT_FIELD)
                .map_err(CoreError::from)?;
            entry.insert(DEFAULT_TIMEOUT_FIELD.to_string(), Value::from(milliseconds));
        }
    }
    serde_json::from_value(resolved).map_err(|error| {
        CoreError::Config(format!(
            "invalid configuration section '{CONFIG_NAMESPACE}': {error}"
        ))
    })
}

/// Loads and validates the current namespace section from a configuration snapshot.
pub(crate) fn load_config(
    snapshot: &rcode_core::ConfigSnapshot,
) -> CoreResult<LlmProvidersConfig> {
    let config = resolve_section(snapshot)?;
    validate_config(&config).map_err(CoreError::Config)?;
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::{
        default_api_key_env, default_base_url, kind_enabled, resolve_section, ApiKeySource,
        EnvSource,
    };
    use rcode_core::{ConfigDocument, ConfigValidationPayload, HookOutcome, Scope};
    use secrecy::SecretString;
    use serde_json::{json, Value};
    use std::collections::HashMap;

    struct TestEnv(HashMap<String, String>);

    impl EnvSource for TestEnv {
        fn get(&self, name: &str) -> Option<String> {
            self.0
                .get(name)
                .cloned()
                .filter(|value| !value.is_empty())
        }
    }

    fn snapshot(value: Value) -> rcode_core::ConfigSnapshot {
        let mut document = ConfigDocument::new();
        document.insert(crate::CONFIG_NAMESPACE.to_string(), value);
        Scope::new_root(document).config().as_ref().clone()
    }

    #[test]
    fn provider_timeout_string_resolves_without_mutating_the_raw_snapshot() {
        let snapshot = snapshot(json!({
            "providers": {
                "openai": {
                    "kind": "openai",
                    "default_timeout_ms": "2m",
                },
                "omitted": { "kind": "openai" },
                "nullable": { "kind": "openai", "default_timeout_ms": null },
            }
        }));
        let config = resolve_section(&snapshot).expect("valid duration string");
        assert_eq!(
            config.providers["openai"].default_timeout_ms,
            Some(120_000)
        );
        assert_eq!(config.providers["omitted"].default_timeout_ms, None);
        assert_eq!(config.providers["nullable"].default_timeout_ms, None);
        assert_eq!(
            snapshot.raw_section(crate::CONFIG_NAMESPACE).expect("raw section")["providers"]
                ["openai"]["default_timeout_ms"],
            json!("2m")
        );
    }

    #[test]
    fn provider_timeout_integer_is_preserved() {
        let snapshot = snapshot(json!({
            "providers": { "openai": { "kind": "openai", "default_timeout_ms": 250 } }
        }));
        let config = resolve_section(&snapshot).expect("integer duration");
        assert_eq!(config.providers["openai"].default_timeout_ms, Some(250));
    }

    #[test]
    fn invalid_provider_timeout_forms_are_rejected() {
        for value in [
            json!("1.5s"),
            json!("1 s"),
            json!("+1s"),
            json!("1e3ms"),
            json!("1ms2s"),
            json!("1000"),
            json!("1w"),
            json!(-1),
        ] {
            let rendered = value.clone();
            let snapshot = snapshot(json!({
                "providers": { "openai": { "kind": "openai", "default_timeout_ms": value } }
            }));
            assert!(
                resolve_section(&snapshot).is_err(),
                "value must be rejected: {rendered}"
            );
        }
    }

    #[tokio::test]
    async fn validate_hook_rejects_invalid_timeout_with_a_value_free_reason() {
        let current = Scope::new_root(ConfigDocument::new()).config();
        let candidate = snapshot(json!({
            "providers": { "openai": { "kind": "openai", "default_timeout_ms": "1.5s" } }
        }));
        let mut payload = ConfigValidationPayload {
            current,
            candidate: std::sync::Arc::new(candidate),
            changed_sections: vec![crate::CONFIG_NAMESPACE.to_string()],
            rejection_reason: None,
        };
        let hook_scope = Scope::new_root(ConfigDocument::new());
        let outcome = crate::validate_hook(&hook_scope, &mut payload)
            .await
            .expect("hook must not return an arbitrary error");
        assert_eq!(outcome, HookOutcome::ShortCircuit);
        let reason = payload.rejection_reason.expect("rejection reason");
        assert!(reason.contains("default_timeout_ms"));
        assert!(reason.contains("invalid_syntax"));
        assert!(!reason.contains("1.5s"));
    }

    #[test]
    fn absent_section_resolves_to_no_providers() {
        let snapshot = Scope::new_root(ConfigDocument::new()).config();
        let config = resolve_section(&snapshot).expect("absent section");
        assert!(config.providers.is_empty());
        assert_eq!(serde_json::to_value(&config).unwrap(), json!({ "providers": {} }));
    }

    #[test]
    fn env_then_secret_prefers_nonempty_env_and_falls_back_when_unset_or_empty() {
        let source = ApiKeySource::EnvThenSecret {
            env: "CUSTOM_API_KEY".to_string(),
            secret: SecretString::from("inline-secret".to_string()),
        };
        assert_eq!(source.env_name(), Some("CUSTOM_API_KEY"));

        let env = TestEnv(HashMap::from([(
            "CUSTOM_API_KEY".to_string(),
            "environment-secret".to_string(),
        )]));
        assert_eq!(source.resolve(&env), Some("environment-secret".to_string()));

        let unset = TestEnv(HashMap::new());
        assert_eq!(source.resolve(&unset), Some("inline-secret".to_string()));

        let empty = TestEnv(HashMap::from([(
            "CUSTOM_API_KEY".to_string(),
            String::new(),
        )]));
        assert_eq!(source.resolve(&empty), Some("inline-secret".to_string()));
    }

    #[test]
    fn built_in_kind_defaults_are_explicit() {
        assert_eq!(default_api_key_env("openai"), Some("OPENAI_API_KEY"));
        assert_eq!(default_api_key_env("anthropic"), Some("ANTHROPIC_API_KEY"));
        assert_eq!(default_api_key_env("openai_compat"), None);
        assert_eq!(
            default_api_key_env("deepseek_responses"),
            Some("DEEPSEEK_API_KEY")
        );

        assert_eq!(default_base_url("openai"), Some("https://api.openai.com/v1"));
        assert_eq!(default_base_url("anthropic"), Some("https://api.anthropic.com/v1"));
        assert_eq!(default_base_url("openai_compat"), None);
        assert_eq!(
            default_base_url("deepseek_responses"),
            Some("https://api.deepseek.com")
        );

        assert_eq!(kind_enabled("openai"), cfg!(feature = "openai"));
        assert_eq!(kind_enabled("anthropic"), cfg!(feature = "anthropic"));
        assert_eq!(kind_enabled("openai_compat"), cfg!(feature = "openai-compat"));
        assert_eq!(
            kind_enabled("deepseek_responses"),
            cfg!(feature = "openai-compat")
        );
        assert!(!kind_enabled("unknown"));
    }
}
