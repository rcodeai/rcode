//! Redacted credential sources plus hot-reloadable provider configuration validation.
//!
//! Spec: LLM-API-02, LLM-EXC-03, LLM-ACC-01

use crate::CONFIG_NAMESPACE;
use rcode_core::{CoreError, CoreResult, DurationResolver, DurationUnit};
use secrecy::SecretString;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat", test))]
use secrecy::ExposeSecret;
use serde::de::{self, MapAccess, Visitor};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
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
    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat", test))]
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
    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat", test))]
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

/// Readable-thinking source selection for OpenAI Responses reasoning items.
///
/// This policy affects only which supported plaintext source is displayed; it does not change
/// provider requests or native continuation payloads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThinkingSource {
    /// Stream reasoning text as soon as it arrives; do not switch to a later summary.
    #[default]
    LiveFirst,
    /// Prefer a nonempty summary and defer reasoning text until the item closes.
    PreferSummary,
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
    /// OpenAI Responses readable-thinking source; omission or null uses `live_first`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_source: Option<ThinkingSource>,
    /// Optional nonsecret routing/account identity used to scope native continuation.
    /// Omission disables native continuation; the label is intentionally absent from `Debug`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_context_scope: Option<String>,
    /// Optional provider prompt-cache policy; omission keeps existing wire behavior.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_cache: Option<PromptCacheConfig>,
    /// Automatic model discovery override; `None` defers to provider eligibility policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_discover: Option<bool>,
    /// Public-safe model metadata supplied manually; an empty list is the default.
    #[serde(default)]
    pub models: Vec<rcode_protocol::ProviderModelInfo>,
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
            .field("thinking_source", &self.thinking_source)
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("default_timeout_ms", &self.default_timeout_ms)
            .field("default_max_retries", &self.default_max_retries)
            .field("extra_header_names", &header_names)
            .field("prompt_cache", &self.prompt_cache)
            .finish()
    }
}

impl ProviderEntryConfig {
    /// Returns the configured manual rows for initial catalog publication.
    pub(crate) fn catalog_models(&self) -> Vec<rcode_protocol::ProviderModelInfo> {
        self.models.clone()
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
    /// Resolved OpenAI Responses readable-thinking source policy.
    pub thinking_source: ThinkingSource,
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
            .field("thinking_source", &self.thinking_source)
            .field("api_key", &self.api_key)
            .field("default_timeout_ms", &self.default_timeout_ms)
            .field("default_max_retries", &self.default_max_retries)
            .field("extra_header_names", &header_names)
            .finish()
    }
}


/// Validates manual catalog rows without normalizing identifiers or allocating copies.
fn validate_catalog_models(
    provider_id: &str,
    models: &[rcode_protocol::ProviderModelInfo],
) -> Result<(), String> {
    let mut ids = HashSet::with_capacity(models.len());
    for (index, model) in models.iter().enumerate() {
        if model.id.is_empty() || model.id.chars().any(char::is_control) {
            return Err(format!(
                "provider '{provider_id}': models[{index}].id must be nonempty and contain no control characters"
            ));
        }
        if !ids.insert(model.id.as_str()) {
            return Err(format!(
                "provider '{provider_id}': models[{index}].id duplicates another model id"
            ));
        }
        if model
            .display_name
            .as_deref()
            .is_some_and(|name| name.chars().any(char::is_control))
        {
            return Err(format!(
                "provider '{provider_id}': models[{index}].display_name must not contain control characters"
            ));
        }
        if model.context_window == Some(0) {
            return Err(format!(
                "provider '{provider_id}': models[{index}].context_window must be greater than zero"
            ));
        }
        if model.max_output_tokens == Some(0) {
            return Err(format!(
                "provider '{provider_id}': models[{index}].max_output_tokens must be greater than zero"
            ));
        }
    }
    Ok(())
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
        let Some(descriptor) = crate::provider_kind_descriptor(kind) else {
            let expected = crate::provider_kind_names().collect::<Vec<_>>().join(", ");
            return Err(format!(
                "provider '{provider_id}': unsupported kind '{kind}'; expected {expected}"
            ));
        };
        if !descriptor.enabled() {
            return Err(format!(
                "provider '{provider_id}': kind '{kind}' requires feature '{}' which is not enabled in this build",
                descriptor.feature()
            ));
        }
        if entry.thinking_source.is_some() && kind != "openai" {
            return Err(format!(
                "provider '{provider_id}': thinking_source is only valid for kind \"openai\""
            ));
        }
        if entry.chat_protocol.is_some() && !descriptor.supports_chat_protocol() {
            return Err(format!(
                "provider '{provider_id}': chat_protocol is only valid for kind \"{}\"",
                descriptor.kind()
            ));
        }
        if let Some(chat_protocol) = entry.chat_protocol.as_deref() {
            if !descriptor.supports_chat_protocol_value(chat_protocol) {
                let expected = descriptor
                    .chat_protocols()
                    .iter()
                    .map(|value| format!("\"{value}\""))
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(format!(
                    "provider '{provider_id}': unsupported chat_protocol '{chat_protocol}'; expected {expected}"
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

        validate_catalog_models(provider_id, &entry.models)?;

        match &entry.base_url {
            Some(base_url) => validate_base_url(provider_id, base_url)?,
            None if descriptor.requires_explicit_base_url() => {
                return Err(format!(
                    "provider '{provider_id}': kind \"{kind}\" requires an explicit base_url"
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

/// Resolves owner-static durations over one raw provider section without mutating it.
pub(crate) fn resolve_section_value(section: Option<&Value>) -> CoreResult<LlmProvidersConfig> {
    let Some(section) = section else {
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

#[cfg(test)]
mod tests {
    use super::{resolve_section_value, validate_catalog_models, ApiKeySource, EnvSource};
    use rcode_core::{ConfigDocument, Scope};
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
        let config = resolve_section_value(snapshot.raw_section(crate::CONFIG_NAMESPACE))
            .expect("valid duration string");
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
        let config = resolve_section_value(snapshot.raw_section(crate::CONFIG_NAMESPACE))
            .expect("integer duration");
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
                resolve_section_value(snapshot.raw_section(crate::CONFIG_NAMESPACE)).is_err(),
                "value must be rejected: {rendered}"
            );
        }
    }

    #[test]
    fn invalid_timeout_resolution_rejects_with_a_value_free_error() {
        let candidate = snapshot(json!({
            "providers": { "openai": { "kind": "openai", "default_timeout_ms": "1.5s" } }
        }));
        let error = resolve_section_value(candidate.raw_section(crate::CONFIG_NAMESPACE))
            .expect_err("invalid duration is rejected");
        let reason = error.to_string();
        assert!(reason.contains("default_timeout_ms"));
        assert!(reason.contains("invalid_syntax"));
        assert!(!reason.contains("1.5s"));
    }

    #[test]
    fn absent_section_resolves_to_no_providers() {
        let snapshot = Scope::new_root(ConfigDocument::new()).config();
        let config = resolve_section_value(snapshot.raw_section(crate::CONFIG_NAMESPACE))
            .expect("absent section");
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
        let openai = crate::provider_kind_descriptor("openai").expect("OpenAI descriptor");
        let anthropic =
            crate::provider_kind_descriptor("anthropic").expect("Anthropic descriptor");
        let compat =
            crate::provider_kind_descriptor("openai_compat").expect("compat descriptor");
        let deepseek = crate::provider_kind_descriptor("deepseek_responses")
            .expect("DeepSeek descriptor");

        assert_eq!(openai.default_api_key_env(), Some("OPENAI_API_KEY"));
        assert_eq!(anthropic.default_api_key_env(), Some("ANTHROPIC_API_KEY"));
        assert_eq!(compat.default_api_key_env(), None);
        assert_eq!(deepseek.default_api_key_env(), Some("DEEPSEEK_API_KEY"));

        assert_eq!(openai.default_base_url(), Some("https://api.openai.com/v1"));
        assert_eq!(
            anthropic.default_base_url(),
            Some("https://api.anthropic.com/v1")
        );
        assert_eq!(compat.default_base_url(), None);
        assert_eq!(
            deepseek.default_base_url(),
            Some("https://api.deepseek.com")
        );

        assert_eq!(openai.feature(), "openai");
        assert_eq!(anthropic.feature(), "anthropic");
        assert_eq!(compat.feature(), "openai-compat");
        assert_eq!(deepseek.feature(), "openai-compat");
        assert_eq!(openai.enabled(), cfg!(feature = "openai"));
        assert_eq!(anthropic.enabled(), cfg!(feature = "anthropic"));
        assert_eq!(compat.enabled(), cfg!(feature = "openai-compat"));
        assert_eq!(deepseek.enabled(), cfg!(feature = "openai-compat"));
        assert!(crate::provider_kind_descriptor("unknown").is_none());
    }
    fn model_metadata(id: &str) -> rcode_protocol::ProviderModelInfo {
        rcode_protocol::ProviderModelInfo {
            id: id.to_string(),
            display_name: None,
            context_window: None,
            max_output_tokens: None,
            thinking_levels: None,
            vision: None,
            tool_calling: None,
        }
    }

    #[test]
    fn provider_model_config_defaults_and_projects_manual_catalog_rows() {
        let config = resolve_section_value(Some(&json!({
            "providers": { "openai": { "kind": "openai" } }
        })))
        .expect("provider defaults");
        let entry = &config.providers["openai"];
        assert_eq!(entry.auto_discover, None);
        assert!(entry.models.is_empty());
        assert!(entry.catalog_models().is_empty());

        let serialized = serde_json::to_value(&config).expect("serialize provider defaults");
        assert!(serialized["providers"]["openai"]
            .get("auto_discover")
            .is_none());
        assert_eq!(serialized["providers"]["openai"]["models"], json!([]));

        let config = resolve_section_value(Some(&json!({
            "providers": {
                "custom": {
                    "kind": "openai",
                    "auto_discover": false,
                    "models": [{
                        "id": " model ",
                        "display_name": "Manual model",
                        "context_window": 128000,
                        "thinking_levels": ["low", "high", "custom-effort", "LOW"],
                        "vision": true
                    }]
                }
            }
        })))
        .expect("manual model metadata");
        let entry = &config.providers["custom"];
        assert_eq!(entry.auto_discover, Some(false));
        assert_eq!(
            entry.catalog_models(),
            vec![rcode_protocol::ProviderModelInfo {
                id: " model ".to_string(),
                display_name: Some("Manual model".to_string()),
                context_window: Some(128000),
                max_output_tokens: None,
                thinking_levels: Some(vec![
                    rcode_protocol::ThinkingLevel::Low,
                    rcode_protocol::ThinkingLevel::High,
                    rcode_protocol::ThinkingLevel::Custom("custom-effort".to_string()),
                    rcode_protocol::ThinkingLevel::Custom("LOW".to_string()),
                ]),
                vision: Some(true),
                tool_calling: None,
            }]
        );
    }

    #[test]
    fn provider_model_config_rejects_unknown_fields_and_invalid_levels() {
        for model in [
            json!({"id": "model", "unknown_metadata": true}),
            json!({"id": "model", "thinking_levels": [""]}),
            json!({"id": "model", "thinking_levels": ["bad level"]}),
            json!({"id": "model", "thinking_levels": ["bad:level"]}),
            json!({"id": "model", "thinking_levels": ["bad,level"]}),
        ] {
            let config = json!({
                "providers": {
                    "custom": { "kind": "openai", "models": [model] }
                }
            });
            assert!(
                resolve_section_value(Some(&config)).is_err(),
                "invalid manual model metadata must be rejected"
            );
        }
    }

    #[test]
    fn manual_model_validation_rejects_invalid_ids_metadata_and_limits() {
        let empty_id = model_metadata("");
        let mut control_id = model_metadata("model");
        control_id.id.push('\u{7}');
        let mut control_display_name = model_metadata("model");
        control_display_name.display_name = Some("bad\nname".to_string());
        let mut zero_context_window = model_metadata("model");
        zero_context_window.context_window = Some(0);
        let mut zero_max_output_tokens = model_metadata("model");
        zero_max_output_tokens.max_output_tokens = Some(0);
        let duplicate_ids = vec![model_metadata("same"), model_metadata("same")];
        let invalid_cases = [
            ("empty id", vec![empty_id]),
            ("control character in id", vec![control_id]),
            ("duplicate ids", duplicate_ids),
            ("control character in display name", vec![control_display_name]),
            ("zero context window", vec![zero_context_window]),
            ("zero output limit", vec![zero_max_output_tokens]),
        ];

        for (case, models) in invalid_cases {
            assert!(
                validate_catalog_models("provider", &models).is_err(),
                "{case} must be rejected"
            );
        }
        assert!(validate_catalog_models("provider", &[model_metadata("valid")]).is_ok());
    }

}
