//! Redacted credential sources plus hot-reloadable provider configuration validation.
//!
//! Spec: LLM-API-02, LLM-EXC-03, LLM-ACC-01

use crate::CONFIG_NAMESPACE;
use rcode_core::{
    ConfigDiagnostic, ConfigValueErrorKind, CoreError, CoreResult, CountResolver, DurationResolver,
    DurationUnit,
};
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
    /// Nonsecret account and route authority scope label used for prompt caching.
    pub scope: String,
    /// Opts into explicit cache-write markers on eligible first-party endpoints.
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
    /// Explicit per-provider opt-in to native tool append wire mechanisms; default off.
    #[serde(default)]
    pub native_tool_append: bool,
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
            .field("native_tool_append", &self.native_tool_append)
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
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct LlmProvidersConfig {
    /// Physical provider entries keyed by routing provider ID.
    #[serde(default)]
    pub providers: HashMap<String, ProviderEntryConfig>,
    /// Shared quota observation reuse interval in seconds (`LLM-API-01`).
    #[serde(default = "default_usage_cache_secs")]
    pub usage_cache_secs: u64,
}

pub(crate) fn default_usage_cache_secs() -> u64 {
    60
}

impl Default for LlmProvidersConfig {
    fn default() -> Self {
        Self { providers: HashMap::new(), usage_cache_secs: default_usage_cache_secs() }
    }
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
    /// Explicit per-entry native tool append mechanism opt-in; defaults to off.
    pub native_tool_append: bool,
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
            .field("native_tool_append", &self.native_tool_append)
            .field("api_key", &self.api_key)
            .field("default_timeout_ms", &self.default_timeout_ms)
            .field("default_max_retries", &self.default_max_retries)
            .field("extra_header_names", &header_names)
            .finish()
    }
}


fn diagnostic(
    field: &'static str,
    code: &'static str,
    guidance: &'static str,
) -> ConfigDiagnostic {
    ConfigDiagnostic::new(CONFIG_NAMESPACE, field, code, guidance)
}

fn duration_guidance(kind: ConfigValueErrorKind) -> &'static str {
    match kind {
        ConfigValueErrorKind::InvalidType => {
            "use an integer or a duration string with ms, s, m, h, or d"
        }
        ConfigValueErrorKind::InvalidSyntax => {
            "write durations as digits followed by ms, s, m, h, or d"
        }
        ConfigValueErrorKind::UnsupportedUnit => "use one of the duration units ms, s, m, h, or d",
        ConfigValueErrorKind::InvalidValue => "use a nonnegative integer duration",
        ConfigValueErrorKind::MissingHome => "use a duration without home expansion",
        ConfigValueErrorKind::Overflow => "use a duration that fits in milliseconds",
        ConfigValueErrorKind::InexactConversion => {
            "use a duration exactly representable in milliseconds"
        }
    }
}

fn count_guidance(kind: ConfigValueErrorKind) -> &'static str {
    match kind {
        ConfigValueErrorKind::InvalidType => {
            "use a positive integer or a count string with k, m, g, or t"
        }
        ConfigValueErrorKind::InvalidSyntax => {
            "write counts as digits (optional decimal) followed by k, m, g, or t"
        }
        ConfigValueErrorKind::UnsupportedUnit => "use one of the count units k, m, g, or t",
        ConfigValueErrorKind::InvalidValue => "use an integer greater than zero",
        ConfigValueErrorKind::MissingHome => "use a token count without home expansion",
        ConfigValueErrorKind::Overflow => "use a token count that fits in u64",
        ConfigValueErrorKind::InexactConversion => {
            "use a count exactly representable as integer tokens"
        }
    }
}

fn feature_guidance(feature: &'static str) -> &'static str {
    match feature {
        "openai" => "enable the \"openai\" Cargo feature or remove the provider",
        "anthropic" => "enable the \"anthropic\" Cargo feature or remove the provider",
        "openai-compat" => "enable the \"openai-compat\" Cargo feature or remove the provider",
        _ => "enable the Cargo feature for this provider kind or remove the provider",
    }
}

/// Validates manual catalog rows without normalizing identifiers or allocating copies.
fn validate_catalog_models(
    models: &[rcode_protocol::ProviderModelInfo],
) -> Result<(), ConfigDiagnostic> {
    let mut ids = HashSet::with_capacity(models.len());
    for model in models {
        if model.id.is_empty() {
            return Err(diagnostic(
                "models.id",
                "empty",
                "use a non-empty model ID",
            ));
        }
        if model.id.chars().any(char::is_control) {
            return Err(diagnostic(
                "models.id",
                "control_character",
                "remove control characters from the model ID",
            ));
        }
        if !ids.insert(model.id.as_str()) {
            return Err(diagnostic(
                "models.id",
                "duplicate",
                "use unique model IDs within a provider",
            ));
        }
        if model
            .display_name
            .as_deref()
            .is_some_and(|name| name.chars().any(char::is_control))
        {
            return Err(diagnostic(
                "models.display_name",
                "control_character",
                "remove control characters from display_name",
            ));
        }
        if model.context_window == Some(0) {
            return Err(diagnostic(
                "models.context_window",
                "range",
                "use an integer greater than zero",
            ));
        }
        if model.max_output_tokens == Some(0) {
            return Err(diagnostic(
                "models.max_output_tokens",
                "range",
                "use an integer greater than zero",
            ));
        }
    }
    Ok(())
}

/// Validates the whole `"llm_providers"` section (`LLM-API-02`, LLM-ACC-04).
pub(crate) fn validate_config(config: &LlmProvidersConfig) -> Result<(), ConfigDiagnostic> {
    // Deterministic validation order so the reported diagnostic is reproducible.
    let mut entries: Vec<(&String, &ProviderEntryConfig)> = config.providers.iter().collect();
    entries.sort_by(|left, right| left.0.cmp(right.0));
    for (provider_id, entry) in entries {
        if provider_id.trim().is_empty() {
            return Err(diagnostic(
                "providers",
                "empty",
                "use a non-empty provider ID as each map key",
            ));
        }
        let kind = entry.kind.as_str();
        let Some(descriptor) = crate::provider_kind_descriptor(kind) else {
            return Err(diagnostic(
                "kind",
                "unsupported_kind",
                "set kind to \"openai\", \"anthropic\", \"openai_compat\", or \"deepseek_responses\"",
            ));
        };
        if !descriptor.enabled() {
            return Err(diagnostic(
                "kind",
                "feature_disabled",
                feature_guidance(descriptor.feature()),
            ));
        }
        if entry.thinking_source.is_some() && kind != "openai" {
            return Err(diagnostic(
                "thinking_source",
                "kind_restricted",
                "use thinking_source only with kind \"openai\" or remove it",
            ));
        }
        if entry.native_tool_append && !matches!(kind, "anthropic" | "openai") {
            return Err(diagnostic(
                "native_tool_append",
                "kind_restricted",
                "enable native_tool_append only with kind \"anthropic\" or \"openai\"",
            ));
        }
        if entry.chat_protocol.is_some() && !descriptor.supports_chat_protocol() {
            return Err(diagnostic(
                "chat_protocol",
                "kind_restricted",
                "use chat_protocol only with kind \"openai_compat\" or remove it",
            ));
        }
        if let Some(chat_protocol) = entry.chat_protocol.as_deref() {
            if !descriptor.supports_chat_protocol_value(chat_protocol) {
                return Err(diagnostic(
                    "chat_protocol",
                    "invalid_value",
                    "use \"generic\", \"deepseek\", or \"kimi\" for chat_protocol",
                ));
            }
        }
        if entry
            .native_context_scope
            .as_deref()
            .is_some_and(|scope| scope.trim().is_empty())
        {
            return Err(diagnostic(
                "native_context_scope",
                "empty",
                "use a non-empty stable label or remove native_context_scope",
            ));
        }
        if entry
            .prompt_cache
            .as_ref()
            .is_some_and(|policy| policy.scope.trim().is_empty())
        {
            return Err(diagnostic(
                "prompt_cache.scope",
                "empty",
                "use a non-empty stable scope or remove prompt_cache",
            ));
        }

        validate_catalog_models(&entry.models)?;

        match &entry.base_url {
            Some(base_url) => validate_base_url(base_url)?,
            None if descriptor.requires_explicit_base_url() => {
                return Err(diagnostic(
                    "base_url",
                    "required",
                    "set base_url for kind \"openai_compat\"",
                ));
            }
            None => {}
        }
        if entry.default_timeout_ms == Some(0) {
            return Err(diagnostic(
                "default_timeout_ms",
                "range",
                "use an integer greater than zero",
            ));
        }
        if let Some(name) = &entry.api_key_env {
            if name.trim().is_empty() {
                return Err(diagnostic(
                    "api_key_env",
                    "empty",
                    "use a non-empty environment variable name or remove api_key_env",
                ));
            }
        }
        if let Some(api_key) = &entry.api_key {
            if api_key.trim().is_empty() {
                return Err(diagnostic(
                    "api_key",
                    "empty",
                    "provide a non-empty api_key or remove api_key",
                ));
            }
        }
        for (name, value) in &entry.extra_headers {
            reqwest::header::HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
                diagnostic(
                    "extra_headers",
                    "invalid_header_name",
                    "use valid HTTP header names",
                )
            })?;
            reqwest::header::HeaderValue::from_str(value).map_err(|_| {
                diagnostic(
                    "extra_headers",
                    "invalid_header_value",
                    "use valid HTTP header values",
                )
            })?;
        }
    }
    Ok(())
}

/// Validates one base URL as an absolute `http`/`https` endpoint (`LLM-ACC-04`).
pub(crate) fn validate_base_url(base_url: &str) -> Result<(), ConfigDiagnostic> {
    let url = reqwest::Url::parse(base_url).map_err(|_| {
        diagnostic(
            "base_url",
            "invalid_url",
            "use an absolute http or https URL",
        )
    })?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(diagnostic(
            "base_url",
            "invalid_scheme",
            "use an http or https URL",
        ));
    }
    if url.host_str().is_none() {
        return Err(diagnostic(
            "base_url",
            "missing_host",
            "include a host in base_url",
        ));
    }
    Ok(())
}

fn diagnose_option_string(
    entry: &serde_json::Map<String, Value>,
    field: &'static str,
    guidance: &'static str,
) -> Option<ConfigDiagnostic> {
    match entry.get(field) {
        None | Some(Value::Null | Value::String(_)) => None,
        Some(_) => Some(diagnostic(field, "invalid_type", guidance)),
    }
}

fn diagnose_optional_u64(
    entry: &serde_json::Map<String, Value>,
    field: &'static str,
) -> Option<ConfigDiagnostic> {
    let Some(value) = entry.get(field) else { return None };
    if value.is_null() {
        return None;
    }
    match CountResolver::new().resolve(value, field) {
        Ok(tokens) if tokens > 0 => None,
        Ok(_) => Some(diagnostic(field, "invalid_value", "use an integer greater than zero")),
        Err(error) => Some(diagnostic(field, error.kind().code(), count_guidance(error.kind()))),
    }
}

fn diagnose_bool_field(
    entry: &serde_json::Map<String, Value>,
    field: &'static str,
    guidance: &'static str,
) -> Option<ConfigDiagnostic> {
    match entry.get(field) {
        None | Some(Value::Null | Value::Bool(_)) => None,
        Some(_) => Some(diagnostic(field, "invalid_type", guidance)),
    }
}

fn diagnose_model(model: &Value) -> Option<ConfigDiagnostic> {
    let Value::Object(model) = model else {
        return Some(diagnostic(
            "models",
            "invalid_type",
            "configure each model as a metadata table",
        ));
    };
    const ALLOWED: &[&str] = &[
        "id",
        "display_name",
        "context_window",
        "max_output_tokens",
        "thinking_levels",
        "vision",
        "tool_calling",
    ];
    if model.keys().any(|key| !ALLOWED.contains(&key.as_str())) {
        return Some(diagnostic(
            "models",
            "unknown_field",
            "use only id, display_name, context_window, max_output_tokens, thinking_levels, vision, and tool_calling in model entries",
        ));
    }
    match model.get("id") {
        None => {
            return Some(diagnostic(
                "models.id",
                "required",
                "set a non-empty id for each model",
            ))
        }
        Some(Value::String(_)) => {}
        Some(_) => {
            return Some(diagnostic(
                "models.id",
                "invalid_type",
                "set a string id for each model",
            ))
        }
    }
    if let Some(value) = model.get("display_name") {
        if !value.is_null() && !value.is_string() {
            return Some(diagnostic(
                "models.display_name",
                "invalid_type",
                "use a string or null for display_name",
            ));
        }
    }
    if let Some(error) = diagnose_optional_u64(model, "context_window") {
        return Some(error);
    }
    if let Some(error) = diagnose_optional_u64(model, "max_output_tokens") {
        return Some(error);
    }
    if let Some(value) = model.get("thinking_levels") {
        match value {
            Value::Null => {}
            Value::Array(levels) => {
                for level in levels {
                    let Some(token) = level.as_str() else {
                        return Some(diagnostic(
                            "models.thinking_levels",
                            "invalid_type",
                            "use an array of thinking level strings",
                        ));
                    };
                    if rcode_protocol::ThinkingLevel::parse(token).is_none() {
                        return Some(diagnostic(
                            "models.thinking_levels",
                            "invalid_value",
                            "use valid built-in or custom thinking level tokens",
                        ));
                    }
                }
            }
            _ => {
                return Some(diagnostic(
                    "models.thinking_levels",
                    "invalid_type",
                    "use an array of thinking level strings",
                ))
            }
        }
    }
    for field in ["vision", "tool_calling"] {
        if let Some(value) = model.get(field) {
            if !value.is_null() && !value.is_boolean() {
                return Some(diagnostic(
                    field,
                    "invalid_type",
                    "use true, false, or null for capability flags",
                ));
            }
        }
    }
    None
}

fn diagnose_prompt_cache(value: &Value) -> Option<ConfigDiagnostic> {
    if value.is_null() {
        return None;
    }
    let Value::Object(policy) = value else {
        return Some(diagnostic(
            "prompt_cache",
            "invalid_type",
            "configure prompt_cache as a table with scope and explicit_writes",
        ));
    };
    if policy
        .keys()
        .any(|key| key != "scope" && key != "explicit_writes")
    {
        return Some(diagnostic(
            "prompt_cache",
            "unknown_field",
            "use only scope and explicit_writes under prompt_cache",
        ));
    }
    match policy.get("scope") {
        None => {
            return Some(diagnostic(
                "prompt_cache.scope",
                "required",
                "set a non-empty scope for prompt_cache",
            ))
        }
        Some(Value::String(_)) => {}
        Some(_) => {
            return Some(diagnostic(
                "prompt_cache.scope",
                "invalid_type",
                "set a string scope for prompt_cache",
            ))
        }
    }
    if let Some(value) = policy.get("explicit_writes") {
        if !value.is_boolean() {
            return Some(diagnostic(
                "prompt_cache.explicit_writes",
                "invalid_type",
                "use true or false for prompt_cache.explicit_writes",
            ));
        }
    }
    None
}

fn diagnose_provider_entry(entry: &Value) -> Option<ConfigDiagnostic> {
    let Value::Object(entry) = entry else {
        return Some(diagnostic(
            "providers",
            "invalid_type",
            "configure each provider as a table",
        ));
    };
    match entry.get("kind") {
        None => {
            return Some(diagnostic(
                "kind",
                "required",
                "set kind to \"openai\", \"anthropic\", \"openai_compat\", or \"deepseek_responses\"",
            ))
        }
        Some(Value::String(_)) => {}
        Some(_) => {
            return Some(diagnostic(
                "kind",
                "invalid_type",
                "set kind to \"openai\", \"anthropic\", \"openai_compat\", or \"deepseek_responses\"",
            ))
        }
    }
    if let Some(error) = diagnose_option_string(
        entry,
        "chat_protocol",
        "use a chat protocol string or null",
    ) {
        return Some(error);
    }
    if let Some(value) = entry.get("thinking_source") {
        match value {
            Value::Null => {}
            Value::String(source) if matches!(source.as_str(), "live_first" | "prefer_summary") => {}
            Value::String(_) => {
                return Some(diagnostic(
                    "thinking_source",
                    "invalid_value",
                    "use \"live_first\" or \"prefer_summary\"",
                ))
            }
            _ => {
                return Some(diagnostic(
                    "thinking_source",
                    "invalid_type",
                    "use \"live_first\" or \"prefer_summary\"",
                ))
            }
        }
    }
    if let Some(error) = diagnose_option_string(
        entry,
        "native_context_scope",
        "use a string label or null for native_context_scope",
    ) {
        return Some(error);
    }
    if let Some(value) = entry.get("prompt_cache") {
        if let Some(error) = diagnose_prompt_cache(value) {
            return Some(error);
        }
    }
    if let Some(error) = diagnose_bool_field(
        entry,
        "native_tool_append",
        "use true or false for native_tool_append",
    ) {
        return Some(error);
    }
    if entry.get("native_tool_append") == Some(&Value::Bool(true))
        && !matches!(
            entry.get("kind").and_then(Value::as_str),
            Some("anthropic" | "openai")
        )
    {
        return Some(diagnostic(
            "native_tool_append",
            "kind_restricted",
            "enable native_tool_append only with kind \"anthropic\" or \"openai\"",
        ));
    }
    if let Some(error) = diagnose_bool_field(
        entry,
        "auto_discover",
        "use true or false for auto_discover",
    ) {
        return Some(error);
    }
    if let Some(value) = entry.get("models") {
        let Value::Array(models) = value else {
            return Some(diagnostic(
                "models",
                "invalid_type",
                "set models to an array of model metadata tables",
            ));
        };
        for model in models {
            if let Some(error) = diagnose_model(model) {
                return Some(error);
            }
        }
    }
    for (field, guidance) in [
        ("base_url", "use a string URL or null for base_url"),
        ("api_key_env", "use a string or null for api_key_env"),
        ("api_key", "use a string or null for api_key"),
    ] {
        if let Some(error) = diagnose_option_string(entry, field, guidance) {
            return Some(error);
        }
    }
    if let Some(value) = entry.get("default_max_retries") {
        if !value.is_null() {
            match value {
                Value::Number(number)
                    if number
                        .as_u64()
                        .is_some_and(|retries| retries <= u64::from(u32::MAX)) => {}
                Value::Number(_) => {
                    return Some(diagnostic(
                        "default_max_retries",
                        "invalid_value",
                        "use a nonnegative integer that fits in 32 bits",
                    ))
                }
                _ => {
                    return Some(diagnostic(
                        "default_max_retries",
                        "invalid_type",
                        "use a nonnegative integer that fits in 32 bits",
                    ))
                }
            }
        }
    }
    if let Some(value) = entry.get("extra_headers") {
        let valid = value
            .as_object()
            .is_some_and(|headers| headers.values().all(Value::is_string));
        if !valid {
            return Some(diagnostic(
                "extra_headers",
                "invalid_type",
                "use a table of header names to string values",
            ));
        }
    }
    None
}

/// Classifies one invalid raw candidate into the narrowest public field diagnostic.
///
/// Called only after owner evaluation rejects a candidate, so it never duplicates a successful
/// parse and never exposes submitted values or arbitrary parser errors.
pub(crate) fn diagnose_invalid_section(section: Option<&Value>) -> Option<ConfigDiagnostic> {
    let section = match section {
        None => return None,
        Some(Value::Object(section)) => section,
        Some(_) => {
            return Some(diagnostic(
                "",
                "invalid_section",
                "configure llm_providers as a table of named fields",
            ))
        }
    };
    let Some(providers) = section.get("providers") else {
        return None;
    };
    let Value::Object(providers) = providers else {
        return Some(diagnostic(
            "providers",
            "invalid_type",
            "configure providers as a table keyed by provider ID",
        ));
    };
    let mut entries: Vec<(&String, &Value)> = providers.iter().collect();
    entries.sort_by(|left, right| left.0.cmp(right.0));
    let resolver = DurationResolver::new(DurationUnit::Milliseconds);
    for (_, entry) in &entries {
        let Some(entry) = entry.as_object() else {
            continue;
        };
        let Some(value) = entry.get(DEFAULT_TIMEOUT_FIELD) else {
            continue;
        };
        if value.is_null() {
            continue;
        }
        if let Err(error) = resolver.resolve(value, DEFAULT_TIMEOUT_FIELD) {
            return Some(diagnostic(
                DEFAULT_TIMEOUT_FIELD,
                error.kind().code(),
                duration_guidance(error.kind()),
            ));
        }
    }
    for (_, entry) in entries {
        if let Some(error) = diagnose_provider_entry(entry) {
            return Some(error);
        }
    }
    None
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
        let count_resolver = CountResolver::new();
        for entry in providers.values_mut() {
            let Some(models) = entry.as_object_mut().and_then(|e| e.get_mut("models")).and_then(Value::as_array_mut) else {
                continue;
            };
            for model in models {
                let Some(model) = model.as_object_mut() else { continue };
                for field in ["context_window", "max_output_tokens"] {
                    let Some(value) = model.get(field).filter(|v| !v.is_null()) else { continue };
                    // Spec: LLM-API-02, CTR-API-05
                    let tokens = count_resolver.resolve(value, field).map_err(CoreError::from)?;
                    model.insert(field.to_string(), Value::from(tokens));
                }
            }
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
    use super::{
        diagnose_invalid_section, resolve_section_value, validate_catalog_models, ApiKeySource,
        EnvSource,
    };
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
        assert_eq!(
            serde_json::to_value(&config).unwrap(),
            json!({ "providers": {}, "usage_cache_secs": 60 })
        );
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
            let diagnostic = diagnose_invalid_section(Some(&config))
                .expect("invalid model metadata must map to a field diagnostic");
            assert_eq!(diagnostic.owner(), "llm_providers");
            assert!(
                matches!(
                    (diagnostic.field(), diagnostic.code()),
                    ("models", "unknown_field") | ("models.thinking_levels", "invalid_value")
                ),
                "unexpected diagnostic: {diagnostic}"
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
            ("empty id", vec![empty_id], "models.id", "empty"),
            ("control character in id", vec![control_id], "models.id", "control_character"),
            ("duplicate ids", duplicate_ids, "models.id", "duplicate"),
            (
                "control character in display name",
                vec![control_display_name],
                "models.display_name",
                "control_character",
            ),
            ("zero context window", vec![zero_context_window], "models.context_window", "range"),
            ("zero output limit", vec![zero_max_output_tokens], "models.max_output_tokens", "range"),
        ];

        for (case, models, field, code) in invalid_cases {
            let diagnostic = validate_catalog_models(&models)
                .expect_err("invalid manual model metadata must be rejected");
            assert_eq!(diagnostic.owner(), "llm_providers", "{case}");
            assert_eq!(diagnostic.field(), field, "{case}");
            assert_eq!(diagnostic.code(), code, "{case}");
            assert!(!diagnostic.guidance().is_empty(), "{case}");
        }
        assert!(validate_catalog_models(&[model_metadata("valid")]).is_ok());
    }

    #[test]
    fn raw_section_failures_identify_static_fields_without_echoing_values() {
        let cases = [
            (
                json!(["raw-top-level-marker"]),
                "",
                "invalid_section",
                "raw-top-level-marker",
            ),
            (
                json!({ "providers": ["raw-providers-marker"] }),
                "providers",
                "invalid_type",
                "raw-providers-marker",
            ),
            (
                json!({ "providers": { "custom": {
                    "kind": "openai",
                    "prompt_cache": ["secret-cache-scope", true]
                } } }),
                "prompt_cache",
                "invalid_type",
                "secret-cache-scope",
            ),
            (
                json!({ "providers": { "custom": {
                    "kind": "openai",
                    "models": [{ "id": "model", "unknown_metadata": true }]
                } } }),
                "models",
                "unknown_field",
                "unknown_metadata",
            ),
            (
                json!({ "providers": { "custom": {
                    "kind": "openai",
                    "models": [{ "display_name": "missing-id" }]
                } } }),
                "models.id",
                "required",
                "missing-id",
            ),
            (
                json!({ "providers": { "custom": {
                    "kind": "openai",
                    "models": [{ "id": "model", "thinking_levels": ["bad level"] }]
                } } }),
                "models.thinking_levels",
                "invalid_value",
                "bad level",
            ),
            (
                json!({ "providers": { "custom": {
                    "kind": "openai",
                    "default_timeout_ms": "1.5s"
                } } }),
                "default_timeout_ms",
                "invalid_syntax",
                "1.5s",
            ),
            (
                json!({ "providers": { "custom": {
                    "kind": "openai",
                    "default_max_retries": 1.5
                } } }),
                "default_max_retries",
                "invalid_value",
                "1.5",
            ),
        ];
        for (section, field, code, forbidden) in cases {
            let diagnostic = diagnose_invalid_section(Some(&section))
                .unwrap_or_else(|| panic!("expected a diagnostic for {section}"));
            assert_eq!(diagnostic.owner(), "llm_providers");
            assert_eq!(diagnostic.field(), field);
            assert_eq!(diagnostic.code(), code);
            assert!(!diagnostic.guidance().is_empty());
            assert!(
                !diagnostic.to_string().contains(forbidden),
                "diagnostic must not echo submitted values: {diagnostic}"
            );
        }
    }

    // Spec: LLM-API-02, CTR-API-05
    #[test]
    fn manual_model_token_limits_accept_count_resolver_strings() {
        let section = json!({
            "providers": {
                "custom": {
                    "kind": "openai",
                    "models": [{
                        "id": "m1",
                        "context_window": "128k",
                        "max_output_tokens": "8.5k"
                    }, {
                        "id": "m2",
                        "context_window": "1.5m"
                    }]
                }
            }
        });
        let config = resolve_section_value(Some(&section)).expect("resolve model counts");
        let models = &config.providers["custom"].models;
        assert_eq!(models[0].context_window, Some(128_000));
        assert_eq!(models[0].max_output_tokens, Some(8_500));
        assert_eq!(models[1].context_window, Some(1_500_000));
        assert_eq!(models[1].max_output_tokens, None);

        for invalid in [json!("0k"), json!("1.2345k"), json!("128kb")] {
            let bad = json!({
                "providers": {
                    "custom": {
                        "kind": "openai",
                        "models": [{ "id": "m1", "context_window": invalid }]
                    }
                }
            });
            assert!(diagnose_invalid_section(Some(&bad)).is_some(), "expected diagnostic for {invalid}");
        }
    }

}
