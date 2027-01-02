//! Cancellation-aware HTTP transport with bounded retries and provider-level deadlines.
//!
//! Spec: LLM-API-03, LLM-EXC-03, LLM-ACC-03

mod model_listing;
#[cfg(feature = "anthropic")]
pub(crate) use model_listing::list_anthropic_models;
#[cfg(any(feature = "openai", feature = "openai-compat"))]
pub(crate) use model_listing::parse_openai_model_list;
#[cfg(test)]
pub(crate) use model_listing::test_support as model_listing_test_support;

use crate::config::{ApiKeySource, EnvSource, PromptCacheConfig, ProviderSettings};
use crate::native_scope::NativeKey;
use crate::sse::RequestDeadline;
use crate::{external, now_ms};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT};
use reqwest::{Client, Method, Response, StatusCode, Url};
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    LlmRequest, NativeContinuationDialect, PromptCacheBinding, ProviderModelInfo,
};
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// One request-scoped credential pinned to a catalog refresh (`LLM-API-05`).
pub(crate) struct DiscoveryCredential(pub(crate) Option<SecretString>);
/// One request-scoped credential snapshot shared by native identity and every HTTP attempt.
#[derive(Clone)]
pub(crate) struct DispatchCredential {
    credential: Option<SecretString>,
    headers: HeaderMap,
}
impl DispatchCredential {
    pub(crate) fn headers_mut(&mut self) -> &mut HeaderMap {
        &mut self.headers
    }

    /// Nonempty credential and authorization header secret values for diagnostic redaction.
    pub(crate) fn diagnostic_secrets(&self) -> Vec<&str> {
        let credential = self
            .credential
            .as_ref()
            .map(|credential| credential.expose_secret());
        let authorization = self
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok());
        let bearer_token = authorization
            .and_then(|value| value.split_once(char::is_whitespace))
            .map(|(_, token)| token.trim());
        let api_key = self
            .headers
            .get("x-api-key")
            .and_then(|value| value.to_str().ok());
        let mut secrets: Vec<&str> = Vec::new();
        for value in [credential, authorization, bearer_token, api_key]
            .into_iter()
            .flatten()
        {
            if !value.is_empty() && !secrets.contains(&value) {
                secrets.push(value);
            }
        }
        for header in self.headers.get_all("cookie").iter() {
            if let Ok(cookie) = header.to_str() {
                for part in cookie.split(';') {
                    let part = part.trim();
                    if !part.is_empty() && !secrets.contains(&part) {
                        secrets.push(part);
                    }
                    if let Some((_, value)) = part.split_once('=') {
                        let value = value.trim();
                        if !value.is_empty() && !secrets.contains(&value) {
                            secrets.push(value);
                        }
                    }
                }
            }
        }
        secrets
    }

    pub(crate) fn validate_native_payload(&self, payload: &Value) -> CoreResult<()> {
        let known_values = [
            self.credential
                .as_ref()
                .map(|credential| credential.expose_secret()),
            self.headers
                .get("authorization")
                .and_then(|value| value.to_str().ok()),
            self.headers
                .get("x-api-key")
                .and_then(|value| value.to_str().ok()),
        ];
        if native_payload_contains_sensitive_echo(payload, &known_values) {
            return Err(external(
                "native continuation echoed a dispatch credential or authorization value",
            ));
        }
        Ok(())
    }
}

const SHORT_NATIVE_CREDENTIAL_MAX_BYTES: usize = 8;

fn native_payload_contains_sensitive_echo(
    payload: &Value,
    known_values: &[Option<&str>; 3],
) -> bool {
    match payload {
        Value::String(value) => native_text_contains_sensitive_echo(value, known_values),
        Value::Array(values) => values
            .iter()
            .any(|value| native_payload_contains_sensitive_echo(value, known_values)),
        Value::Object(fields) => fields.iter().any(|(name, value)| {
            native_text_contains_sensitive_echo(name, known_values)
                || native_payload_contains_sensitive_echo(value, known_values)
        }),
        _ => false,
    }
}

fn native_text_contains_sensitive_echo(value: &str, known_values: &[Option<&str>; 3]) -> bool {
    known_values
        .iter()
        .flatten()
        .any(|known| contains_native_sensitive_value(value, known))
}

fn contains_native_sensitive_value(value: &str, sensitive: &str) -> bool {
    if sensitive.is_empty() {
        return false;
    }
    if sensitive.len() >= SHORT_NATIVE_CREDENTIAL_MAX_BYTES {
        return value.contains(sensitive);
    }
    value.match_indices(sensitive).any(|(start, matched)| {
        let end = start + matched.len();
        !value[..start]
            .chars()
            .next_back()
            .is_some_and(native_credential_token_char)
            && !value[end..]
                .chars()
                .next()
                .is_some_and(native_credential_token_char)
    })
}

fn native_credential_token_char(character: char) -> bool {
    character.is_alphanumeric() || matches!(character, '_' | '-' | '.')
}




/// Private adapter handle for catalog-owned refreshes (`PROTO-API-05`, `LLM-API-05`).
#[async_trait::async_trait]
pub(crate) trait BuiltinModelDiscovery: Send + Sync {
    fn resolve_credential(&self) -> CoreResult<DiscoveryCredential>;

    async fn list_models_with_credential(
        &self,
        scope: &Scope,
        credential: &DiscoveryCredential,
    ) -> CoreResult<Option<Vec<ProviderModelInfo>>>;
}

/// Authentication header style used by a provider (`LLM-API-03`).
#[allow(dead_code)]
#[derive(Debug, Clone, Copy)]
pub(crate) enum AuthStyle {
    /// OpenAI-style `Authorization: Bearer <key>`.
    Bearer,
    /// Anthropic-style `x-api-key: <key>`.
    XApiKey,
}

/// Internal transport-level error with retry classification.
struct WireFailure {
    retryable: bool,
    error: CoreError,
    diagnostic_response: Option<DiagnosticResponse>,
    kind: rcode_protocol::ProviderFailure,
}

struct DiagnosticResponse {
    status: StatusCode,
    response: Response,
    operation: &'static str,
    secrets: Vec<String>,
}
#[derive(Clone, Copy)]
struct ResponseRedirectProvenance {
    redirect_free: bool,
}


/// Redirect behavior selected from the final request body, never from operation names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RedirectMode {
    Normal,
    Disabled,
}


struct UpstreamErrorDetail {
    message: Option<String>,
    code: Option<&'static str>,
    error_type: Option<&'static str>,
}

struct ErrorBodyDiagnostics {
    hint: Option<&'static str>,
    detail: Option<UpstreamErrorDetail>,
    context_overflow: bool,
}

impl WireFailure {
    fn fatal(error: CoreError) -> Self {
        let kind = match &error {
            CoreError::Cancelled => rcode_protocol::ProviderFailure::Cancelled,
            CoreError::Timeout { .. } => rcode_protocol::ProviderFailure::Timeout,
            _ => rcode_protocol::ProviderFailure::Other,
        };
        Self {
            retryable: false,
            error,
            diagnostic_response: None,
            kind,
        }
    }

    fn retryable(error: CoreError) -> Self {
        Self {
            retryable: true,
            error,
            diagnostic_response: None,
            kind: rcode_protocol::ProviderFailure::Network,
        }
    }
}

fn route_matches(scope: &Scope, failure: &rcode_protocol::ProviderFailure) -> bool {
    scope.service::<rcode_protocol::InvocationRetryPolicy>().is_some_and(|policy| policy.matches(failure))
}

fn record_failure(scope: &Scope, failure: rcode_protocol::ProviderFailure) {
    if let Some(feedback) = scope.service::<rcode_protocol::InvocationFailureFeedback>() {
        feedback.record(failure);
    }
}

fn record_core_failure(scope: &Scope, error: &CoreError) {
    let failure = match error {
        CoreError::Timeout { .. } => rcode_protocol::ProviderFailure::Timeout,
        CoreError::Cancelled => rcode_protocol::ProviderFailure::Cancelled,
        _ => rcode_protocol::ProviderFailure::Other,
    };
    record_failure(scope, failure);
}

const ERROR_BODY_LIMIT: usize = 8 * 1024;
const MODEL_LISTING_RESPONSE_LIMIT: usize = 4 * 1024 * 1024;
const ERROR_BODY_PROBE_TIMEOUT: Duration = Duration::from_millis(100);
const PROMPT_CACHE_BINDING_DOMAIN: &[u8] = b"rcode-llm-providers\0prompt-cache-binding\0";
#[cfg(any(feature = "openai", feature = "openai-compat", test))]
const PROMPT_CACHE_AFFINITY_BINDING_DOMAIN: &[u8] =
    b"rcode-llm-providers\0prompt-cache-affinity-binding\0";
#[derive(Clone)]
pub(crate) struct ObservedHttpClient {
    client: Client,
    redirect_epoch: Arc<AtomicU64>,
}

impl ObservedHttpClient {
    pub(crate) fn build(user_agent: &str) -> Result<Self, reqwest::Error> {
        let redirect_epoch = Arc::new(AtomicU64::new(0));
        let callback_epoch = Arc::clone(&redirect_epoch);
        let client = Client::builder()
            .user_agent(user_agent)
            .redirect(reqwest::redirect::Policy::custom(move |attempt| {
                let _ = callback_epoch.try_update(
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                    |epoch| Some(epoch.saturating_add(1)),
                );
                reqwest::redirect::Policy::default().redirect(attempt)
            }))
            .build()?;
        Ok(Self {
            client,
            redirect_epoch,
        })
    }
}


/// HTTP client shared by one concrete provider adapter.
pub(crate) struct WireClient {
    client: ObservedHttpClient,
    discovery_client: Client,
    redirect_disabled_client: Option<Client>,
    endpoint: Url,
    models_endpoint: Url,
    base_route_is_canonical: bool,
    cache_route_verified: bool,
    provider_id: String,
    api_key: Option<ApiKeySource>,
    auth: AuthStyle,
    headers: HeaderMap,
    default_timeout_ms: Option<u64>,
    default_max_retries: Option<u32>,
    env: Arc<dyn EnvSource>,
    usage_key: Arc<NativeKey>,
    prompt_cache: Option<PromptCacheConfig>,
    context_overflow: bool,
}

impl fmt::Debug for WireClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names: Vec<&str> = self.headers.keys().map(HeaderName::as_str).collect();
        f.debug_struct("WireClient")
            .field("provider_id", &self.provider_id)
            .field("api_key", &self.api_key)
            .field("auth_style", &self.auth)
            .field("header_names", &header_names)
            .field("default_timeout_ms", &self.default_timeout_ms)
            .field("default_max_retries", &self.default_max_retries)
            .finish()
    }
}
impl WireClient {

    #[cfg(any(
        feature = "openai",
        feature = "anthropic",
        feature = "openai-compat",
        test
    ))]
    /// Builds one provider endpoint, merging provider defaults with configured extra headers.
    pub(crate) fn new(
        client: ObservedHttpClient,
        provider_id: String,
        settings: ProviderSettings,
        path: &[&str],
        default_headers: &[(&str, &str)],
        auth: AuthStyle,
        env: Arc<dyn EnvSource>,
    ) -> CoreResult<Self> {
        let (endpoint, base_route_is_canonical) =
            endpoint_url(&provider_id, &settings.base_url, path)?;
        let (models_endpoint, _) =
            endpoint_url(&provider_id, &settings.base_url, &["models"])?;
        let discovery_client = new_redirect_disabled_client()?;
        let mut headers =
            HeaderMap::with_capacity(default_headers.len() + settings.extra_headers.len());
        for (name, value) in default_headers {
            headers.insert(
                HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
                    external(format!(
                        "provider '{provider_id}': invalid default header name '{name}'"
                    ))
                })?,
                HeaderValue::from_str(value).map_err(|_| {
                    external(format!(
                        "provider '{provider_id}': invalid default header value for '{name}'"
                    ))
                })?,
            );
        }
        for (name, value) in &settings.extra_headers {
            headers.insert(
                HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
                    external(format!(
                        "provider '{provider_id}': invalid extra header name '{name}'"
                    ))
                })?,
                HeaderValue::from_str(value).map_err(|_| {
                    external(format!(
                        "provider '{provider_id}': invalid value for extra header '{name}'"
                    ))
                })?,
            );
        }
        Ok(Self {
            client,
            discovery_client,
            redirect_disabled_client: None,
            endpoint,
            models_endpoint,
            base_route_is_canonical,
            cache_route_verified: false,
            provider_id,
            api_key: settings.api_key,
            auth,
            headers,
            default_timeout_ms: settings.default_timeout_ms,
            default_max_retries: settings.default_max_retries,
            env,
            usage_key: NativeKey::ephemeral()?,
            prompt_cache: None,
            context_overflow: true,
        })
    }

    #[cfg(test)]
    pub(crate) fn with_context_overflow(mut self, enabled: bool) -> Self {
        self.context_overflow = enabled;
        self
    }

    pub(crate) fn provider_id(&self) -> &str {
        &self.provider_id
    }
    pub(crate) fn endpoint_str(&self) -> &str {
        self.endpoint.as_str()
    }
    pub(crate) fn usage_identity(&self) -> Option<String> {
        let credential = self.resolve_dispatch().ok()?;
        Some(self.usage_identity_for(&credential))
    }

    fn usage_identity_for(&self, credential: &DispatchCredential) -> String {
        self.native_scope(&self.usage_key, NativeContinuationDialect::OpenaiResponses, credential)
    }

    /// Resolves one effective credential for a complete or streaming dispatch.
    pub(crate) fn resolve_dispatch(&self) -> CoreResult<DispatchCredential> {
        let credential = self.resolve_credential()?;
        let mut headers = self.headers.clone();
        if let Some(secret) = &credential {
            self.set_auth_header(&mut headers, secret.expose_secret())?;
        }
        Ok(DispatchCredential {
            credential,
            headers,
        })
    }

    /// Derives the native label from the same route, final headers, and credential snapshot
    /// that the subsequent dispatch will use.
    pub(crate) fn native_scope(
        &self,
        key: &NativeKey,
        dialect: NativeContinuationDialect,
        credential: &DispatchCredential,
    ) -> String {
        key.derive(
            &self.provider_id,
            dialect,
            self.endpoint.as_str(),
            match self.auth {
                AuthStyle::Bearer => "bearer",
                AuthStyle::XApiKey => "x-api-key",
            },
            &credential.headers,
            credential
                .credential
                .as_ref()
                .map(|secret| secret.expose_secret()),
        )
    }

    /// Resolves one request-scoped credential for catalog identity and all discovery traffic.
    pub(crate) fn resolve_model_listing_credential(&self) -> CoreResult<DiscoveryCredential> {
        Ok(DiscoveryCredential(self.resolve_credential()?))
    }

    fn resolve_credential(&self) -> CoreResult<Option<SecretString>> {
        self.api_key
            .as_ref()
            .map(|source| {
                source
                    .resolve(self.env.as_ref())
                    .map(SecretString::from)
                    .ok_or_else(|| {
                        let env_name = source.env_name().unwrap_or("<unknown>");
                        external(format!(
                            "provider '{}' API key environment variable '{env_name}' is not set",
                            self.provider_id
                        ))
                    })
            })
            .transpose()
    }

    pub(super) fn model_listing_timeout_ms(&self) -> Option<u64> {
        self.default_timeout_ms.filter(|timeout_ms| *timeout_ms > 0)
    }

    /// Performs one authenticated relative model-list request (`LLM-API-03`, `LLM-API-05`, `PROTO-API-05`).
    pub(crate) async fn get_model_listing_page(
        &self,
        scope: &Scope,
        after_id: Option<&str>,
        credential: &DiscoveryCredential,
    ) -> CoreResult<Vec<u8>> {
        let mut endpoint = self.models_endpoint.clone();
        if let Some(after_id) = after_id {
            endpoint
                .query_pairs_mut()
                .append_pair("after_id", after_id);
        }
        let timeout_ms = self.model_listing_timeout_ms();
        let max_retries = self.default_max_retries.unwrap_or(0);
        let result = self
            .with_deadline("model listing", timeout_ms, async {
                let mut retries = 0;
                loop {
                    match self
                        .attempt_model_listing_page(scope, &endpoint, credential)
                        .await
                    {
                        Ok(body) => return Ok(Ok(body)),
                        Err(failure) if failure.retryable && retries < max_retries => {
                            retries += 1;
                            self.log_retry(retries, max_retries);
                            self.backoff(scope, retries - 1).await?;
                        }
                        Err(failure) => return Ok(Err(failure)),
                    }
                }
            })
            .await?;
        match result {
            Ok(body) => Ok(body),
            Err(failure) => Err(failure.error),
        }
    }
    pub(crate) fn validate_discovered_models(
        &self,
        models: &[ProviderModelInfo],
        credential: &DiscoveryCredential,
    ) -> CoreResult<()> {
        let authorization_value = credential.0.as_ref().and_then(|secret| match self.auth {
            AuthStyle::Bearer => Some(format!("Bearer {}", secret.expose_secret())),
            AuthStyle::XApiKey => None,
        });
        let url_sensitive_values = configured_url_sensitive_values(&self.models_endpoint);
        for model in models {
            let contains_sensitive_value = |field: &str| {
                credential.0.as_ref().is_some_and(|secret| {
                    let secret = secret.expose_secret();
                    !secret.is_empty() && field.contains(secret)
                }) || authorization_value
                    .as_deref()
                    .is_some_and(|value| !value.is_empty() && field.contains(value))
                    || self.headers.values().any(|value| {
                        value
                            .to_str()
                            .ok()
                            .is_some_and(|value| !value.is_empty() && field.contains(value))
                    })
                    || url_sensitive_values.iter().any(|value| {
                        let value = value.as_ref();
                        !value.is_empty() && field.contains(value)
                    })
            };
            if contains_sensitive_value(&model.id)
                || model
                    .display_name
                    .as_deref()
                    .is_some_and(contains_sensitive_value)
            {
                return Err(external(format!(
                    "provider '{}' returned a model listing containing a configured sensitive value",
                    self.provider_id
                )));
            }
        }
        Ok(())
    }


    #[cfg(feature = "anthropic")]
    pub(super) async fn with_model_listing_deadline<T, F>(&self, future: F) -> CoreResult<T>
    where
        F: Future<Output = CoreResult<T>>,
    {
        self.with_deadline("model listing", self.model_listing_timeout_ms(), future)
            .await
    }
    /// Retains the validated cache policy and creates the no-redirect client only for an exact
    /// first-party route with an unambiguous effective identity and direct route.
    pub(crate) fn with_prompt_cache(
        self,
        policy: Option<PromptCacheConfig>,
        control_endpoint: Option<(&str, &str)>,
    ) -> CoreResult<Self> {
        self.with_prompt_cache_proxy_state(policy, control_endpoint, proxy_environment_configured())
    }

    #[cfg(test)]
    pub(crate) fn with_prompt_cache_for_test(
        self,
        policy: Option<PromptCacheConfig>,
        control_endpoint: Option<(&str, &str)>,
        proxy_present: bool,
    ) -> CoreResult<Self> {
        self.with_prompt_cache_proxy_state(policy, control_endpoint, proxy_present)
    }

    fn with_prompt_cache_proxy_state(
        mut self,
        policy: Option<PromptCacheConfig>,
        control_endpoint: Option<(&str, &str)>,
        proxy_configured: bool,
    ) -> CoreResult<Self> {
        let cache_route_verified = cache_route_is_unambiguous(
            &self.endpoint,
            self.base_route_is_canonical,
            &self.headers,
            self.auth,
            self.api_key.is_some(),
            control_endpoint,
            proxy_configured,
        );
        let route_is_supported = cache_route_verified
            && control_endpoint.is_some_and(|(host, path)| {
                exact_prompt_cache_endpoint(&self.endpoint, host, path)
            });
        let needs_redirect_client = match (control_endpoint, policy.as_ref()) {
            (Some(("api.openai.com", "/v1/responses")), Some(policy)) => {
                !policy.scope.trim().is_empty()
            }
            (Some(("api.anthropic.com", "/v1/messages")), Some(policy)) => {
                !policy.scope.trim().is_empty() && policy.explicit_writes
            }
            _ => false,
        };
        self.redirect_disabled_client = if needs_redirect_client && route_is_supported {
            Some(self.discovery_client.clone())
        } else {
            None
        };
        self.cache_route_verified = cache_route_verified;
        self.prompt_cache = policy;
        Ok(self)
    }

    #[cfg(any(feature = "anthropic", test))]
    pub(crate) fn prompt_cache_settings(&self) -> Option<&PromptCacheConfig> {
        self.prompt_cache.as_ref()
    }

    pub(crate) fn cache_control_enabled(&self) -> bool {
        self.prompt_cache
            .as_ref()
            .is_some_and(|policy| !policy.scope.trim().is_empty())
            && self.cache_route_verified
            && self.base_route_is_canonical
            && self.redirect_disabled_client.is_some()
    }

    pub(crate) fn prompt_cache_binding(
        &self,
        model: &str,
        dialect: &str,
    ) -> Option<PromptCacheBinding> {
        self.prompt_cache_binding_for(Some(model), dialect, PROMPT_CACHE_BINDING_DOMAIN)
    }

    #[cfg(any(feature = "openai", feature = "openai-compat", test))]
    pub(crate) fn prompt_cache_affinity_binding(
        &self,
        dialect: &str,
    ) -> Option<PromptCacheBinding> {
        self.prompt_cache_binding_for(None, dialect, PROMPT_CACHE_AFFINITY_BINDING_DOMAIN)
    }

    fn prompt_cache_binding_for(
        &self,
        model: Option<&str>,
        dialect: &str,
        domain: &[u8],
    ) -> Option<PromptCacheBinding> {
        let policy = self.prompt_cache.as_ref()?;
        if policy.scope.trim().is_empty() || !self.cache_route_verified {
            return None;
        }
        let route_projection = prompt_cache_route_projection(&self.endpoint)?;

        let mut digest = Sha256::new();
        digest.update(domain);
        hash_binding_field(&mut digest, self.provider_id.as_bytes());
        if let Some(model) = model {
            hash_binding_field(&mut digest, model.as_bytes());
        }
        hash_binding_field(&mut digest, dialect.as_bytes());
        hash_binding_field(&mut digest, route_projection.as_bytes());
        hash_binding_field(&mut digest, policy.scope.as_bytes());
        hash_binding_field(&mut digest, b"policy-revision-v1");
        hash_binding_field(&mut digest, &[u8::from(policy.explicit_writes)]);
        let digest = digest.finalize();
        Some(PromptCacheBinding {
            version: 1,
            digest: sha256_hex(&digest),
        })
    }

    /// Returns whether the effective response URL is unchanged and no redirect overlapped it.
    pub(crate) fn cache_response_matches(&self, response: &Response) -> bool {
        response.url().as_str() == self.endpoint.as_str()
            && response
                .extensions()
                .get::<ResponseRedirectProvenance>()
                .is_some_and(|provenance| provenance.redirect_free)
    }


    /// Sends one JSON request using the selected redirect policy on every retry.
    /// Automatic native identity disables redirects for the initial request and every retry.
    ///
    /// Returns whether the effective URL matches exactly and redirect-free provenance is proven;
    /// cache-aware callers must discard observations otherwise.
    pub(crate) async fn send_json_with_redirect_mode<T, F>(
        &self,
        credential: &DispatchCredential,
        automatic: bool,
        scope: &Scope,
        req: &LlmRequest,
        body: &Value,
        operation: &'static str,
        redirect_mode: RedirectMode,
        parse: F,
    ) -> CoreResult<(T, bool)>
    where
        F: Fn(&[u8]) -> CoreResult<T>,
    {
        let timeout_ms = self.effective_timeout_ms(req);
        let max_retries = self.effective_retries(req);
        let operation_started = tokio::time::Instant::now();
        let result = self
            .with_deadline("completion", timeout_ms, async {
                let mut retries = 0;
                loop {
                    let attempt = self
                        .attempt_parsed(
                            credential,
                            automatic,
                            scope,
                            body,
                            operation,
                            redirect_mode,
                            &parse,
                        )
                        .await;
                    let attempt = match attempt {
                        Err(failure) if self.context_overflow => Err(self.inspect_failure(scope, failure, req, body, timeout_ms, operation_started).await),
                        other => other,
                    };
                    match attempt {
                        Ok(value) => return Ok(Ok(value)),
                        Err(failure) if failure.retryable && retries < max_retries && !route_matches(scope, &failure.kind) => {
                            retries += 1;
                            self.log_retry(retries, max_retries);
                            self.backoff(scope, retries - 1).await?;
                        }
                        Err(failure) => return Ok(Err(failure)),
                    }
                }
            })
            .await.map_err(|error| { record_core_failure(scope, &error); error })?;
        match result {
            Ok(value) => Ok(value),
            Err(failure) => Err(
                self.failure_error(scope, failure, req, body, timeout_ms, operation_started)
                    .await,
            ),
        }
    }




    /// Opens a successful streaming response, retrying only before any event is consumed.
    ///
    /// The effective timeout bounds connection establishment, retries/backoff, and header
    /// acquisition; the returned deadline continues through the first nonempty body bytes.
    /// Automatic native identity disables redirects on every attempt.
    pub(crate) async fn send_stream_with_redirect_mode(
        &self,
        credential: &DispatchCredential,
        automatic: bool,
        scope: &Scope,
        req: &LlmRequest,
        body: &Value,
        operation: &'static str,
        redirect_mode: RedirectMode,
    ) -> CoreResult<(Response, Instant, Option<RequestDeadline>)> {
        let timeout_ms = self.effective_timeout_ms(req);
        let max_retries = self.effective_retries(req);
        let operation_started = tokio::time::Instant::now();
        let request_deadline = timeout_ms.and_then(|ms| {
            operation_started
                .checked_add(Duration::from_millis(ms))
                .map(|at| RequestDeadline {
                    at,
                    timeout_ms: ms,
                })
        });
        let result = self
            .with_deadline("stream", timeout_ms, async {
                let mut retries = 0;
                loop {
                    let attempt = self
                        .attempt_response(
                            credential,
                            automatic,
                            scope,
                            body,
                            "text/event-stream",
                            operation,
                            redirect_mode,
                            true,
                        )
                        .await;
                    let attempt = match attempt {
                        Err(failure) if self.context_overflow => Err(self.inspect_failure(scope, failure, req, body, timeout_ms, operation_started).await),
                        other => other,
                    };
                    match attempt {
                        Ok((response, Some(dispatched_at))) => {
                            return Ok(Ok((response, dispatched_at)));
                        }
                        Ok((_, None)) => {
                            unreachable!("stream attempt captures its dispatch timestamp")
                        }
                        Err(failure) if failure.retryable && retries < max_retries && !route_matches(scope, &failure.kind) => {
                            retries += 1;
                            self.log_retry(retries, max_retries);
                            self.backoff(scope, retries - 1).await?;
                        }
                        Err(failure) => return Ok(Err(failure)),
                    }
                }
            })
            .await.map_err(|error| { record_core_failure(scope, &error); error })?;
        match result {
            Ok((response, dispatched_at)) => Ok((response, dispatched_at, request_deadline)),
            Err(failure) => Err(
                self.failure_error(scope, failure, req, body, timeout_ms, operation_started)
                    .await,
            ),
        }
    }

    /// Resolves the effective deadline: `None` inherits the provider default, `Some(0)`
    /// explicitly disables any deadline, and positive request values override the default.
    pub(crate) fn effective_timeout_ms(&self, req: &LlmRequest) -> Option<u64> {
        match req.timeout_ms {
            Some(0) => None,
            Some(ms) => Some(ms),
            None => self.default_timeout_ms.filter(|ms| *ms > 0),
        }
    }

    /// Resolves the independent streaming idle deadline after the first nonempty body bytes:
    /// `None` inherits the effective request deadline, `Some(0)` disables it, and positive
    /// values override it.
    pub(crate) fn effective_streaming_timeout_ms(&self, req: &LlmRequest) -> Option<u64> {
        match req.streaming_timeout_ms {
            Some(0) => None,
            Some(ms) => Some(ms),
            None => self.effective_timeout_ms(req),
        }
    }

    fn effective_retries(&self, req: &LlmRequest) -> u32 {
        match req.max_retries {
            Some(retries) => retries,
            None => self.default_max_retries.unwrap_or(0),
        }
    }

    async fn with_deadline<T, F>(
        &self,
        operation: &str,
        timeout_ms: Option<u64>,
        future: F,
    ) -> CoreResult<T>
    where
        F: Future<Output = CoreResult<T>>,
    {
        match timeout_ms {
            None => future.await,
            Some(ms) => match tokio::time::timeout(Duration::from_millis(ms), future).await {
                Ok(result) => result,
                Err(_) => Err(CoreError::Timeout {
                    operation: format!("{} {operation}", self.provider_id),
                    timeout_ms: ms,
                }),
            },
        }
    }

    fn log_retry(&self, retry: u32, max_retries: u32) {
        tracing::warn!(
            provider = self.provider_id.as_str(),
            retry,
            max_retries,
            "transient LLM provider failure; retrying with backoff"
        );
    }

    async fn backoff(&self, scope: &Scope, attempt: u32) -> CoreResult<()> {
        let delay = backoff_delay(attempt);
        if scope
            .cancellation()
            .run_until_cancelled(tokio::time::sleep(delay))
            .await
            .is_none()
        {
            return Err(CoreError::Cancelled);
        }
        Ok(())
    }

    async fn attempt_parsed<T, F>(
        &self,
        credential: &DispatchCredential,
        automatic: bool,
        scope: &Scope,
        body: &Value,
        operation: &'static str,
        redirect_mode: RedirectMode,
        parse: &F,
    ) -> Result<(T, bool), WireFailure>
    where
        F: Fn(&[u8]) -> CoreResult<T>,
    {
        let (response, _) = self
            .attempt_response(
                credential,
                automatic,
                scope,
                body,
                "application/json",
                operation,
                redirect_mode,
                false,
            )
            .await?;
        let response_url_matches = self.cache_response_matches(&response);
        match cancel_or(scope, response.bytes()).await {
            Ok(Ok(bytes)) => match parse(&bytes) {
                Ok(value) => Ok((value, response_url_matches)),
                Err(error) => {
                    let mut failure = WireFailure::fatal(error);
                    if bytes.len() <= ERROR_BODY_LIMIT {
                        if let Ok(value) = serde_json::from_slice::<Value>(&bytes) {
                            if structured_context_overflow(&value, matches!(self.auth, AuthStyle::XApiKey)) {
                                failure.kind = rcode_protocol::ProviderFailure::ContextOverflow;
                            }
                        }
                    }
                    Err(failure)
                }
            },
            Ok(Err(error)) => Err(self.network_failure(error)),
            Err(failure) => Err(failure),
        }
    }

    async fn attempt_response(
        &self,
        credential: &DispatchCredential,
        automatic: bool,
        scope: &Scope,
        body: &Value,
        accept: &'static str,
        operation: &'static str,
        redirect_mode: RedirectMode,
        capture_dispatch_at: bool,
    ) -> Result<(Response, Option<Instant>), WireFailure> {
        let mut compact_endpoint = None;
        if operation == "Responses compact" {
            let mut endpoint = self.endpoint.clone();
            endpoint.path_segments_mut().map_err(|_| WireFailure::fatal(external(
                "Responses compact endpoint is not hierarchical",
            )))?.pop_if_empty().push("compact");
            compact_endpoint = Some(endpoint);
        }
        let request = self
            .request(
                Method::POST,
                compact_endpoint.as_ref().unwrap_or(&self.endpoint),
                Some(body),
                redirect_mode,
                automatic,
                Some(credential),
                None,
            )
            .map_err(WireFailure::fatal)?;
        self.attempt_request(
            scope,
            request.header(ACCEPT, accept),
            Some(credential),
            automatic,
            operation,
            redirect_mode,
            capture_dispatch_at,
            true,
        )
        .await
    }

    async fn attempt_request(
        &self,
        scope: &Scope,
        request: reqwest::RequestBuilder,
        credential: Option<&DispatchCredential>,
        automatic: bool,
        operation: &'static str,
        redirect_mode: RedirectMode,
        capture_dispatch_at: bool,
        allow_diagnostics: bool,
    ) -> Result<(Response, Option<Instant>), WireFailure> {
        let feedback = scope.service::<rcode_protocol::InvocationFailureFeedback>();
        let usage_service = scope.service::<rcode_protocol::ProviderRegistry>().and_then(|registry| registry.usage());
        let dispatch_identity = credential.filter(|_| feedback.is_some() || usage_service.is_some())
            .map(|credential| self.usage_identity_for(credential));
        let usage_observation = usage_service.zip(dispatch_identity.as_ref()).and_then(|(service, identity)| {
            let epoch = service.begin_observation(&self.provider_id, identity)?;
            Some((service, identity.clone(), epoch))
        });
        let redirect_epoch_before = if automatic {
            None
        } else {
            match redirect_mode {
                RedirectMode::Normal => Some(self.client.redirect_epoch.load(Ordering::SeqCst)),
                RedirectMode::Disabled => None,
            }
        };
        if let Some(feedback) = &feedback {
            feedback.record_dispatch_identity(dispatch_identity);
        }
        let dispatched_at = capture_dispatch_at.then(Instant::now);
        let mut response = cancel_or(scope, request.send())
            .await?
            .map_err(|error| {
                if error.is_redirect() || redirect_epoch_before.is_some_and(|before| {
                    before == u64::MAX || self.client.redirect_epoch.load(Ordering::SeqCst) != before
                }) {
                    if let Some(feedback) = &feedback { feedback.record_dispatch_identity(None); }
                }
                self.network_failure(error)
            })?;
        let observed_at = Instant::now();
        let observed_at_ms = now_ms();
        let redirect_free = match redirect_epoch_before {
            Some(before) => {
                before < u64::MAX
                    && self.client.redirect_epoch.load(Ordering::SeqCst) == before
            }
            None => true,
        };
        let endpoint_matches = if operation == "Responses compact" {
            let mut endpoint = self.endpoint.clone();
            endpoint.path_segments_mut().expect("configured provider URL is hierarchical")
                .pop_if_empty().push("compact");
            response.url() == &endpoint
        } else {
            response.url() == &self.endpoint
        };
        if !redirect_free || !endpoint_matches {
            if let Some(feedback) = &feedback { feedback.record_dispatch_identity(None); }
        }
        response
            .extensions_mut()
            .insert(ResponseRedirectProvenance { redirect_free });
        if let Some((service, identity, epoch)) = usage_observation {
            if endpoint_matches && redirect_free && self.usage_identity().as_ref() == Some(&identity) {
                let limits = crate::usage::observe_headers(response.headers());
                if !limits.is_empty() {
                    service.observe(&self.provider_id, &identity, epoch, observed_at_ms, observed_at, limits);
                }
            }
        }
        let status = response.status();
        if !status.is_success() {
            return Err(self.status_failure(
                status,
                response,
                operation,
                credential,
                allow_diagnostics,
            ));
        }
        Ok((response, dispatched_at))
    }

    async fn attempt_model_listing_page(
        &self,
        scope: &Scope,
        endpoint: &Url,
        credential: &DiscoveryCredential,
    ) -> Result<Vec<u8>, WireFailure> {
        let request = self
            .request(
                Method::GET,
                endpoint,
                None,
                RedirectMode::Disabled,
                false,
                None,
                Some(credential),
            )
            .map_err(WireFailure::fatal)?;
        let (mut response, _) = self
            .attempt_request(
                scope,
                request.header(ACCEPT, "application/json"),
                None,
                false,
                "model listing",
                RedirectMode::Disabled,
                false,
                false,
            )
            .await?;
        if response
            .content_length()
            .is_some_and(|length| length > MODEL_LISTING_RESPONSE_LIMIT as u64)
        {
            return Err(WireFailure::fatal(external(format!(
                "provider '{}' returned an oversized model listing response",
                self.provider_id
            ))));
        }
        let capacity = response
            .content_length()
            .unwrap_or(0)
            .min(MODEL_LISTING_RESPONSE_LIMIT as u64) as usize;
        let mut body = Vec::with_capacity(capacity);
        loop {
            match cancel_or(scope, response.chunk()).await? {
                Ok(Some(chunk)) => {
                    if chunk.len() > MODEL_LISTING_RESPONSE_LIMIT - body.len() {
                        return Err(WireFailure::fatal(external(format!(
                            "provider '{}' returned an oversized model listing response",
                            self.provider_id
                        ))));
                    }
                    body.extend_from_slice(&chunk);
                }
                Ok(None) => return Ok(body),
                Err(error) => return Err(self.network_failure(error)),
            }
        }
    }
    fn request(
        &self,
        method: Method,
        endpoint: &Url,
        body: Option<&Value>,
        redirect_mode: RedirectMode,
        automatic: bool,
        dispatch_credential: Option<&DispatchCredential>,
        pinned_credential: Option<&DiscoveryCredential>,
    ) -> CoreResult<reqwest::RequestBuilder> {
        let client = if pinned_credential.is_some() || automatic {
            &self.discovery_client
        } else {
            match redirect_mode {
                RedirectMode::Normal => &self.client.client,
                RedirectMode::Disabled => self
                    .redirect_disabled_client
                    .as_ref()
                    .unwrap_or(&self.discovery_client),
            }
        };
        let mut headers = if let Some(dispatch_credential) = dispatch_credential {
            dispatch_credential.headers.clone()
        } else {
            self.headers.clone()
        };
        if let Some(pinned_credential) = pinned_credential {
            if let Some(credential) = &pinned_credential.0 {
                self.set_auth_header(&mut headers, credential.expose_secret())?;
            }
        }
        let mut request = client
            .request(method, endpoint.clone())
            .headers(headers);
        if let Some(body) = body {
            request = request.json(body);
        }
        Ok(request)
    }
    fn set_auth_header(&self, headers: &mut HeaderMap, credential: &str) -> CoreResult<()> {
        let value = match self.auth {
            AuthStyle::Bearer => HeaderValue::from_str(&format!("Bearer {credential}")),
            AuthStyle::XApiKey => HeaderValue::from_str(credential),
        }
        .map_err(|_| {
            external(format!(
                "provider '{}': API key is not a valid header value",
                self.provider_id
            ))
        })?;
        let name = match self.auth {
            AuthStyle::Bearer => HeaderName::from_static("authorization"),
            AuthStyle::XApiKey => HeaderName::from_static("x-api-key"),
        };
        headers.insert(name, value);
        Ok(())
    }

    fn status_failure(
        &self,
        status: StatusCode,
        response: Response,
        operation: &'static str,
        credential: Option<&DispatchCredential>,
        allow_diagnostics: bool,
    ) -> WireFailure {
        // 408 request timeout, 429 rate limit, and 5xx are transient (`LLM-API-03`).
        let retryable = status == StatusCode::TOO_MANY_REQUESTS
            || status == StatusCode::REQUEST_TIMEOUT
            || status.is_server_error();
        let error = self.status_error(status, operation, None, None);
        let retry_after = response.headers().get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| parse_retry_after(value, SystemTime::now()));
        let diagnostic_response = if allow_diagnostics
            && (status.is_client_error() || status.is_server_error())
        {
            Some(DiagnosticResponse {
                status,
                response,
                operation,
                secrets: credential.map_or_else(Vec::new, |credential| {
                    credential
                        .diagnostic_secrets()
                        .into_iter()
                        .map(str::to_owned)
                        .collect()
                }),
            })
        } else {
            None
        };
        WireFailure {
            retryable,
            error,
            diagnostic_response,
            kind: rcode_protocol::ProviderFailure::Http { status: status.as_u16(), retry_after },
        }
    }

    fn status_error(
        &self,
        status: StatusCode,
        operation: &str,
        hint: Option<&str>,
        detail: Option<&UpstreamErrorDetail>,
    ) -> CoreError {
        let reason = status.canonical_reason().unwrap_or("provider error");
        let mut message = match hint {
            Some(hint) => format!(
                "{} returned HTTP {} ({reason}) for {operation}; {hint}",
                self.provider_id,
                status.as_u16(),
            ),
            None => format!(
                "{} returned HTTP {} ({reason}) for {operation}",
                self.provider_id,
                status.as_u16(),
            ),
        };
        if let Some(detail) = detail {
            if let Some(upstream_message) = &detail.message {
                message.push_str("; upstream message: ");
                message.push_str(upstream_message);
            }
            if let Some(code) = detail.code {
                message.push_str("; upstream code: ");
                message.push_str(code);
            }
            if let Some(error_type) = detail.error_type {
                message.push_str("; upstream type: ");
                message.push_str(error_type);
            }
        }
        external(message)
    }

    async fn failure_error(
        &self,
        scope: &Scope,
        failure: WireFailure,
        request: &LlmRequest,
        request_body: &Value,
        timeout_ms: Option<u64>,
        operation_started: tokio::time::Instant,
    ) -> CoreError {
        let failure = self.inspect_failure(scope, failure, request, request_body, timeout_ms, operation_started).await;
        if matches!(&failure.error, CoreError::Cancelled | CoreError::Timeout { .. }) {
            record_core_failure(scope, &failure.error);
        } else {
            record_failure(scope, failure.kind);
        }
        failure.error
    }

    async fn inspect_failure(
        &self,
        scope: &Scope,
        mut failure: WireFailure,
        request: &LlmRequest,
        _request_body: &Value,
        timeout_ms: Option<u64>,
        operation_started: tokio::time::Instant,
    ) -> WireFailure {
        let Some(diagnostic) = failure.diagnostic_response.take() else {
            return failure;
        };
        let mut overflow = false;
        let error = failure.error;
        let result = async {
        // Diagnostic response bodies are consumed once, before any retry decision.
        let DiagnosticResponse {
            status,
            response,
            operation,
            secrets,
        } = diagnostic;
        let probe_deadline = tokio::time::Instant::now() + ERROR_BODY_PROBE_TIMEOUT;
        let operation_deadline =
            timeout_ms.and_then(|ms| operation_started.checked_add(Duration::from_millis(ms)));
        let deadline = operation_deadline.map_or(probe_deadline, |deadline| {
            deadline.min(probe_deadline)
        });
        if scope.cancellation().is_cancelled() {
            return CoreError::Cancelled;
        }
        if tokio::time::Instant::now() >= deadline {
            return error;
        }
        match self
            .error_body_diagnostics(
                scope,
                response,
                status,
                deadline,
                request,
                &secrets,
            )
            .await
        {
            Ok(Some(diagnostics)) => {
                overflow = diagnostics.context_overflow;
                if scope.cancellation().is_cancelled() {
                    return CoreError::Cancelled;
                }
                let include_detail = tokio::time::Instant::now() < deadline;
                let result = self.status_error(
                    status,
                    operation,
                    diagnostics.hint,
                    if include_detail {
                        diagnostics.detail.as_ref()
                    } else {
                        None
                    },
                );
                if scope.cancellation().is_cancelled() {
                    CoreError::Cancelled
                } else if include_detail && tokio::time::Instant::now() >= deadline {
                    self.status_error(status, operation, diagnostics.hint, None)
                } else {
                    result
                }
            }
            Ok(None) => {
                if scope.cancellation().is_cancelled() {
                    CoreError::Cancelled
                } else {
                    error
                }
            }
            Err(error) => error,
        }
        }.await;
        failure.error = result;
        if matches!(&failure.error, CoreError::Cancelled | CoreError::Timeout { .. }) {
            failure.retryable = false;
        }
        if overflow && !matches!(&failure.error, CoreError::Cancelled | CoreError::Timeout { .. }) {
            failure.kind = rcode_protocol::ProviderFailure::ContextOverflow;
            failure.retryable = false;
        }
        failure
    }

    async fn error_body_diagnostics(
        &self,
        scope: &Scope,
        response: Response,
        status: StatusCode,
        deadline: tokio::time::Instant,
        request: &LlmRequest,
        credential_secrets: &[String],
    ) -> CoreResult<Option<ErrorBodyDiagnostics>> {
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        if response
            .content_length()
            .is_some_and(|length| length > ERROR_BODY_LIMIT as u64)
            || tokio::time::Instant::now() >= deadline
        {
            return Ok(None);
        }
        let auth = self.auth;
        let classify_context_overflow = self.context_overflow;
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(None);
        }
        let read_body = async move {
            let capacity = response
                .content_length()
                .unwrap_or(0)
                .min(ERROR_BODY_LIMIT as u64) as usize;
            let mut response = response;
            let mut body = Vec::with_capacity(capacity);
            loop {
                if scope.cancellation().is_cancelled() {
                    return Err(CoreError::Cancelled);
                }
                if tokio::time::Instant::now() >= deadline {
                    return Ok(None);
                }
                match response.chunk().await {
                    Ok(Some(chunk)) => {
                        if scope.cancellation().is_cancelled() {
                            return Err(CoreError::Cancelled);
                        }
                        if tokio::time::Instant::now() >= deadline
                            || chunk.len() > ERROR_BODY_LIMIT - body.len()
                        {
                            return Ok(None);
                        }
                        body.extend_from_slice(&chunk);
                    }
                    Ok(None) => {
                        if scope.cancellation().is_cancelled() {
                            return Err(CoreError::Cancelled);
                        }
                        if tokio::time::Instant::now() >= deadline {
                            return Ok(None);
                        }
                        return error_body_diagnostics(
                            status,
                            &body,
                            request,
                            credential_secrets,
                            auth,
                            scope,
                            deadline,
                            classify_context_overflow,
                        );
                    }
                    Err(_) => return Ok(None),
                }
            }
        };
        let result = match cancel_or(
            scope,
            tokio::time::timeout_at(deadline, read_body),
        )
        .await
        {
            Err(failure) => Err(failure.error),
            Ok(Err(_)) => Ok(None),
            Ok(Ok(result)) => result,
        };
        if scope.cancellation().is_cancelled() {
            Err(CoreError::Cancelled)
        } else {
            result
        }
    }

    fn network_failure(&self, error: reqwest::Error) -> WireFailure {
        let kind = if error.is_redirect() {
            rcode_protocol::ProviderFailure::Other
        } else if error.is_timeout() {
            rcode_protocol::ProviderFailure::Timeout
        } else if error.is_connect() || error.is_body() {
            rcode_protocol::ProviderFailure::Network
        } else {
            rcode_protocol::ProviderFailure::Other
        };
        let diagnostic = external(format!("{} request failed: {}", self.provider_id, error.without_url()));
        if matches!(&kind, rcode_protocol::ProviderFailure::Other) {
            WireFailure::fatal(diagnostic)
        } else {
            let mut failure = WireFailure::retryable(diagnostic);
            failure.kind = kind;
            failure
        }
    }
}


/// Error-code classifications and hints permitted by `LLM-API-03`.
#[derive(Clone, Copy)]
enum DiagnosticCode {
    InvalidCredentials,
    ModelNotFound,
    ModelAccessDenied,
    InsufficientPermissions,
}

impl DiagnosticCode {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "invalid_api_key" | "authentication_error" => Some(Self::InvalidCredentials),
            "model_not_found" => Some(Self::ModelNotFound),
            "model_access_denied" => Some(Self::ModelAccessDenied),
            "permission_denied" | "permission_error" => Some(Self::InsufficientPermissions),
            _ => None,
        }
    }
}

fn error_body_hint(status: StatusCode, error: &Value) -> Option<&'static str> {
    let code = error
        .get("code")
        .and_then(Value::as_str)
        .and_then(DiagnosticCode::parse)
        .or_else(|| {
            error
                .get("type")
                .and_then(Value::as_str)
                .and_then(DiagnosticCode::parse)
        })?;
    match (status, code) {
        (StatusCode::UNAUTHORIZED, DiagnosticCode::InvalidCredentials) => {
            Some("upstream reports invalid or missing credentials")
        }
        (StatusCode::FORBIDDEN, DiagnosticCode::ModelNotFound) => {
            Some("upstream reports the requested model was not found or is not accessible")
        }
        (StatusCode::FORBIDDEN, DiagnosticCode::ModelAccessDenied) => {
            Some("upstream reports access to the requested model was denied")
        }
        (StatusCode::FORBIDDEN, DiagnosticCode::InsufficientPermissions) => {
            Some("upstream reports insufficient permissions")
        }
        _ => None,
    }
}

fn upstream_error_message(value: &Value) -> Option<&str> {
    let error = value.get("error");
    let response_error = value
        .get("response")
        .and_then(|response| response.get("error"));
    [
        error.and_then(|error| error.get("message")),
        response_error.and_then(|error| error.get("message")),
        value.get("message"),
        value.get("detail"),
        error,
        response_error,
    ]
    .into_iter()
    .flatten()
    .filter_map(|value| value.as_str())
    .find(|message| !message.trim().is_empty())
}

/// Formats a redacted SSE or terminal upstream failure detail, or the exact `prefix` fallback.
pub(crate) fn failure_detail(prefix: &str, error: &Value, secrets: &[&str]) -> String {
    upstream_error_message(error)
        .and_then(|message| {
            rcode_protocol::redact_upstream_diagnostic(message, secrets, ERROR_BODY_LIMIT)
        })
        .filter(|detail| !detail.trim().is_empty())
        .map_or_else(|| prefix.to_owned(), |detail| format!("{prefix}: {detail}"))
}

fn fallback_diagnostics(hint: Option<&'static str>, context_overflow: bool) -> Option<ErrorBodyDiagnostics> {
    if hint.is_some() || context_overflow {
        Some(ErrorBodyDiagnostics { hint, detail: None, context_overflow })
    } else {
        None
    }
}

/// Classifies only provider-defined structured context-window failures (`LLM-API-03`).
pub(crate) fn structured_context_overflow(value: &Value, anthropic: bool) -> bool {
    let error = value.get("error")
        .or_else(|| value.get("response").filter(|response| response.get("status").and_then(Value::as_str) == Some("failed"))
            .and_then(|response| response.get("error")));
    let direct = value.get("type").and_then(Value::as_str) == Some("error")
        && value.get("code").and_then(Value::as_str) == Some("context_length_exceeded");
    direct || error.is_some_and(|error| {
        error.get("code").and_then(Value::as_str) == Some("context_length_exceeded")
            || (anthropic && error.get("type").and_then(Value::as_str) == Some("invalid_request_error")
                && error.get("message").and_then(Value::as_str).is_some_and(|message| {
                    message == "prompt is too long" || message.starts_with("prompt is too long:")
                }))
    })
}

fn collect_native_opaque_strings<'a>(
    value: &'a Value,
    depth: usize,
    visited: &mut usize,
    output: &mut Vec<&'a str>,
) -> Option<()> {
    *visited += 1;
    if depth > 32 || *visited > 4096 {
        return None;
    }
    match value {
        Value::Object(fields) => {
            for (key, value) in fields {
                if matches!(key.as_str(), "encrypted_content" | "signature" | "proof")
                    || key.ends_with("_proof")
                {
                    if let Some(text) = value.as_str().filter(|text| !text.is_empty()) {
                        if !output.contains(&text) {
                            if output.len() >= 64 {
                                return None;
                            }
                            output.push(text);
                        }
                    } else if !value.is_null() {
                        collect_native_opaque_strings(value, depth + 1, visited, output)?;
                    }
                } else if !value.is_string() {
                    collect_native_opaque_strings(value, depth + 1, visited, output)?;
                }
            }
        }
        Value::Array(values) => {
            for value in values {
                collect_native_opaque_strings(value, depth + 1, visited, output)?;
            }
        }
        _ => {}
    }
    Some(())
}

/// Collects private opaque values from request-owned native continuation payloads.
pub(crate) fn native_diagnostic_secrets(request: &LlmRequest) -> Option<Vec<&str>> {
    let mut output = Vec::new();
    let mut visited = 0;
    for message in &request.messages {
        if let Some(payload) = message.extra.get(rcode_protocol::PROVIDER_CONTINUATION_KEY)
            .and_then(|continuation| continuation.get("payload"))
        {
            collect_native_opaque_strings(payload, 0, &mut visited, &mut output)?;
        }
    }
    if let Some(payload) = request.extra.get(rcode_protocol::NATIVE_COMPACTION_KEY)
        .and_then(|compaction| compaction.get("payload"))
    {
        collect_native_opaque_strings(payload, 0, &mut visited, &mut output)?;
    }
    Some(output)
}

fn error_body_diagnostics(
    status: StatusCode,
    body: &[u8],
    request: &LlmRequest,
    credential_secrets: &[String],
    auth: AuthStyle,
    scope: &Scope,
    deadline: tokio::time::Instant,
    classify_context_overflow: bool,
) -> CoreResult<Option<ErrorBodyDiagnostics>> {
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if tokio::time::Instant::now() >= deadline {
        return Ok(None);
    }
    let Ok(text) = std::str::from_utf8(body) else {
        return Ok(None);
    };
    let value: Value = match serde_json::from_str(text) {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if tokio::time::Instant::now() >= deadline {
        return Ok(None);
    }
    let error = value.get("error");
    let hint = error.and_then(|error| error_body_hint(status, error));
    let context_overflow = classify_context_overflow
        && structured_context_overflow(&value, matches!(auth, AuthStyle::XApiKey));
    let mut code = error
        .and_then(|error| error.get("code"))
        .and_then(Value::as_str)
        .and_then(|value| status_compatible_diagnostic_value(status, value));
    let mut error_type = error
        .and_then(|error| error.get("type"))
        .and_then(Value::as_str)
        .and_then(|value| status_compatible_diagnostic_value(status, value));
    let native_secrets = native_diagnostic_secrets(request);
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let Some(native_secrets) = native_secrets else {
        return Ok(fallback_diagnostics(hint, context_overflow));
    };
    let secrets: Vec<&str> = credential_secrets.iter().map(String::as_str)
        .chain(native_secrets).collect();
    let safe = |value: &'static str| {
        rcode_protocol::redact_upstream_diagnostic(value, &secrets, ERROR_BODY_LIMIT)
            .is_some_and(|redacted| redacted == value)
    };
    code = code.filter(|value| safe(value));
    error_type = error_type.filter(|value| safe(value));
    if let Some(extracted) = upstream_error_message(&value) {
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let message = rcode_protocol::redact_upstream_diagnostic(
            extracted,
            &secrets,
            ERROR_BODY_LIMIT,
        )
        .filter(|detail| !detail.trim().is_empty());
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(fallback_diagnostics(hint, context_overflow));
        }
        let Some(message) = message else {
            return Ok(fallback_diagnostics(hint, context_overflow));
        };
        return Ok(Some(ErrorBodyDiagnostics {
            hint,
            context_overflow,
            detail: Some(UpstreamErrorDetail {
                message: Some(message),
                code,
                error_type,
            }),
        }));
    }
    if tokio::time::Instant::now() >= deadline {
        return Ok(fallback_diagnostics(hint, context_overflow));
    }
    if code.is_none() && error_type.is_none() {
        return Ok(fallback_diagnostics(hint, context_overflow));
    }
    Ok(Some(ErrorBodyDiagnostics {
        hint,
        context_overflow,
        detail: Some(UpstreamErrorDetail {
            message: None,
            code,
            error_type,
        }),
    }))
}

fn status_compatible_diagnostic_value(
    status: StatusCode,
    value: &str,
) -> Option<&'static str> {
    match (status, value) {
        (StatusCode::UNAUTHORIZED, "invalid_api_key") => Some("invalid_api_key"),
        (StatusCode::UNAUTHORIZED, "authentication_error") => Some("authentication_error"),
        (StatusCode::FORBIDDEN, "model_not_found") => Some("model_not_found"),
        (StatusCode::FORBIDDEN, "model_access_denied") => Some("model_access_denied"),
        (StatusCode::FORBIDDEN, "permission_denied") => Some("permission_denied"),
        (StatusCode::FORBIDDEN, "permission_error") => Some("permission_error"),
        _ => None,
    }
}



/// Races one future against scope cancellation (`LLM-API-03`, `CTR-INV-01`).
async fn cancel_or<F: Future>(scope: &Scope, future: F) -> Result<F::Output, WireFailure> {
    match scope.cancellation().run_until_cancelled(future).await {
        Some(output) => Ok(output),
        None => Err(WireFailure::fatal(CoreError::Cancelled)),
    }
}

/// Parses a configured base URL and appends the protocol path without discarding its query.
fn endpoint_url(provider_id: &str, base_url: &str, path: &[&str]) -> CoreResult<(Url, bool)> {
    let mut url = Url::parse(base_url).map_err(|error| {
        external(format!(
            "provider '{provider_id}': invalid base_url: {error}"
        ))
    })?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(external(format!(
            "provider '{provider_id}': base_url must use the http or https scheme"
        )));
    }
    if url.host_str().is_none() {
        return Err(external(format!(
            "provider '{provider_id}': base_url is missing a host"
        )));
    }
    let base_route_is_canonical = raw_url_path(base_url).is_some_and(|raw_path| {
        (raw_path == url.path() || (raw_path.is_empty() && url.path() == "/"))
            && !raw_url_authority_has_userinfo(base_url)
    });
    {
        let mut segments = url.path_segments_mut().map_err(|_| {
            external(format!(
                "provider '{provider_id}': base_url is not a hierarchical URL"
            ))
        })?;
        segments.pop_if_empty();
        for segment in path {
            segments.push(segment);
        }
    }
    Ok((url, base_route_is_canonical))
}

fn raw_url_path(base_url: &str) -> Option<&str> {
    let (_, after_scheme) = base_url.split_once("://")?;
    let authority_end = after_scheme
        .find(|character| matches!(character, '/' | '?' | '#'))
        .unwrap_or(after_scheme.len());
    let route = &after_scheme[authority_end..];
    Some(if route.starts_with('/') {
        route
            .split(|character| character == '?' || character == '#')
            .next()?
    } else {
        ""
    })
}
fn raw_url_authority_has_userinfo(base_url: &str) -> bool {
    let Some((_, after_scheme)) = base_url.split_once("://") else {
        return true;
    };
    let authority_end = after_scheme
        .find(|character| matches!(character, '/' | '?' | '#'))
        .unwrap_or(after_scheme.len());
    after_scheme[..authority_end].contains('@')
}
fn configured_url_sensitive_values(url: &Url) -> Vec<std::borrow::Cow<'_, str>> {
    let mut values = Vec::new();
    for value in [url.username(), url.password().unwrap_or_default()] {
        if value.is_empty() {
            continue;
        }
        values.push(std::borrow::Cow::Borrowed(value));
        let decoded = decode_url_userinfo(value);
        if decoded.as_ref() != value {
            values.push(decoded);
        }
    }
    for (name, value) in url.query_pairs() {
        if is_sensitive_url_query_name(name.as_ref()) && !value.is_empty() {
            values.push(value);
        }
    }
    values
}

fn decode_url_userinfo(value: &str) -> std::borrow::Cow<'_, str> {
    let bytes = value.as_bytes();
    if !bytes.contains(&b'%') {
        return std::borrow::Cow::Borrowed(value);
    }
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let (Some(high), Some(low)) = (
                percent_hex_value(bytes[index + 1]),
                percent_hex_value(bytes[index + 2]),
            ) {
                decoded.push((high << 4) | low);
                index += 3;
                continue;
            }
        }
        decoded.push(bytes[index]);
        index += 1;
    }
    match String::from_utf8(decoded) {
        Ok(decoded) => std::borrow::Cow::Owned(decoded),
        Err(_) => std::borrow::Cow::Borrowed(value),
    }
}

fn percent_hex_value(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        b'A'..=b'F' => Some(value - b'A' + 10),
        _ => None,
    }
}

fn is_sensitive_url_query_name(name: &str) -> bool {
    let normalized: String = name
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .map(|character| character.to_ascii_lowercase())
        .collect();
    matches!(
        normalized.as_str(),
        "key"
            | "apikey"
            | "xapikey"
            | "accesskey"
            | "secret"
            | "secretkey"
            | "clientsecret"
            | "apisecret"
            | "privatekey"
            | "subscriptionkey"
            | "servicekey"
            | "token"
            | "apitoken"
            | "accesstoken"
            | "refreshtoken"
            | "idtoken"
            | "authtoken"
            | "auth"
            | "authorization"
            | "password"
            | "passwd"
            | "pwd"
            | "credential"
            | "credentials"
            | "signature"
            | "sig"
            | "sessiontoken"
            | "jwt"
    )
}



fn has_url_userinfo(endpoint: &Url) -> bool {
    let Some((_, authority_and_path)) = endpoint.as_str().split_once("://") else {
        return true;
    };
    let authority = authority_and_path
        .split(|character| character == '/' || character == '?' || character == '#')
        .next()
        .unwrap_or_default();
    authority.contains('@')
}

const PROXY_ENVIRONMENT_VARIABLES: &[&str] = &[
    "HTTP_PROXY",
    "http_proxy",
    "HTTPS_PROXY",
    "https_proxy",
    "ALL_PROXY",
    "all_proxy",
    "NO_PROXY",
    "no_proxy",
];

fn proxy_environment_configured() -> bool {
    proxy_environment_configured_with(|name| std::env::var_os(name).is_some())
}

fn proxy_environment_configured_with(mut is_set: impl FnMut(&str) -> bool) -> bool {
    PROXY_ENVIRONMENT_VARIABLES
        .iter()
        .any(|name| is_set(name))
}

fn cache_route_is_unambiguous(
    endpoint: &Url,
    base_route_is_canonical: bool,
    headers: &HeaderMap,
    auth: AuthStyle,
    api_key_configured: bool,
    control_endpoint: Option<(&str, &str)>,
    proxy_configured: bool,
) -> bool {
    if proxy_configured
        || !base_route_is_canonical
        || prompt_cache_route_projection(endpoint).is_none()
    {
        return false;
    }

    let exact_control_endpoint = control_endpoint.is_some_and(|(host, path)| {
        exact_prompt_cache_endpoint(endpoint, host, path)
    });
    let anthro_version_is_canonical = exact_control_endpoint
        && control_endpoint == Some(("api.anthropic.com", "/v1/messages"));
    cache_headers_are_unambiguous(
        headers,
        auth,
        api_key_configured,
        anthro_version_is_canonical,
    )
}

fn cache_headers_are_unambiguous(
    headers: &HeaderMap,
    auth: AuthStyle,
    api_key_configured: bool,
    allow_anthropic_version: bool,
) -> bool {
    let mut has_anthropic_version = false;
    if allow_anthropic_version {
        let mut versions = headers.get_all("anthropic-version").iter();
        if versions.next().map(HeaderValue::as_bytes) != Some(&b"2023-06-01"[..])
            || versions.next().is_some()
        {
            return false;
        }
        has_anthropic_version = true;
    }

    for name in headers.keys() {
        let replaced_auth_header = api_key_configured
            && match auth {
                AuthStyle::Bearer => name.as_str() == "authorization",
                AuthStyle::XApiKey => name.as_str() == "x-api-key",
            };
        if replaced_auth_header {
            continue;
        }
        if allow_anthropic_version && name.as_str() == "anthropic-version" {
            continue;
        }

        // Explicit Host, account-selection, secondary-auth, and all other custom
        // routing/protocol headers make the effective identity ambiguous. They remain
        // on ordinary requests; only cache metadata is suppressed.
        return false;
    }

    !allow_anthropic_version || has_anthropic_version
}

fn prompt_cache_route_projection(endpoint: &Url) -> Option<&str> {
    if endpoint.username() != ""
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || has_url_userinfo(endpoint)
    {
        None
    } else {
        Some(endpoint.as_str())
    }
}

fn exact_prompt_cache_endpoint(endpoint: &Url, host: &str, path: &str) -> bool {
    let known_control_endpoint = matches!(
        (host, path),
        ("api.openai.com", "/v1/responses")
            | ("api.anthropic.com", "/v1/messages")
    );
    if !known_control_endpoint
        || endpoint.scheme() != "https"
        || endpoint.host_str() != Some(host)
        || endpoint.port().is_some()
        || endpoint.path() != path
        || endpoint.username() != ""
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return false;
    }
    let Some((_, authority_and_path)) = endpoint.as_str().split_once("://") else {
        return false;
    };
    let authority = authority_and_path
        .split(|character| character == '/' || character == '?' || character == '#')
        .next()
        .unwrap_or_default();
    !authority.contains('@')
}

fn new_redirect_disabled_client() -> CoreResult<Client> {
    Client::builder()
        .user_agent(crate::USER_AGENT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|error| {
            external(format!(
                "failed to build redirect-disabled HTTP client: {}",
                error.without_url()
            ))
        })
}

fn hash_binding_field(digest: &mut Sha256, field: &[u8]) {
    digest.update((field.len() as u64).to_be_bytes());
    digest.update(field);
}

fn sha256_hex(digest: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(digest.len() * 2);
    for &byte in digest {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

#[cfg(test)]
mod prompt_cache_tests {
    use super::*;
    use crate::config::{ApiKeySource, EnvSource, SystemEnv};
    use rcode_core::ConfigDocument;
    use secrecy::SecretString;
    use serde_json::{json, Map};
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Arc;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;

    fn policy(scope: &str, explicit_writes: bool) -> PromptCacheConfig {
        PromptCacheConfig {
            scope: scope.to_string(),
            explicit_writes,
        }
    }

    fn configured_wire(
        provider_id: &str,
        base_url: &str,
        path: &[&str],
        control_endpoint: Option<(&str, &str)>,
        policy: Option<PromptCacheConfig>,
        default_headers: &[(&str, &str)],
        auth: AuthStyle,
        api_key: Option<ApiKeySource>,
        extra_headers: &[(&str, &str)],
        proxy_configured: bool,
    ) -> WireClient {
        let client = ObservedHttpClient::build(crate::USER_AGENT)
            .expect("build test HTTP client");
        WireClient::new(
            client,
            provider_id.to_string(),
            ProviderSettings {
                base_url: base_url.to_string(),
                api_key,
                extra_headers: extra_headers
                    .iter()
                    .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
                    .collect::<HashMap<_, _>>(),
                native_tool_append: false,
                ..ProviderSettings::default()
            },
            path,
            default_headers,
            auth,
            Arc::new(SystemEnv),
        )
        .expect("build test wire client")
        .with_prompt_cache_for_test(policy, control_endpoint, proxy_configured)
        .expect("configure prompt-cache route")
    }

    fn wire(
        provider_id: &str,
        base_url: &str,
        path: &[&str],
        control_endpoint: Option<(&str, &str)>,
        policy: Option<PromptCacheConfig>,
    ) -> WireClient {
        let default_headers: &[(&str, &str)] =
            if control_endpoint == Some(("api.anthropic.com", "/v1/messages")) {
                &[("anthropic-version", "2023-06-01")]
            } else {
                &[]
            };
        configured_wire(
            provider_id,
            base_url,
            path,
            control_endpoint,
            policy,
            default_headers,
            AuthStyle::Bearer,
            None,
            &[],
            false,
        )
    }

    #[test]
    fn prompt_cache_requires_exact_first_party_endpoint_and_safe_input_path() {
        let candidates = [
            ("https://api.openai.com/v1", true),
            ("https://api.openai.com:443/v1", true),
            ("https://api.openai.com.evil/v1", false),
            ("https://api.openai.com:444/v1", false),
            ("https://user:secret@api.openai.com/v1", false),
            ("https://@api.openai.com/v1", false),
            ("https://api.openai.com/v1?token=private", false),
            ("https://api.openai.com/v1#private", false),
            ("https://api.openai.com/v1/../v1", false),
            ("https://api.openai.com/custom", false),
            ("http://api.openai.com/v1", false),
        ];
        for (base_url, expected) in candidates {
            let wire = wire(
                "openai",
                base_url,
                &["responses"],
                Some(("api.openai.com", "/v1/responses")),
                Some(policy("account-route", false)),
            );
            assert_eq!(
                wire.cache_control_enabled(),
                expected,
                "unexpected route decision for {base_url}"
            );
        }

        let anthropic = wire(
            "anthropic",
            "https://api.anthropic.com/v1",
            &["messages"],
            Some(("api.anthropic.com", "/v1/messages")),
            Some(policy("account-route", true)),
        );
        assert!(anthropic.cache_control_enabled());

        let anthropic_without_writes = wire(
            "anthropic",
            "https://api.anthropic.com/v1",
            &["messages"],
            Some(("api.anthropic.com", "/v1/messages")),
            Some(policy("account-route", false)),
        );
        assert!(!anthropic_without_writes.cache_control_enabled());
        assert!(anthropic_without_writes.redirect_disabled_client.is_none());
    }

    #[test]
    fn prompt_cache_controls_suppress_proxies_and_ambiguous_headers() {
        let cache_policy = Some(policy("account-route", false));
        let openai_endpoint = Some(("api.openai.com", "/v1/responses"));
        for (header, value) in [
            ("host", "api.openai.com"),
            ("openai-organization", "org_example"),
            ("openai-project", "project_example"),
            ("x-route-region", "region-example"),
        ] {
            let wire = configured_wire(
                "openai",
                "https://api.openai.com/v1",
                &["responses"],
                openai_endpoint,
                cache_policy.clone(),
                &[],
                AuthStyle::Bearer,
                None,
                &[(header, value)],
                false,
            );
            assert!(!wire.cache_control_enabled(), "{header} must suppress controls");
            assert!(wire.prompt_cache_binding("gpt-test", "openai_responses").is_none());
            assert!(wire
                .prompt_cache_affinity_binding("openai_responses")
                .is_none());
        }

        let extra_authorization = configured_wire(
            "openai",
            "https://api.openai.com/v1",
            &["responses"],
            openai_endpoint,
            cache_policy.clone(),
            &[],
            AuthStyle::Bearer,
            None,
            &[("authorization", "Bearer configured-secret")],
            false,
        );
        assert!(!extra_authorization.cache_control_enabled());
        assert!(extra_authorization
            .prompt_cache_affinity_binding("openai_responses")
            .is_none());

        let binding_digest = "a".repeat(64);
        let affinity = "b".repeat(64);
        let overridden_authorization = configured_wire(
            "openai",
            "https://api.openai.com/v1",
            &["responses"],
            openai_endpoint,
            cache_policy.clone(),
            &[],
            AuthStyle::Bearer,
            Some(ApiKeySource::Secret(SecretString::from(
                "injected-secret".to_string(),
            ))),
            &[("authorization", "Bearer overridden-secret")],
            false,
        );
        assert!(overridden_authorization.cache_control_enabled());
        assert!(overridden_authorization
            .prompt_cache_affinity_binding("openai_responses")
            .is_some());
        let overridden_binding = overridden_authorization
            .prompt_cache_binding("gpt-test", "openai_responses")
            .expect("injected bearer key replaces the extra Authorization value");
        let another_credential = configured_wire(
            "openai",
            "https://api.openai.com/v1",
            &["responses"],
            openai_endpoint,
            cache_policy.clone(),
            &[],
            AuthStyle::Bearer,
            Some(ApiKeySource::Secret(SecretString::from(
                "different-injected-secret".to_string(),
            ))),
            &[("authorization", "Bearer different-overridden-secret")],
            false,
        )
        .prompt_cache_binding("gpt-test", "openai_responses")
        .expect("credential values are not part of cache identity");
        assert_eq!(overridden_binding, another_credential);
        let rendered_binding =
            serde_json::to_string(&overridden_binding).expect("serialize cache binding");
        for credential in [
            "injected-secret",
            "overridden-secret",
            binding_digest.as_str(),
            affinity.as_str(),
        ] {
            assert!(!rendered_binding.contains(credential));
        }

        let anthropic = configured_wire(
            "anthropic",
            "https://api.anthropic.com/v1",
            &["messages"],
            Some(("api.anthropic.com", "/v1/messages")),
            Some(policy("account-route", true)),
            &[("anthropic-version", "2023-06-01")],
            AuthStyle::XApiKey,
            Some(ApiKeySource::Secret(SecretString::from(
                "anthropic-secret".to_string(),
            ))),
            &[],
            false,
        );
        assert!(anthropic.cache_control_enabled());

        let overridden_version = configured_wire(
            "anthropic",
            "https://api.anthropic.com/v1",
            &["messages"],
            Some(("api.anthropic.com", "/v1/messages")),
            Some(policy("account-route", true)),
            &[("anthropic-version", "2023-06-01")],
            AuthStyle::XApiKey,
            None,
            &[("anthropic-version", "2025-01-01")],
            false,
        );
        assert!(!overridden_version.cache_control_enabled());

        let anthropic_extra_authorization = configured_wire(
            "anthropic",
            "https://api.anthropic.com/v1",
            &["messages"],
            Some(("api.anthropic.com", "/v1/messages")),
            Some(policy("account-route", true)),
            &[("anthropic-version", "2023-06-01")],
            AuthStyle::XApiKey,
            Some(ApiKeySource::Secret(SecretString::from(
                "anthropic-secret".to_string(),
            ))),
            &[("authorization", "Bearer second-identity")],
            false,
        );
        assert!(!anthropic_extra_authorization.cache_control_enabled());

        let proxied = configured_wire(
            "openai",
            "https://api.openai.com/v1",
            &["responses"],
            openai_endpoint,
            cache_policy,
            &[],
            AuthStyle::Bearer,
            None,
            &[],
            true,
        );
        assert!(!proxied.cache_control_enabled());
        assert!(proxied.prompt_cache_binding("gpt-test", "openai_responses").is_none());
        assert!(proxied
            .prompt_cache_affinity_binding("openai_responses")
            .is_none());

        assert!(proxy_environment_configured_with(|name| name == "HTTPS_PROXY"));
        assert!(proxy_environment_configured_with(|name| name == "no_proxy"));
        assert!(!proxy_environment_configured_with(|_| false));
    }

    #[test]
    fn prompt_cache_binding_is_domain_separated_and_scope_policy_bound() {
        let original = wire(
            "tenant-route",
            "https://api.openai.com/v1",
            &["responses"],
            Some(("api.openai.com", "/v1/responses")),
            Some(policy("account-route-private-label", false)),
        );
        assert_eq!(
            original.prompt_cache_settings().map(|value| value.scope.as_str()),
            Some("account-route-private-label")
        );
        let binding = original
            .prompt_cache_binding("gpt-6-luna", "openai_responses")
            .expect("exact route has a cache binding");
        let affinity_binding = original
            .prompt_cache_affinity_binding("openai_responses")
            .expect("exact route has an affinity binding");
        let affinity_other_scope = wire(
            "tenant-route",
            "https://api.openai.com/v1",
            &["responses"],
            Some(("api.openai.com", "/v1/responses")),
            Some(policy("different-account", false)),
        )
        .prompt_cache_affinity_binding("openai_responses")
        .expect("exact route has an affinity binding");
        let affinity_other_dialect = original
            .prompt_cache_affinity_binding("openai_responses_v2")
            .expect("exact route has an affinity binding");
        assert_ne!(binding, affinity_binding);
        assert_ne!(affinity_binding, affinity_other_scope);
        assert_ne!(affinity_binding, affinity_other_dialect);
        assert_eq!(binding.version, 1);
        assert_eq!(binding.digest.len(), 64);
        assert!(binding
            .digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
        let serialized = serde_json::to_string(&binding).expect("serialize opaque binding");
        for raw_value in [
            "account-route-private-label",
            "tenant-route",
            "api.openai.com",
            "gpt-6-luna",
        ] {
            assert!(!serialized.contains(raw_value));
        }

        let other_scope = wire(
            "tenant-route",
            "https://api.openai.com/v1",
            &["responses"],
            Some(("api.openai.com", "/v1/responses")),
            Some(policy("different-account", false)),
        )
        .prompt_cache_binding("gpt-6-luna", "openai_responses")
        .expect("exact route has a cache binding");
        let explicit_writes = wire(
            "tenant-route",
            "https://api.openai.com/v1",
            &["responses"],
            Some(("api.openai.com", "/v1/responses")),
            Some(policy("account-route-private-label", true)),
        )
        .prompt_cache_binding("gpt-6-luna", "openai_responses")
        .expect("exact route has a cache binding");
        let other_model = original
            .prompt_cache_binding("gpt-6.1-sol", "openai_responses")
            .expect("exact route has a cache binding");
        let other_dialect = original
            .prompt_cache_binding("gpt-6-luna", "openai_responses_v2")
            .expect("exact route has a cache binding");
        assert_ne!(binding, other_scope);
        assert_ne!(binding, explicit_writes);
        assert_ne!(binding, other_model);
        assert_ne!(binding, other_dialect);

        let unsafe_route = wire(
            "tenant-route",
            "https://api.openai.com/v1?token=route-secret",
            &["responses"],
            Some(("api.openai.com", "/v1/responses")),
            Some(policy("account-route-private-label", false)),
        );
        assert!(unsafe_route
            .prompt_cache_binding("gpt-6-luna", "openai_responses")
            .is_none());
        assert!(unsafe_route
            .prompt_cache_affinity_binding("openai_responses")
            .is_none());
        let empty_scope = wire(
            "tenant-route",
            "https://api.openai.com/v1",
            &["responses"],
            Some(("api.openai.com", "/v1/responses")),
            Some(policy("", false)),
        );
        assert!(empty_scope
            .prompt_cache_affinity_binding("openai_responses")
            .is_none());
    }

    #[test]
    fn prompt_cache_is_disabled_without_policy() {
        let wire = wire(
            "openai",
            "https://api.openai.com/v1",
            &["responses"],
            Some(("api.openai.com", "/v1/responses")),
            None,
        );
        assert!(wire.prompt_cache_settings().is_none());
        assert!(!wire.cache_control_enabled());
        assert!(wire
            .prompt_cache_binding("gpt-6-luna", "openai_responses")
            .is_none());
        assert!(wire.redirect_disabled_client.is_none());
    }

    fn request() -> LlmRequest {
        LlmRequest {
            provider: "test-provider".to_string(),
            model: "test-model".to_string(),
            thinking_level: None,
            system_prompt: None,
            messages: Vec::new(),
            tools: Vec::new(),
            temperature: None,
            max_tokens: None,
            timeout_ms: Some(5_000),
            streaming_timeout_ms: None,
            max_retries: Some(0),
            extra: Map::new(),
            native_tool_appends: Vec::new(),
        }
    }

    fn dispatch(wire: &WireClient) -> DispatchCredential {
        wire.resolve_dispatch().expect("resolve test dispatch credential")
    }
    #[test]
    fn native_payload_guard_checks_managed_credentials_in_unknown_fields() {
        let credential = "dispatch-secret-value-42";
        let dispatch = DispatchCredential {
            credential: Some(SecretString::from(credential.to_string())),
            headers: HeaderMap::new(),
        };
        let nested_value = json!({
            "future_native_item": [
                {"unknown_extension_field": format!("prefix-{credential}-suffix")}
            ]
        });
        let error = dispatch
            .validate_native_payload(&nested_value)
            .expect_err("nested native strings must reject credential echoes");
        assert!(!error.to_string().contains(credential));

        let nested_key = json!({
            "future_native_item": [
                {"dispatch-secret-value-42-unknown-field": "value"}
            ]
        });
        let error = dispatch
            .validate_native_payload(&nested_key)
            .expect_err("unknown decoded object keys must be inspected");
        assert!(!error.to_string().contains(credential));
    }

    #[test]
    fn native_payload_guard_checks_exact_dispatch_authorization_values() {
        for (header_name, header_value) in [
            ("authorization", "Bearer bearer-header-secret-42"),
            ("x-api-key", "api-key-header-secret-42"),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(
                HeaderName::from_bytes(header_name.as_bytes()).expect("valid auth header name"),
                HeaderValue::from_static(header_value),
            );
            let dispatch = DispatchCredential {
                credential: None,
                headers,
            };
            let payload = json!({
                "future_native_item": [
                    {"unknown": format!("echo: {header_value}")}
                ]
            });
            let error = dispatch
                .validate_native_payload(&payload)
                .expect_err("dispatch authorization values must be rejected");
            assert!(!error.to_string().contains(header_value));
        }
    }

    #[test]
    fn native_payload_guard_token_matches_short_credentials_without_noun_substrings() {
        let dispatch = DispatchCredential {
            credential: Some(SecretString::from("x".to_string())),
            headers: HeaderMap::new(),
        };
        assert!(dispatch
            .validate_native_payload(&json!({
                "context": "response_text",
                "type": "text"
            }))
            .is_ok());
        assert!(dispatch
            .validate_native_payload(&json!({"future": {"echo": "returned x token"}}))
            .is_err());
        assert!(dispatch
            .validate_native_payload(&json!({"future": {"x": "returned"}}))
            .is_err());
    }

    #[test]
    fn wire_client_debug_omits_the_endpoint() {
        let wire = wire(
            "test-provider",
            "https://private.example/secret-endpoint-path?access=secret-value",
            &[],
            None,
            None,
        );
        let debug = format!("{wire:?}");
        assert!(!debug.contains("private.example"));
        assert!(!debug.contains("secret-endpoint-path"));
        assert!(!debug.contains("secret-value"));
    }


    fn loopback_wire(base_url: &str) -> WireClient {
        wire("test-provider", base_url, &[], None, None)
    }
    fn loopback_wire_without_redirect_following(base_url: &str) -> WireClient {
        let mut wire = loopback_wire(base_url);
        wire.redirect_disabled_client = Some(
            new_redirect_disabled_client().expect("build redirect-disabled test client"),
        );
        wire
    }

    // Spec: LLM-API-03, LLM-ACC-18
    #[tokio::test]
    async fn context_overflow_precedes_retry_for_complete_and_stream_acquisition() {
        for stream in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(socket);
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).await.unwrap();
                    if line == "\r\n" { break; }
                }
                let body = br#"{"error":{"code":"context_length_exceeded"}}"#;
                let mut socket = reader.into_inner();
                socket.write_all(format!("HTTP/1.1 429 Too Many Requests\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
                socket.write_all(body).await.unwrap();
            });
            let wire = loopback_wire(&format!("http://{address}/v1")).with_context_overflow(true);
            let scope = Scope::new_root(ConfigDocument::new());
            let feedback = Arc::new(rcode_protocol::InvocationFailureFeedback::default());
            scope.register_service(feedback.clone()).unwrap();
            let mut req = request();
            req.max_retries = Some(1);
            let credential = dispatch(&wire);
            let result = if stream {
                wire.send_stream_with_redirect_mode(&credential, false, &scope, &req, &json!({}), "Responses", RedirectMode::Normal).await.map(|_| ())
            } else {
                wire.send_json_with_redirect_mode(&credential, false, &scope, &req, &json!({}), "Responses", RedirectMode::Normal, |_| Ok(())).await.map(|_| ())
            };
            let error = result.unwrap_err().to_string();
            assert!(error.contains("429"));
            assert!(!error.contains("context_length_exceeded"));
            assert_eq!(feedback.take(), Some(rcode_protocol::ProviderFailure::ContextOverflow));
            server.await.unwrap();
        }
    }

    // Spec: LLM-API-03, LLM-ACC-18
    #[test]
    fn overflow_requires_exact_structured_code_and_enabled_dialect() {
        let scope = Scope::new_root(ConfigDocument::new());
        let req = request();
        for (input, enabled, expected) in [
            (r#"{"error":{"code":"context_length_exceeded"}}"#, true, true),
            (r#"{"error":{"code":"context_length_exceeded"}}"#, false, false),
            (r#"{"error":{"message":"context_length_exceeded"}}"#, true, false),
            (r#"{"error":{"code":"other"}}"#, true, false),
            (r#"{"code":"context_length_exceeded"}"#, true, false),
            (r#"{"error":{"code":"context_length_exceeded"}"#, true, false),
        ] {
            let result = error_body_diagnostics(
                StatusCode::BAD_REQUEST, input.as_bytes(), &req, &[], AuthStyle::Bearer,
                &scope, tokio::time::Instant::now() + Duration::from_secs(1), enabled,
            ).unwrap();
            assert_eq!(result.is_some_and(|value| value.context_overflow), expected);
        }
    }


    async fn redirect_server(
        expected_requests: usize,
        redirect_first: bool,
    ) -> (String, JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut paths = Vec::with_capacity(expected_requests);
            for index in 0..expected_requests {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut request_line = String::new();
                reader.read_line(&mut request_line).await.unwrap();
                paths.push(
                    request_line
                        .split_whitespace()
                        .nth(1)
                        .expect("request target")
                        .to_string(),
                );
                loop {
                    let mut header = String::new();
                    reader.read_line(&mut header).await.unwrap();
                    if header.trim().is_empty() {
                        break;
                    }
                }
                let mut stream: TcpStream = reader.into_inner();
                if redirect_first && index == 0 {
                    stream
                        .write_all(
                            b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /next\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                } else {
                    let body = br#"{"ok":true}"#;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    stream.write_all(response.as_bytes()).await.unwrap();
                    stream.write_all(body).await.unwrap();
                }
                stream.shutdown().await.unwrap();
            }
            paths
        });
        (format!("http://{address}/v1"), server)
    }
    async fn same_url_303_server() -> (String, JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut requests = Vec::with_capacity(2);
            for index in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut request_line = String::new();
                reader.read_line(&mut request_line).await.unwrap();
                let mut parts = request_line.split_whitespace();
                let method = parts.next().expect("request method");
                let path = parts.next().expect("request target");
                requests.push(format!("{method} {path}"));
                loop {
                    let mut header = String::new();
                    reader.read_line(&mut header).await.unwrap();
                    if header.trim().is_empty() {
                        break;
                    }
                }
                let mut stream: TcpStream = reader.into_inner();
                if index == 0 {
                    stream
                        .write_all(
                            b"HTTP/1.1 303 See Other\r\nLocation: /v1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                } else {
                    let body = br#"{"ok":true}"#;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    stream.write_all(response.as_bytes()).await.unwrap();
                    stream.write_all(body).await.unwrap();
                }
                stream.shutdown().await.unwrap();
            }
            requests
        });
        (format!("http://{address}/v1"), server)
    }

    async fn retrying_stream_server() -> (
        String,
        oneshot::Receiver<Instant>,
        oneshot::Sender<()>,
        JoinHandle<usize>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (failure_ready_tx, failure_ready_rx) = oneshot::channel();
        let (continue_failure_tx, continue_failure_rx) = oneshot::channel();
        let mut first_attempt_handshake = Some((failure_ready_tx, continue_failure_rx));
        let server = tokio::spawn(async move {
            for index in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut request_line = String::new();
                reader.read_line(&mut request_line).await.unwrap();
                loop {
                    let mut header = String::new();
                    reader.read_line(&mut header).await.unwrap();
                    if header.trim().is_empty() {
                        break;
                    }
                }
                let mut stream = reader.into_inner();
                if index == 0 {
                    let (failure_ready_tx, continue_failure_rx) = first_attempt_handshake
                        .take()
                        .expect("only the first attempt waits for test synchronization");
                    failure_ready_tx
                        .send(Instant::now())
                        .expect("test waits for the first response");
                    continue_failure_rx
                        .await
                        .expect("test releases the first response");
                    stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                } else {
                    stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                }
                stream.shutdown().await.unwrap();
            }
            2
        });
        (
            format!("http://{address}/v1"),
            failure_ready_rx,
            continue_failure_tx,
            server,
        )
    }

    struct RotatingEnv {
        reads: AtomicUsize,
    }

    impl EnvSource for RotatingEnv {
        fn get(&self, name: &str) -> Option<String> {
            (name == "NATIVE_SCOPE_KEY").then(|| {
                format!(
                    "rotating-key-{}",
                    self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                )
            })
        }
    }

    async fn retrying_auth_server() -> (String, JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut authorization = Vec::with_capacity(2);
            for index in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut request_line = String::new();
                reader.read_line(&mut request_line).await.unwrap();
                loop {
                    let mut header = String::new();
                    reader.read_line(&mut header).await.unwrap();
                    if header.trim().is_empty() {
                        break;
                    }
                    if let Some((name, value)) = header.split_once(':') {
                        if name.eq_ignore_ascii_case("authorization") {
                            authorization.push(value.trim().to_string());
                        }
                    }
                }
                let mut stream = reader.into_inner();
                if index == 0 {
                    stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                } else {
                    let body = br#"{"ok":true}"#;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    stream.write_all(response.as_bytes()).await.unwrap();
                    stream.write_all(body).await.unwrap();
                }
                stream.shutdown().await.unwrap();
            }
            authorization
        });
        (format!("http://{address}/v1"), server)
    }

    #[tokio::test]
    async fn dispatch_pins_rotating_env_credential_across_native_scope_and_retry() {
        let (base_url, server) = retrying_auth_server().await;
        let env = Arc::new(RotatingEnv {
            reads: AtomicUsize::new(0),
        });
        let wire = WireClient::new(
            ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
            "native-test".to_string(),
            ProviderSettings {
                base_url,
                api_key: Some(ApiKeySource::Env("NATIVE_SCOPE_KEY".to_string())),
                default_max_retries: Some(1),
                native_tool_append: false,
                ..ProviderSettings::default()
            },
            &["responses"],
            &[],
            AuthStyle::Bearer,
            env.clone(),
        )
        .expect("build test wire client");
        let key = NativeKey::ephemeral().expect("create ephemeral native key");
        let credential = wire.resolve_dispatch().expect("resolve dispatch credential");
        let scope = wire.native_scope(
            &key,
            NativeContinuationDialect::OpenaiResponses,
            &credential,
        );
        let mut req = request();
        req.max_retries = Some(1);
        let root_scope = Scope::new_root(ConfigDocument::new());
        let (parsed, response_url_matches) = wire
            .send_json_with_redirect_mode(
                &credential,
                true,
                &root_scope,
                &req,
                &json!({}),
                "native retry test",
                RedirectMode::Normal,
                |_| Ok(true),
            )
            .await
            .expect("retry succeeds");
        assert!(parsed);
        assert!(response_url_matches);
        assert_eq!(env.reads.load(std::sync::atomic::Ordering::SeqCst), 1);

        let rotated = wire.resolve_dispatch().expect("resolve rotated credential");
        let rotated_scope = wire.native_scope(
            &key,
            NativeContinuationDialect::OpenaiResponses,
            &rotated,
        );
        assert_ne!(scope, rotated_scope);
        assert_eq!(env.reads.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(
            server.await.unwrap(),
            vec![
                "Bearer rotating-key-0".to_string(),
                "Bearer rotating-key-0".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn feedback_binds_the_dispatched_credential_not_the_later_environment() {
        struct MutableEnv(std::sync::Mutex<String>);
        impl EnvSource for MutableEnv {
            fn get(&self, name: &str) -> Option<String> {
                (name == "TEST_DISPATCH_KEY").then(|| self.0.lock().unwrap().clone())
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut authorization = String::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).await.unwrap();
                if line == "\r\n" { break; }
                if line.to_ascii_lowercase().starts_with("authorization:") {
                    authorization = line;
                }
            }
            let mut stream = reader.into_inner();
            stream.write_all(b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
            authorization
        });
        let env = Arc::new(MutableEnv(std::sync::Mutex::new("account-a-key".into())));
        let wire = WireClient::new(
            ObservedHttpClient::build(crate::USER_AGENT).unwrap(),
            "provider".into(),
            ProviderSettings {
                base_url: format!("http://{address}/v1"),
                api_key: Some(ApiKeySource::Env("TEST_DISPATCH_KEY".into())),
                native_tool_append: false,
                ..ProviderSettings::default()
            },
            &["responses"], &[], AuthStyle::Bearer, env.clone(),
        ).unwrap();
        let identity_a = wire.usage_identity().unwrap();
        *env.0.lock().unwrap() = "account-b-key".into();
        let dispatch = wire.resolve_dispatch().unwrap();
        let identity_b = wire.usage_identity_for(&dispatch);
        *env.0.lock().unwrap() = "account-a-key".into();
        assert_eq!(wire.usage_identity().as_deref(), Some(identity_a.as_str()));
        assert_ne!(identity_a, identity_b);
        let scope = Scope::new_root(ConfigDocument::new());
        let feedback = Arc::new(rcode_protocol::InvocationFailureFeedback::default());
        scope.register_service(feedback.clone()).unwrap();
        let result = wire.send_json_with_redirect_mode(
            &dispatch, false, &scope, &request(), &json!({}), "test", RedirectMode::Normal, |_| Ok(()),
        ).await;
        assert!(result.is_err());
        assert!(server.await.unwrap().contains("account-b-key"));
        assert_eq!(feedback.dispatch_identity().as_deref(), Some(identity_b.as_str()));
        assert!(matches!(feedback.take(), Some(rcode_protocol::ProviderFailure::Http { status: 429, .. })));
        assert!(!format!("{feedback:?}").contains(&identity_b));
    }

    #[tokio::test]
    async fn redirected_attempt_does_not_claim_an_account_identity() {
        let (base_url, server) = redirect_server(2, true).await;
        let wire = loopback_wire(&base_url);
        let scope = Scope::new_root(ConfigDocument::new());
        let feedback = Arc::new(rcode_protocol::InvocationFailureFeedback::default());
        scope.register_service(feedback.clone()).unwrap();
        wire.send_json_with_redirect_mode(
            &dispatch(&wire), false, &scope, &request(), &json!({}), "test", RedirectMode::Normal, |_| Ok(()),
        ).await.unwrap();
        assert_eq!(server.await.unwrap(), vec!["/v1", "/next"]);
        assert!(feedback.dispatch_identity().is_none());
    }

    #[tokio::test]
    async fn automatic_dispatch_disables_redirects_without_cache_controls() {
        let (base_url, server) = redirect_server(1, true).await;
        let wire = loopback_wire(&base_url);
        let scope = Scope::new_root(ConfigDocument::new());
        let error = wire
            .send_json_with_redirect_mode(
                &dispatch(&wire),
                true,
                &scope,
                &request(),
                &json!({}),
                "automatic native test",
                RedirectMode::Normal,
                |_| Ok(true),
            )
            .await
            .expect_err("automatic native requests must not follow redirects");
        assert!(error.to_string().contains("HTTP 307"));
        assert_eq!(server.await.unwrap(), vec!["/v1"]);

        let (base_url, server) = redirect_server(1, true).await;
        let wire = loopback_wire(&base_url);
        let scope = Scope::new_root(ConfigDocument::new());
        let feedback = Arc::new(rcode_protocol::InvocationFailureFeedback::default());
        scope.register_service(feedback.clone()).unwrap();
        let expected_identity = wire.usage_identity().unwrap();
        let error = wire
            .send_stream_with_redirect_mode(
                &dispatch(&wire),
                true,
                &scope,
                &request(),
                &json!({}),
                "automatic native test",
                RedirectMode::Normal,
            )
            .await
            .expect_err("automatic native streams must not follow redirects");
        assert!(error.to_string().contains("HTTP 307"));
        assert_eq!(feedback.dispatch_identity().as_deref(), Some(expected_identity.as_str()));
        assert!(matches!(feedback.take(), Some(rcode_protocol::ProviderFailure::Http { status: 307, .. })));
        assert_eq!(server.await.unwrap(), vec!["/v1"]);
    }

    #[test]
    fn native_scope_binds_final_provider_route_auth_and_headers() {
        let key = NativeKey::ephemeral().expect("create ephemeral native key");
        let credential_source =
            || ApiKeySource::Secret(SecretString::from("native-route-credential".to_string()));
        let make_wire =
            |provider_id: &str, base_url: &str, auth, extra_headers: &[(&str, &str)]| {
                configured_wire(
                    provider_id,
                    base_url,
                    &["responses"],
                    None,
                    None,
                    &[],
                    auth,
                    Some(credential_source()),
                    extra_headers,
                    false,
                )
            };
        let scope_for = |wire: &WireClient| {
            let credential = wire.resolve_dispatch().expect("resolve test credential");
            wire.native_scope(
                &key,
                NativeContinuationDialect::OpenaiResponses,
                &credential,
            )
        };

        let baseline = make_wire(
            "native-route",
            "http://127.0.0.1:1/v1",
            AuthStyle::Bearer,
            &[("x-route", "tenant-a")],
        );
        let baseline_scope = scope_for(&baseline);
        assert_ne!(
            baseline_scope,
            scope_for(&make_wire(
                "native-route",
                "http://127.0.0.1:1/v1",
                AuthStyle::Bearer,
                &[("x-route", "tenant-b")],
            ))
        );
        assert_ne!(
            baseline_scope,
            scope_for(&make_wire(
                "native-route",
                "http://127.0.0.1:1/v2",
                AuthStyle::Bearer,
                &[("x-route", "tenant-a")],
            ))
        );
        assert_ne!(
            baseline_scope,
            scope_for(&make_wire(
                "other-provider",
                "http://127.0.0.1:1/v1",
                AuthStyle::Bearer,
                &[("x-route", "tenant-a")],
            ))
        );
        assert_ne!(
            baseline_scope,
            scope_for(&make_wire(
                "native-route",
                "http://127.0.0.1:1/v1",
                AuthStyle::XApiKey,
                &[("x-route", "tenant-a")],
            ))
        );
    }

    async fn unauthorized_echo_server() -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut request_line = String::new();
            reader.read_line(&mut request_line).await.unwrap();
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).await.unwrap();
                if header.trim().is_empty() {
                    break;
                }
            }
            let mut stream = reader.into_inner();
            let body = br#"{"error":{"message":"invalid credential rotating-key-0"}}"#;
            let response = format!(
                "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
            stream.shutdown().await.unwrap();
        });
        (format!("http://{address}/v1"), server)
    }

    #[tokio::test]
    async fn diagnostics_use_the_dispatch_credential_snapshot() {
        let (base_url, server) = unauthorized_echo_server().await;
        let env = Arc::new(RotatingEnv {
            reads: AtomicUsize::new(0),
        });
        let wire = WireClient::new(
            ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
            "openai".to_string(),
            ProviderSettings {
                base_url,
                api_key: Some(ApiKeySource::Env("NATIVE_SCOPE_KEY".to_string())),
                default_max_retries: Some(0),
                native_tool_append: false,
                ..ProviderSettings::default()
            },
            &["responses"],
            &[],
            AuthStyle::Bearer,
            env.clone(),
        )
        .expect("build diagnostic wire client");
        let credential = wire.resolve_dispatch().expect("resolve dispatch credential");
        let scope = Scope::new_root(ConfigDocument::new());
        let error = wire
            .send_json_with_redirect_mode(
                &credential,
                false,
                &scope,
                &request(),
                &json!({}),
                "diagnostic snapshot test",
                RedirectMode::Normal,
                |_| Ok(()),
            )
            .await
            .expect_err("unauthorized response must fail");
        assert_eq!(env.reads.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(error.to_string().contains("[REDACTED]"));
        assert!(!error.to_string().contains("rotating-key-0"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn stream_dispatch_timestamp_excludes_failed_attempt_and_retry_backoff() {
        let (base_url, failure_ready, continue_failure, server) =
            retrying_stream_server().await;
        let wire = loopback_wire(&base_url);
        let scope = Scope::new_root(ConfigDocument::new());
        let mut req = request();
        req.max_retries = Some(1);
        let send = tokio::spawn(async move {
            wire.send_stream_with_redirect_mode(
                &dispatch(&wire),
                false,
                &scope,
                &req,
                &json!({}),
                "retry timestamp test",
                RedirectMode::Normal,
            )
            .await
        });

        let failed_attempt_before_response = failure_ready.await.expect("first request reached server");
        continue_failure.send(()).expect("release first response");
        let (response, dispatched_at, _) = send
            .await
            .expect("stream request task")
            .expect("retry succeeds");
        assert!(response.status().is_success());
        assert!(dispatched_at >= failed_attempt_before_response);
        assert_eq!(server.await.unwrap(), 2);
    }



    #[tokio::test]
    async fn prompt_cache_redirect_mode_disables_following_and_reports_effective_url() {
        let (base_url, server) = redirect_server(2, true).await;
        let wire = loopback_wire(&base_url);
        let scope = Scope::new_root(ConfigDocument::new());
        let (parsed, response_url_matches) = wire
            .send_json_with_redirect_mode(
                &dispatch(&wire),
                false,
                &scope,
                &request(),
                &json!({}),
                "prompt-cache test",
                RedirectMode::Normal,
                |_| Ok(true),
            )
            .await
            .expect("normal redirects preserve existing behavior");
        assert!(parsed);
        assert!(!response_url_matches);
        assert_eq!(server.await.unwrap(), vec!["/v1", "/next"]);

        let (base_url, server) = redirect_server(1, true).await;
        let wire = loopback_wire_without_redirect_following(&base_url);
        let scope = Scope::new_root(ConfigDocument::new());
        let error = wire
            .send_json_with_redirect_mode(
                &dispatch(&wire),
                false,
                &scope,
                &request(),
                &json!({"prompt_cache_key": "cache-affinity"}),
                "prompt-cache test",
                RedirectMode::Disabled,
                |_| Ok(true),
            )
            .await
            .expect_err("cache-controlled redirects fail without following");
        assert!(error.to_string().contains("HTTP 307"));
        assert_eq!(server.await.unwrap(), vec!["/v1"]);

        let (base_url, server) = redirect_server(2, true).await;
        let wire = loopback_wire(&base_url);
        let scope = Scope::new_root(ConfigDocument::new());
        let (response, _, _) = wire
            .send_stream_with_redirect_mode(
                &dispatch(&wire),
                false,
                &scope,
                &request(),
                &json!({}),
                "prompt-cache test",
                RedirectMode::Normal,
            )
            .await
            .expect("normal stream redirects preserve existing behavior");
        assert!(response.status().is_success());
        assert!(!wire.cache_response_matches(&response));
        assert_eq!(response.bytes().await.unwrap().as_ref(), br#"{"ok":true}"#);
        assert_eq!(server.await.unwrap(), vec!["/v1", "/next"]);

        let (base_url, server) = redirect_server(1, true).await;
        let wire = loopback_wire_without_redirect_following(&base_url);
        let scope = Scope::new_root(ConfigDocument::new());
        let error = wire
            .send_stream_with_redirect_mode(
                &dispatch(&wire),
                false,
                &scope,
                &request(),
                &json!({"prompt_cache_key": "cache-affinity"}),
                "prompt-cache test",
                RedirectMode::Disabled,
            )
            .await
            .expect_err("cache-controlled stream redirects fail without following");
        assert!(error.to_string().contains("HTTP 307"));
        assert_eq!(server.await.unwrap(), vec!["/v1"]);

        let (base_url, server) = redirect_server(1, false).await;
        let wire = loopback_wire(&base_url);
        let scope = Scope::new_root(ConfigDocument::new());
        let (parsed, response_url_matches) = wire
            .send_json_with_redirect_mode(
                &dispatch(&wire),
                false,
                &scope,
                &request(),
                &json!({}),
                "prompt-cache test",
                RedirectMode::Normal,
                |_| Ok(true),
            )
            .await
            .expect("unchanged completion route succeeds");
        assert!(parsed);
        assert!(response_url_matches);
        assert_eq!(server.await.unwrap(), vec!["/v1"]);

        let (base_url, server) = redirect_server(1, false).await;
        let wire = loopback_wire(&base_url);
        let scope = Scope::new_root(ConfigDocument::new());
        let (response, _, _) = wire
            .send_stream_with_redirect_mode(
                &dispatch(&wire),
                false,
                &scope,
                &request(),
                &json!({}),
                "prompt-cache test",
                RedirectMode::Normal,
            )
            .await
            .expect("unchanged stream route succeeds");
        assert!(wire.cache_response_matches(&response));
        assert_eq!(response.bytes().await.unwrap().as_ref(), br#"{"ok":true}"#);
        assert_eq!(server.await.unwrap(), vec!["/v1"]);
    }
    #[tokio::test]
    async fn prompt_cache_same_url_303_marks_response_unmatched() {
        let (base_url, server) = same_url_303_server().await;
        let wire = loopback_wire(&base_url);
        let scope = Scope::new_root(ConfigDocument::new());
        let (response, _, _) = wire
            .send_stream_with_redirect_mode(
                &dispatch(&wire),
                false,
                &scope,
                &request(),
                &json!({}),
                "prompt-cache test",
                RedirectMode::Normal,
            )
            .await
            .expect("same-URL 303 follows with a GET");
        assert!(response.status().is_success());
        assert_eq!(response.url().as_str(), wire.endpoint.as_str());
        assert!(!wire.cache_response_matches(&response));
        assert_eq!(response.bytes().await.unwrap().as_ref(), br#"{"ok":true}"#);
        assert_eq!(
            server.await.unwrap(),
            vec!["POST /v1", "GET /v1"]
        );
    }
}


/// Bounded jittered exponential backoff (`50-100ms`, `100-200ms`, ... capped at `2s`).
fn backoff_delay(attempt: u32) -> Duration {
    let exponent = attempt.min(5);
    let ceiling = 100u64.saturating_mul(1u64 << exponent).min(2_000);
    let half = ceiling / 2;
    let jitter = if half == 0 { 0 } else { jitter_u64() % (half + 1) };
    Duration::from_millis(half + jitter)
}

/// Allocation-free jitter source (atomic counter mixed with wall-clock nanoseconds).
static JITTER_STATE: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);

fn jitter_u64() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_nanos() as u64)
        .unwrap_or(0);
    let mut state = JITTER_STATE.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
        ^ nanos
        ^ now_ms();
    state ^= state >> 12;
    state ^= state << 25;
    state ^= state >> 27;
    state.wrapping_mul(0x2545_F491_4F6C_DD1D)
}


#[cfg(test)]
mod prompt_cache_implicit_binding_tests {
    use super::*;
    use crate::config::SystemEnv;

    #[test]
    fn prompt_cache_binding_is_available_for_safe_non_control_routes() {
        let wire = WireClient::new(
            ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
            "ollama".to_string(),
            ProviderSettings {
                base_url: "http://127.0.0.1:11434/v1".to_string(),
                native_tool_append: false,
                ..ProviderSettings::default()
            },
            &["chat", "completions"],
            &[],
            AuthStyle::Bearer,
            Arc::new(SystemEnv),
        )
        .expect("build compatible provider wire")
        .with_prompt_cache_for_test(
            Some(PromptCacheConfig {
                scope: "local-account".to_string(),
                explicit_writes: false,
            }),
            None,
            false,
        )
        .expect("configure policy without first-party controls");

        assert!(!wire.cache_control_enabled());
        assert!(wire
            .prompt_cache_binding("local-model", "generic_chat")
            .is_some());
    }

    #[test]
    fn prompt_cache_binding_treats_empty_root_path_as_slash() {
        let binding_for = |base_url: &str| {
            WireClient::new(
                ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
                "deepseek".to_string(),
                ProviderSettings {
                    base_url: base_url.to_string(),
                    native_tool_append: false,
                    ..ProviderSettings::default()
                },
                &["responses"],
                &[],
                AuthStyle::Bearer,
                Arc::new(SystemEnv),
            )
            .expect("build DeepSeek wire")
            .with_prompt_cache_for_test(
                Some(PromptCacheConfig {
                    scope: "deepseek-account".to_string(),
                    explicit_writes: false,
                }),
                None,
                false,
            )
            .expect("configure prompt-cache policy")
            .prompt_cache_binding("deepseek-chat", "deepseek_responses")
            .expect("safe route has an implicit cache binding")
        };

        assert_eq!(
            binding_for("https://api.deepseek.com"),
            binding_for("https://api.deepseek.com/")
        );
    }
}
#[cfg(test)]
mod model_listing_tests {
    use super::*;
    use crate::config::{ApiKeySource, EnvSource};
    use rcode_core::{ConfigDocument, CoreError};
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    struct TestEnv;

    impl EnvSource for TestEnv {
        fn get(&self, name: &str) -> Option<String> {
            (name == "MODEL_LISTING_KEY").then(|| "local-listing-key".to_string())
        }
    }

    fn wire(base_url: String, timeout_ms: Option<u64>) -> WireClient {
        WireClient::new(
            ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
            "listing-provider".to_string(),
            ProviderSettings {
                base_url,
                api_key: Some(ApiKeySource::Env("MODEL_LISTING_KEY".to_string())),
                default_timeout_ms: timeout_ms,
                default_max_retries: Some(0),
                extra_headers: HashMap::from([("x-route-label".to_string(), "local".to_string())]),
                native_tool_append: false,
                ..ProviderSettings::default()
            },
            &["chat", "completions"],
            &[("anthropic-version", "2023-06-01")],
            AuthStyle::Bearer,
            Arc::new(TestEnv),
        )
        .expect("build listing wire client")
    }

    #[tokio::test]
    async fn model_listing_get_preserves_base_path_query_auth_and_headers() {
        let (base_url, server) = model_listing_test_support::model_server(vec![
            r#"{"data":[]}"#.to_string(),
        ])
        .await;
        let wire = wire(format!("{base_url}?tenant=local"), Some(1_000));
        let scope = Scope::new_root(ConfigDocument::new());
        let credential = wire
            .resolve_model_listing_credential()
            .expect("resolve test credential");
        let body = wire
            .get_model_listing_page(&scope, Some("cursor /&value"), &credential)
            .await
            .expect("fetch model listing page");
        assert_eq!(body, br#"{"data":[]}"#);

        let requests = server.await.expect("join local model server");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "GET");
        assert_eq!(
            requests[0].target,
            "/v1/models?tenant=local&after_id=cursor+%2F%26value"
        );
        assert_eq!(
            requests[0].headers.get("authorization").map(String::as_str),
            Some("Bearer local-listing-key")
        );
        assert_eq!(
            requests[0]
                .headers
                .get("anthropic-version")
                .map(String::as_str),
            Some("2023-06-01")
        );
        assert_eq!(
            requests[0]
                .headers
                .get("x-route-label")
                .map(String::as_str),
            Some("local")
        );
    }

    #[tokio::test]
    async fn model_listing_rejects_url_credentials_without_filtering_public_query_values() {
        let (base_url, server) = model_listing_test_support::model_server(vec![
            r#"{"data":[{"id":"x","display_name":"safe"}]}"#.to_string(),
            r#"{"data":[{"id":"model-url-user/name"}]}"#.to_string(),
            r#"{"data":[{"id":"public","display_name":"model-url:secret"}]}"#.to_string(),
            r#"{"data":[{"id":"model-query/secret"}]}"#.to_string(),
        ])
        .await;
        let base_url = base_url.replacen(
            "http://",
            "http://url-user%2Fname:url%3Asecret@",
            1,
        );
        let base_url = format!("{base_url}?api_key=query%2Fsecret&tenant=x");
        let wire = wire(base_url, Some(1_000));
        let scope = Scope::new_root(ConfigDocument::new());
        let credential = wire
            .resolve_model_listing_credential()
            .expect("resolve test credential");

        for index in 0..4 {
            let bytes = wire
                .get_model_listing_page(&scope, None, &credential)
                .await
                .expect("fetch local model listing");
            let response: serde_json::Value =
                serde_json::from_slice(&bytes).expect("parse local model response");
            let model: ProviderModelInfo =
                serde_json::from_value(response["data"][0].clone())
                    .expect("parse allowlisted model fields");
            let validation =
                wire.validate_discovered_models(std::slice::from_ref(&model), &credential);
            if index == 0 {
                validation.expect("short nonsecret query value is allowed in model IDs");
            } else {
                let error = validation.expect_err("URL credential reflection must fail");
                for sensitive in ["url-user/name", "url:secret", "query/secret"] {
                    assert!(!error.to_string().contains(sensitive));
                }
            }
        }

        let requests = server.await.expect("join local model server");
        assert_eq!(requests.len(), 4);
        for request in requests {
            assert_eq!(
                request.target,
                "/v1/models?api_key=query%2Fsecret&tenant=x"
            );
        }
    }
    #[tokio::test]
    async fn model_listing_does_not_follow_redirects() {
        let (base_url, server) = model_listing_test_support::model_server_with_status(vec![(
            302,
            r#"{"data":[]}"#.to_string(),
        )])
        .await;
        let wire = wire(base_url, Some(1_000));
        let scope = Scope::new_root(ConfigDocument::new());
        let credential = wire
            .resolve_model_listing_credential()
            .expect("resolve test credential");
        let error = wire
            .get_model_listing_page(&scope, None, &credential)
            .await
            .expect_err("redirect response must be rejected");
        assert!(error.to_string().contains("302"));

        let requests = server.await.expect("join local redirect server");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "GET");
    }


    async fn stalled_server() -> (
        String,
        oneshot::Receiver<()>,
        oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback listener");
        let address = listener.local_addr().expect("read loopback address");
        let (accepted_tx, accepted_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept model request");
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.expect("read request line");
            loop {
                let mut header = String::new();
                reader
                    .read_line(&mut header)
                    .await
                    .expect("read request header");
                if header.trim().is_empty() {
                    break;
                }
            }
            let _ = accepted_tx.send(());
            let _ = release_rx.await;
        });
        (
            format!("http://{address}/v1"),
            accepted_rx,
            release_tx,
            server,
        )
    }

    #[tokio::test]
    async fn model_listing_timeout_bounds_the_http_operation() {
        let (base_url, mut accepted, release, server) = stalled_server().await;
        let wire = wire(base_url, Some(50));
        let scope = Scope::new_root(ConfigDocument::new());
        let credential = wire
            .resolve_model_listing_credential()
            .expect("resolve test credential");
        let mut request = Box::pin(wire.get_model_listing_page(&scope, None, &credential));
        tokio::select! {
            result = &mut request => panic!("listing unexpectedly completed: {result:?}"),
            _ = &mut accepted => {}
        }
        assert!(matches!(
            request.await,
            Err(CoreError::Timeout { timeout_ms: 50, .. })
        ));
        let _ = release.send(());
        server.await.expect("join stalled model server");
    }

    #[tokio::test]
    async fn model_listing_cancellation_aborts_the_http_operation() {
        let (base_url, mut accepted, release, server) = stalled_server().await;
        let wire = wire(base_url, None);
        let scope = Scope::new_root(ConfigDocument::new());
        let credential = wire
            .resolve_model_listing_credential()
            .expect("resolve test credential");
        let mut request = Box::pin(wire.get_model_listing_page(&scope, None, &credential));
        tokio::select! {
            result = &mut request => panic!("listing unexpectedly completed: {result:?}"),
            _ = &mut accepted => {}
        }
        scope.cancel();
        assert!(matches!(request.await, Err(CoreError::Cancelled)));
        let _ = release.send(());
        server.await.expect("join stalled model server");
    }
    #[tokio::test]
    async fn model_listing_http_errors_do_not_echo_provider_bodies() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback listener");
        let address = listener.local_addr().expect("read loopback address");
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept model request");
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.expect("read request line");
            loop {
                let mut header = String::new();
                reader
                    .read_line(&mut header)
                    .await
                    .expect("read request header");
                if header.trim().is_empty() {
                    break;
                }
            }
            let mut stream = reader.into_inner();
            let body = br#"{"error":{"message":"untrusted upstream detail"}}"#;
            let response = format!(
                "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("write error headers");
            stream.write_all(body).await.expect("write error body");
            stream.shutdown().await.expect("close error response");
        });
        let wire = WireClient::new(
            ObservedHttpClient::build(crate::USER_AGENT).expect("build test HTTP client"),
            "openai".to_string(),
            ProviderSettings {
                base_url: format!("http://{address}/v1"),
                api_key: Some(ApiKeySource::Env("MODEL_LISTING_KEY".to_string())),
                default_timeout_ms: Some(1_000),
                default_max_retries: Some(0),
                native_tool_append: false,
                ..ProviderSettings::default()
            },
            &["responses"],
            &[],
            AuthStyle::Bearer,
            Arc::new(TestEnv),
        )
        .expect("build Responses listing wire client");
        let scope = Scope::new_root(ConfigDocument::new());
        let credential = wire
            .resolve_model_listing_credential()
            .expect("resolve test credential");
        let error = wire
            .get_model_listing_page(&scope, None, &credential)
            .await
            .expect_err("unauthorized listing must fail");
        assert!(error.to_string().contains("401"));
        assert!(!error.to_string().contains("untrusted upstream detail"));
        assert!(!error.to_string().contains("local-listing-key"));
        server.await.expect("join error response server");
    }

}

#[cfg(test)]
mod upstream_diagnostic_tests {
    use super::*;
    use serde_json::json;

    fn base_request() -> LlmRequest {
        LlmRequest {
            provider: "openai".to_string(),
            model: "gpt-test-model".to_string(),
            thinking_level: None,
            system_prompt: None,
            messages: Vec::new(),
            tools: Vec::new(),
            temperature: None,
            max_tokens: None,
            timeout_ms: Some(5_000),
            streaming_timeout_ms: None,
            max_retries: Some(0),
            extra: serde_json::Map::new(),
            native_tool_appends: Vec::new(),
        }
    }

    #[test]
    fn diagnostic_secrets_collects_nonempty_credential_and_header_tokens() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            HeaderValue::from_static("Bearer short-tok-9"),
        );
        headers.insert("x-api-key", HeaderValue::from_static("xkey-123"));
        let credential = DispatchCredential {
            credential: Some(SecretString::from("short-tok-9".to_string())),
            headers,
        };
        let secrets = credential.diagnostic_secrets();
        assert_eq!(secrets, vec!["short-tok-9", "Bearer short-tok-9", "xkey-123"]);

        let mut short_only = HeaderMap::new();
        short_only.insert("x-api-key", HeaderValue::from_static("ab"));
        let credential = DispatchCredential {
            credential: None,
            headers: short_only,
        };
        assert_eq!(credential.diagnostic_secrets(), vec!["ab"]);
    }

    #[test]
    fn outbound_cookie_and_native_compaction_secrets_are_protected() {
        let mut headers = HeaderMap::new();
        headers.insert("cookie", HeaderValue::from_static("session=cookie-private-42; mode=other-private"));
        let credential = DispatchCredential { credential: None, headers };
        let secrets = credential.diagnostic_secrets();
        assert!(secrets.contains(&"cookie-private-42"));
        assert!(secrets.contains(&"other-private"));
        let mut request = base_request();
        request.extra.insert(rcode_protocol::NATIVE_COMPACTION_KEY.to_string(), json!({
            "payload": [{"type": "compaction", "encrypted_content": "native-private-42"}]
        }));
        assert_eq!(native_diagnostic_secrets(&request).unwrap(), vec!["native-private-42"]);
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        let body = br#"{"error":{"message":"cookie-private-42 native-private-42 request req-123"}}"#;
        let owned: Vec<String> = secrets.iter().map(|value| (*value).to_owned()).collect();
        let diagnostics = error_body_diagnostics(StatusCode::BAD_REQUEST, body, &request, &owned,
            AuthStyle::Bearer, &scope, tokio::time::Instant::now() + Duration::from_secs(1), true)
            .unwrap().unwrap();
        assert_eq!(diagnostics.detail.unwrap().message.unwrap(), "[REDACTED] [REDACTED] request req-123");
    }

    #[test]
    fn native_collection_overflow_fails_closed_and_allowlisted_secrets_are_suppressed() {
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        let mut request = base_request();
        request.extra.insert(rcode_protocol::NATIVE_COMPACTION_KEY.to_string(), json!({
            "payload": (0..65).map(|index| json!({"encrypted_content": format!("native-{index}")})).collect::<Vec<_>>()
        }));
        let body = br#"{"error":{"message":"native-64"}}"#;
        assert!(native_diagnostic_secrets(&request).is_none());
        assert!(error_body_diagnostics(StatusCode::BAD_REQUEST, body, &request, &[],
            AuthStyle::Bearer, &scope, tokio::time::Instant::now() + Duration::from_secs(1), true)
            .unwrap().is_none());
        let request = base_request();
        let body = br#"{"error":{"code":"model_access_denied"}}"#;
        let credentials = vec!["model_access_denied".to_owned()];
        let result = error_body_diagnostics(StatusCode::FORBIDDEN, body, &request, &credentials,
            AuthStyle::Bearer, &scope, tokio::time::Instant::now() + Duration::from_secs(1), true)
            .unwrap().unwrap();
        assert!(result.hint.is_some());
        assert!(result.detail.is_none());
    }

    #[test]
    fn failure_detail_prioritizes_redacts_and_preserves_identifiers_and_urls() {
        let value = json!({
            "error": {
                "message": "key ab echoed for gpt-4o-mini req-7788 https://api.example.com/v1/models?x=1 prompt-phrase\nnext",
                "code": "invalid_api_key"
            },
            "message": "fallback message should not win"
        });
        let detail = failure_detail("provider stream failed", &value, &["ab"]);
        assert!(detail.starts_with("provider stream failed: "));
        assert!(detail.contains("[REDACTED]"));
        assert!(!detail.contains("ab echoed"));
        assert!(detail.contains("gpt-4o-mini"));
        assert!(detail.contains("req-7788"));
        assert!(detail.contains("https://api.example.com/v1/models?x=1"));
        assert!(detail.contains("prompt-phrase\\nnext"));
        assert!(!detail.contains("prompt-phrase\nnext"));
        assert!(!detail.contains("fallback message should not win"));
    }

    #[test]
    fn failure_detail_supports_response_error_message_and_fails_closed_to_prefix() {
        let prefix = "openai Responses response failed";
        let wrapper = json!({
            "type": "response.failed",
            "response": {"error": {"message": "denied for sk-live-secret-99", "code": "server_error"}},
            "message": "outer fallback"
        });
        assert_eq!(
            failure_detail(prefix, &wrapper, &["sk-live-secret-99"]),
            format!("{prefix}: denied for [REDACTED]")
        );

        for value in [
            json!({"error": {"code": "server_error"}}),
            json!({"message": "   \n  "}),
            json!({"detail": "x".repeat(9_000)}),
            json!({"message": "api_key=\"unterminated credential echo"}),
        ] {
            assert_eq!(failure_detail(prefix, &value, &["sk-live-secret-99"]), prefix);
        }
    }

    #[test]
    fn http_diagnostics_redact_credentials_and_native_opaque_strings_only() {
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        let mut request = base_request();
        let mut assistant = rcode_protocol::DialogMessage::assistant(
            "prior reply".to_string(),
            Vec::new(),
            0,
        );
        assistant.extra.insert(
            rcode_protocol::PROVIDER_CONTINUATION_KEY.to_string(),
            json!({
                "version": 1,
                "payload": {"encrypted_content": "native-opaque-blob-42", "type": "reasoning"}
            }),
        );
        request.messages.push(assistant);
        let input = r#"{"error":{"message":"bad credential z9 or native-opaque-blob-42; keep model gpt-4o-mini req-12345 https://example.test/path and user prompt text","code":"invalid_api_key","type":"authentication_error"}}"#;
        let credential_secrets = vec!["z9".to_string()];
        let result = error_body_diagnostics(
            StatusCode::UNAUTHORIZED,
            input.as_bytes(),
            &request,
            &credential_secrets,
            AuthStyle::Bearer,
            &scope,
            tokio::time::Instant::now() + Duration::from_secs(1),
            true,
        )
        .unwrap()
        .expect("diagnostics present");
        let detail = result.detail.expect("detail present");
        assert_eq!(result.hint, Some("upstream reports invalid or missing credentials"));
        assert_eq!(detail.code, Some("invalid_api_key"));
        assert_eq!(detail.error_type, Some("authentication_error"));
        let message = detail.message.expect("redacted message");
        assert!(message.contains("bad credential [REDACTED] or [REDACTED]"), "{message}");
        assert!(!message.contains("z9") && !message.contains("native-opaque-blob-42"));
        assert!(message.contains("model gpt-4o-mini req-12345 https://example.test/path and user prompt text"));

        let cancelled = Scope::new_root(rcode_core::ConfigDocument::new());
        cancelled.cancel();
        assert!(matches!(
            error_body_diagnostics(
                StatusCode::UNAUTHORIZED,
                input.as_bytes(),
                &request,
                &credential_secrets,
                AuthStyle::Bearer,
                &cancelled,
                tokio::time::Instant::now() + Duration::from_secs(1),
                true,
            ),
            Err(CoreError::Cancelled)
        ));
    }
}

// Spec: LLM-API-03. Retry-After accepts delta-seconds and all HTTP-date forms.
fn parse_retry_after(value: &str, now: SystemTime) -> Option<Duration> {
    if !value.is_empty() && value.bytes().all(|c| c.is_ascii_digit()) {
        return value.parse::<u64>().ok().map(Duration::from_secs);
    }
    if value.bytes().any(|byte| byte.is_ascii_whitespace() && byte != b' ') { return None; }
    let now_secs = now.duration_since(UNIX_EPOCH).ok()?.as_secs();
    let current_year = civil_year(i64::try_from(now_secs / 86400).ok()?);
    let mut fields = value.split_ascii_whitespace();
    let parts = (fields.next(), fields.next(), fields.next(), fields.next(), fields.next(), fields.next(), fields.next());
    let (day, month, year, clock, weekday) = match parts {
        (Some(weekday), Some(day), Some(month), Some(year), Some(clock), Some("GMT"), None)
            if value.len() == 29 && day.len() == 2 && year.len() == 4 => {
            (parse_decimal(day)?, month_number(month)?, parse_decimal(year)?, clock, weekday_number(weekday.strip_suffix(',')?, false)?)
        }
        (Some(weekday), Some(date), Some(clock), Some("GMT"), None, None, None)
            if value.len() == weekday.len() + 23 => {
            let mut date = date.split('-');
            let day_text = date.next()?;
            if day_text.len() != 2 { return None; }
            let day = parse_decimal(day_text)?;
            let month = month_number(date.next()?)?;
            let year_text = date.next()?;
            if date.next().is_some() || year_text.len() != 2 { return None; }
            let short_year = parse_decimal(year_text)?;
            let mut year = current_year.div_euclid(100) * 100 + short_year;
            if year > current_year + 50 { year -= 100; }
            (day, month, year, clock, weekday_number(weekday.strip_suffix(',')?, true)?)
        }
        (Some(weekday), Some(month), Some(day), Some(clock), Some(year), None, None)
            if value.len() == 24 && (day.len() == 1 || day.len() == 2) && year.len() == 4 => {
            (parse_decimal(day)?, month_number(month)?, parse_decimal(year)?, clock, weekday_number(weekday, false)?)
        }
        _ => return None,
    };
    if clock.len() != 8 || clock.as_bytes()[2] != b':' || clock.as_bytes()[5] != b':' { return None; }
    let mut time = clock.split(':');
    let hour = parse_decimal(time.next()?)?;
    let minute = parse_decimal(time.next()?)?;
    let second = parse_decimal(time.next()?)?;
    if time.next().is_some() || hour > 23 || minute > 59 || second > 59 || !(0..=9999).contains(&year) {
        return None;
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let max_day = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    if day < 1 || day > max_day { return None; }
    let adjusted_year = year - i64::from(month <= 2);
    let era = adjusted_year.div_euclid(400);
    let yoe = adjusted_year - era * 400;
    let adjusted_month = month + if month > 2 { -3 } else { 9 };
    let days = era * 146097 + yoe * 365 + yoe / 4 - yoe / 100
        + (153 * adjusted_month + 2) / 5 + day - 1 - 719468;
    if (days + 4).rem_euclid(7) != weekday { return None; }
    let target = days.checked_mul(86400)?.checked_add(hour * 3600 + minute * 60 + second)?;
    let now_duration = now.duration_since(UNIX_EPOCH).ok()?;
    if target < 0 { return Some(Duration::ZERO); }
    Some(Duration::from_secs(target as u64).saturating_sub(now_duration))
}

fn parse_decimal(value: &str) -> Option<i64> {
    if value.is_empty() || !value.bytes().all(|c| c.is_ascii_digit()) { return None; }
    value.parse().ok()
}

fn month_number(value: &str) -> Option<i64> {
    Some(match value {
        "Jan" => 1, "Feb" => 2, "Mar" => 3, "Apr" => 4, "May" => 5, "Jun" => 6,
        "Jul" => 7, "Aug" => 8, "Sep" => 9, "Oct" => 10, "Nov" => 11, "Dec" => 12,
        _ => return None,
    })
}

fn weekday_number(value: &str, long: bool) -> Option<i64> {
    Some(match (value, long) {
        ("Sun", false) | ("Sunday", true) => 0,
        ("Mon", false) | ("Monday", true) => 1,
        ("Tue", false) | ("Tuesday", true) => 2,
        ("Wed", false) | ("Wednesday", true) => 3,
        ("Thu", false) | ("Thursday", true) => 4,
        ("Fri", false) | ("Friday", true) => 5,
        ("Sat", false) | ("Saturday", true) => 6,
        _ => return None,
    })
}

fn civil_year(days_since_epoch: i64) -> i64 {
    let days = days_since_epoch + 719468;
    let era = days.div_euclid(146097);
    let doe = days - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    year + i64::from(mp >= 10)
}

#[cfg(test)]
mod retry_after_tests {
    use super::*;

    #[test]
    fn accepts_seconds_and_http_dates_and_clamps_past_dates() {
        let now = UNIX_EPOCH + Duration::from_secs(784_111_770);
        assert_eq!(parse_retry_after("30", now), Some(Duration::from_secs(30)));
        for value in [
            "Sun, 06 Nov 1994 08:49:37 GMT",
            "Sunday, 06-Nov-94 08:49:37 GMT",
            "Sun Nov  6 08:49:37 1994",
        ] {
            assert_eq!(parse_retry_after(value, now), Some(Duration::from_secs(7)));
        }
        assert_eq!(parse_retry_after("Sun, 06 Nov 1994 08:49:00 GMT", now), Some(Duration::ZERO));
        assert_eq!(parse_retry_after("Sun, 31 Feb 1994 08:49:37 GMT", now), None);
        assert_eq!(parse_retry_after("Bogus, 06 Nov 1994 08:49:37 GMT", now), None);
        assert_eq!(parse_retry_after("Mon, 06 Nov 1994 08:49:37 GMT", now), None);
        assert_eq!(parse_retry_after("Sun, 6 Nov 1994 08:49:37 GMT", now), None);
        assert_eq!(parse_retry_after("Sun, 06 Nov 1994 8:49:37 GMT", now), None);
        assert_eq!(parse_retry_after("-1", now), None);
    }
}
