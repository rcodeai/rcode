//! Cancellation-aware HTTP transport with bounded retries and provider-level deadlines.
//!
//! Spec: LLM-API-03, LLM-EXC-03, LLM-ACC-03

use crate::config::{ApiKeySource, EnvSource, ProviderSettings};
use crate::{external, now_ms};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT};
use reqwest::{Client, Response, StatusCode, Url};
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::LlmRequest;
use serde_json::Value;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
}

struct DiagnosticResponse {
    status: StatusCode,
    response: Response,
    operation: &'static str,
}

impl WireFailure {
    fn fatal(error: CoreError) -> Self {
        Self {
            retryable: false,
            error,
            diagnostic_response: None,
        }
    }

    fn retryable(error: CoreError) -> Self {
        Self {
            retryable: true,
            error,
            diagnostic_response: None,
        }
    }
}

const ERROR_BODY_LIMIT: usize = 8 * 1024;
const ERROR_BODY_PROBE_TIMEOUT: Duration = Duration::from_millis(100);

/// HTTP client shared by one concrete provider adapter.
pub(crate) struct WireClient {
    client: Client,
    endpoint: Url,
    provider_id: String,
    api_key: Option<ApiKeySource>,
    auth: AuthStyle,
    headers: HeaderMap,
    default_timeout_ms: Option<u64>,
    default_max_retries: Option<u32>,
    env: Arc<dyn EnvSource>,
}

impl fmt::Debug for WireClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names: Vec<&str> = self.headers.keys().map(HeaderName::as_str).collect();
        f.debug_struct("WireClient")
            .field("provider_id", &self.provider_id)
            .field("endpoint", &redacted_url(&self.endpoint))
            .field("api_key", &self.api_key)
            .field("auth_style", &self.auth)
            .field("header_names", &header_names)
            .field("default_timeout_ms", &self.default_timeout_ms)
            .field("default_max_retries", &self.default_max_retries)
            .finish()
    }
}

impl WireClient {
    /// Builds one provider endpoint, merging provider defaults with configured extra headers.
    pub(crate) fn new(
        client: Client,
        provider_id: String,
        settings: ProviderSettings,
        path: &[&str],
        default_headers: &[(&str, &str)],
        auth: AuthStyle,
        env: Arc<dyn EnvSource>,
    ) -> CoreResult<Self> {
        let endpoint = endpoint_url(&provider_id, &settings.base_url, path)?;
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
            endpoint,
            provider_id,
            api_key: settings.api_key,
            auth,
            headers,
            default_timeout_ms: settings.default_timeout_ms,
            default_max_retries: settings.default_max_retries,
            env,
        })
    }

    pub(crate) fn provider_id(&self) -> &str {
        &self.provider_id
    }

    /// Sends one JSON request, parsing the full response body without an extra copy.
    ///
    /// The effective timeout is one whole-operation deadline covering attempts, backoff, headers,
    /// and body completion (`LLM-API-03`). `parse` runs once on the successful body and maps
    /// malformed provider payloads to non-retryable errors (`LLM-API-03`).
    pub(crate) async fn send_json<T, F>(
        &self,
        scope: &Scope,
        req: &LlmRequest,
        body: &Value,
        operation: &'static str,
        parse: F,
    ) -> CoreResult<T>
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
                    match self.attempt_parsed(scope, body, operation, &parse).await {
                        Ok(value) => return Ok(Ok(value)),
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
            Ok(value) => Ok(value),
            Err(failure) => Err(
                self.failure_error(scope, failure, timeout_ms, operation_started)
                    .await,
            ),
        }
    }

    /// Opens a successful streaming response, retrying only before any event is consumed.
    ///
    /// The effective timeout bounds connection establishment, retries/backoff, and header
    /// acquisition; `effective_timeout_ms` supplies the same duration for the caller's SSE
    /// per-read idle timeout.
    pub(crate) async fn send_stream(
        &self,
        scope: &Scope,
        req: &LlmRequest,
        body: &Value,
        operation: &'static str,
    ) -> CoreResult<Response> {
        let timeout_ms = self.effective_timeout_ms(req);
        let max_retries = self.effective_retries(req);
        let operation_started = tokio::time::Instant::now();
        let result = self
            .with_deadline("stream", timeout_ms, async {
                let mut retries = 0;
                loop {
                    match self
                        .attempt_response(scope, body, "text/event-stream", operation)
                        .await
                    {
                        Ok(response) => return Ok(Ok(response)),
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
            Ok(response) => Ok(response),
            Err(failure) => Err(
                self.failure_error(scope, failure, timeout_ms, operation_started)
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
        scope: &Scope,
        body: &Value,
        operation: &'static str,
        parse: &F,
    ) -> Result<T, WireFailure>
    where
        F: Fn(&[u8]) -> CoreResult<T>,
    {
        let response = self
            .attempt_response(scope, body, "application/json", operation)
            .await?;
        match cancel_or(scope, response.bytes()).await {
            Ok(Ok(bytes)) => parse(&bytes).map_err(WireFailure::fatal),
            Ok(Err(error)) => Err(self.network_failure(error)),
            Err(failure) => Err(failure),
        }
    }

    async fn attempt_response(
        &self,
        scope: &Scope,
        body: &Value,
        accept: &'static str,
        operation: &'static str,
    ) -> Result<Response, WireFailure> {
        let request = self
            .request(body)
            .map_err(WireFailure::fatal)?
            .header(ACCEPT, accept);
        let response = cancel_or(scope, request.send())
            .await?
            .map_err(|error| self.network_failure(error))?;
        let status = response.status();
        if !status.is_success() {
            return Err(self.status_failure(status, response, operation));
        }
        Ok(response)
    }

    fn request(&self, body: &Value) -> CoreResult<reqwest::RequestBuilder> {
        let mut headers = self.headers.clone();
        if let Some(source) = &self.api_key {
            let secret = source.resolve(self.env.as_ref()).ok_or_else(|| {
                let env_name = source.env_name().unwrap_or("<unknown>");
                external(format!(
                    "provider '{}' API key environment variable '{env_name}' is not set",
                    self.provider_id
                ))
            })?;
            let (name, value) = match self.auth {
                AuthStyle::Bearer => (
                    HeaderName::from_static("authorization"),
                    format!("Bearer {secret}"),
                ),
                AuthStyle::XApiKey => (HeaderName::from_static("x-api-key"), secret),
            };
            headers.insert(
                name,
                HeaderValue::from_str(&value).map_err(|_| {
                    external(format!(
                        "provider '{}': API key is not a valid header value",
                        self.provider_id
                    ))
                })?,
            );
        }
        Ok(self
            .client
            .post(self.endpoint.clone())
            .headers(headers)
            .json(body))
    }

    fn status_failure(
        &self,
        status: StatusCode,
        response: Response,
        operation: &'static str,
    ) -> WireFailure {
        // 408 request timeout, 429 rate limit, and 5xx are transient (`LLM-API-03`).
        let retryable = status == StatusCode::TOO_MANY_REQUESTS
            || status == StatusCode::REQUEST_TIMEOUT
            || status.is_server_error();
        let error = self.status_error(status, operation, None);
        let diagnostic_response = if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
        {
            Some(DiagnosticResponse {
                status,
                response,
                operation,
            })
        } else {
            None
        };
        WireFailure {
            retryable,
            error,
            diagnostic_response,
        }
    }

    fn status_error(
        &self,
        status: StatusCode,
        operation: &str,
        hint: Option<&str>,
    ) -> CoreError {
        let reason = status.canonical_reason().unwrap_or("provider error");
        match hint {
            Some(hint) => external(format!(
                "{} returned HTTP {} ({reason}) for {operation}; {hint}",
                self.provider_id,
                status.as_u16(),
            )),
            None => external(format!(
                "{} returned HTTP {} ({reason}) for {operation}",
                self.provider_id,
                status.as_u16(),
            )),
        }
    }

    async fn failure_error(
        &self,
        scope: &Scope,
        failure: WireFailure,
        timeout_ms: Option<u64>,
        operation_started: tokio::time::Instant,
    ) -> CoreError {
        let WireFailure {
            error,
            diagnostic_response,
            ..
        } = failure;
        let Some(diagnostic) = diagnostic_response else {
            return error;
        };
        let remaining = timeout_ms
            .map(|ms| Duration::from_millis(ms).saturating_sub(operation_started.elapsed()))
            .unwrap_or(ERROR_BODY_PROBE_TIMEOUT)
            .min(ERROR_BODY_PROBE_TIMEOUT);
        match self
            .error_body_hint(scope, diagnostic.response, diagnostic.status, remaining)
            .await
        {
            Ok(Some(hint)) => self.status_error(diagnostic.status, diagnostic.operation, Some(hint)),
            Ok(None) => error,
            Err(error) => error,
        }
    }

    async fn error_body_hint(
        &self,
        scope: &Scope,
        response: Response,
        status: StatusCode,
        budget: Duration,
    ) -> CoreResult<Option<&'static str>> {
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        if response
            .content_length()
            .is_some_and(|length| length > ERROR_BODY_LIMIT as u64)
            || budget.is_zero()
        {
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
                match response.chunk().await {
                    Ok(Some(chunk)) => {
                        if chunk.len() > ERROR_BODY_LIMIT - body.len() {
                            return None;
                        }
                        body.extend_from_slice(&chunk);
                    }
                    Ok(None) => return error_body_hint(status, &body),
                    Err(_) => return None,
                }
            }
        };
        match cancel_or(scope, tokio::time::timeout(budget, read_body)).await {
            Err(failure) => Err(failure.error),
            Ok(Err(_)) => Ok(None),
            Ok(Ok(hint)) => Ok(hint),
        }
    }

    fn network_failure(&self, error: reqwest::Error) -> WireFailure {
        // `without_url` keeps potentially sensitive base URLs out of diagnostics.
        WireFailure::retryable(external(format!(
            "{} request failed: {}",
            self.provider_id,
            error.without_url()
        )))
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

fn error_body_hint(status: StatusCode, body: &[u8]) -> Option<&'static str> {
    let value: Value = serde_json::from_slice(body).ok()?;
    let error = value.get("error")?;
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


/// Races one future against scope cancellation (`LLM-API-03`, `CTR-INV-01`).
async fn cancel_or<F: Future>(scope: &Scope, future: F) -> Result<F::Output, WireFailure> {
    match scope.cancellation().run_until_cancelled(future).await {
        Some(output) => Ok(output),
        None => Err(WireFailure::fatal(CoreError::Cancelled)),
    }
}

/// Parses a configured base URL and appends the protocol path without discarding its query.
fn endpoint_url(provider_id: &str, base_url: &str, path: &[&str]) -> CoreResult<Url> {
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
    Ok(url)
}

/// Renders a URL without userinfo, query, or fragment for `Debug` output.
fn redacted_url(url: &Url) -> String {
    let mut safe = url.clone();
    let _ = safe.set_username("");
    let _ = safe.set_password(None);
    safe.set_query(None);
    safe.set_fragment(None);
    safe.to_string()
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
