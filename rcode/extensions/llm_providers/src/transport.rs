//! Cancellation-aware HTTP transport with bounded retries and provider-level deadlines.
//!
//! Spec: LLM-API-03, LLM-EXC-03, LLM-ACC-03

mod redaction;

use crate::config::{ApiKeySource, EnvSource, ProviderSettings};
use crate::{external, now_ms};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT};
use reqwest::{Client, Response, StatusCode, Url};
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::LlmRequest;
use secrecy::{ExposeSecret, SecretString};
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
    credential: Option<SecretString>,
}

/// Explicit private adapter opt-in; operation labels never select this policy.
///
/// Spec: LLM-API-03, LLM-ACC-03
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiagnosticPolicy {
    StatusOnly,
    OpenaiResponses,
}

struct UpstreamErrorDetail {
    message: Option<String>,
    code: Option<&'static str>,
    error_type: Option<&'static str>,
}

struct ErrorBodyDiagnostics {
    hint: Option<&'static str>,
    detail: Option<UpstreamErrorDetail>,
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
    diagnostic_policy: DiagnosticPolicy,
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
        Self::with_diagnostic_policy(
            client,
            provider_id,
            settings,
            path,
            default_headers,
            auth,
            DiagnosticPolicy::StatusOnly,
            env,
        )
    }

    /// Builds an endpoint with an explicit adapter-specific diagnostic policy.
    pub(crate) fn with_diagnostic_policy(
        client: Client,
        provider_id: String,
        settings: ProviderSettings,
        path: &[&str],
        default_headers: &[(&str, &str)],
        auth: AuthStyle,
        diagnostic_policy: DiagnosticPolicy,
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
            diagnostic_policy,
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
                self.failure_error(scope, failure, req, body, timeout_ms, operation_started)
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
        let (request, credential) = self
            .request(body)
            .map_err(WireFailure::fatal)?;
        let response = cancel_or(scope, request.header(ACCEPT, accept).send())
            .await?
            .map_err(|error| self.network_failure(error))?;
        let status = response.status();
        if !status.is_success() {
            return Err(self.status_failure(status, response, operation, credential));
        }
        Ok(response)

    }
    fn request(
        &self,
        body: &Value,
    ) -> CoreResult<(reqwest::RequestBuilder, Option<SecretString>)> {
        let mut headers = self.headers.clone();
        let diagnostic_credential = if let Some(source) = &self.api_key {
            let resolved = source.resolve(self.env.as_ref()).ok_or_else(|| {
                let env_name = source.env_name().unwrap_or("<unknown>");
                external(format!(
                    "provider '{}' API key environment variable '{env_name}' is not set",
                    self.provider_id
                ))
            })?;
            let (header_value, credential) = if self.diagnostic_policy
                == DiagnosticPolicy::OpenaiResponses
            {
                let credential = SecretString::from(resolved);
                let header_value = match self.auth {
                    AuthStyle::Bearer => format!("Bearer {}", credential.expose_secret()),
                    AuthStyle::XApiKey => credential.expose_secret().to_owned(),
                };
                (header_value, Some(credential))
            } else {
                let header_value = match self.auth {
                    AuthStyle::Bearer => format!("Bearer {resolved}"),
                    AuthStyle::XApiKey => resolved,
                };
                (header_value, None)
            };
            let name = match self.auth {
                AuthStyle::Bearer => HeaderName::from_static("authorization"),
                AuthStyle::XApiKey => HeaderName::from_static("x-api-key"),
            };
            headers.insert(
                name,
                HeaderValue::from_str(&header_value).map_err(|_| {
                    external(format!(
                        "provider '{}': API key is not a valid header value",
                        self.provider_id
                    ))
                })?,
            );
            credential
        } else {
            None
        };
        Ok((
            self.client
                .post(self.endpoint.clone())
                .headers(headers)
                .json(body),
            diagnostic_credential,
        ))
    }

    fn status_failure(
        &self,
        status: StatusCode,
        response: Response,
        operation: &'static str,
        credential: Option<SecretString>,
    ) -> WireFailure {
        // 408 request timeout, 429 rate limit, and 5xx are transient (`LLM-API-03`).
        let retryable = status == StatusCode::TOO_MANY_REQUESTS
            || status == StatusCode::REQUEST_TIMEOUT
            || status.is_server_error();
        let error = self.status_error(status, operation, None, None);
        let diagnostic_response = if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
        {
            Some(DiagnosticResponse {
                status,
                response,
                operation,
                credential: if self.diagnostic_policy == DiagnosticPolicy::OpenaiResponses {
                    credential
                } else {
                    None
                },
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
        let WireFailure {
            error,
            diagnostic_response,
            ..
        } = failure;
        let Some(diagnostic) = diagnostic_response else {
            return error;
        };
        let DiagnosticResponse {
            status,
            response,
            operation,
            credential,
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
                request_body,
                credential.as_ref(),
            )
            .await
        {
            Ok(Some(diagnostics)) => {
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
    }

    async fn error_body_diagnostics(
        &self,
        scope: &Scope,
        response: Response,
        status: StatusCode,
        deadline: tokio::time::Instant,
        request: &LlmRequest,
        request_body: &Value,
        credential: Option<&SecretString>,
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
        let policy = self.diagnostic_policy;
        let endpoint = &self.endpoint;
        let headers = &self.headers;
        let auth = self.auth;
        let env_name = self.api_key.as_ref().and_then(ApiKeySource::env_name);
        let response_header_values = if policy == DiagnosticPolicy::OpenaiResponses {
            diagnostic_response_header_values(response.headers(), scope, deadline)
        } else {
            None
        };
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
                            policy,
                            request,
                            request_body,
                            credential,
                            env_name,
                            headers,
                            response_header_values.as_deref(),
                            auth,
                            endpoint,
                            scope,
                            deadline,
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

fn error_body_diagnostics(
    status: StatusCode,
    body: &[u8],
    policy: DiagnosticPolicy,
    request: &LlmRequest,
    request_body: &Value,
    credential: Option<&SecretString>,
    env_name: Option<&str>,
    headers: &HeaderMap,
    response_header_values: Option<&[String]>,
    auth: AuthStyle,
    endpoint: &Url,
    scope: &Scope,
    deadline: tokio::time::Instant,
) -> CoreResult<Option<ErrorBodyDiagnostics>> {
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if tokio::time::Instant::now() >= deadline {
        return Ok(None);
    }
    let value: Value = match serde_json::from_slice(body) {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if tokio::time::Instant::now() >= deadline {
        return Ok(None);
    }
    let Some(error) = value.get("error") else {
        return Ok(None);
    };
    let hint = error_body_hint(status, error);
    let detail = if policy == DiagnosticPolicy::OpenaiResponses {
        error.as_object().and_then(|error| {
            let upstream_message = error.get("message").and_then(Value::as_str);
            let (message, include_other_fields) = match upstream_message {
                Some(message) if !message.trim().is_empty() => {
                    match redaction::redact_openai_error_message(
                        message,
                        request,
                        request_body,
                        &value,
                        credential,
                        env_name,
                        headers,
                        response_header_values,
                        auth,
                        endpoint,
                        scope,
                        deadline,
                    ) {
                        Ok(Some(message)) => (Some(message), true),
                        Ok(None) | Err(redaction::RedactionFailure::Incomplete) => (None, false),
                        Err(redaction::RedactionFailure::Cancelled) => (None, false),
                    }
                }
                _ => (None, true),
            };
            if scope.cancellation().is_cancelled() || !include_other_fields {
                return None;
            }
            let code = error
                .get("code")
                .and_then(Value::as_str)
                .and_then(|value| status_compatible_diagnostic_value(status, value));
            let error_type = error
                .get("type")
                .and_then(Value::as_str)
                .and_then(|value| status_compatible_diagnostic_value(status, value));
            if message.is_none() && code.is_none() && error_type.is_none() {
                None
            } else {
                Some(UpstreamErrorDetail {
                    message,
                    code,
                    error_type,
                })
            }
        })
    } else {
        None
    };
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if tokio::time::Instant::now() >= deadline {
        return if policy == DiagnosticPolicy::OpenaiResponses {
            Ok(Some(ErrorBodyDiagnostics { hint, detail: None }))
        } else {
            Ok(None)
        };
    }
    Ok(Some(ErrorBodyDiagnostics { hint, detail }))
}

fn diagnostic_response_header_values(
    headers: &HeaderMap,
    scope: &Scope,
    deadline: tokio::time::Instant,
) -> Option<Vec<String>> {
    const MAX_HEADER_BYTES: usize = 32 * 1024;
    let mut values = Vec::new();
    let mut bytes = 0usize;
    for value in headers.values() {
        if scope.cancellation().is_cancelled() || tokio::time::Instant::now() >= deadline {
            return None;
        }
        if values.len() >= 128 {
            return None;
        }
        let value_bytes = value.as_bytes();
        bytes = bytes.checked_add(value_bytes.len())?;
        if bytes > MAX_HEADER_BYTES {
            return None;
        }
        let value = value.to_str().ok()?;
        values.push(value.to_owned());
    }
    Some(values)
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
