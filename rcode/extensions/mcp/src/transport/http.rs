//! Streamable HTTP transport (`reqwest` rustls, no redirects) and SSE streams.
//!
//! Spec: MCP-API-02, MCP-INV-06, MCP-INV-07, MCP-INV-08, MCP-EXC-02, MCP-EXC-05

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, Method};
use rcode_vault_contract::{Vault, VaultKey};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use zeroize::Zeroizing;

use super::sse::{read_bounded_body, SseReadError, SseStream};
use super::{
    build_rpc_notification, build_rpc_request, deadline_after_ms, encode_header_value,
    is_tools_list_changed, lock_std, server_request_reply, CancellationToken,
    ExchangeError, HttpAuth, HttpConfig, Revision, MAX_FRAME_BYTES, PROTOCOL_2025,
    PROTOCOL_2026,
};

pub(crate) fn credential_sha256(secret: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    hasher.finalize().into()
}

pub(crate) fn validate_server_url(raw: &str) -> Result<reqwest::Url, TransportUrlError> {
    let url = reqwest::Url::parse(raw).map_err(|_| TransportUrlError)?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(TransportUrlError);
    }
    match url.scheme() {
        "https" => Ok(url),
        "http" => {
            let host = url
                .host_str()
                .unwrap_or_default()
                .to_ascii_lowercase();
            if matches!(host.as_str(), "localhost" | "127.0.0.1" | "::1" | "[::1]") {
                Ok(url)
            } else {
                Err(TransportUrlError)
            }
        }
        _ => Err(TransportUrlError),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TransportUrlError;

fn validate_secret_text(text: &str) -> bool {
    !text.is_empty() && !text.chars().any(char::is_control)
}

fn insert_static_header(map: &mut HeaderMap, name: &'static str, value: &str) {
    if let Ok(v) = HeaderValue::from_bytes(value.as_bytes()) {
        map.insert(HeaderName::from_static(name), v);
    }
}

struct HttpPoster {
    client: Client,
    url: reqwest::Url,
    revision: Revision,
    base_headers: HeaderMap,
    session_id: OnceLock<String>,
    post_init: AtomicBool,
}

impl HttpPoster {
    fn build_post_headers(&self, method: Option<&str>, tool_name: Option<&str>) -> HeaderMap {
        let mut map = self.base_headers.clone();
        insert_static_header(&mut map, "accept", "application/json, text/event-stream");
        match self.revision {
            Revision::R2025 => {
                if self.post_init.load(Ordering::SeqCst) {
                    insert_static_header(&mut map, "mcp-protocol-version", PROTOCOL_2025);
                }
                if let Some(session) = self.session_id.get() {
                    insert_static_header(&mut map, "mcp-session-id", session);
                }
            }
            Revision::R2026 => {
                insert_static_header(&mut map, "mcp-protocol-version", PROTOCOL_2026);
                if let Some(method) = method {
                    insert_static_header(&mut map, "mcp-method", method);
                }
                if method == Some("tools/call") {
                    if let Some(name) = tool_name {
                        let encoded = encode_header_value(name);
                        insert_static_header(&mut map, "mcp-name", &encoded);
                    }
                }
            }
        }
        map
    }

    fn build_get_headers(&self) -> HeaderMap {
        let mut map = self.base_headers.clone();
        insert_static_header(&mut map, "accept", "text/event-stream");
        if let Some(session) = self.session_id.get() {
            insert_static_header(&mut map, "mcp-session-id", session);
        }
        insert_static_header(&mut map, "mcp-protocol-version", PROTOCOL_2025);
        map
    }

    fn build_delete_headers(&self) -> HeaderMap {
        let mut map = self.base_headers.clone();
        if let Some(session) = self.session_id.get() {
            insert_static_header(&mut map, "mcp-session-id", session);
        }
        insert_static_header(&mut map, "mcp-protocol-version", PROTOCOL_2025);
        map
    }

    /// Posts a JSON-RPC response message (for `2025-11-25` server requests).
    /// Best-effort and time-bounded; never used on `2026-07-28`.
    async fn post_client_response(&self, body: &Value) {
        if self.revision != Revision::R2025 {
            return;
        }
        let Ok(bytes) = serde_json::to_vec(body) else {
            return;
        };
        if bytes.len() > MAX_FRAME_BYTES {
            return;
        }
        let headers = self.build_post_headers(None, None);
        let fut = self
            .client
            .request(Method::POST, self.url.clone())
            .headers(headers)
            .body(bytes)
            .send();
        let _ = tokio::time::timeout(Duration::from_secs(5), fut).await;
    }
}

/// Send-queue permit for one HTTP `tools/call`; held from before Vault through
/// request send (`send()` resolving with response headers), then released.
pub(crate) struct HttpReservation {
    _handoff: tokio::sync::OwnedMutexGuard<()>,
}

pub(crate) struct HttpTransport {
    poster: Arc<HttpPoster>,
    revision: Revision,
    timeout_ms: u64,
    credential_digest: Option<[u8; 32]>,
    handoff: Arc<tokio::sync::Mutex<()>>,
    next_id: AtomicU64,
    closed: AtomicBool,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    teardown: CancellationToken,
    list_changed_tx: watch::Sender<u64>,
}

impl HttpTransport {
    pub(crate) async fn new(
        cfg: HttpConfig,
        revision: Revision,
        vault: Option<Arc<dyn Vault>>,
        list_changed_tx: watch::Sender<u64>,
        teardown: CancellationToken,
    ) -> Result<Self, super::TransportError> {
        let url = validate_server_url(&cfg.url).map_err(|_| super::TransportError::Protocol)?;
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| super::TransportError::Protocol)?;

        let mut base_headers = HeaderMap::new();
        for (k, v) in &cfg.headers {
            let Ok(name) = HeaderName::from_bytes(k.as_bytes()) else {
                continue;
            };
            // Defense in depth: transport-managed and secret-bearing headers are
            // never sourced from plain `headers` (Vault is the only secret source).
            match name.as_str() {
                "host"
                | "connection"
                | "content-length"
                | "transfer-encoding"
                | "accept"
                | "authorization"
                | "mcp-session-id"
                | "mcp-protocol-version"
                | "mcp-method"
                | "mcp-name" => continue,
                _ => {}
            }
            if let Ok(value) = HeaderValue::from_bytes(v.as_bytes()) {
                base_headers.insert(name, value);
            }
        }

        let mut credential_digest = None;
        if let Some(auth) = &cfg.auth {
            let vault = vault.ok_or(super::TransportError::VaultUnavailable)?;
            let vault_name = match auth {
                HttpAuth::Bearer { vault_name } | HttpAuth::Header { vault_name, .. } => vault_name,
            };
            let secret =
                load_vault_secret(vault.as_ref(), vault_name, cfg.timeout_ms, &teardown).await?;
            credential_digest = Some(credential_sha256(secret.as_str()));

            let (header_name, raw_value) = match auth {
                HttpAuth::Bearer { .. } => (
                    "authorization".to_string(),
                    Zeroizing::new(format!("Bearer {}", secret.as_str())),
                ),
                HttpAuth::Header {
                    header, prefix, ..
                } => {
                    let raw = Zeroizing::new(format!("{prefix}{}", secret.as_str()));
                    (header.to_ascii_lowercase(), raw)
                }
            };
            let name = HeaderName::from_bytes(header_name.as_bytes())
                .map_err(|_| super::TransportError::VaultUnavailable)?;
            let mut value = HeaderValue::from_bytes(raw_value.as_bytes())
                .map_err(|_| super::TransportError::VaultUnavailable)?;
            value.set_sensitive(true);
            base_headers.insert(name, value);
        }

        let poster = Arc::new(HttpPoster {
            client,
            url,
            revision,
            base_headers,
            session_id: OnceLock::new(),
            post_init: AtomicBool::new(false),
        });

        Ok(Self {
            poster,
            revision,
            timeout_ms: cfg.timeout_ms,
            credential_digest,
            handoff: Arc::new(tokio::sync::Mutex::new(())),
            next_id: AtomicU64::new(1),
            closed: AtomicBool::new(false),
            tasks: Mutex::new(Vec::new()),
            teardown,
            list_changed_tx,
        })
    }

    pub(crate) fn credential_digest(&self) -> Option<[u8; 32]> {
        self.credential_digest
    }

    pub(crate) fn session_id(&self) -> Option<String> {
        self.poster.session_id.get().cloned()
    }

    pub(crate) fn mark_post_init(&self) {
        self.poster.post_init.store(true, Ordering::SeqCst);
    }

    /// Reserves the HTTP send-queue slot under timeout/cancel/teardown bounds.
    /// No request bytes are sent.
    pub(crate) async fn reserve(
        &self,
        cancel: &CancellationToken,
        deadline: tokio::time::Instant,
    ) -> Result<HttpReservation, ExchangeError> {
        if self.closed.load(Ordering::SeqCst) || self.teardown.is_cancelled() {
            return Err(ExchangeError::PreHandoff);
        }
        let guard = tokio::select! {
            guard = self.handoff.clone().lock_owned() => guard,
            _ = cancel.cancelled() => return Err(ExchangeError::PreHandoff),
            _ = self.teardown.cancelled() => return Err(ExchangeError::PreHandoff),
            _ = tokio::time::sleep_until(deadline) => return Err(ExchangeError::PreHandoff),
        };
        if self.closed.load(Ordering::SeqCst) || self.teardown.is_cancelled() {
            return Err(ExchangeError::PreHandoff);
        }
        Ok(HttpReservation { _handoff: guard })
    }

    pub(crate) async fn exchange<G>(
        &self,
        method: &str,
        tool_name: Option<&str>,
        params: Value,
        is_notification: bool,
        cancel: &CancellationToken,
        pre_handoff: G,
    ) -> Result<Value, ExchangeError>
    where
        G: FnOnce() -> Result<(), ()> + Send,
    {
        let deadline = deadline_after_ms(self.timeout_ms);
        let reservation = self.reserve(cancel, deadline).await?;
        self.exchange_reserved(
            reservation,
            method,
            tool_name,
            params,
            is_notification,
            cancel,
            deadline,
            pre_handoff,
        )
        .await
    }

    pub(crate) async fn call_tool_reserved<G>(
        &self,
        reservation: HttpReservation,
        name: &str,
        params: Value,
        cancel: &CancellationToken,
        deadline: tokio::time::Instant,
        pre_handoff: G,
    ) -> Result<Value, ExchangeError>
    where
        G: FnOnce() -> Result<(), ()> + Send,
    {
        self.exchange_reserved(
            reservation,
            "tools/call",
            Some(name),
            params,
            false,
            cancel,
            deadline,
            pre_handoff,
        )
        .await
    }

    async fn exchange_reserved<G>(
        &self,
        reservation: HttpReservation,
        method: &str,
        tool_name: Option<&str>,
        params: Value,
        is_notification: bool,
        cancel: &CancellationToken,
        deadline: tokio::time::Instant,
        pre_handoff: G,
    ) -> Result<Value, ExchangeError>
    where
        G: FnOnce() -> Result<(), ()> + Send,
    {
        if self.closed.load(Ordering::SeqCst) || self.teardown.is_cancelled() {
            return Err(ExchangeError::PreHandoff);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(ExchangeError::PreHandoff);
        }

        let (expected_id, body) = if is_notification {
            (None, build_rpc_notification(method, params))
        } else {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            (Some(id), build_rpc_request(id, method, params, self.revision))
        };
        let bytes = serde_json::to_vec(&body).map_err(|_| ExchangeError::Protocol)?;
        if bytes.len() > MAX_FRAME_BYTES {
            return Err(ExchangeError::FrameTooLarge);
        }

        let headers = self.poster.build_post_headers(Some(method), tool_name);
        let request_builder = self
            .poster
            .client
            .request(Method::POST, self.poster.url.clone())
            .headers(headers)
            .body(bytes);

        // Synchronous guard runs under the reservation with no lock-acquisition
        // `.await` before the HTTP request future begins polling.
        pre_handoff().map_err(|_| ExchangeError::PreHandoff)?;

        let poster = self.poster.clone();
        let revision = self.revision;
        let send_outcome = tokio::select! {
            res = request_builder.send() => Some(res),
            _ = cancel.cancelled() => None,
            _ = self.teardown.cancelled() => None,
            _ = tokio::time::sleep_until(deadline) => None,
        };
        // Request has been transmitted (headers received) or the send ended;
        // release the send queue before classification/body/SSE waiting.
        drop(reservation);
        let Some(send_outcome) = send_outcome else {
            return Err(if cancel.is_cancelled() || self.teardown.is_cancelled() {
                ExchangeError::Cancelled
            } else {
                ExchangeError::Timeout
            });
        };
        let mut resp = send_outcome.map_err(|_| ExchangeError::UncertainWrite)?;

        let process = async move {
            if revision == Revision::R2025 {
                if let Some(hv) = resp.headers().get("mcp-session-id") {
                    if let Ok(sid) = hv.to_str() {
                        if !sid.is_empty() {
                            let _ = poster.session_id.set(sid.to_string());
                        }
                    }
                }
            }

            if !resp.status().is_success() {
                return Err(ExchangeError::Protocol);
            }
            if is_notification {
                // Empty 2xx/202 is valid only for notifications.
                return Ok(Value::Null);
            }

            let id = expected_id.ok_or(ExchangeError::Protocol)?;
            let is_sse = resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/event-stream"));

            if is_sse {
                let mut stream = SseStream::new(resp);
                loop {
                    match stream.next().await {
                        Ok(Some(data)) => {
                            let Ok(msg) = serde_json::from_str::<Value>(&data) else {
                                continue;
                            };
                            if msg.get("method").and_then(Value::as_str).is_some()
                                && msg.get("id").is_some_and(|v| !v.is_null())
                            {
                                // Server-initiated request on response stream:
                                // `2025` replies via POST; `2026` emits 0 frames.
                                // Inline notifications (incl. list_changed) are
                                // never routed to the refresh counter.
                                if let Some(reply) = server_request_reply(&msg, revision) {
                                    poster.post_client_response(&reply).await;
                                }
                                continue;
                            }
                            if msg.get("id").and_then(Value::as_u64) == Some(id) {
                                if msg.get("error").is_some_and(|e| !e.is_null()) {
                                    return Err(ExchangeError::Protocol);
                                }
                                return msg
                                    .get("result")
                                    .cloned()
                                    .ok_or(ExchangeError::Protocol);
                            }
                        }
                        Ok(None) => return Err(ExchangeError::UncertainWrite),
                        Err(SseReadError::Frame) => return Err(ExchangeError::Protocol),
                        Err(SseReadError::Transport) => return Err(ExchangeError::UncertainWrite),
                    }
                }
            } else {
                let body_bytes = read_bounded_body(&mut resp).await.map_err(|e| match e {
                    SseReadError::Frame => ExchangeError::Protocol,
                    SseReadError::Transport => ExchangeError::UncertainWrite,
                })?;
                let msg: Value = serde_json::from_slice(&body_bytes)
                    .map_err(|_| ExchangeError::Protocol)?;
                if msg.get("id").and_then(Value::as_u64) != Some(id) {
                    return Err(ExchangeError::Protocol);
                }
                if msg.get("error").is_some_and(|e| !e.is_null()) {
                    return Err(ExchangeError::Protocol);
                }
                msg.get("result")
                    .cloned()
                    .ok_or(ExchangeError::Protocol)
            }
        };

        tokio::select! {
            res = process => res,
            _ = cancel.cancelled() => Err(ExchangeError::Cancelled),
            _ = self.teardown.cancelled() => Err(ExchangeError::Cancelled),
            _ = tokio::time::sleep_until(deadline) => Err(ExchangeError::Timeout),
        }
    }

    /// Starts best-effort background server-to-client streams:
    /// `2025-11-25` GET SSE (`405` or non-2xx -> POST-only, zero failure), and
    /// `2026-07-28` `subscriptions/listen` POST SSE filtered to tools.
    /// Never starts any `GET` on `2026-07-28`.
    pub(crate) fn start_background_streams(&self) {
        match self.revision {
            Revision::R2025 => {
                let poster = self.poster.clone();
                let list_tx = self.list_changed_tx.clone();
                let teardown = self.teardown.clone();
                let timeout_ms = self.timeout_ms;
                let handle = tokio::spawn(async move {
                    run_get_stream(poster, list_tx, teardown, timeout_ms).await;
                });
                lock_std(&self.tasks).push(handle);
            }
            Revision::R2026 => {
                let poster = self.poster.clone();
                let list_tx = self.list_changed_tx.clone();
                let teardown = self.teardown.clone();
                let timeout_ms = self.timeout_ms;
                let listen_id = self.next_id.fetch_add(1, Ordering::Relaxed);
                let handle = tokio::spawn(async move {
                    run_listen_stream(poster, list_tx, teardown, timeout_ms, listen_id).await;
                });
                lock_std(&self.tasks).push(handle);
            }
        }
    }

    pub(crate) async fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.teardown.cancel();

        // Close GET / subscriptions-listen streams first (abort drops their
        // reqwest Response bodies immediately).
        let handles: Vec<JoinHandle<()>> = std::mem::take(&mut *lock_std(&self.tasks));
        for handle in &handles {
            handle.abort();
        }
        for handle in handles {
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        }

        // Bounded best-effort DELETE only for 2025 sessions where the server
        // actually issued a Mcp-Session-Id. Never on 2026-07-28.
        if self.revision == Revision::R2025 {
            if self.session_id().is_some() {
                let headers = self.poster.build_delete_headers();
                let budget = Duration::from_millis(self.timeout_ms.clamp(100, 1500));
                let fut = self
                    .poster
                    .client
                    .request(Method::DELETE, self.poster.url.clone())
                    .headers(headers)
                    .send();
                let _ = tokio::time::timeout(budget, fut).await;
            }
        }
    }
}

impl Drop for HttpTransport {
    fn drop(&mut self) {
        self.teardown.cancel();
        for handle in lock_std(&self.tasks).iter() {
            handle.abort();
        }
    }
}

async fn load_vault_secret(
    vault: &dyn Vault,
    vault_name: &str,
    timeout_ms: u64,
    cancel: &CancellationToken,
) -> Result<Zeroizing<String>, super::TransportError> {
    let key = VaultKey::new("mcp", vault_name).map_err(|_| super::TransportError::VaultUnavailable)?;
    let budget = Duration::from_millis(timeout_ms.clamp(50, 60_000));
    let outcome = tokio::select! {
        r = vault.get(&key) => Some(r),
        _ = cancel.cancelled() => None,
        _ = tokio::time::sleep(budget) => None,
    };
    let Some(Ok(Some(value))) = outcome else {
        return Err(super::TransportError::VaultUnavailable);
    };
    let text = std::str::from_utf8(value.expose())
        .map_err(|_| super::TransportError::VaultUnavailable)?;
    if !validate_secret_text(text) {
        return Err(super::TransportError::VaultUnavailable);
    }
    Ok(Zeroizing::new(text.to_owned()))
}

fn subscription_id_of(message: &Value) -> Option<&Value> {
    message
        .pointer("/params/_meta/io.modelcontextprotocol~1subscriptionId")
        .or_else(|| message.pointer("/params/subscriptionId"))
}

/// Tracks the server-confirmed `subscriptions/listen` ID. Only an explicit ID
/// in `notifications/subscriptions/acknowledged` confirms; never substitutes
/// the client request ID before confirmation or on an ID-less ack.
#[derive(Default)]
struct ListenConfirmation {
    confirmed_id: Option<Value>,
}

impl ListenConfirmation {
    fn observe_ack(&mut self, message: &Value) {
        if let Some(id) = subscription_id_of(message) {
            self.confirmed_id = Some(id.clone());
        }
    }

    fn matches_list_changed(&self, message: &Value) -> bool {
        match (&self.confirmed_id, subscription_id_of(message)) {
            (Some(expected), Some(actual)) => actual == expected,
            _ => false,
        }
    }
}

async fn run_get_stream(
    poster: Arc<HttpPoster>,
    list_tx: watch::Sender<u64>,
    teardown: CancellationToken,
    timeout_ms: u64,
) {
    let headers = poster.build_get_headers();
    let deadline = deadline_after_ms(timeout_ms.clamp(100, 30_000));
    let resp = tokio::select! {
        r = poster.client.request(Method::GET, poster.url.clone()).headers(headers).send() => match r {
            Ok(r) => r,
            Err(_) => return,
        },
        _ = teardown.cancelled() => return,
        _ = tokio::time::sleep_until(deadline) => return,
    };
    if !resp.status().is_success() {
        // 405 (and any other non-success) -> POST-only; close response stream.
        return;
    }

    let mut stream = SseStream::new(resp);
    loop {
        let next = tokio::select! {
            n = stream.next() => n,
            _ = teardown.cancelled() => break,
        };
        match next {
            Ok(Some(data)) => {
                let Ok(msg) = serde_json::from_str::<Value>(&data) else {
                    continue;
                };
                if is_tools_list_changed(&msg) {
                    list_tx.send_modify(|v| *v = v.wrapping_add(1));
                } else if let Some(reply) = server_request_reply(&msg, Revision::R2025) {
                    poster.post_client_response(&reply).await;
                }
            }
            Ok(None) | Err(_) => break,
        }
    }
}

async fn run_listen_stream(
    poster: Arc<HttpPoster>,
    list_tx: watch::Sender<u64>,
    teardown: CancellationToken,
    timeout_ms: u64,
    listen_id: u64,
) {
    let params = json!({"notifications": {"toolsListChanged": true}});
    let body = build_rpc_request(listen_id, "subscriptions/listen", params, Revision::R2026);
    let headers = poster.build_post_headers(Some("subscriptions/listen"), None);
    let deadline = deadline_after_ms(timeout_ms.clamp(100, 30_000));

    let resp = tokio::select! {
        r = poster.client.request(Method::POST, poster.url.clone()).headers(headers).json(&body).send() => match r {
            Ok(r) => r,
            Err(_) => return,
        },
        _ = teardown.cancelled() => return,
        _ = tokio::time::sleep_until(deadline) => return,
    };
    if !resp.status().is_success() {
        return;
    }
    let is_sse = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/event-stream"));
    if !is_sse {
        // Non-SSE acknowledgement/streamless response: never fall back to GET or polling.
        return;
    }

    let mut confirmation = ListenConfirmation::default();
    let mut stream = SseStream::new(resp);
    loop {
        let next = tokio::select! {
            n = stream.next() => n,
            _ = teardown.cancelled() => break,
        };
        match next {
            Ok(Some(data)) => {
                let Ok(msg) = serde_json::from_str::<Value>(&data) else {
                    continue;
                };
                let method = msg.get("method").and_then(Value::as_str);
                if method == Some("notifications/subscriptions/acknowledged") {
                    confirmation.observe_ack(&msg);
                } else if method == Some("notifications/tools/list_changed") {
                    if confirmation.matches_list_changed(&msg) {
                        list_tx.send_modify(|v| *v = v.wrapping_add(1));
                    }
                } else if msg.get("method").is_none()
                    && msg.get("id").and_then(Value::as_u64) == Some(listen_id)
                {
                    // Graceful closure response for subscriptions/listen.
                    break;
                }
                // Server-initiated requests on a 2026 stream receive 0 responses.
            }
            Ok(None) | Err(_) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::{CallError, CallPhase, McpConnection, TransportConfig, TransportError};
    use std::collections::BTreeMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    #[test]
    fn url_and_secret_validation_reject_unsafe_inputs() {
        assert!(validate_server_url("http://127.0.0.1:8080/mcp").is_ok());
        assert!(validate_server_url("http://localhost:8080/mcp").is_ok());
        assert!(validate_server_url("http://[::1]:8080/mcp").is_ok());
        assert!(validate_server_url("https://example.com/mcp").is_ok());
        assert!(validate_server_url("http://example.com/mcp").is_err());
        assert!(validate_server_url("http://user:pw@127.0.0.1:8080/mcp").is_err());
        assert!(validate_server_url("ftp://127.0.0.1/x").is_err());

        assert!(validate_secret_text("good-token_123"));
        for bad in ["", "has\rnewline", "has\nnewline", "nul\0byte", "ctrl\u{1}x"] {
            assert!(!validate_secret_text(bad), "should reject {bad:?}");
        }
    }

    #[test]
    fn listen_confirmation_requires_explicit_server_id_without_request_fallback() {
        let mut confirmation = ListenConfirmation::default();
        let early = json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":7}}});
        assert!(
            !confirmation.matches_list_changed(&early),
            "pre-confirmation list_changed must not match request id"
        );

        // Ack omitting the subscription ID never falls back to request id 7.
        let bare_ack = json!({"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged","params":{}});
        confirmation.observe_ack(&bare_ack);
        assert!(!confirmation.matches_list_changed(&early));

        // Explicit server-confirmed ID matches only exact notifications.
        let ack = json!({"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":"sub-abc"}}});
        confirmation.observe_ack(&ack);
        let right = json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":{"subscriptionId":"sub-abc"}});
        assert!(confirmation.matches_list_changed(&right));
        assert!(!confirmation.matches_list_changed(&early));

        // A later ID-less ack does not clear or fall back from the confirmed ID.
        confirmation.observe_ack(&bare_ack);
        assert!(confirmation.matches_list_changed(&right));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_http_close_callers_share_one_delete_completion() {
        use std::sync::atomic::AtomicUsize;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let delete_finished = Arc::new(AtomicBool::new(false));
        let delete_count = Arc::new(AtomicUsize::new(0));
        let fin_flag = delete_finished.clone();
        let del_count = delete_count.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let fin_flag = fin_flag.clone();
                let del_count = del_count.clone();
                tokio::spawn(async move {
                    let Some((http_method, _headers, raw_body)) = read_one_http(&mut stream).await else {
                        return;
                    };
                    let body: Value = serde_json::from_slice(&raw_body).unwrap_or(Value::Null);
                    let method = body.get("method").and_then(Value::as_str).unwrap_or("");
                    match (http_method.as_str(), method) {
                        (_, "initialize") => {
                            let res = json!({"jsonrpc":"2.0","id":body["id"],"result":{"protocolVersion":"2025-11-25","capabilities":{}}});
                            let text = res.to_string();
                            let head = response_head("200 OK", "application/json", "Mcp-Session-Id: sess-close\r\n", text.len());
                            let _ = stream.write_all(format!("{head}{text}").as_bytes()).await;
                        }
                        ("DELETE", _) => {
                            del_count.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(250)).await;
                            let head = response_head("200 OK", "application/json", "", 0);
                            if stream.write_all(head.as_bytes()).await.is_ok() {
                                fin_flag.store(true, Ordering::SeqCst);
                            }
                        }
                        _ => {
                            let head = response_head("202 Accepted", "application/json", "", 0);
                            let _ = stream.write_all(head.as_bytes()).await;
                        }
                    }
                });
            }
        });

        let cfg = HttpConfig {
            url: format!("http://{addr}/mcp"),
            headers: BTreeMap::new(),
            auth: None,
            timeout_ms: 4_000,
        };
        let conn = McpConnection::connect(
            TransportConfig::Http(cfg),
            Revision::R2025,
            1,
            1,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("2025 connect");

        let c1 = conn.clone();
        let c2 = conn.clone();
        let t1 = tokio::spawn(async move { c1.close().await });
        tokio::task::yield_now().await;
        let t2 = tokio::spawn(async move { c2.close().await });
        tokio::time::timeout(Duration::from_secs(3), async {
            let _ = tokio::join!(t1, t2);
        })
        .await
        .expect("concurrent closes complete within DELETE budget");

        assert!(delete_finished.load(Ordering::SeqCst), "second close must await in-flight DELETE completion");
        assert_eq!(delete_count.load(Ordering::SeqCst), 1, "only one DELETE sent");
        conn.close().await;
        assert_eq!(delete_count.load(Ordering::SeqCst), 1, "repeat close is idempotent");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_close_waiter_still_finishes_cleanup_and_later_callers_join_it() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let delete_started = Arc::new(AtomicBool::new(false));
        let delete_finished = Arc::new(AtomicBool::new(false));
        let delete_count = Arc::new(AtomicU64::new(0));
        let start_flag = delete_started.clone();
        let fin_flag = delete_finished.clone();
        let del_count = delete_count.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let start_flag = start_flag.clone();
                let fin_flag = fin_flag.clone();
                let del_count = del_count.clone();
                tokio::spawn(async move {
                    let Some((http_method, _headers, raw_body)) = read_one_http(&mut stream).await else {
                        return;
                    };
                    let body: Value = serde_json::from_slice(&raw_body).unwrap_or(Value::Null);
                    let method = body.get("method").and_then(Value::as_str).unwrap_or("");
                    match (http_method.as_str(), method) {
                        (_, "initialize") => {
                            let res = json!({"jsonrpc":"2.0","id":body["id"],"result":{"protocolVersion":"2025-11-25","capabilities":{}}});
                            let text = res.to_string();
                            let head = response_head("200 OK", "application/json", "Mcp-Session-Id: sess-drop\r\n", text.len());
                            let _ = stream.write_all(format!("{head}{text}").as_bytes()).await;
                        }
                        ("DELETE", _) => {
                            del_count.fetch_add(1, Ordering::SeqCst);
                            start_flag.store(true, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(300)).await;
                            let head = response_head("200 OK", "application/json", "", 0);
                            if stream.write_all(head.as_bytes()).await.is_ok() {
                                fin_flag.store(true, Ordering::SeqCst);
                            }
                        }
                        _ => {
                            let head = response_head("202 Accepted", "application/json", "", 0);
                            let _ = stream.write_all(head.as_bytes()).await;
                        }
                    }
                });
            }
        });

        let cfg = HttpConfig {
            url: format!("http://{addr}/mcp"),
            headers: BTreeMap::new(),
            auth: None,
            timeout_ms: 4_000,
        };
        let conn = McpConnection::connect(
            TransportConfig::Http(cfg),
            Revision::R2025,
            1,
            1,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("2025 connect");

        // First close caller initiates cleanup; abort it mid-DELETE.
        let c1 = conn.clone();
        let t1 = tokio::spawn(async move { c1.close().await });
        let start_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !delete_started.load(Ordering::SeqCst) {
            assert!(tokio::time::Instant::now() < start_deadline, "DELETE never started");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // A second caller joins the same in-flight completion before t1 drops.
        let c2 = conn.clone();
        let t2 = tokio::spawn(async move { c2.close().await });
        tokio::task::yield_now().await;
        t1.abort();
        let _ = t1.await;
        assert!(!delete_finished.load(Ordering::SeqCst), "cleanup still in progress after caller drop");

        // Joined waiter AND a brand-new close caller both return only after the
        // original DELETE finished; no duplicate DELETE was issued.
        tokio::time::timeout(Duration::from_secs(2), async {
            t2.await.expect("t2 not panicked");
            conn.close().await;
        })
        .await
        .expect("cleanup completes after initiator future dropped");
        assert!(delete_finished.load(Ordering::SeqCst));
        assert_eq!(delete_count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn auth_config_debug_redacts_names_and_values() {
        let auth = HttpAuth::Header {
            vault_name: "vault-secret-name-sentinel".into(),
            header: "X-Api-Key".into(),
            prefix: "secret-prefix-sentinel".into(),
        };
        let s = format!("{auth:?}");
        assert!(!s.contains("vault-secret-name-sentinel"));
        assert!(!s.contains("secret-prefix-sentinel"));
    }

    struct Recorded {
        http_method: String,
        headers: BTreeMap<String, String>,
        body: Value,
    }

    fn response_head(status: &str, content_type: &str, extra: &str, len: usize) -> String {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {len}\r\nConnection: close\r\n{extra}\r\n"
        )
    }

    async fn read_one_http(stream: &mut TcpStream) -> Option<(String, BTreeMap<String, String>, Vec<u8>)> {
        let mut buf = Vec::with_capacity(2048);
        let mut tmp = [0u8; 2048];
        loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n".as_slice()) {
                let head_end = pos + 4;
                let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
                let mut lines = head.lines();
                let request_line = lines.next()?.to_string();
                let mut headers: BTreeMap<String, String> = BTreeMap::new();
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                    }
                }
                let mut http_method = request_line.clone();
                if let Some((m, _)) = request_line.split_once(' ') {
                    http_method = m.to_string();
                }
                let len: usize = headers
                    .get("content-length")
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(0);
                let mut body = buf[head_end..].to_vec();
                while body.len() < len {
                    let n = stream.read(&mut tmp).await.ok()?;
                    if n == 0 {
                        break;
                    }
                    body.extend_from_slice(&tmp[..n]);
                }
                body.truncate(len);
                return Some((http_method, headers, body));
            }
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
            if buf.len() > 65_536 {
                return None;
            }
        }
    }

    async fn spawn_mock_http() -> (String, Arc<Mutex<Vec<Recorded>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let rec_task = recorded.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let rec = rec_task.clone();
                tokio::spawn(async move {
                    let Some((http_method, headers, raw_body)) = read_one_http(&mut stream).await else {
                        return;
                    };
                    let body: Value = serde_json::from_slice(&raw_body).unwrap_or(Value::Null);
                    let method = body.get("method").and_then(Value::as_str).unwrap_or("").to_string();
                    let id = body.get("id").cloned().unwrap_or(Value::Null);
                    lock_std(&rec).push(Recorded {
                        http_method: http_method.clone(),
                        headers,
                        body: body.clone(),
                    });

                    match (http_method.as_str(), method.as_str()) {
                        (_, "initialize") => {
                            let res = json!({"jsonrpc":"2.0","id":id,"result":{"protocolVersion":"2025-11-25","capabilities":{}}});
                            let text = res.to_string();
                            let head = response_head("200 OK", "application/json", "Mcp-Session-Id: sess-123\r\n", text.len());
                            let _ = stream.write_all(format!("{head}{text}").as_bytes()).await;
                        }
                        (_, "notifications/initialized") => {
                            let head = response_head("202 Accepted", "application/json", "", 0);
                            let _ = stream.write_all(head.as_bytes()).await;
                        }
                        ("GET", _) => {
                            let head = response_head("405 Method Not Allowed", "application/json", "", 0);
                            let _ = stream.write_all(head.as_bytes()).await;
                        }
                        ("DELETE", _) => {
                            let head = response_head("200 OK", "application/json", "", 0);
                            let _ = stream.write_all(head.as_bytes()).await;
                        }
                        (_, "subscriptions/listen") => {
                            let sub_id = json!("srv-confirmed-sub-1");
                            let ack = json!({"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":sub_id}}});
                            let wrong = json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":999_999}}});
                            let right = json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":sub_id}}});
                            let sse = format!("data: {ack}\n\ndata: {wrong}\n\ndata: {right}\n\n");
                            let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n".to_string();
                            let _ = stream.write_all(head.as_bytes()).await;
                            let _ = stream.write_all(sse.as_bytes()).await;
                            // Hold the subscription SSE stream open until teardown drops us.
                            tokio::time::sleep(Duration::from_secs(30)).await;
                        }
                        (_, "tools/list") => {
                            let inline_changed = json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed"});
                            let ping = json!({"jsonrpc":"2.0","id":999_998,"method":"ping"});
                            let res = json!({"jsonrpc":"2.0","id":id,"result":{"tools":[{"name":"t"}]}});
                            let sse = format!("data: {inline_changed}\n\ndata: {ping}\n\ndata: {res}\n\n");
                            let head = response_head("200 OK", "text/event-stream", "", sse.len());
                            let _ = stream.write_all(format!("{head}{sse}").as_bytes()).await;
                        }
                        (_, "tools/call") => {
                            let tool_name = body.pointer("/params/name").and_then(Value::as_str).unwrap_or("");
                            let result = if tool_name == "mrtr_tool" {
                                json!({"resultType":"input_required","inputRequests":[]})
                            } else {
                                json!({"content":[{"type":"text","text":"ok"}]})
                            };
                            let res = json!({"jsonrpc":"2.0","id":id,"result":result});
                            let text = res.to_string();
                            let head = response_head("200 OK", "application/json", "", text.len());
                            let _ = stream.write_all(format!("{head}{text}").as_bytes()).await;
                        }
                        _ => {
                            let head = response_head("202 Accepted", "application/json", "", 0);
                            let _ = stream.write_all(head.as_bytes()).await;
                        }
                    }
                });
            }
        });

        (format!("http://{addr}/mcp"), recorded)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http_2026_post_only_meta_headers_mcp_name_mrtr_and_no_replay() {
        let (url, recorded) = spawn_mock_http().await;
        let cfg = HttpConfig {
            url,
            headers: BTreeMap::new(),
            auth: None,
            timeout_ms: 4_000,
        };
        let conn = McpConnection::connect(
            TransportConfig::Http(cfg),
            Revision::R2026,
            3,
            9,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("2026 connect");
        assert_eq!(conn.session_id(), None);

        // Wait for subscription stream's confirmed-ID list_changed to land once.
        let mut rx = conn.subscribe_list_changed();
        let _ = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if *rx.borrow_and_update() >= 1 {
                    break;
                }
                if rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;

        let listed = conn
            .request("tools/list", json!({}), CancellationToken::new())
            .await
            .expect("tools/list over inline SSE");
        assert_eq!(listed["tools"][0]["name"], json!("t"));
        // Inline response-stream list_changed and wrong-subscription list_changed
        // never trigger refresh; only the confirmed listen notification did.
        assert_eq!(*rx.borrow(), 1);

        // Pre-handoff rejection sends zero tools/call frames.
        let before_calls = lock_std(&recorded)
            .iter()
            .filter(|r| r.body.get("method").and_then(Value::as_str) == Some("tools/call"))
            .count();
        let rejected = conn
            .call_tool("normal_tool", json!({}), CancellationToken::new(), || Err(()))
            .await
            .expect_err("guard rejects pre-handoff");
        assert_eq!(rejected.phase, CallPhase::PreHandoff);
        let after_calls = lock_std(&recorded)
            .iter()
            .filter(|r| r.body.get("method").and_then(Value::as_str) == Some("tools/call"))
            .count();
        assert_eq!(before_calls, after_calls);

        // Normal tools/call carries Mcp-Method, Mcp-Name, version header and _meta.
        conn.call_tool("normal_tool", json!({"a": 1}), CancellationToken::new(), || Ok(()))
            .await
            .expect("tools/call ok");

        // Non-header-safe Mcp-Name is Base64-sentinel encoded on wire.
        conn.call_tool("naïve tool", json!({}), CancellationToken::new(), || Ok(()))
            .await
            .expect("unicode name call");

        // MRTR fails without any inputResponses or replay frame.
        let err = conn
            .call_tool("mrtr_tool", json!({}), CancellationToken::new(), || Ok(()))
            .await
            .expect_err("MRTR unsupported");
        assert_eq!(
            err,
            CallError {
                phase: CallPhase::Protocol,
                input_required: true,
            }
        );

        conn.close().await;

        let recs = lock_std(&recorded);
        assert!(recs.iter().all(|r| r.http_method == "POST"), "POST-only on 2026");
        assert!(recs
            .iter()
            .all(|r| !matches!(r.body.get("method").and_then(Value::as_str), Some("initialize" | "notifications/initialized"))));

        for r in recs.iter().filter(|r| r.body.get("method").is_some()) {
            assert_eq!(r.headers.get("mcp-protocol-version").map(String::as_str), Some("2026-07-28"));
        }
        let call_rec = recs
            .iter()
            .find(|r| r.body.get("method").and_then(Value::as_str) == Some("tools/call"))
            .expect("one tools/call recorded");
        assert_eq!(call_rec.headers.get("mcp-method").map(String::as_str), Some("tools/call"));
        assert_eq!(call_rec.headers.get("mcp-name").map(String::as_str), Some("normal_tool"));
        assert_eq!(
            call_rec.body.pointer("/params/_meta/io.modelcontextprotocol~1protocolVersion").and_then(Value::as_str),
            Some("2026-07-28")
        );

        let uni_rec = recs
            .iter()
            .filter(|r| r.body.get("method").and_then(Value::as_str) == Some("tools/call"))
            .nth(1)
            .expect("second tools/call recorded");
        let mcp_name = uni_rec.headers.get("mcp-name").expect("mcp-name header");
        assert!(mcp_name.starts_with("=?base64?") && mcp_name.ends_with("?="));

        let total_calls = recs
            .iter()
            .filter(|r| r.body.get("method").and_then(Value::as_str) == Some("tools/call"))
            .count();
        assert_eq!(total_calls, 3, "normal + unicode + MRTR once each, 0 replay/inputResponses");
        // Every recorded body is a JSON-RPC request (has method) -> 0 responses to
        // server-initiated inline ping.
        assert!(recs.iter().all(|r| r.body.get("method").is_some()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http_2025_session_headers_405_post_only_and_delete_on_close() {
        let (url, recorded) = spawn_mock_http().await;
        let cfg = HttpConfig {
            url,
            headers: BTreeMap::new(),
            auth: None,
            timeout_ms: 4_000,
        };
        let conn = McpConnection::connect(
            TransportConfig::Http(cfg),
            Revision::R2025,
            1,
            1,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("2025 connect");
        assert_eq!(conn.session_id().as_deref(), Some("sess-123"));

        let listed = conn
            .request("tools/list", json!({}), CancellationToken::new())
            .await
            .expect("2025 tools/list");
        assert_eq!(listed["tools"][0]["name"], json!("t"));

        // Give the best-effort GET a brief bounded window to reach the server.
        tokio::time::sleep(Duration::from_millis(50)).await;
        conn.close().await;

        let recs = lock_std(&recorded);
        let gets = recs.iter().filter(|r| r.http_method == "GET").count();
        assert!(gets <= 1, "best-effort GET only, never retried after 405, got {gets}");
        let deletes: Vec<_> = recs.iter().filter(|r| r.http_method == "DELETE").collect();
        assert_eq!(deletes.len(), 1);
        assert_eq!(deletes[0].headers.get("mcp-session-id").map(String::as_str), Some("sess-123"));

        let list_rec = recs
            .iter()
            .find(|r| r.body.get("method").and_then(Value::as_str) == Some("tools/list"))
            .expect("tools/list recorded");
        assert_eq!(list_rec.headers.get("mcp-session-id").map(String::as_str), Some("sess-123"));
        assert_eq!(list_rec.headers.get("mcp-protocol-version").map(String::as_str), Some("2025-11-25"));
    }

    #[tokio::test]
    async fn vault_missing_fails_only_that_server_without_unauth_fallback() {
        let cfg = HttpConfig {
            url: "http://127.0.0.1:9/mcp".to_string(),
            headers: BTreeMap::new(),
            auth: Some(HttpAuth::Bearer {
                vault_name: "missing".to_string(),
            }),
            timeout_ms: 1_000,
        };
        let result = McpConnection::connect(
            TransportConfig::Http(cfg),
            Revision::R2026,
            1,
            1,
            None,
            CancellationToken::new(),
        )
        .await;
        assert_eq!(result.err(), Some(TransportError::VaultUnavailable));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn w08_http_wire_sends_raw_tool_name_in_params_and_mcp_name() {
        let (url, recorded) = spawn_mock_http().await;
        let conn = McpConnection::connect(
            TransportConfig::Http(HttpConfig {
                url,
                headers: BTreeMap::new(),
                auth: None,
                timeout_ms: 4_000,
            }),
            Revision::R2026,
            3,
            9,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("2026 connect");

        for (alias, raw) in [("ws-raw-echo", "raw-echo"), ("ws-naive", "naïve raw")] {
            let permit = conn
                .acquire_send_permit(&CancellationToken::new())
                .await
                .expect("send permit");
            conn.call_tool_with_permit(
                permit,
                raw,
                json!({"text": alias}),
                CancellationToken::new(),
                || Ok(()),
            )
            .await
            .expect("tools/call ok");
        }
        conn.close().await;

        let recs = lock_std(&recorded);
        let calls: Vec<_> = recs
            .iter()
            .filter(|r| r.body.get("method").and_then(Value::as_str) == Some("tools/call"))
            .collect();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].body.pointer("/params/name").and_then(Value::as_str), Some("raw-echo"));
        assert_eq!(calls[0].headers.get("mcp-name").map(String::as_str), Some("raw-echo"));
        assert_eq!(
            calls[1].body.pointer("/params/name").and_then(Value::as_str),
            Some("naïve raw")
        );
        assert_eq!(
            calls[1].headers.get("mcp-name").map(String::as_str),
            Some(encode_header_value("naïve raw").as_str())
        );
        for call in &calls {
            assert!(!call
                .body
                .pointer("/params/name")
                .and_then(Value::as_str)
                .is_some_and(|name| name.starts_with("ws-")));
        }
    }

    async fn spawn_instr_http(instructions: Option<Value>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let instructions = instructions.clone();
                tokio::spawn(async move {
                    let Some((http_method, _headers, raw_body)) = read_one_http(&mut stream).await else {
                        return;
                    };
                    let body: Value = serde_json::from_slice(&raw_body).unwrap_or(Value::Null);
                    let method = body.get("method").and_then(Value::as_str).unwrap_or("");
                    match (http_method.as_str(), method) {
                        (_, "initialize") => {
                            let mut result = json!({"protocolVersion":"2025-11-25","capabilities":{}});
                            if let Some(text) = instructions {
                                result["instructions"] = text;
                            }
                            let res = json!({"jsonrpc":"2.0","id":body["id"],"result":result});
                            let text = res.to_string();
                            let head = response_head("200 OK", "application/json", "", text.len());
                            let _ = stream.write_all(format!("{head}{text}").as_bytes()).await;
                        }
                        (_, "notifications/initialized") => {
                            let head = response_head("202 Accepted", "application/json", "", 0);
                            let _ = stream.write_all(head.as_bytes()).await;
                        }
                        ("GET", _) => {
                            let head = response_head("405 Method Not Allowed", "application/json", "", 0);
                            let _ = stream.write_all(head.as_bytes()).await;
                        }
                        _ => {
                            let head = response_head("200 OK", "application/json", "", 0);
                            let _ = stream.write_all(head.as_bytes()).await;
                        }
                    }
                });
            }
        });
        format!("http://{addr}/mcp")
    }

    async fn connect_instr_http(url: String, revision: Revision) -> std::sync::Arc<McpConnection> {
        McpConnection::connect(
            TransportConfig::Http(HttpConfig {
                url,
                headers: BTreeMap::new(),
                auth: None,
                timeout_ms: 4_000,
            }),
            revision,
            1,
            1,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("connect instr mock http")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mcp_instr_2025_captures_nonblank_text_per_connection_without_debug_leak() {
        let text_a = "Use weather tools carefully. INSTR_SECRET_A";
        let url_a = spawn_instr_http(Some(json!(text_a))).await;
        let conn_a = connect_instr_http(url_a, Revision::R2025).await;
        assert_eq!(conn_a.server_instructions(), Some(text_a));
        assert!(!format!("{conn_a:?}").contains("INSTR_SECRET_A"));

        let url_b = spawn_instr_http(Some(json!("Second server text"))).await;
        let conn_b = connect_instr_http(url_b, Revision::R2025).await;
        assert_eq!(conn_b.server_instructions(), Some("Second server text"));
        assert_eq!(conn_a.server_instructions(), Some(text_a), "connections never share handshake text");
        conn_b.close().await;
        conn_a.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mcp_instr_2025_missing_blank_or_malformed_yields_none() {
        for bad in [
            None,
            Some(json!("")),
            Some(json!(" \n\t  ")),
            Some(json!(true)),
            Some(json!(false)),
            Some(json!(42)),
            Some(json!(["instructions"])),
            Some(json!({"text": "nested"})),
            Some(Value::Null),
        ] {
            let url = spawn_instr_http(bad.clone()).await;
            let conn = connect_instr_http(url, Revision::R2025).await;
            assert_eq!(conn.server_instructions(), None, "unexpected text for {bad:?}");
            conn.close().await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mcp_instr_2026_never_exposes_server_instructions() {
        let url = spawn_instr_http(Some(json!("must not be used"))).await;
        let conn = connect_instr_http(url, Revision::R2026).await;
        assert_eq!(conn.server_instructions(), None);
        conn.close().await;
    }
}
