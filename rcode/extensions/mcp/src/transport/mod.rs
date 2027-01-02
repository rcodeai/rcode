//! MCP stdio and Streamable HTTP JSON-RPC client transports.
//!
//! Implements `2025-11-25` handshake/session/GET/`DELETE` semantics and the
//! session-less, POST-only `2026-07-28` revision with per-request metadata,
//! 8 MiB framing caps, Vault-only auth, pre-handoff serialization, no replay,
//! and bounded idempotent teardown.
//!
//! Spec: MCP-API-02, MCP-INV-06, MCP-INV-07, MCP-INV-08, MCP-EXC-02

mod http;
mod sse;
mod stdio;

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::{json, Map, Value};
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub(crate) const MAX_FRAME_BYTES: usize = 8_388_608;
pub(crate) const PROTOCOL_2025: &str = "2025-11-25";
pub(crate) const PROTOCOL_2026: &str = "2026-07-28";
const CLIENT_NAME: &str = "rcode-mcp";
const CLIENT_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Protocol revision pinned for one server connection.
///
/// Spec: MCP-API-02
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Revision {
    R2025,
    R2026,
}

impl Revision {
    pub fn from_protocol_version(version: &str) -> Option<Self> {
        match version {
            PROTOCOL_2025 => Some(Self::R2025),
            PROTOCOL_2026 => Some(Self::R2026),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::R2025 => PROTOCOL_2025,
            Self::R2026 => PROTOCOL_2026,
        }
    }
}

/// Direct-exec stdio configuration (never run through a shell).
///
/// Spec: MCP-API-02, MCP-EXC-05
#[derive(Clone, PartialEq, Eq)]
pub struct StdioConfig {
    pub command: String,
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub env: BTreeMap<String, String>,
    pub timeout_ms: u64,
}

impl fmt::Debug for StdioConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StdioConfig")
            .field("command_set", &!self.command.is_empty())
            .field("args_len", &self.args.len())
            .field("cwd_set", &self.cwd.is_some())
            .field("env_keys", &self.env.keys().collect::<Vec<_>>())
            .field("timeout_ms", &self.timeout_ms)
            .finish()
    }
}

/// Vault-backed HTTP credential source (secret bytes are never stored here).
///
/// Spec: MCP-API-02, MCP-INV-07
#[derive(Clone, PartialEq, Eq)]
pub enum HttpAuth {
    Bearer {
        vault_name: String,
    },
    Header {
        vault_name: String,
        header: String,
        prefix: String,
    },
}

impl fmt::Debug for HttpAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bearer { .. } => f.debug_struct("Bearer").finish_non_exhaustive(),
            Self::Header { header, .. } => f
                .debug_struct("Header")
                .field("header", header)
                .finish_non_exhaustive(),
        }
    }
}

/// Streamable HTTP configuration.
///
/// Spec: MCP-API-02, MCP-INV-07
#[derive(Clone, PartialEq, Eq)]
pub struct HttpConfig {
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub auth: Option<HttpAuth>,
    pub timeout_ms: u64,
}

impl fmt::Debug for HttpConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpConfig")
            .field("header_names", &self.headers.keys().collect::<Vec<_>>())
            .field("has_auth", &self.auth.is_some())
            .field("timeout_ms", &self.timeout_ms)
            .finish()
    }
}

/// Transport entry configuration.
///
/// Spec: MCP-API-02
#[derive(Clone, PartialEq, Eq)]
pub enum TransportConfig {
    Stdio(StdioConfig),
    Http(HttpConfig),
}

impl fmt::Debug for TransportConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stdio(c) => fmt::Debug::fmt(c, f),
            Self::Http(c) => fmt::Debug::fmt(c, f),
        }
    }
}

impl TransportConfig {
    pub fn timeout_ms(&self) -> u64 {
        match self {
            Self::Stdio(c) => c.timeout_ms,
            Self::Http(c) => c.timeout_ms,
        }
    }
}

/// Cloneable cancellation token used by transports without extra dependencies.
///
/// Spec: MCP-API-02, MCP-INV-06
#[derive(Clone, Debug)]
pub struct CancellationToken {
    tx: watch::Sender<bool>,
    rx: watch::Receiver<bool>,
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self::new()
    }
}

impl CancellationToken {
    pub fn new() -> Self {
        let (tx, rx) = watch::channel(false);
        Self { tx, rx }
    }

    pub fn cancel(&self) {
        let _ = self.tx.send(true);
    }

    pub fn is_cancelled(&self) -> bool {
        *self.rx.borrow()
    }

    pub async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        let mut rx = self.tx.subscribe();
        let _ = rx.wait_for(|v| *v).await;
    }

    /// Creates a token that fires once the supplied future resolves (for
    /// example `scope.cancellation().cancelled_owned()`).
    pub fn bridged<F>(future: F) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let token = Self::new();
        let worker = token.clone();
        tokio::spawn(async move {
            future.await;
            worker.cancel();
        });
        token
    }
}

/// Phase in which a `tools/call` failed. Callers must only settle
/// outcome-unknown for post-handoff timeout/cancel/write-uncertain phases and
/// must never replay `tools/call` (`MCP-INV-06`).
///
/// Spec: MCP-API-05, MCP-INV-06
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallPhase {
    PreHandoff,
    PostHandoffTimeout,
    PostHandoffCancelled,
    UncertainWrite,
    Protocol,
}

/// Value-free failure returned from `tools/call`.
///
/// Spec: MCP-API-02, MCP-API-05, MCP-INV-06
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallError {
    pub phase: CallPhase,
    pub input_required: bool,
}

impl Default for CallError {
    fn default() -> Self {
        Self {
            phase: CallPhase::Protocol,
            input_required: false,
        }
    }
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.phase {
            CallPhase::PreHandoff => "MCP tool call rejected before transport handoff",
            CallPhase::PostHandoffTimeout => "MCP tool call timed out after transport handoff",
            CallPhase::PostHandoffCancelled => "MCP tool call cancelled after transport handoff",
            CallPhase::UncertainWrite => "MCP tool call delivery outcome is unknown",
            CallPhase::Protocol => "MCP tool call returned an unsupported or failed response",
        })
    }
}

impl std::error::Error for CallError {}

/// Value-free transport failure. Variants carry no URLs, paths, header values,
/// bodies, Vault names, environment values, or secrets (`Debug` included).
///
/// Spec: MCP-API-02, MCP-INV-07
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportError {
    Cancelled,
    Timeout,
    Closed,
    FrameTooLarge,
    Protocol,
    VaultUnavailable,
    UnsupportedVersion,
    PreHandoff,
}

impl TransportError {
    pub fn two_line_message(&self) -> &'static str {
        match self {
            Self::Cancelled => {
                "MCP transport operation was cancelled\nNo cancelled operation was replayed"
            }
            Self::Timeout => {
                "MCP transport operation timed out\nCheck server availability and timeout settings"
            }
            Self::Closed => {
                "MCP server connection closed\nReconnect the server before issuing new requests"
            }
            Self::FrameTooLarge => {
                "MCP transport frame exceeded the size limit\nReduce the request size or narrow tool results"
            }
            Self::Protocol => {
                "MCP transport protocol exchange failed\nVerify server MCP protocol compatibility"
            }
            Self::VaultUnavailable => {
                "MCP credential is unavailable\nUnlock or populate the configured Vault credential"
            }
            Self::UnsupportedVersion => {
                "MCP server protocol version is unsupported\nConfigure a supported MCP protocol version"
            }
            Self::PreHandoff => {
                "MCP operation was rejected before handoff\nRe-authorize or re-issue the operation"
            }
        }
    }

    pub fn core_error(&self) -> rcode_core::CoreError {
        rcode_core::CoreError::External {
            extension: "mcp".to_string(),
            message: self.two_line_message().to_string(),
        }
    }
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.two_line_message())
    }
}

impl std::error::Error for TransportError {}

impl From<TransportError> for rcode_core::CoreError {
    fn from(err: TransportError) -> Self {
        err.core_error()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExchangeError {
    PreHandoff,
    FrameTooLarge,
    Timeout,
    Cancelled,
    UncertainWrite,
    Protocol,
}

/// Exclusive turn in one connection's send queue, acquired before async
/// authorization reads (Vault) so the final synchronous handoff check happens
/// after every queue wait and immediately before frame delivery.
///
/// Spec: MCP-API-02, MCP-API-05, MCP-INV-03, MCP-INV-05, MCP-INV-06
pub struct SendPermit {
    connection_token: Arc<()>,
    deadline: tokio::time::Instant,
    inner: SendPermitInner,
}

impl SendPermit {
    /// Absolute deadline fixed when the permit was acquired. Callers performing
    /// pre-handoff async work (Vault recheck) must bound it by this instant; the
    /// same deadline governs final handoff, write and reply without extension.
    ///
    /// Spec: MCP-API-02, MCP-API-05, MCP-INV-05, MCP-INV-06
    pub fn deadline(&self) -> tokio::time::Instant {
        self.deadline
    }
}

enum SendPermitInner {
    Stdio(stdio::StdioReservation),
    Http(http::HttpReservation),
}

pub(crate) fn lock_std<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn noop_guard() -> Result<(), ()> {
    Ok(())
}

pub(crate) fn client_info() -> Value {
    json!({"name": CLIENT_NAME, "version": CLIENT_VERSION})
}

pub(crate) fn client_capabilities() -> Value {
    json!({"tools": {"listChanged": true}, "listChanged": true})
}

pub(crate) fn initialize_params() -> Value {
    json!({
        "protocolVersion": PROTOCOL_2025,
        "capabilities": client_capabilities(),
        "clientInfo": client_info(),
    })
}

/// Adds revision-required `params._meta` to `2026-07-28` requests.
pub(crate) fn with_revision_meta(params: Value, revision: Revision) -> Value {
    let mut map = match params {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    if revision == Revision::R2026 {
        if !map.get("_meta").is_some_and(Value::is_object) {
            map.insert("_meta".to_string(), Value::Object(Map::new()));
        }
        if let Some(meta) = map.get_mut("_meta").and_then(Value::as_object_mut) {
            let version_key = "io.modelcontextprotocol/protocolVersion".to_string();
            meta.insert(version_key, Value::String(PROTOCOL_2026.to_string()));
            let info_key = "io.modelcontextprotocol/clientInfo".to_string();
            meta.insert(info_key, client_info());
            let caps_key = "io.modelcontextprotocol/clientCapabilities".to_string();
            meta.insert(caps_key, client_capabilities());
            // Also expose unqualified `clientInfo`/`clientCapabilities` keys so
            // consumers reading either spelling find identical values.
            meta.insert("clientInfo".to_string(), client_info());
            meta.insert("clientCapabilities".to_string(), client_capabilities());
        }
    }
    Value::Object(map)
}

pub(crate) fn build_rpc_request(
    id: u64,
    method: &str,
    params: Value,
    revision: Revision,
) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": with_revision_meta(params, revision),
    })
}

pub(crate) fn build_rpc_notification(method: &str, params: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
    })
}

/// Reply for a server-initiated JSON-RPC request on `2025-11-25` only:
/// `ping` -> `{}` result, anything else -> `-32601`. Never executes work.
/// `2026-07-28` callers must never emit a response to server requests.
///
/// Spec: MCP-INV-08, MCP-ACC-11
pub(crate) fn server_request_reply(message: &Value, revision: Revision) -> Option<Value> {
    if revision != Revision::R2025 {
        return None;
    }
    let method = message.get("method").and_then(Value::as_str)?;
    let id = message.get("id").filter(|v| !v.is_null())?;
    if method == "ping" {
        Some(json!({"jsonrpc": "2.0", "id": id, "result": {}}))
    } else {
        Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": -32601, "message": "Method not found"},
        }))
    }
}

pub(crate) fn is_tools_list_changed(message: &Value) -> bool {
    message.get("id").is_none()
        && message.get("method").and_then(Value::as_str)
            == Some("notifications/tools/list_changed")
}

pub(crate) fn is_input_required_result(result: &Value) -> bool {
    result.get("resultType").and_then(Value::as_str) == Some("input_required")
        || result.get("type").and_then(Value::as_str) == Some("input_required")
}

fn base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        out.push(ALPHABET[(b0 >> 2) as usize] as char);
        out.push(ALPHABET[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[(b2 & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// `Mcp-Name` value: plain safe ASCII passes through; other values use the
/// revision Base64 sentinel `=?base64?<base64 UTF-8>?=`.
///
/// Spec: MCP-API-02
pub(crate) fn encode_header_value(value: &str) -> String {
    let bytes = value.as_bytes();
    let plain = !bytes.is_empty()
        && bytes.iter().all(|b| (0x20..=0x7e).contains(b))
        && bytes.first() != Some(&b' ')
        && bytes.last() != Some(&b' ');
    if plain {
        value.to_string()
    } else {
        format!("=?base64?{}?=", base64_encode(bytes))
    }
}

fn map_request_err(err: ExchangeError, cancel: &CancellationToken) -> TransportError {
    match err {
        ExchangeError::PreHandoff if cancel.is_cancelled() => TransportError::Cancelled,
        ExchangeError::PreHandoff => TransportError::PreHandoff,
        ExchangeError::FrameTooLarge => TransportError::FrameTooLarge,
        ExchangeError::Timeout => TransportError::Timeout,
        ExchangeError::Cancelled => TransportError::Cancelled,
        ExchangeError::UncertainWrite => TransportError::Closed,
        ExchangeError::Protocol => TransportError::Protocol,
    }
}

fn map_call_err(err: ExchangeError) -> CallError {
    let phase = match err {
        ExchangeError::PreHandoff | ExchangeError::FrameTooLarge => CallPhase::PreHandoff,
        ExchangeError::Timeout => CallPhase::PostHandoffTimeout,
        ExchangeError::Cancelled => CallPhase::PostHandoffCancelled,
        ExchangeError::UncertainWrite => CallPhase::UncertainWrite,
        ExchangeError::Protocol => CallPhase::Protocol,
    };
    CallError {
        phase,
        input_required: false,
    }
}

fn map_connect_err(err: ExchangeError) -> TransportError {
    match err {
        ExchangeError::FrameTooLarge => TransportError::FrameTooLarge,
        ExchangeError::Timeout => TransportError::Timeout,
        ExchangeError::Cancelled => TransportError::Cancelled,
        ExchangeError::PreHandoff => TransportError::PreHandoff,
        ExchangeError::UncertainWrite | ExchangeError::Protocol => TransportError::Protocol,
    }
}

enum ConnectionInner {
    Stdio(stdio::StdioTransport),
    Http(http::HttpTransport),
}

/// Shared once-only close operation. An independent supervised task owns the
/// connection inner and runs teardown to completion; the retained `JoinHandle`
/// tracks its lifetime and every `close` caller only awaits `done_rx`.
struct CloseShared {
    done_rx: watch::Receiver<bool>,
    _task: JoinHandle<()>,
}

/// Live client connection for one MCP server attempt `(config_generation, attempt_id)`.
///
/// Spec: MCP-API-02, MCP-API-05, MCP-INV-03, MCP-INV-06..08
pub struct McpConnection {
    inner: Arc<ConnectionInner>,
    permit_token: Arc<()>,
    revision: Revision,
    server_instructions: Option<String>,
    config_generation: u64,
    attempt_id: u64,
    timeout_ms: u64,
    credential_digest: Option<[u8; 32]>,
    list_changed_tx: watch::Sender<u64>,
    teardown: CancellationToken,
    closed: Arc<AtomicBool>,
    closed_tx: watch::Sender<bool>,
    close_done: Mutex<Option<Arc<CloseShared>>>,
}

impl fmt::Debug for McpConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpConnection")
            .field("revision", &self.revision)
            .field("config_generation", &self.config_generation)
            .field("attempt_id", &self.attempt_id)
            .finish_non_exhaustive()
    }
}

impl McpConnection {
    pub async fn connect(
        cfg: TransportConfig,
        revision: Revision,
        config_generation: u64,
        attempt_id: u64,
        vault: Option<Arc<dyn rcode_vault_contract::Vault>>,
        cancel: CancellationToken,
    ) -> Result<Arc<McpConnection>, TransportError> {
        if cancel.is_cancelled() {
            return Err(TransportError::Cancelled);
        }
        let timeout_ms = cfg.timeout_ms();
        let teardown = CancellationToken::new();
        // Bridge supervisor attempt cancellation into transport teardown; the
        // bridge task exits as soon as either token fires.
        {
            let watch_token = teardown.clone();
            let attempt_token = teardown.clone();
            let source_cancel = cancel.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = source_cancel.cancelled() => watch_token.cancel(),
                    _ = attempt_token.cancelled() => {}
                }
            });
        }
        let (list_changed_tx, _keep_rx) = watch::channel(0u64);
        let (closed_tx, _closed_rx0) = watch::channel(false);
        let closed = Arc::new(AtomicBool::new(false));

        match cfg {
            TransportConfig::Stdio(stdio_cfg) => {
                let transport = stdio::StdioTransport::spawn(
                    &stdio_cfg,
                    revision,
                    list_changed_tx.clone(),
                    closed.clone(),
                    closed_tx.clone(),
                    teardown.clone(),
                )
                .map_err(|_| TransportError::Closed)?;
                let inner = Arc::new(ConnectionInner::Stdio(transport));
                let server_instructions = if revision == Revision::R2025 {
                    run_handshake(&inner, &cancel).await?
                } else {
                    None
                };
                Ok(Arc::new(Self {
                    inner,
                    permit_token: Arc::new(()),
                    revision,
                    server_instructions,
                    config_generation,
                    attempt_id,
                    timeout_ms,
                    credential_digest: None,
                    list_changed_tx,
                    teardown,
                    closed,
                    closed_tx,
                    close_done: Mutex::new(None),
                }))
            }
            TransportConfig::Http(http_cfg) => {
                let transport = http::HttpTransport::new(
                    http_cfg,
                    revision,
                    vault,
                    list_changed_tx.clone(),
                    teardown.clone(),
                )
                .await?;
                let credential_digest = transport.credential_digest();
                let inner = Arc::new(ConnectionInner::Http(transport));
                let server_instructions = if revision == Revision::R2025 {
                    run_handshake(&inner, &cancel).await?
                } else {
                    None
                };
                if let ConnectionInner::Http(http) = inner.as_ref() {
                    http.start_background_streams();
                }
                Ok(Arc::new(Self {
                    inner,
                    permit_token: Arc::new(()),
                    revision,
                    server_instructions,
                    config_generation,
                    attempt_id,
                    timeout_ms,
                    credential_digest,
                    list_changed_tx,
                    teardown,
                    closed,
                    closed_tx,
                    close_done: Mutex::new(None),
                }))
            }
        }
    }

    pub fn config_generation(&self) -> u64 {
        self.config_generation
    }

    pub fn attempt_id(&self) -> u64 {
        self.attempt_id
    }

    pub fn timeout_ms(&self) -> u64 {
        self.timeout_ms
    }

    /// Nonblank `instructions` text captured from this connection's own
    /// `2025-11-25` initialize result. Always `None` on `2026-07-28` or when
    /// the handshake omitted it or carried blank/non-string data.
    pub fn server_instructions(&self) -> Option<&str> {
        self.server_instructions.as_deref()
    }

    pub fn session_id(&self) -> Option<String> {
        match self.inner.as_ref() {
            ConnectionInner::Stdio(_) => None,
            ConnectionInner::Http(http) => http.session_id(),
        }
    }

    pub fn subscribe_list_changed(&self) -> watch::Receiver<u64> {
        self.list_changed_tx.subscribe()
    }

    /// Fresh receiver on the terminal-closed flag. Check `borrow()` or call
    /// `is_closed()` first: `changed()` only wakes on later `false -> true` edges.
    pub fn subscribe_closed(&self) -> watch::Receiver<bool> {
        self.closed_tx.subscribe()
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst) || self.teardown.is_cancelled()
    }

    /// Pure synchronous comparison against the active connection's materialized
    /// credential (stored only as a SHA-256 digest). Safe to call inside the
    /// pre-handoff closure: takes no locks and performs no I/O.
    pub fn credential_matches(&self, secret: &str) -> bool {
        match &self.credential_digest {
            Some(expected) => http::credential_sha256(secret) == *expected,
            None => false,
        }
    }

    pub async fn request(
        &self,
        method: &str,
        params: Value,
        cancel: CancellationToken,
    ) -> Result<Value, TransportError> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(TransportError::Closed);
        }
        if cancel.is_cancelled() || self.teardown.is_cancelled() {
            return Err(TransportError::Cancelled);
        }
        let result = match self.inner.as_ref() {
            ConnectionInner::Stdio(s) => {
                s.exchange(method, None, params, false, &cancel, noop_guard).await
            }
            ConnectionInner::Http(h) => {
                h.exchange(method, None, params, false, &cancel, noop_guard).await
            }
        };
        result.map_err(|e| map_request_err(e, &cancel))
    }

    /// Acquires this exact connection's send-queue permit. Must be called
    /// before async authorization/Vault reads so Vault resolution happens
    /// after queueing and the final synchronous check is immediately followed
    /// by frame delivery. Bounded by `timeout_ms` + cancel + teardown; closed,
    /// cancelled, timed-out or torn-down acquisition returns `PreHandoff` with
    /// zero frames written.
    ///
    /// Spec: MCP-API-02, MCP-API-05, MCP-INV-03, MCP-INV-05, MCP-INV-06
    pub async fn acquire_send_permit(
        &self,
        cancel: &CancellationToken,
    ) -> Result<SendPermit, CallError> {
        let pre_handoff = || CallError {
            phase: CallPhase::PreHandoff,
            input_required: false,
        };
        if self.closed.load(Ordering::SeqCst)
            || self.teardown.is_cancelled()
            || cancel.is_cancelled()
        {
            return Err(pre_handoff());
        }
        let deadline = deadline_after_ms(self.timeout_ms);
        let inner = match self.inner.as_ref() {
            ConnectionInner::Stdio(s) => match s.reserve(cancel, deadline).await {
                Ok(reservation) => SendPermitInner::Stdio(reservation),
                Err(_) => return Err(pre_handoff()),
            },
            ConnectionInner::Http(h) => match h.reserve(cancel, deadline).await {
                Ok(reservation) => SendPermitInner::Http(reservation),
                Err(_) => return Err(pre_handoff()),
            },
        };
        Ok(SendPermit {
            connection_token: self.permit_token.clone(),
            deadline,
            inner,
        })
    }

    /// Sends exactly one `tools/call` frame using a previously acquired send
    /// permit. `pre_handoff` runs synchronously with zero intervening lock
    /// acquisition or `.await` immediately before frame delivery; the permit
    /// is released right after the write (stdio write+flush, HTTP send
    /// headers). `Err(())` sends zero frames and returns `PreHandoff`; write
    /// failure/abort returns `UncertainWrite` without retry. A permit from a
    /// different connection or variant is rejected `PreHandoff` with zero
    /// frames.
    ///
    /// Spec: MCP-API-02, MCP-API-05, MCP-INV-03, MCP-INV-05, MCP-INV-06
    pub async fn call_tool_with_permit<G>(
        &self,
        permit: SendPermit,
        name: &str,
        arguments: Value,
        cancel: CancellationToken,
        pre_handoff: G,
    ) -> Result<Value, CallError>
    where
        G: FnOnce() -> Result<(), ()> + Send,
    {
        let pre_handoff_err = CallError {
            phase: CallPhase::PreHandoff,
            input_required: false,
        };
        if !Arc::ptr_eq(&permit.connection_token, &self.permit_token) {
            return Err(pre_handoff_err);
        }
        if self.closed.load(Ordering::SeqCst)
            || self.teardown.is_cancelled()
            || cancel.is_cancelled()
        {
            return Err(pre_handoff_err);
        }
        let params = json!({"name": name, "arguments": arguments});
        let deadline = permit.deadline();
        if tokio::time::Instant::now() >= deadline {
            return Err(pre_handoff_err);
        }
        let result = match (self.inner.as_ref(), permit.inner) {
            (ConnectionInner::Stdio(s), SendPermitInner::Stdio(reservation)) => {
                s.call_tool_reserved(reservation, params, &cancel, deadline, pre_handoff)
                    .await
            }
            (ConnectionInner::Http(h), SendPermitInner::Http(reservation)) => {
                h.call_tool_reserved(reservation, name, params, &cancel, deadline, pre_handoff)
                    .await
            }
            _ => return Err(pre_handoff_err),
        };
        match result {
            Ok(value) => {
                if is_input_required_result(&value) {
                    Err(CallError {
                        phase: CallPhase::Protocol,
                        input_required: true,
                    })
                } else {
                    Ok(value)
                }
            }
            Err(err) => Err(map_call_err(err)),
        }
    }

    /// Sends exactly one `tools/call` frame after acquiring a send permit and
    /// running `pre_handoff` synchronously immediately before frame write.
    /// Never retries or extends `timeout_ms`.
    ///
    /// Spec: MCP-API-02, MCP-API-05, MCP-INV-03, MCP-INV-06
    pub async fn call_tool<G>(
        &self,
        name: &str,
        arguments: Value,
        cancel: CancellationToken,
        pre_handoff: G,
    ) -> Result<Value, CallError>
    where
        G: FnOnce() -> Result<(), ()> + Send,
    {
        let permit = self.acquire_send_permit(&cancel).await?;
        self.call_tool_with_permit(permit, name, arguments, cancel, pre_handoff)
            .await
    }

    /// Bounded, idempotent teardown sharing one completion across callers.
    /// The first caller performs teardown; concurrent callers await that same
    /// cleanup's completion rather than returning on the closing flag. Cancels
    /// in-flight RPCs and streams first; `2025-11-25` HTTP best-effort `DELETE`
    /// only when the server issued a session id; stdio child kill + `wait`
    /// reaping. `2026-07-28` never sends `GET` or `DELETE`.
    ///
    /// Spec: MCP-API-02, MCP-EXC-02
    pub async fn close(&self) {
        let shared = {
            let mut slot = lock_std(&self.close_done);
            match slot.as_ref() {
                Some(shared) => shared.clone(),
                None => {
                    let (done_tx, done_rx) = watch::channel(false);
                    let inner = self.inner.clone();
                    let teardown = self.teardown.clone();
                    let closed = self.closed.clone();
                    let closed_tx = self.closed_tx.clone();
                    // Independent task owns cleanup: dropping any caller's
                    // `close()` future never interrupts DELETE/reap/stream joins.
                    let task = tokio::spawn(async move {
                        closed.store(true, Ordering::SeqCst);
                        let _ = closed_tx.send(true);
                        teardown.cancel();
                        match inner.as_ref() {
                            ConnectionInner::Stdio(s) => s.close().await,
                            ConnectionInner::Http(h) => h.close().await,
                        }
                        let _ = done_tx.send(true);
                    });
                    let shared = Arc::new(CloseShared {
                        done_rx,
                        _task: task,
                    });
                    *slot = Some(shared.clone());
                    shared
                }
            }
        };

        let mut done_rx = shared.done_rx.clone();
        while !*done_rx.borrow_and_update() {
            if done_rx.changed().await.is_err() {
                break;
            }
        }
    }
}

impl Drop for McpConnection {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
        let _ = self.closed_tx.send(true);
        self.teardown.cancel();
    }
}

async fn run_handshake(
    inner: &ConnectionInner,
    cancel: &CancellationToken,
) -> Result<Option<String>, TransportError> {
    let params = initialize_params();
    let result = match inner {
        ConnectionInner::Stdio(s) => {
            s.exchange("initialize", None, params, false, cancel, noop_guard).await
        }
        ConnectionInner::Http(h) => {
            h.exchange("initialize", None, params, false, cancel, noop_guard).await
        }
    }
    .map_err(map_connect_err)?;

    if result.get("protocolVersion").and_then(Value::as_str) != Some(PROTOCOL_2025) {
        return Err(TransportError::UnsupportedVersion);
    }
    let instructions = result
        .get("instructions")
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .map(str::to_owned);
    if let ConnectionInner::Http(h) = inner {
        h.mark_post_init();
    }

    let initialized = match inner {
        ConnectionInner::Stdio(s) => {
            s.exchange(
                "notifications/initialized",
                None,
                json!({}),
                true,
                cancel,
                noop_guard,
            )
            .await
        }
        ConnectionInner::Http(h) => {
            h.exchange(
                "notifications/initialized",
                None,
                json!({}),
                true,
                cancel,
                noop_guard,
            )
            .await
        }
    };
    initialized.map_err(map_connect_err)?;
    Ok(instructions)
}

pub(crate) fn mark_closed(closed: &AtomicBool, closed_tx: &watch::Sender<bool>) {
    closed.store(true, Ordering::SeqCst);
    let _ = closed_tx.send(true);
}

pub(crate) fn deadline_after_ms(ms: u64) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    now.checked_add(std::time::Duration::from_millis(ms))
        .unwrap_or_else(|| now + std::time::Duration::from_secs(3600))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn revision_and_meta_rules_hold_for_both_revisions() {
        assert_eq!(Revision::from_protocol_version("2025-11-25"), Some(Revision::R2025));
        assert_eq!(Revision::from_protocol_version("2026-07-28"), Some(Revision::R2026));
        assert_eq!(Revision::from_protocol_version("2025-06-18"), None);

        let r2026 = build_rpc_request(7, "tools/call", json!({"name": "x", "arguments": {}}), Revision::R2026);
        let meta = r2026.pointer("/params/_meta").expect("_meta present");
        assert_eq!(
            meta.get("io.modelcontextprotocol/protocolVersion").and_then(Value::as_str),
            Some("2026-07-28")
        );
        assert!(meta.get("io.modelcontextprotocol/clientInfo").is_some());
        assert!(meta.get("clientInfo").is_some());
        assert_eq!(r2026.get("id").and_then(Value::as_u64), Some(7));

        let r2025 = build_rpc_request(8, "tools/list", json!({}), Revision::R2025);
        assert!(r2025.pointer("/params/_meta").is_none());
    }

    #[test]
    fn base64_sentinel_encoding_matches_rfc4648_and_plain_rules() {
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(encode_header_value("weather.get"), "weather.get");
        assert_eq!(encode_header_value("a b"), "a b");
        assert_eq!(encode_header_value(" a"), "=?base64?IGE=?=");
        assert_eq!(encode_header_value("a\nb"), "=?base64?YQpi?=");
    }

    #[test]
    fn server_requests_only_answer_on_2025_and_never_execute_work() {
        let ping = json!({"jsonrpc": "2.0", "id": "srv-1", "method": "ping"});
        let other = json!({"jsonrpc": "2.0", "id": 4, "method": "roots/list", "params": {}});
        let reply = server_request_reply(&ping, Revision::R2025).unwrap();
        assert_eq!(reply.get("result"), Some(&json!({})));
        let err_reply = server_request_reply(&other, Revision::R2025).unwrap();
        assert_eq!(err_reply.pointer("/error/code").and_then(Value::as_i64), Some(-32601));
        assert!(server_request_reply(&ping, Revision::R2026).is_none());
        assert!(server_request_reply(&other, Revision::R2026).is_none());
    }

    #[test]
    fn mrtr_and_list_changed_detection() {
        assert!(is_input_required_result(&json!({"resultType": "input_required", "inputRequests": []})));
        assert!(!is_input_required_result(&json!({"content": []})));
        assert!(is_tools_list_changed(&json!({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"})));
        assert!(!is_tools_list_changed(&json!({"jsonrpc": "2.0", "id": 3, "method": "notifications/tools/list_changed"})));
    }

    #[tokio::test]
    async fn cancellation_token_cancel_and_bridge_work() {
        let root = CancellationToken::new();
        let child = root.clone();
        root.cancel();
        child.cancelled().await;
        assert!(child.is_cancelled());

        let bridged = CancellationToken::bridged(async {});
        bridged.cancelled().await;
        assert!(bridged.is_cancelled());
    }

    #[test]
    fn error_debug_and_display_are_value_free() {
        for err in [
            TransportError::VaultUnavailable,
            TransportError::Protocol,
            TransportError::Closed,
        ] {
            let core: rcode_core::CoreError = err.into();
            match core {
                rcode_core::CoreError::External { extension, message } => {
                    assert_eq!(extension, "mcp");
                    assert_eq!(message.lines().count(), 2);
                }
                other => panic!("expected External, got {other:?}"),
            }
        }
        let cfg = StdioConfig {
            command: "cmd".into(),
            args: vec!["--secret-arg".into()],
            cwd: None,
            env: BTreeMap::from([("TOKEN".to_string(), "env-secret-sentinel".to_string())]),
            timeout_ms: 1000,
        };
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("env-secret-sentinel"));
    }
}
