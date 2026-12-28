//! Shared deterministic test harness: injectable env map and loopback HTTP/SSE server.
//! No global environment or CWD mutation (`CTR-INV-07`).
#![allow(dead_code)]

use rcode_core::{
    CheckpointParticipation, ConfigDocument, ConfigReloadOutcome, ConfigSourceAuthority,
    ConfigValidationPayload, CoreError, CoreResult, Extension, HookOutcome, Scope,
    HOOK_CONFIG_VALIDATE,
};
use rcode_llm_providers::{EnvSource, LlmProvidersExtension};
use rcode_protocol::{LlmProvider, ProviderDeclaration, ProviderOwner, ProviderRegistry};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Notify};
use tokio::task::JoinHandle;

/// Deterministic in-memory environment lookup.
#[derive(Clone, Default)]
pub struct MapEnv {
    values: BTreeMap<String, String>,
}

impl MapEnv {
    pub fn new(values: &[(&str, &str)]) -> Self {
        Self {
            values: values
                .iter()
                .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
                .collect(),
        }
    }
}

impl EnvSource for MapEnv {
    fn get(&self, name: &str) -> Option<String> {
        self.values.get(name).cloned()
    }
}

pub async fn validate_startup(scope: &Scope) -> CoreResult<()> {
    let snapshot = scope.config();
    let mut payload = ConfigValidationPayload {
        current: Arc::clone(&snapshot),
        candidate: snapshot,
        changed_sections: Vec::new(),
        rejection_reason: None,
    };
    match scope
        .hooks()
        .trigger(&HOOK_CONFIG_VALIDATE, scope, &mut payload)
        .await?
    {
        HookOutcome::Continue => Ok(()),
        HookOutcome::ShortCircuit => Err(CoreError::ConfigReloadRejected {
            reason: payload
                .rejection_reason
                .expect("validation hook must supply a ConfigDiagnostic"),
        }),
    }
}

pub async fn initialize_llm_providers(
    extension: &LlmProvidersExtension,
    scope: &Scope,
) -> CoreResult<()> {
    extension.init(scope).await?;
    validate_startup(scope).await?;
    scope.config_store().freeze_startup()?;
    extension.post_init(scope).await
}

/// Minimal extension that privately retains the engine's configuration source authority.
pub struct ConfigSourceFixture {
    authority: Mutex<Option<ConfigSourceAuthority>>,
}

impl ConfigSourceFixture {
    pub const EXTENSION_NAME: &'static str = "test_config_source";

    pub fn new() -> Self {
        Self {
            authority: Mutex::new(None),
        }
    }

    pub async fn propose_reload(
        &self,
        scope: &Scope,
        desired: ConfigDocument,
    ) -> CoreResult<ConfigReloadOutcome> {
        let authority = self
            .authority
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or_else(|| {
                CoreError::Config("config source authority was not bound".to_string())
            })?;
        authority.propose_reload(scope, desired).await
    }
}

#[async_trait::async_trait]
impl Extension for ConfigSourceFixture {
    fn name(&self) -> &str {
        Self::EXTENSION_NAME
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    fn bind_config_source(&self, authority: ConfigSourceAuthority) -> CoreResult<()> {
        let mut slot = self
            .authority
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.is_some() {
            return Err(CoreError::Config(
                "config source authority was already bound".to_string(),
            ));
        }
        *slot = Some(authority);
        Ok(())
    }
}

pub struct TestProviderPlugins {
    providers: Vec<(Arc<dyn LlmProvider>, bool)>,
    owners: Mutex<HashMap<String, (ProviderOwner, Arc<ProviderRegistry>)>>,
}

impl TestProviderPlugins {
    pub fn new(providers: Vec<(Arc<dyn LlmProvider>, bool)>) -> Self {
        Self {
            providers,
            owners: Mutex::new(HashMap::new()),
        }
    }

    pub fn enable(&self, id: &str) -> CoreResult<()> {
        let provider = self
            .providers
            .iter()
            .find(|(provider, _)| provider.id() == id)
            .map(|(provider, _)| Arc::clone(provider))
            .ok_or_else(|| CoreError::Config("test plugin provider is not declared".to_string()))?;
        let owners = self
            .owners
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (owner, registry) = owners
            .get(id)
            .ok_or_else(|| CoreError::Config("test plugin owner is not initialized".to_string()))?;
        owner.replace_all(registry.generation(), vec![provider])
    }
}

#[async_trait::async_trait]
impl Extension for TestProviderPlugins {
    fn name(&self) -> &str {
        "test_provider_plugins"
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.get_or_init_service(|| Arc::new(ProviderRegistry::new(scope)));
        let mut owners = self
            .owners
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (provider, _) in &self.providers {
            let id = provider.id().to_string();
            let declared_id = id.clone();
            let owner = registry.claim_owner(
                &format!("test_provider_{id}"),
                ProviderDeclaration::physical(move |_| Ok(vec![(declared_id.clone(), "test".to_string())])),
            )?;
            owners.insert(id, (owner, Arc::clone(&registry)));
        }
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.service::<ProviderRegistry>().expect("provider registry");
        registry.publish_initial()?;
        for (provider, enabled) in &self.providers {
            if *enabled {
                self.enable(provider.id())?;
            }
        }
        Ok(())
    }
}

/// One request captured by the mock server.
#[derive(Debug, Clone)]
pub struct RecordedRequest {
    pub method: String,
    pub path: String,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl RecordedRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("mock server received a non-JSON request body")
    }
}

/// Scripted response for one accepted connection.
pub enum Reply {
    /// A complete non-streaming HTTP response.
    Response {
        status: u16,
        content_type: &'static str,
        body: String,
    },
    /// A complete non-streaming response with explicit upstream headers.
    ResponseWithHeaders {
        status: u16,
        content_type: &'static str,
        headers: Vec<(String, String)>,
        body: String,
    },
    /// A non-streaming response with headers and a partial body sent before `gate` resolves.
    StagedResponse {
        status: u16,
        content_type: &'static str,
        body_head: String,
        gate: oneshot::Receiver<()>,
        body_tail: String,
        headers_sent: oneshot::Sender<()>,
    },
    /// A non-streaming response whose headers are withheld until `gate` resolves.
    GatedJson {
        body: String,
        gate: oneshot::Receiver<()>,
    },
    /// A non-streaming response with headers and a partial body sent before `gate` resolves.
    StagedJson {
        body_head: String,
        gate: oneshot::Receiver<()>,
        body_tail: String,
    },
    /// A streaming SSE response. `head` is written immediately, then `gate` (if any) is awaited
    /// before `tail`, letting tests observe incremental delivery and cancellation deterministically.
    Sse {
        head: Vec<String>,
        gate: Option<oneshot::Receiver<()>>,
        tail: Vec<String>,
    },
    /// A streaming SSE response written in gated segments, allowing deterministic inter-frame gaps.
    SseStaged {
        head: Vec<String>,
        segments: Vec<(oneshot::Receiver<()>, Vec<String>)>,
    },
}

impl Reply {
    pub fn json(body: Value) -> Self {
        Self::Response {
            status: 200,
            content_type: "application/json",
            body: body.to_string(),
        }
    }

    pub fn json_with_headers(
        status: u16,
        body: Value,
        headers: Vec<(String, String)>,
    ) -> Self {
        Self::ResponseWithHeaders {
            status,
            content_type: "application/json",
            headers,
            body: body.to_string(),
        }
    }

    /// Sends response headers and a body prefix, then waits for `gate` before completing the body.
    /// The returned receiver resolves after the headers and prefix are written to the socket.
    pub fn response_staged(
        status: u16,
        content_type: &'static str,
        body_head: String,
        gate: oneshot::Receiver<()>,
        body_tail: String,
    ) -> (Self, oneshot::Receiver<()>) {
        let (headers_sent, headers_received) = oneshot::channel();
        (
            Self::StagedResponse {
                status,
                content_type,
                body_head,
                gate,
                body_tail,
                headers_sent,
            },
            headers_received,
        )
    }

    /// Withholds the complete JSON response until the test releases `gate`.
    pub fn json_gated(body: Value, gate: oneshot::Receiver<()>) -> Self {
        Self::GatedJson {
            body: body.to_string(),
            gate,
        }
    }

    /// Sends headers and `body_head`, then waits for `gate` before completing the body.
    pub fn json_staged(
        body_head: String,
        gate: oneshot::Receiver<()>,
        body_tail: String,
    ) -> Self {
        Self::StagedJson {
            body_head,
            gate,
            body_tail,
        }
    }

    pub fn status(status: u16) -> Self {
        Self::Response {
            status,
            content_type: "application/json",
            body: String::new(),
        }
    }

    pub fn sse(frames: Vec<String>) -> Self {
        Self::Sse {
            head: frames,
            gate: None,
            tail: Vec::new(),
        }
    }

    pub fn sse_gated(head: Vec<String>, gate: oneshot::Receiver<()>, tail: Vec<String>) -> Self {
        Self::Sse {
            head,
            gate: Some(gate),
            tail,
        }
    }

    /// Writes `head`, then each gated segment in order.
    pub fn sse_staged(
        head: Vec<String>,
        segments: Vec<(oneshot::Receiver<()>, Vec<String>)>,
    ) -> Self {
        Self::SseStaged { head, segments }
    }
}

/// Ephemeral loopback HTTP server with a scripted response queue.
pub struct MockServer {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    request_notify: Arc<Notify>,
    task: JoinHandle<()>,
}

impl MockServer {
    pub async fn start(replies: Vec<Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback mock server");
        let addr = listener.local_addr().expect("read mock server address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&requests);
        let request_notify = Arc::new(Notify::new());
        let notify = Arc::clone(&request_notify);
        let task = tokio::spawn(async move {
            let mut replies: VecDeque<Reply> = replies.into();
            loop {
                let (mut socket, _) = match listener.accept().await {
                    Ok(accepted) => accepted,
                    Err(_) => break,
                };
                let recorded = match read_request(&mut socket).await {
                    Ok(recorded) => recorded,
                    Err(_) => continue,
                };
                captured
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .push(recorded);
                notify.notify_one();
                let reply = replies.pop_front().unwrap_or_else(|| Reply::status(500));
                let _ = write_reply(&mut socket, reply).await;
            }
        });
        Self {
            addr,
            requests,
            request_notify,
            task,
        }
    }

    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn request_count(&self) -> usize {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    /// Waits until at least `count` requests were fully read; lets tests observe an in-flight
    /// call before its scripted response is released.
    pub async fn wait_for_requests(&self, count: usize) {
        loop {
            if self.request_count() >= count {
                return;
            }
            self.request_notify.notified().await;
        }
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer
        .windows(4)
        .position(|window| window == &b"\r\n\r\n"[..])
}

async fn read_request(socket: &mut TcpStream) -> io::Result<RecordedRequest> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        if let Some(position) = find_header_end(&buffer) {
            break position;
        }
        if buffer.len() > 128 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "mock request headers too large",
            ));
        }
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before request headers",
            ));
        }
        buffer.extend_from_slice(&chunk[..read]);
    };

    let headers_text = String::from_utf8_lossy(&buffer[..header_end]);
    let mut lines = headers_text.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let mut request_parts = request_line.split(' ');
    let method = request_parts.next().unwrap_or_default().to_string();
    let path = request_parts.next().unwrap_or_default().to_string();

    let mut headers = BTreeMap::new();
    let mut content_length = 0usize;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim().to_string();
        if name == "content-length" {
            content_length = value.parse().unwrap_or(0);
        }
        headers.insert(name, value);
    }

    let mut body = buffer[(header_end + 4)..].to_vec();
    while body.len() < content_length {
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(content_length);

    Ok(RecordedRequest {
        method,
        path,
        headers,
        body,
    })
}

fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Mock Status",
    }
}

async fn write_reply(socket: &mut TcpStream, reply: Reply) -> io::Result<()> {
    match reply {
        Reply::Response {
            status,
            content_type,
            body,
        } => write_regular_response(socket, status, content_type, &body).await,
        Reply::ResponseWithHeaders {
            status,
            content_type,
            headers,
            body,
        } => write_response_with_headers(socket, status, content_type, &body, &headers).await,
        Reply::StagedResponse {
            status,
            content_type,
            body_head,
            gate,
            body_tail,
            headers_sent,
        } => {
            let content_length = body_head.len() + body_tail.len();
            let headers = format!(
                "HTTP/1.1 {status} {}\r\nContent-Type: {content_type}\r\nContent-Length: {content_length}\r\nConnection: close\r\n\r\n",
                status_reason(status)
            );
            socket.write_all(headers.as_bytes()).await?;
            socket.write_all(body_head.as_bytes()).await?;
            socket.flush().await?;
            let _ = headers_sent.send(());
            let _ = gate.await;
            socket.write_all(body_tail.as_bytes()).await?;
            socket.shutdown().await
        }
        Reply::GatedJson { body, gate } => {
            let _ = gate.await;
            write_regular_response(socket, 200, "application/json", &body).await
        }
        Reply::StagedJson {
            body_head,
            gate,
            body_tail,
        } => {
            let content_length = body_head.len() + body_tail.len();
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {content_length}\r\nConnection: close\r\n\r\n"
            );
            socket.write_all(headers.as_bytes()).await?;
            socket.write_all(body_head.as_bytes()).await?;
            socket.flush().await?;
            let _ = gate.await;
            socket.write_all(body_tail.as_bytes()).await?;
            socket.shutdown().await
        }
        Reply::Sse { head, gate, tail } => {
            let content_length = head
                .iter()
                .chain(tail.iter())
                .map(String::len)
                .sum::<usize>();
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nContent-Length: {content_length}\r\nConnection: close\r\n\r\n"
            );
            socket.write_all(headers.as_bytes()).await?;
            for frame in &head {
                socket.write_all(frame.as_bytes()).await?;
            }
            socket.flush().await?;
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            for frame in &tail {
                socket.write_all(frame.as_bytes()).await?;
            }
            socket.flush().await?;
            socket.shutdown().await
        }
        Reply::SseStaged { head, segments } => {
            let content_length = head.iter().map(String::len).sum::<usize>()
                + segments
                    .iter()
                    .flat_map(|(_, frames)| frames.iter())
                    .map(String::len)
                    .sum::<usize>();
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nContent-Length: {content_length}\r\nConnection: close\r\n\r\n"
            );
            socket.write_all(headers.as_bytes()).await?;
            for frame in &head {
                socket.write_all(frame.as_bytes()).await?;
            }
            socket.flush().await?;
            for (gate, frames) in segments {
                let _ = gate.await;
                for frame in &frames {
                    socket.write_all(frame.as_bytes()).await?;
                }
                socket.flush().await?;
            }
            socket.shutdown().await
        }
    }
}

async fn write_regular_response(
    socket: &mut TcpStream,
    status: u16,
    content_type: &str,
    body: &str,
) -> io::Result<()> {
    let head = format!(
        "HTTP/1.1 {status} {}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        status_reason(status),
        body.len()
    );
    socket.write_all(head.as_bytes()).await?;
    socket.write_all(body.as_bytes()).await?;
    socket.shutdown().await
}

async fn write_response_with_headers(
    socket: &mut TcpStream,
    status: u16,
    content_type: &str,
    body: &str,
    extra_headers: &[(String, String)],
) -> io::Result<()> {
    let mut head = format!(
        "HTTP/1.1 {status} {}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n",
        status_reason(status),
        body.len()
    );
    for (name, value) in extra_headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    head.push_str("Connection: close\r\n\r\n");
    socket.write_all(head.as_bytes()).await?;
    socket.write_all(body.as_bytes()).await?;
    socket.shutdown().await
}
