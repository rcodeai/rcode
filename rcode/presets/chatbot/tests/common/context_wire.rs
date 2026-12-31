//! Shared loopback HTTP/SSE fixture backed by the concrete OpenAI-compatible provider.
//!
//! The default scripted wire serves one pre-overflow root stream, exactly one structured
//! `context_length_exceeded` root failure, one non-streaming summary completion, and one recovered
//! root stream. The independent mode serves one root stream issuing a real `read` tool call
//! for [`TOOL_READ_PATH`] followed by one root stream carrying the final response. The artifact
//! mode serves a real `shell` call producing deterministic oversized output, a final response
//! after the bounded artifact hint, then on the reopened session extracts the `artifact://` ID
//! from the incoming tool result and issues a real `read` call with line bounds before the final
//! response. Requests beyond the scripted sequence receive HTTP 500 without extension, and the
//! server task stops cleanly when the returned [`Wire`] is dropped.

#![allow(dead_code)]

use rcode_llm_providers::{
    ApiKeySource, EnvSource, OpenAiCompatProvider, ProviderSettings, ResponsesDialect,
    ResponsesProvider,
};
use rcode_protocol::LlmProvider;
use serde_json::{json, Value};
use std::io;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// Registered provider id and `LlmRequest::provider` value.
pub const PROVIDER_ID: &str = "context-wire";
/// Configured model id and `LlmRequest::model` value.
pub const MODEL: &str = "context-wire-model";
/// Assistant content returned by the first streaming root request.
pub const ROOT_FIRST_RESPONSE: &str = "context-wire-root-1";
/// Assistant content returned by the non-streaming summary request.
pub const SUMMARY_RESPONSE: &str = "context-wire-summary";
/// Assistant content returned by the recovered streaming root request.
pub const ROOT_RECOVERED_RESPONSE: &str = "context-wire-recovered";
/// Workspace-relative local PNG path read by the independent tool-image mode.
pub const TOOL_READ_PATH: &str = "context-wire-read.png";
/// Tool-call id issued by the independent tool-image mode's first root stream.
pub const TOOL_READ_CALL_ID: &str = "context-wire-read-call";
/// Assistant content returned after the independent mode's real `read` tool result.
pub const TOOL_READ_FINAL_RESPONSE: &str = "context-wire-read-final";
/// Tool-call id issued by the artifact shell mode's oversized shell call.
pub const ARTIFACT_SHELL_CALL_ID: &str = "context-wire-shell-call";
/// Tool-call id issued by the artifact shell mode's post-reopen read call.
pub const ARTIFACT_READ_CALL_ID: &str = "context-wire-artifact-read-call";
/// Assistant content returned after the oversized shell tool result.
pub const ARTIFACT_FIRST_FINAL_RESPONSE: &str = "context-wire-shell-final";
/// Assistant content returned after the artifact `read` tool result.
pub const ARTIFACT_FINAL_RESPONSE: &str = "context-wire-artifact-final";
pub const NATIVE_OPAQUE: &str = "native-wire-private-opaque";
pub const NATIVE_REASONING_OPAQUE: &str = "native-wire-private-reasoning";
pub const NATIVE_CALL_ID: &str = "native-wire-read-call";
/// Number of deterministic lines emitted by the oversized shell command.
pub const ARTIFACT_SHELL_LINE_COUNT: usize = 40;
/// Unique final line that must be absent from the bounded shell result and exact in recall.
pub const ARTIFACT_TAIL_LINE: &str = "context-wire-artifact-unique-tail-9f3a";
/// First one-based line selected by the artifact `read` call.
pub const ARTIFACT_READ_START_LINE: u64 = 39;
/// Last one-based line selected by the artifact `read` call.
pub const ARTIFACT_READ_END_LINE: u64 = 40;

/// Deterministic oversized shell output lines ending in [`ARTIFACT_TAIL_LINE`].
pub fn artifact_shell_lines() -> Vec<String> {
    let mut lines = (1..ARTIFACT_SHELL_LINE_COUNT)
        .map(|index| {
            format!(
                "context-wire-artifact-line-{index:02}-0123456789abcdefghijklmnopqrstuvwxyz"
            )
        })
        .collect::<Vec<_>>();
    lines.push(ARTIFACT_TAIL_LINE.to_string());
    lines
}

/// Full output of the safe built-in `printf` command before tool output bounding.
pub fn artifact_shell_output() -> String {
    let mut output = String::new();
    for line in artifact_shell_lines() {
        output.push_str(&line);
        output.push('\n');
    }
    output
}

/// Safe local shell command that only invokes the `printf` builtin with fixed quoted lines.
pub fn artifact_shell_command() -> String {
    let arguments = artifact_shell_lines()
        .into_iter()
        .map(|line| format!("'{line}'"))
        .collect::<Vec<_>>()
        .join(" ");
    format!("printf '%s\\n' {arguments}")
}

/// Exact selected tail returned by `read` with the artifact line bounds.
pub fn artifact_selected_tail() -> String {
    let lines = artifact_shell_lines();
    format!(
        "{}\n{}\n",
        lines[lines.len() - 2],
        lines[lines.len() - 1]
    )
}

/// Extracts only the `artifact://<word-id>` token from tool result text, ignoring surrounding
/// metadata and proxy wording.
pub fn artifact_id_from_text(text: &str) -> Option<String> {
    let prefix = "artifact://";
    let start = text.find(prefix)? + prefix.len();
    let token = text[start..]
        .split(|character: char| !(character.is_ascii_lowercase() || character == '-'))
        .next()?;
    let token = token.trim_end_matches('-');
    let words = token.split('-').collect::<Vec<_>>();
    (words.len() == 3 && words.iter().all(|word| !word.is_empty())).then(|| token.to_string())
}

fn artifact_id_from_request(request: &Value) -> Option<String> {
    for message in request["messages"].as_array()?.iter().rev() {
        if message["role"].as_str() != Some("tool") {
            continue;
        }
        let content = match &message["content"] {
            Value::String(text) => text.clone(),
            Value::Array(parts) => parts
                .iter()
                .filter_map(|part| part["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n"),
            _ => continue,
        };
        if let Some(id) = artifact_id_from_text(&content) {
            return Some(id);
        }
    }
    None
}

const API_KEY_ENV: &str = "CONTEXT_WIRE_KEY";
const MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;
const MAX_REQUESTS: usize = 8;

struct FixtureEnv;

impl EnvSource for FixtureEnv {
    fn get(&self, name: &str) -> Option<String> {
        (name == API_KEY_ENV).then(|| "sk-loopback".to_string())
    }
}

/// Captured wire activity and ownership of the loopback server task.
pub struct Wire {
    requests: Arc<Mutex<Vec<Value>>>,
    bodies: Arc<Mutex<Vec<Vec<u8>>>>,
    paths: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl Wire {
    pub fn requests(&self) -> Vec<Value> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
    pub fn bodies(&self) -> Vec<Vec<u8>> {
        self.bodies.lock().unwrap().clone()
    }
    pub fn paths(&self) -> Vec<String> {
        self.paths.lock().unwrap().clone()
    }
}

impl Drop for Wire {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone, Copy)]
enum Mode {
    Overflow,
    Independent,
    Artifact,
    Native,
    MissingUsage,
}

/// Spawns the deterministic loopback wire and returns its concrete provider.
pub fn spawn() -> (Arc<dyn LlmProvider>, Wire) {
    spawn_with_mode(Mode::Overflow)
}

/// Spawns an independent deterministic wire for the read-tool image scenario.
pub fn spawn_independent() -> (Arc<dyn LlmProvider>, Wire) {
    spawn_with_mode(Mode::Independent)
}

/// Spawns the deterministic wire for the oversized-shell artifact recall scenario.
pub fn spawn_artifact() -> (Arc<dyn LlmProvider>, Wire) {
    spawn_with_mode(Mode::Artifact)
}
pub fn spawn_native() -> (Arc<dyn LlmProvider>, Wire) {
    spawn_with_mode(Mode::Native)
}

pub fn spawn_missing_usage() -> (Arc<dyn LlmProvider>, Wire) {
    spawn_with_mode(Mode::MissingUsage)
}


fn spawn_with_mode(mode: Mode) -> (Arc<dyn LlmProvider>, Wire) {
    let std_listener =
        StdTcpListener::bind("127.0.0.1:0").expect("bind loopback context wire server");
    let addr = std_listener
        .local_addr()
        .expect("read context wire server address");
    std_listener
        .set_nonblocking(true)
        .expect("set context wire listener nonblocking");
    let listener =
        TcpListener::from_std(std_listener).expect("register context wire loopback listener");

    let provider: Arc<dyn LlmProvider> = match mode {
        Mode::Native => {
            let mut settings = settings(addr);
            settings.native_context_scope = Some("native-wire-account".to_string());
            Arc::new(ResponsesProvider::new(
                PROVIDER_ID, settings, ResponsesDialect::Openai, Arc::new(FixtureEnv),
            ).expect("build Responses context wire provider"))
        }
        _ => Arc::new(OpenAiCompatProvider::new(PROVIDER_ID, settings(addr), Arc::new(FixtureEnv))
            .expect("build context wire provider")),
    };

    let requests = Arc::new(Mutex::new(Vec::new()));
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let captured_bodies = Arc::clone(&bodies);
    let paths = Arc::new(Mutex::new(Vec::new()));
    let captured_paths = Arc::clone(&paths);
    let captured = Arc::clone(&requests);
    let task = tokio::spawn(async move {
        let mut root_calls = 0usize;
        let mut summary_calls = 0usize;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let Ok((path, body)) = read_body(&mut socket).await else {
                let _ = write_error(&mut socket, 400, "Bad Request", "invalid_request").await;
                continue;
            };
            let Ok(request) = serde_json::from_slice::<Value>(&body) else {
                let _ = write_error(&mut socket, 400, "Bad Request", "invalid_request").await;
                continue;
            };
            let accepted = {
                let mut recorded = captured
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if recorded.len() >= MAX_REQUESTS {
                    false
                } else {
                    recorded.push(request.clone());
                    captured_bodies.lock().unwrap().push(body);
                    captured_paths.lock().unwrap().push(path);
                    true
                }
            };
            if !accepted {
                let _ = write_error(&mut socket, 500, "Internal Server Error", "request_limit")
                    .await;
                continue;
            }

            let streaming = request.get("stream").and_then(Value::as_bool) == Some(true);
            if streaming {
                let reply = match (mode, root_calls) {
                    (Mode::MissingUsage, 0) => Reply::MissingUsage,
                    (Mode::Native, 0) => Reply::NativeSse(false, ROOT_FIRST_RESPONSE),
                    (Mode::Native, 1) => Reply::Overflow,
                    (Mode::Native, 2) => Reply::NativeSse(true, ""),
                    (Mode::Native, 3) => Reply::NativeSse(false, ROOT_RECOVERED_RESPONSE),
                    (Mode::Overflow, 0) => Reply::RootSse {
                        id: "chatcmpl-context-wire-root-1",
                        content: ROOT_FIRST_RESPONSE,
                        prompt_tokens: 13,
                        completion_tokens: 5,
                        total_tokens: 18,
                    },
                    (Mode::Overflow, 1) => Reply::Overflow,
                    (Mode::Overflow, 2) => Reply::RootSse {
                        id: "chatcmpl-context-wire-recovered",
                        content: ROOT_RECOVERED_RESPONSE,
                        prompt_tokens: 23,
                        completion_tokens: 7,
                        total_tokens: 30,
                    },
                    (Mode::Independent, 0) => Reply::ToolCallSse {
                        id: "chatcmpl-context-wire-tool-call",
                        call_id: TOOL_READ_CALL_ID,
                        tool_name: "read",
                        arguments: json!({"path": TOOL_READ_PATH}).to_string(),
                        prompt_tokens: 11,
                        completion_tokens: 4,
                        total_tokens: 15,
                    },
                    (Mode::Independent, 1) => Reply::RootSse {
                        id: "chatcmpl-context-wire-tool-final",
                        content: TOOL_READ_FINAL_RESPONSE,
                        prompt_tokens: 17,
                        completion_tokens: 4,
                        total_tokens: 21,
                    },
                    (Mode::Independent, 2) => Reply::RootSse {
                        id: "chatcmpl-context-wire-recent",
                        content: "context-wire-recent-final",
                        prompt_tokens: 23,
                        completion_tokens: 7,
                        total_tokens: 30,
                    },
                    (Mode::Independent, 3 | 4) => Reply::RootSse {
                        id: "chatcmpl-context-wire-parity",
                        content: "context-wire-parity-final",
                        prompt_tokens: 31,
                        completion_tokens: 9,
                        total_tokens: 40,
                    },
                    (Mode::Artifact, 0) => Reply::ToolCallSse {
                        id: "chatcmpl-context-wire-shell-call",
                        call_id: ARTIFACT_SHELL_CALL_ID,
                        tool_name: "shell",
                        arguments: json!({
                            "command": artifact_shell_command(),
                            "description": "Emit deterministic test output",
                        })
                        .to_string(),
                        prompt_tokens: 11,
                        completion_tokens: 5,
                        total_tokens: 16,
                    },
                    (Mode::Artifact, 1) => Reply::RootSse {
                        id: "chatcmpl-context-wire-shell-final",
                        content: ARTIFACT_FIRST_FINAL_RESPONSE,
                        prompt_tokens: 19,
                        completion_tokens: 4,
                        total_tokens: 23,
                    },
                    (Mode::Artifact, 2) => match artifact_id_from_request(&request) {
                        Some(id) => Reply::ToolCallSse {
                            id: "chatcmpl-context-wire-artifact-read-call",
                            call_id: ARTIFACT_READ_CALL_ID,
                            tool_name: "read",
                            arguments: json!({
                                "path": format!("artifact://{id}"),
                                "start_line": ARTIFACT_READ_START_LINE,
                                "end_line": ARTIFACT_READ_END_LINE,
                            })
                            .to_string(),
                            prompt_tokens: 29,
                            completion_tokens: 5,
                            total_tokens: 34,
                        },
                        None => Reply::Status(500),
                    },
                    (Mode::Artifact, 3) => Reply::RootSse {
                        id: "chatcmpl-context-wire-artifact-final",
                        content: ARTIFACT_FINAL_RESPONSE,
                        prompt_tokens: 41,
                        completion_tokens: 4,
                        total_tokens: 45,
                    },
                    _ => Reply::Status(500),
                };
                root_calls += 1;
                let _ = write_reply(&mut socket, reply).await;
            } else {
                let reply = match (mode, summary_calls) {
                    (Mode::Native, 0) => Reply::NativeCompact,
                    (Mode::Overflow, 0) => Reply::SummaryJson,
                    _ => Reply::Status(500),
                };
                summary_calls += 1;
                let _ = write_reply(&mut socket, reply).await;
            }
        }
    });

    (provider, Wire { requests, bodies, paths, task })
}

fn settings(addr: SocketAddr) -> ProviderSettings {
    ProviderSettings {
        base_url: format!("http://{addr}/v1"),
        api_key: Some(ApiKeySource::Env(API_KEY_ENV.to_string())),
        ..ProviderSettings::default()
    }
}

enum Reply {
    MissingUsage,
    RootSse {
        id: &'static str,
        content: &'static str,
        prompt_tokens: u64,
        completion_tokens: u64,
        total_tokens: u64,
    },
    ToolCallSse {
        id: &'static str,
        call_id: &'static str,
        tool_name: &'static str,
        arguments: String,
        prompt_tokens: u64,
        completion_tokens: u64,
        total_tokens: u64,
    },
    NativeSse(bool, &'static str),
    NativeCompact,
    SummaryJson,
    Overflow,
    Status(u16),
}

async fn write_reply(socket: &mut TcpStream, reply: Reply) -> io::Result<()> {
    match reply {
        Reply::MissingUsage => {
            let frames = [
                format!("data: {}\n\n", json!({
                    "id": "chatcmpl-context-wire-no-usage", "model": MODEL,
                    "choices": [{"index": 0, "delta": {"role": "assistant", "content": ROOT_FIRST_RESPONSE},
                        "finish_reason": null}]
                })),
                format!("data: {}\n\n", json!({
                    "id": "chatcmpl-context-wire-no-usage", "model": MODEL,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]
                })),
                "data: [DONE]\n\n".to_string(),
            ];
            write_sse_body(socket, &frames.concat()).await
        }
        Reply::NativeSse(tool, text) => {
            let output = if tool {
                json!([
                    {"id":"native_reasoning","type":"reasoning","status":"completed",
                        "summary":[],"encrypted_content":NATIVE_REASONING_OPAQUE},
                    {"id":"native_item_call","type":"function_call","status":"completed",
                        "call_id":NATIVE_CALL_ID,"name":"read",
                        "arguments":json!({"path":TOOL_READ_PATH}).to_string()}
                ])
            } else {
                json!([{"id":"native_message","type":"message","status":"completed",
                    "role":"assistant","content":[{"type":"output_text","text":text}]}])
            };
            let response = json!({"id":"native_response","object":"response","status":"completed",
                "model":MODEL,"output":output,"usage":{"input_tokens":11,"output_tokens":7}});
            write_sse_body(socket, &format!("event: response.completed\ndata: {}\n\n",
                json!({"type":"response.completed","response":response}))).await
        }
        Reply::NativeCompact => {
            let body = json!({"id":"native_compact","object":"response.compaction","created_at":1,
                "output":[{"type":"compaction","id":"native_compact_item",
                    "encrypted_content":NATIVE_OPAQUE}]}).to_string();
            write_regular(socket, 200, "OK", "application/json", &body).await
        }
        Reply::RootSse {
            id,
            content,
            prompt_tokens,
            completion_tokens,
            total_tokens,
        } => {
            let frames = [
                format!(
                    "data: {}\n\n",
                    json!({
                        "id": id,
                        "model": MODEL,
                        "choices": [{
                            "index": 0,
                            "delta": {"role": "assistant", "content": content},
                            "finish_reason": null,
                        }],
                    })
                ),
                format!(
                    "data: {}\n\n",
                    json!({
                        "id": id,
                        "model": MODEL,
                        "choices": [{
                            "index": 0,
                            "delta": {},
                            "finish_reason": "stop",
                        }],
                        "usage": {
                            "prompt_tokens": prompt_tokens,
                            "completion_tokens": completion_tokens,
                            "total_tokens": total_tokens,
                        },
                    })
                ),
                "data: [DONE]\n\n".to_string(),
            ];
            write_sse_body(socket, &frames.concat()).await
        }
        Reply::ToolCallSse {
            id,
            call_id,
            tool_name,
            arguments,
            prompt_tokens,
            completion_tokens,
            total_tokens,
        } => {
            let frames = [
                format!(
                    "data: {}\n\n",
                    json!({
                        "id": id,
                        "model": MODEL,
                        "choices": [{
                            "index": 0,
                            "delta": {
                                "role": "assistant",
                                "tool_calls": [{
                                    "index": 0,
                                    "id": call_id,
                                    "type": "function",
                                    "function": {"name": tool_name, "arguments": arguments},
                                }],
                            },
                            "finish_reason": null,
                        }],
                    })
                ),
                format!(
                    "data: {}\n\n",
                    json!({
                        "id": id,
                        "model": MODEL,
                        "choices": [{
                            "index": 0,
                            "delta": {},
                            "finish_reason": "tool_calls",
                        }],
                        "usage": {
                            "prompt_tokens": prompt_tokens,
                            "completion_tokens": completion_tokens,
                            "total_tokens": total_tokens,
                        },
                    })
                ),
                "data: [DONE]\n\n".to_string(),
            ];
            write_sse_body(socket, &frames.concat()).await
        }
        Reply::SummaryJson => {
            let body = json!({
                "id": "chatcmpl-context-wire-summary",
                "model": MODEL,
                "choices": [{
                    "message": {
                        "role": "assistant",
                        "content": SUMMARY_RESPONSE,
                        "tool_calls": [],
                    },
                    "finish_reason": "stop",
                }],
                "usage": {"prompt_tokens": 7, "completion_tokens": 3},
            })
            .to_string();
            write_regular(socket, 200, "OK", "application/json", &body).await
        }
        Reply::Overflow => {
            let body = json!({"error": {"code": "context_length_exceeded"}}).to_string();
            write_regular(socket, 400, "Bad Request", "application/json", &body).await
        }
        Reply::Status(status) => {
            let body = json!({"error": {"code": "unexpected_request"}}).to_string();
            let reason = if status == 500 {
                "Internal Server Error"
            } else {
                "Mock Status"
            };
            write_regular(socket, status, reason, "application/json", &body).await
        }
    }
}

async fn write_sse_body(socket: &mut TcpStream, body: &str) -> io::Result<()> {
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).await?;
    socket.write_all(body.as_bytes()).await?;
    socket.shutdown().await
}

async fn write_error(
    socket: &mut TcpStream,
    status: u16,
    reason: &str,
    code: &str,
) -> io::Result<()> {
    let body = json!({"error": {"code": code}}).to_string();
    write_regular(socket, status, reason, "application/json", &body).await
}

async fn write_regular(
    socket: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &str,
) -> io::Result<()> {
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).await?;
    socket.write_all(body.as_bytes()).await?;
    socket.shutdown().await
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
}

async fn read_body(socket: &mut TcpStream) -> io::Result<(String, Vec<u8>)> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        if let Some(position) = find_header_end(&buffer) {
            break position;
        }
        if buffer.len() > 64 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "context wire request headers too large",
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
    let path = headers_text.lines().next()
        .and_then(|line| line.split_whitespace().nth(1))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing request path"))?
        .to_string();
    let mut content_length = 0usize;
    for line in headers_text.split("\r\n").skip(1) {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.trim().eq_ignore_ascii_case("content-length") {
            content_length = value.trim().parse().unwrap_or(0);
        }
    }
    if content_length > MAX_REQUEST_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "context wire request body too large",
        ));
    }

    let mut body = buffer[(header_end + 4)..].to_vec();
    while body.len() < content_length {
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
        if body.len() > MAX_REQUEST_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "context wire request body too large",
            ));
        }
    }
    body.truncate(content_length);
    Ok((path, body))
}
