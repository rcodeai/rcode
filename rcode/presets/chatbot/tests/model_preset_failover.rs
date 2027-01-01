//! Real loopback balancer/runtime/OpenAI-compatible failover tests for preset tails.

#[path = "common/provider_plugin.rs"]
mod provider_plugin;

use provider_plugin::ProviderPlugin;
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{ConfigDocument, CoreResult, EngineBuilder, Scope};
use rcode_llm_providers::{
    ApiKeySource, EnvSource, OpenAiCompatProvider, ProviderSettings,
};
use rcode_protocol::{
    topics, LlmProvider, SessionId, SessionStore, TurnCompletedEvent, TurnCompletionStatus,
    TurnSubmittedEvent,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const POOL_A_MEMBERS: [&str; 2] = ["pool_a_member_1", "pool_a_member_2"];
const POOL_B_MEMBERS: [&str; 2] = ["pool_b_member_1", "pool_b_member_2"];
const FALLBACK_MEMBER: &str = "outer_fallback";
const MODEL: &str = "model";
const PRESET_ALIAS: &str = "@dual_pool";
const WAIT: Duration = Duration::from_secs(10);
const MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;

// Spec: PBOT-ACC-10
#[derive(Clone, Copy)]
enum ScenarioMode {
    FirstObservedPoolAMemberFails,
    PoolAExhausted,
    BothPoolsExhausted,
    MainChildProbe,
}

#[derive(Default)]
struct Observations {
    sequence: Vec<String>,
    first_pool_a: Option<String>,
}

struct LoopbackEnv;

impl EnvSource for LoopbackEnv {
    fn get(&self, name: &str) -> Option<String> {
        name.strip_prefix("PBOT_LOOPBACK_KEY_")
            .map(|suffix| format!("sk-{suffix}"))
    }
}

struct ServerHandle {
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl ServerHandle {
    async fn stop(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            bounded("loopback server shutdown", task)
                .await
                .expect("loopback server task joins");
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

async fn bounded<T>(label: &str, future: impl Future<Output = T>) -> T {
    tokio::time::timeout(WAIT, future)
        .await
        .unwrap_or_else(|_| panic!("{label} exceeded the bounded wait"))
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn initial_config(data_dir: &Path) -> ConfigDocument {
    let mut presets = BTreeMap::new();
    presets.insert(
        PRESET_ALIAS.trim_start_matches('@').to_string(),
        vec![
            "pool_a/model:default".to_string(),
            "pool_b/model:default".to_string(),
        ],
    );
    let agent_runtime = AgentRuntimeConfig {
        default_provider: "pool_a".to_string(),
        default_model: PRESET_ALIAS.to_string(),
        fallback_models: vec![format!("{FALLBACK_MEMBER}/{MODEL}:default")],
        model_presets: presets,
        auto_create_session: true,
        stream_responses: true,
        max_retries: 0,
        request_timeout_ms: 5_000,
        ..AgentRuntimeConfig::default()
    };
    let mut config = ConfigDocument::new();
    config.insert(
        "agent_runtime".to_string(),
        serde_json::to_value(agent_runtime).expect("serialize agent_runtime config"),
    );
    config.insert(
        "session_store".to_string(),
        json!({
            "backend": "jsonl",
            "fsync_on_append": true,
            "data_dir": data_dir.to_string_lossy(),
        }),
    );
    // Omit strategy and failover policy so default cache_aware and HTTP 429 defaults apply.
    config.insert(
        "llm_balancer".to_string(),
        json!({
            "providers": {
                "pool_a": { "members": POOL_A_MEMBERS },
                "pool_b": { "members": POOL_B_MEMBERS },
            }
        }),
    );
    config
}

fn spawn_physical(
    provider_id: &'static str,
    mode: ScenarioMode,
    observed: Arc<Mutex<Observations>>,
) -> (Arc<dyn LlmProvider>, ServerHandle) {
    let std_listener = StdTcpListener::bind("127.0.0.1:0").expect("bind loopback provider");
    let addr: SocketAddr = std_listener
        .local_addr()
        .expect("read loopback provider address");
    std_listener
        .set_nonblocking(true)
        .expect("set loopback listener nonblocking");
    let listener = TcpListener::from_std(std_listener).expect("create tokio listener");
    let env_var = format!("PBOT_LOOPBACK_KEY_{provider_id}");
    let settings = ProviderSettings {
        base_url: format!("http://{addr}/v1"),
        api_key: Some(ApiKeySource::Env(env_var)),
        default_timeout_ms: Some(5_000),
        default_max_retries: Some(0),
        ..ProviderSettings::default()
    };
    let provider: Arc<dyn LlmProvider> = Arc::new(
        OpenAiCompatProvider::new(provider_id, settings, Arc::new(LoopbackEnv))
            .expect("build OpenAiCompatProvider"),
    );

    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    let Ok((mut socket, _)) = accepted else { break };
                    serve_connection(&mut socket, provider_id, mode, &observed).await;
                }
            }
        }
    });
    (
        provider,
        ServerHandle {
            stop: Some(stop_tx),
            task: Some(task),
        },
    )
}

async fn serve_connection(
    socket: &mut TcpStream,
    provider_id: &str,
    mode: ScenarioMode,
    observed: &Mutex<Observations>,
) {
    let Ok((path, body)) = read_request(socket).await else {
        let _ = write_response(
            socket,
            400,
            "Bad Request",
            "application/json",
            "{\"error\":{\"code\":\"invalid_request\"}}",
        )
        .await;
        return;
    };
    let Ok(request_json) = serde_json::from_slice::<Value>(&body) else {
        let _ = write_response(
            socket,
            400,
            "Bad Request",
            "application/json",
            "{\"error\":{\"code\":\"invalid_json\"}}",
        )
        .await;
        return;
    };
    if path != "/v1/chat/completions" {
        let _ = write_response(
            socket,
            404,
            "Not Found",
            "application/json",
            "{\"error\":{\"code\":\"unexpected_path\"}}",
        )
        .await;
        return;
    }

    let (status, tool_call) = {
        let mut state = lock(observed);
        state.sequence.push(provider_id.to_string());
        match mode {
            ScenarioMode::FirstObservedPoolAMemberFails => {
                let status = if POOL_A_MEMBERS.contains(&provider_id) {
                    let first = state
                        .first_pool_a
                        .get_or_insert_with(|| provider_id.to_string());
                    if first.as_str() == provider_id {
                        429
                    } else {
                        200
                    }
                } else {
                    200
                };
                (status, None)
            }
            ScenarioMode::PoolAExhausted => {
                let status = if POOL_A_MEMBERS.contains(&provider_id) { 429 } else { 200 };
                (status, None)
            }
            ScenarioMode::BothPoolsExhausted => {
                let status = if POOL_A_MEMBERS.contains(&provider_id) || POOL_B_MEMBERS.contains(&provider_id) {
                    429
                } else {
                    200
                };
                (status, None)
            }
            ScenarioMode::MainChildProbe => (200, builtin_subagent_tool_call(&request_json)),
        }
    };

    if status == 429 {
        let body = json!({"error": {"message": "rate limited", "type": "rate_limit_error", "code": "rate_limit"}})
            .to_string();
        let _ = write_response(socket, 429, "Too Many Requests", "application/json", &body).await;
        return;
    }

    if let Some((tool_name, call_id, arguments)) = tool_call {
        let frames = [
            format!(
                "data: {}\n\n",
                json!({
                    "id": format!("chatcmpl-{provider_id}-{call_id}"),
                    "model": MODEL,
                    "choices": [{
                        "index": 0,
                        "delta": {
                            "role": "assistant",
                            "tool_calls": [{
                                "index": 0,
                                "id": call_id,
                                "type": "function",
                                "function": {"name": tool_name, "arguments": arguments.to_string()},
                            }],
                        },
                        "finish_reason": null,
                    }],
                })
            ),
            format!(
                "data: {}\n\n",
                json!({
                    "id": format!("chatcmpl-{provider_id}-{call_id}"),
                    "model": MODEL,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14},
                })
            ),
            "data: [DONE]\n\n".to_string(),
        ];
        write_sse(socket, frames.concat()).await;
        return;
    }

    let content = format!("pbot-success-{provider_id}");
    let frames = [
        format!(
            "data: {}\n\n",
            json!({
                "id": format!("chatcmpl-{provider_id}"),
                "model": MODEL,
                "choices": [{"index": 0, "delta": {"role": "assistant", "content": content}, "finish_reason": null}],
            })
        ),
        format!(
            "data: {}\n\n",
            json!({
                "id": format!("chatcmpl-{provider_id}"),
                "model": MODEL,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14},
            })
        ),
        "data: [DONE]\n\n".to_string(),
    ];
    write_sse(socket, frames.concat()).await;
}

fn wire_content_text(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|part| part["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn builtin_subagent_tool_call(request: &Value) -> Option<(&'static str, &'static str, Value)> {
    let last = request["messages"].as_array()?.last()?;
    match last["role"].as_str()? {
        "user" if wire_content_text(&last["content"]) == "parent-1" => Some((
            "spawn_subagent",
            "call-pbot-spawn",
            json!({
                "role": "task",
                "task": "child first request",
                "name": "Affinity Child",
                "context_mode": "isolated",
                "allowed_tools": [],
            }),
        )),
        "tool" if last["tool_call_id"].as_str() == Some("call-pbot-spawn") => {
            let text = wire_content_text(&last["content"]);
            if !text.contains("subagent status: completed") {
                return None;
            }
            let child_id = text
                .lines()
                .find_map(|line| line.strip_prefix("child agent id: "))
                .map(str::trim)
                .filter(|id| !id.is_empty())?
                .to_string();
            Some((
                "resume_subagent",
                "call-pbot-resume",
                json!({"agent_id": child_id, "task": "child second request"}),
            ))
        }
        _ => None,
    }
}

async fn write_sse(socket: &mut TcpStream, sse: String) {
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        sse.len()
    );
    if socket.write_all(head.as_bytes()).await.is_ok() {
        let _ = socket.write_all(sse.as_bytes()).await;
    }
    let _ = socket.shutdown().await;
}

async fn write_response(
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

async fn read_request(socket: &mut TcpStream) -> io::Result<(String, Vec<u8>)> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position;
        }
        if buffer.len() > 64 * 1024 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "headers too large"));
        }
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "headers incomplete"));
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let headers = String::from_utf8_lossy(&buffer[..header_end]);
    let path = headers
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("")
        .to_string();
    let mut content_length = 0usize;
    for line in headers.lines().skip(1) {
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().unwrap_or(0);
            }
        }
    }
    if content_length > MAX_REQUEST_BYTES {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "body too large"));
    }
    let mut body = buffer[header_end + 4..].to_vec();
    while body.len() < content_length {
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "body incomplete"));
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(content_length);
    Ok((path, body))
}

async fn run_fixture(mode: ScenarioMode) -> (Vec<String>, TurnCompletedEvent) {
    let data_dir = tempfile::tempdir().expect("create unique session-store tempdir");
    let observed = Arc::new(Mutex::new(Observations::default()));
    let provider_ids = [
        POOL_A_MEMBERS[0],
        POOL_A_MEMBERS[1],
        POOL_B_MEMBERS[0],
        POOL_B_MEMBERS[1],
        FALLBACK_MEMBER,
    ];
    let mut providers = Vec::new();
    let mut servers = Vec::new();
    for provider_id in provider_ids {
        let (provider, server) =
            spawn_physical(provider_id, mode, Arc::clone(&observed));
        providers.push((provider_id, provider));
        servers.push(server);
    }

    let mut builder = EngineBuilder::new();
    for (provider_id, provider) in providers {
        builder = builder
            .register(ProviderPlugin::new(provider))
            .unwrap_or_else(|error| panic!("register provider plugin {provider_id}: {error}"));
    }
    let builder = builder
        .register_arc(
            rcode_session_store::create_extension().expect("session_store factory"),
        )
        .expect("register session_store")
        .register_arc(
            rcode_llm_balancer::create_extension().expect("llm_balancer factory"),
        )
        .expect("register llm_balancer")
        .register_arc(
            rcode_agent_runtime::create_extension().expect("agent_runtime factory"),
        )
        .expect("register agent_runtime");
    let engine = Arc::new(
        builder
            .with_initial_config(initial_config(data_dir.path()))
            .with_drain_timeout(Duration::from_secs(30))
            .with_shutdown_timeout(Duration::from_secs(5))
            .build()
            .expect("build failover engine"),
    );
    engine.init().await.expect("initialize failover engine");
    let root = engine.root_scope();
    let mut completed = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, rcode_core::ScopeFilter::All)
        .expect("subscribe to turn completions");
    let run_engine = Arc::clone(&engine);
    let engine_task = tokio::spawn(async move {
        let run_result = run_engine.run().await;
        let shutdown_result = run_engine.shutdown().await;
        run_result.and(shutdown_result)
    });

    let session_id = SessionId::new(format!("pbot-acc-10-{}", mode_label(mode)));
    let turn_id = rcode_protocol::TurnId::new(format!("turn-{}", mode_label(mode)));
    root.event_bus()
        .publish(
            &topics::SESSION_TURN_SUBMITTED,
            &root,
            "pbot-acc-10-test",
            None,
            TurnSubmittedEvent {
                session_id: session_id.clone(),
                turn_id: turn_id.clone(),
                input: "run preset failover scenario".to_string(),
                images: Vec::new(),
                source_frontend: "pbot-acc-10-test".to_string(),
                source: rcode_protocol::OperationSource::Internal,
                operation_id: None,
            },
        )
        .await
        .expect("publish failover turn");
    let completion = bounded("failover turn completion", async {
        loop {
            let event = completed
                .recv()
                .await
                .expect("turn completion channel remains open");
            if event.payload.turn_id == turn_id {
                break event.payload.as_ref().clone();
            }
        }
    })
    .await;
    assert_eq!(
        completion.status,
        TurnCompletionStatus::Completed,
        "turn failed: {:?}",
        completion.error
    );

    let store = root
        .require_service::<dyn SessionStore>()
        .expect("JSONL session store service");
    let lease = bounded("lease failover JSONL session", store.lease_session(&session_id))
        .await
        .expect("lease failover session");
    let root_agent = rcode_protocol::AgentId::new(format!("{}.agent-0", session_id.0));
    let messages = bounded("load failover JSONL messages", lease.load_messages(&root_agent))
        .await
        .expect("load persisted messages");
    assert_eq!(
        messages.last().map(|message| message.content.as_str()),
        completion.final_content.as_deref(),
        "final assistant response is persisted in JSONL"
    );
    lease.release().await.expect("release session lease");

    stop_engine(&root, engine_task).await;
    for server in servers {
        server.stop().await;
    }
    let sequence = lock(&observed).sequence.clone();
    (sequence, completion)
}

fn mode_label(mode: ScenarioMode) -> &'static str {
    match mode {
        ScenarioMode::FirstObservedPoolAMemberFails => "pool-a-failover",
        ScenarioMode::PoolAExhausted => "pool-a-exhausted",
        ScenarioMode::BothPoolsExhausted => "both-pools-exhausted",
        ScenarioMode::MainChildProbe => "main-child-probe",
    }
}

async fn stop_engine(root: &Scope, task: JoinHandle<CoreResult<()>>) {
    root.request_shutdown();
    bounded("engine shutdown", task)
        .await
        .expect("engine task joins")
        .expect("engine lifecycle succeeds");
}

fn assert_both_members(observed: &[String], expected: [&str; 2]) {
    assert_eq!(observed.len(), 2, "group slice must have two entries");
    let mut actual = [observed[0].as_str(), observed[1].as_str()];
    actual.sort_unstable();
    let mut expected_sorted = expected;
    expected_sorted.sort_unstable();
    assert_eq!(
        actual, expected_sorted,
        "distinct group members fail over once each"
    );
}

// Spec: PBOT-ACC-10 (a)
#[tokio::test]
async fn pool_a_first_observed_member_429_fails_over_to_other_member() {
    let (sequence, completion) = run_fixture(ScenarioMode::FirstObservedPoolAMemberFails).await;
    assert_eq!(
        sequence.len(),
        2,
        "only two physical attempts may reach pool_a"
    );
    assert!(POOL_A_MEMBERS.contains(&sequence[0].as_str()));
    assert!(POOL_A_MEMBERS.contains(&sequence[1].as_str()));
    assert_ne!(sequence[0], sequence[1], "second member differs from first observed");
    let first_observed = &sequence[0];
    let second_member = &sequence[1];
    assert_eq!(
        sequence.iter().filter(|id| *id == first_observed).count(),
        1,
        "first observed member receives no additional requests after 429"
    );
    assert_eq!(
        completion.final_content.as_deref(),
        Some(format!("pbot-success-{second_member}").as_str()),
        "second distinct pool_a member serves the response: {:?} vs {:?}",
        sequence,
        first_observed
    );
}

// Spec: PBOT-ACC-10 (b)
#[tokio::test]
async fn pool_a_exhaustion_advances_to_next_preset_group_pool_b() {
    let (sequence, completion) = run_fixture(ScenarioMode::PoolAExhausted).await;
    assert_eq!(sequence.len(), 3, "two pool_a attempts then one pool_b success");
    assert_both_members(&sequence[..2], POOL_A_MEMBERS);
    assert!(
        POOL_B_MEMBERS.contains(&sequence[2].as_str()),
        "next preset target pool_b is tried after pool_a exhaustion: {sequence:?}"
    );
    assert!(!sequence.contains(&FALLBACK_MEMBER.to_string()));
    assert_eq!(
        completion.final_content.as_deref(),
        Some(format!("pbot-success-{}", sequence[2]).as_str())
    );
}

// Spec: PBOT-ACC-10 (c)
#[tokio::test]
async fn preset_tail_pool_b_completes_before_explicit_fallback_models() {
    let (sequence, completion) = run_fixture(ScenarioMode::BothPoolsExhausted).await;
    assert_eq!(sequence.len(), 5, "four group attempts then explicit fallback");
    assert_both_members(&sequence[..2], POOL_A_MEMBERS);
    assert_both_members(&sequence[2..4], POOL_B_MEMBERS);
    assert_eq!(
        sequence[4], FALLBACK_MEMBER,
        "explicit fallback_models target must come after preset tail pool_b: {sequence:?}"
    );
    assert_eq!(
        completion.final_content.as_deref(),
        Some(format!("pbot-success-{FALLBACK_MEMBER}").as_str())
    );
}

async fn submit_root_turn(
    root: &Scope,
    completed: &mut rcode_core::EventReceiver<TurnCompletedEvent>,
    session_id: &SessionId,
    label: &str,
) -> TurnCompletedEvent {
    let turn_id = rcode_protocol::TurnId::new(format!("turn-{label}"));
    root.event_bus()
        .publish(
            &topics::SESSION_TURN_SUBMITTED,
            root,
            "pbot-main-child-test",
            None,
            TurnSubmittedEvent {
                session_id: session_id.clone(),
                turn_id: turn_id.clone(),
                input: label.to_string(),
                images: Vec::new(),
                source_frontend: "pbot-main-child-test".to_string(),
                source: rcode_protocol::OperationSource::Internal,
                operation_id: None,
            },
        )
        .await
        .expect("publish root turn");
    bounded("root turn completion", async {
        loop {
            let event = completed
                .recv()
                .await
                .expect("turn completion channel remains open");
            if event.payload.turn_id == turn_id {
                break event.payload.as_ref().clone();
            }
        }
    })
    .await
}

// Spec: BAL-API-03, BAL-ACC-02, AGT-API-04: real cache-aware segment stickiness across
// parent and independent child conversations through production turn/tool/spawner entry points,
// without hooks that bypass or override balancing.
#[tokio::test]
async fn main_segment_sticky_child_prefers_other_account_and_repeats_stay_bound() {
    let data_dir = tempfile::tempdir().expect("create main-child tempdir");
    let observed = Arc::new(Mutex::new(Observations::default()));
    let mut builder = EngineBuilder::new();
    let mut servers = Vec::new();
    for provider_id in POOL_A_MEMBERS {
        let (provider, server) = spawn_physical(
            provider_id,
            ScenarioMode::MainChildProbe,
            Arc::clone(&observed),
        );
        builder = builder
            .register(ProviderPlugin::new(provider))
            .expect("register physical member plugin");
        servers.push(server);
    }
    let builder = builder
        .register_arc(rcode_session_store::create_extension().expect("session_store factory"))
        .expect("register session_store")
        .register_arc(rcode_tool_runtime::create_extension().expect("tool_runtime factory"))
        .expect("register tool_runtime")
        .register_arc(rcode_llm_balancer::create_extension().expect("llm_balancer factory"))
        .expect("register llm_balancer")
        .register_arc(rcode_agent_runtime::create_extension().expect("agent_runtime factory"))
        .expect("register agent_runtime");
    let agent_runtime = AgentRuntimeConfig {
        default_provider: "pool_a".to_string(),
        default_model: MODEL.to_string(),
        auto_create_session: true,
        stream_responses: true,
        max_retries: 0,
        request_timeout_ms: 5_000,
        ..AgentRuntimeConfig::default()
    };
    let mut config = ConfigDocument::new();
    config.insert(
        "agent_runtime".to_string(),
        serde_json::to_value(agent_runtime).expect("serialize agent_runtime"),
    );
    config.insert(
        "session_store".to_string(),
        json!({
            "backend": "jsonl",
            "fsync_on_append": true,
            "data_dir": data_dir.path().to_string_lossy(),
        }),
    );
    config.insert(
        "tool_runtime".to_string(),
        json!({
            "workspace_root": data_dir.path().to_string_lossy(),
            "default_timeout_ms": 5_000,
            "max_output_chars": 1_024,
            "max_parallel_calls": 1,
            "enable_builtin_fs": false,
            "enable_builtin_subagent_tool": true,
            "enable_custom_subagent": false,
        }),
    );
    config.insert("shell".to_string(), json!({ "enabled": false }));
    // Default strategy is cache_aware; two members use distinct LoopbackEnv credentials/accounts.
    config.insert(
        "llm_balancer".to_string(),
        json!({ "providers": { "pool_a": { "members": POOL_A_MEMBERS } } }),
    );
    let engine = Arc::new(
        builder
            .with_initial_config(config)
            .with_drain_timeout(Duration::from_secs(30))
            .with_shutdown_timeout(Duration::from_secs(5))
            .build()
            .expect("build main-child balancing engine"),
    );
    let root = engine.root_scope();
    engine.init().await.expect("initialize main-child engine");
    let mut completed = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, rcode_core::ScopeFilter::All)
        .expect("subscribe to root turn completions");
    let run_engine = Arc::clone(&engine);
    let engine_task = tokio::spawn(async move {
        let run_result = run_engine.run().await;
        let shutdown_result = run_engine.shutdown().await;
        run_result.and(shutdown_result)
    });

    let session_id = SessionId::new("pbot-main-child-segments");
    // Parent turn 1: initial wire call -> tool-driven child run + resume -> parent continuation.
    let parent_first = submit_root_turn(&root, &mut completed, &session_id, "parent-1").await;
    assert_eq!(parent_first.status, TurnCompletionStatus::Completed);
    // Parent turn 2: a later turn on the same parent segment stays on its remembered provider.
    let parent_repeat =
        submit_root_turn(&root, &mut completed, &session_id, "parent-2").await;
    assert_eq!(parent_repeat.status, TurnCompletionStatus::Completed);

    stop_engine(&root, engine_task).await;
    for server in servers {
        server.stop().await;
    }

    // Actual wire rounds for parent turn 1:
    // 0: parent -> spawn_subagent tool call
    // 1: child initial turn (spawn bridge awaits it directly)
    // 2: parent continuation after spawn tool result -> resume_subagent tool call
    // 3: child resumed turn (resume bridge awaits it directly)
    // 4: parent continuation after resume tool result (plain final reply)
    // Parent turn 2 adds round 5 on the same sticky parent segment.
    let sequence = lock(&observed).sequence.clone();
    assert_eq!(
        sequence.len(),
        6,
        "expected [parent, child, parent, child-resume, parent, parent-next-turn] wire rounds: {sequence:?}"
    );
    assert!(POOL_A_MEMBERS.contains(&sequence[0].as_str()));
    assert!(POOL_A_MEMBERS.contains(&sequence[1].as_str()));
    assert_ne!(
        sequence[1], sequence[0],
        "independent child segment must prefer a provider on the other account"
    );
    assert_eq!(sequence[2], sequence[0], "parent keeps route after child launch");
    assert_eq!(
        sequence[3], sequence[1],
        "resumed child turn must keep child segment route despite intervening parent wire call"
    );
    assert_eq!(
        sequence[4], sequence[0],
        "parent continuation keeps parent segment route after child resume"
    );
    assert_eq!(
        sequence[5], sequence[0],
        "later parent turn keeps parent segment route unchanged"
    );
    assert_eq!(
        parent_first.final_content.as_deref(),
        Some(format!("pbot-success-{}", sequence[4]).as_str())
    );
    assert_eq!(
        parent_repeat.final_content.as_deref(),
        Some(format!("pbot-success-{}", sequence[5]).as_str())
    );
}
