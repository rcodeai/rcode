//! Focused daemon transport, RPC, scheduling, and lifecycle tests.
//!
//! Every test owns an isolated `Scope`, ephemeral loopback ports or a unique temporary Unix
//! socket path, in-process mock services, and deterministic channel/timeout synchronization
//! (`CTR-INV-07`). The DMN-ACC-12 regression launches a re-executed child with an explicit
//! environment; no test mutates the process-global environment, working directory, or stdio.

use crate::{
    create_extension, lock_or_recover, BoundEndpoint, DaemonConfig, DaemonTransport,
    FrontendDaemonExtension, MonotonicClock, ScheduledTrigger, TestDispatchGate,
};
use rcode_core::{
    CheckpointBackend, CheckpointData, CheckpointParticipation, CheckpointStaging,
    ConfigDocument, ConfigPath, ConfigReloadOutcome, ConfigReloadStatus, ConfigReloadedEvent,
    ConfigReloader, CoreError, CoreResult, EngineBuilder, Extension, HookOutcome,
    InMemoryCheckpointBackend, QuiescePhase, Scope, ScopeFilter, HOOK_CONFIG_VALIDATE,
    TOPIC_CONFIG_RELOAD_FAILED, TOPIC_CONFIG_RELOADED, TOPIC_CONFIG_RESTART_REQUIRED,
};
use rcode_protocol::{
    topics, AgentId, AgentMetrics, CommandArgKind, CommandContext, CommandOutput, CommandRegistry,
    CommandSpec, ContextMode, DialogMessage, FinishReason, LlmEventStream, LlmProvider, LlmRequest,
    LlmResponse, LlmResponseChunkEvent, MetricsReader, ProviderRegistry, SessionClosedEvent,
    SessionController, SessionCreatedEvent, SessionId, SessionMeta, SessionMetadataUpdatedEvent,
    SharedCommand, StatusBarItemProvider, StatusBarRegistry, StatusBarUpdatedEvent,
    SubagentCompletedEvent, SubagentSpawnedEvent, TokenUsage, ToolCallCompletedEvent,
    ToolCallRequest, ToolCallResult, ToolCallStartedEvent, ToolOutputChunkEvent,
    TurnCompletedEvent, TurnCompletionStatus, TurnId, TurnMetricCount, TurnMetricsPage,
    TurnMetricsRecord, TurnMetricsTotals, TurnMetricsView, TurnStartedEvent,
    TurnRequestOutputMetrics, TurnStreamOutputMetrics,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{Notify, Semaphore};
#[cfg(unix)]
use tokio::net::UnixStream;

/// Deterministic monotonic clock used by token-bucket tests (`CTR-INV-07`).
#[derive(Default)]
struct TestClock {
    now: Mutex<Duration>,
}

impl TestClock {
    fn advance(&self, delta: Duration) {
        let mut now = lock_or_recover(&self.now);
        *now += delta;
    }
}

impl MonotonicClock for TestClock {
    fn now(&self) -> Duration {
        *lock_or_recover(&self.now)
    }
}

fn document(config: &DaemonConfig) -> ConfigDocument {
    raw_daemon_document(serde_json::to_value(config).expect("serialize daemon config"))
}

fn raw_daemon_document(section: Value) -> ConfigDocument {
    ConfigDocument::from_iter([(
        "frontend".to_string(),
        json!({"daemon": section}),
    )])
}

fn daemon_section_mut(document: &mut ConfigDocument) -> &mut Value {
    document
        .get_mut("frontend")
        .and_then(Value::as_object_mut)
        .and_then(|frontend| frontend.get_mut("daemon"))
        .expect("nested daemon config section")
}

fn root_document(value: Value) -> ConfigDocument {
    value
        .as_object()
        .cloned()
        .expect("configuration root must be an object")
}

fn transport_path() -> ConfigPath {
    ConfigPath::new(["frontend", "daemon", "transport"]).expect("transport config path")
}

/// Validates the generated `turn-<uuid>` shape without pinning the random value
/// (`DMN-API-03`).
fn generated_turn_uuid(turn_id: &TurnId) -> uuid::Uuid {
    let suffix = turn_id
        .0
        .strip_prefix("turn-")
        .unwrap_or_else(|| panic!("generated turn ID must start with `turn-`: {}", turn_id.0));
    let parsed = uuid::Uuid::parse_str(suffix)
        .unwrap_or_else(|error| panic!("generated turn ID must embed a UUID: {error}"));
    assert_eq!(
        parsed.get_version_num(),
        4,
        "generated turn ID must embed UUIDv4: {}",
        turn_id.0
    );
    assert_eq!(
        parsed.hyphenated().to_string(),
        suffix,
        "generated turn ID must use canonical UUID formatting: {}",
        turn_id.0
    );
    parsed
}

fn spawn_run(
    extension: &Arc<FrontendDaemonExtension>,
    scope: &Scope,
) -> tokio::task::JoinHandle<CoreResult<()>> {
    let run_extension = Arc::clone(extension);
    let run_scope = scope.clone();
    spawn_gracefully(extension, scope, async move {
        run_extension.run(run_scope).await
    })
}

/// Spawns one daemon run future under a minimal core-faithful graceful driver.
///
/// Bare-`Scope` fixtures have no `Engine`, so nothing would cancel the root work token after a
/// graceful request. This driver mirrors `Engine::run`: on `request_shutdown()` (shutdown intent
/// only) it invokes the daemon's three quiesce phases, then force-cancels the root work token
/// exactly as core does after checkpoint commit (`CORE-API-02`, `CORE-ACC-12`, `DMN-API-05`).
fn spawn_gracefully<F>(
    extension: &Arc<FrontendDaemonExtension>,
    scope: &Scope,
    work: F,
) -> tokio::task::JoinHandle<CoreResult<()>>
where
    F: Future<Output = CoreResult<()>> + Send + 'static,
{
    let extension = Arc::clone(extension);
    let scope = scope.clone();
    tokio::spawn(async move {
        let driver = tokio::spawn(async move {
            scope.shutdown_signal().cancelled().await;
            for phase in [
                QuiescePhase::StopIngress,
                QuiescePhase::DrainProducers,
                QuiescePhase::DrainObservers,
            ] {
                if extension.quiesce(&scope, phase).await.is_err() {
                    break;
                }
            }
            // Core cancels the root work token only after checkpoint commit.
            scope.request_forced_shutdown();
        });
        let result = work.await;
        driver.abort();
        result
    })
}

async fn finish_run(handle: tokio::task::JoinHandle<CoreResult<()>>) -> CoreResult<()> {
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("daemon run task timed out")
        .expect("daemon run task panicked")
}

/// No-op waker used by [`assert_pending_once`].
struct NoopWake;

impl std::task::Wake for NoopWake {
    fn wake(self: Arc<Self>) {}
}

/// Polls a future exactly once and requires `Pending`. This is the deterministic pending
/// evidence used by the virtual-time drain tests: it is not a yield, sleep, or timeout, and
/// the future can still be awaited normally afterwards because completion state is retained.
fn assert_pending_once<F>(future: std::pin::Pin<&mut F>)
where
    F: Future,
{
    let waker = std::task::Waker::from(Arc::new(NoopWake));
    let mut context = std::task::Context::from_waker(&waker);
    assert!(
        future.poll(&mut context).is_pending(),
        "future completed before the deterministic pending barrier"
    );
}

fn tcp_endpoint(extension: &FrontendDaemonExtension) -> SocketAddr {
    match extension.bound_endpoint() {
        Some(BoundEndpoint::Tcp(addr)) => addr,
        other => panic!("expected a TCP endpoint, got {other:?}"),
    }
}

async fn tcp_client(
    addr: SocketAddr,
) -> JsonClient<tokio::io::ReadHalf<TcpStream>, tokio::io::WriteHalf<TcpStream>> {
    let stream = TcpStream::connect(addr).await.expect("connect daemon");
    let (reader, writer) = tokio::io::split(stream);
    JsonClient::new(reader, writer)
}

/// In-memory NDJSON client used by creator-window tests (`DMN-ACC-06`).
type DuplexJsonClient = JsonClient<
    tokio::io::ReadHalf<tokio::io::DuplexStream>,
    tokio::io::WriteHalf<tokio::io::DuplexStream>,
>;

/// Starts a `StdioNdjson` daemon over an injected in-memory duplex transport.
async fn creator_client(
    scope: &Scope,
) -> (
    DuplexJsonClient,
    tokio::task::JoinHandle<CoreResult<()>>,
) {
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(scope).await.expect("init daemon");
    let (client_stream, server_stream) = tokio::io::duplex(1 << 16);
    let (server_reader, server_writer) = tokio::io::split(server_stream);
    let serve_extension = Arc::clone(&extension);
    let serve_scope = scope.clone();
    let serve_task = spawn_gracefully(&extension, scope, async move {
        serve_extension
            .serve_stdio_for_test(serve_scope, server_reader, server_writer)
            .await
    });
    let (client_reader, client_writer) = tokio::io::split(client_stream);
    (JsonClient::new(client_reader, client_writer), serve_task)
}


/// Starts one injected stdio-shaped connection with the official stdio provenance.
async fn official_stdio_client(
    extension: &Arc<FrontendDaemonExtension>,
    scope: &Scope,
) -> (
    DuplexJsonClient,
    tokio::task::JoinHandle<CoreResult<()>>,
) {
    let (client_stream, server_stream) = tokio::io::duplex(1 << 16);
    let (server_reader, server_writer) = tokio::io::split(server_stream);
    let inner = Arc::clone(&extension.inner);
    let setup_work = extension
        .inner
        .ingress()
        .try_admit()
        .expect("admit test stdio connection");
    let serve_scope = scope.clone();
    let serve_task = spawn_gracefully(extension, scope, async move {
        crate::rpc::serve_connection(
            inner,
            serve_scope,
            server_reader,
            server_writer,
            setup_work,
            crate::transport::ConnectionOrigin::Stdio,
        )
        .await
    });
    let (client_reader, client_writer) = tokio::io::split(client_stream);
    (JsonClient::new(client_reader, client_writer), serve_task)
}
// --- In-process mocks (CTR-INV-07: no sibling extension crates) ---

#[derive(Default)]
struct MockController {
    next_id: AtomicU64,
    created: Mutex<Vec<SessionMeta>>,
    closed: Mutex<Vec<(String, String)>>,
    cancelled: Mutex<Vec<(String, Option<String>)>>,
}

impl MockController {
    fn sessions(&self) -> Vec<SessionMeta> {
        lock_or_recover(&self.created).clone()
    }

    fn cancellations(&self) -> Vec<(String, Option<String>)> {
        lock_or_recover(&self.cancelled).clone()
    }

    fn closed_sessions(&self) -> Vec<(String, String)> {
        lock_or_recover(&self.closed).clone()
    }
}

#[async_trait::async_trait]
impl SessionController for MockController {
    async fn create_session(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        let id = format!(
            "session-{}",
            self.next_id.fetch_add(1, Ordering::SeqCst) + 1
        );
        let meta = SessionMeta {
            session_id: SessionId::new(id),
            title,
            created_at_ms: 1,
            tags,
            metadata,
            extra: serde_json::Map::new(),
        };
        lock_or_recover(&self.created).push(meta.clone());
        Ok(meta)
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(self.sessions())
    }

    async fn attach_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        Ok(session_meta(&session_id.0))
    }

    async fn close_session(&self, session_id: &SessionId, reason: String) -> CoreResult<()> {
        lock_or_recover(&self.closed).push((session_id.0.clone(), reason));
        Ok(())
    }

    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        let mut sessions = lock_or_recover(&self.created);
        let meta = sessions
            .iter_mut()
            .find(|meta| &meta.session_id == session_id)
            .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
        meta.metadata = metadata;
        Ok(meta.clone())
    }

    async fn cancel_turn(
        &self,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> CoreResult<bool> {
        lock_or_recover(&self.cancelled)
            .push((session_id.0.clone(), turn_id.map(|id| id.0.clone())));
        Ok(true)
    }
}

struct SessionContextCommand {
    spec: CommandSpec,
}

#[async_trait::async_trait]
impl SharedCommand for SessionContextCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn execute(
        &self,
        _scope: &Scope,
        context: &CommandContext,
        args: Option<&str>,
    ) -> CoreResult<CommandOutput> {
        Ok(CommandOutput {
            content: format!(
                "context={}; args={}",
                context
                    .session_id
                    .as_ref()
                    .map(|session_id| session_id.0.as_str())
                    .unwrap_or_default(),
                args.unwrap_or_default()
            ),
            is_error: false,
            extra: serde_json::Map::new(),
        })
    }
}

/// Receipt behavior selected by [`ReceiptController`] for one test.
#[derive(Clone, Copy)]
enum ReceiptMode {
    /// Return the exact `EventBus::publish` ID for the in-window event.
    Exact,
    /// Publish inside the call but return no receipt.
    None,
    /// Publish inside the call but return a fabricated, non-matching ID.
    Wrong,
    /// Return a fixed receipt without publishing anything.
    Fixed(u64),
}

/// In-process controller that publishes `session.created` synchronously inside
/// `create_session_with_receipt` and returns configurable receipt behavior (`DMN-ACC-06`).
struct ReceiptController {
    scope: Scope,
    next_id: AtomicU64,
    publish: bool,
    receipt: ReceiptMode,
    fail: bool,
    fixed_session_id: Option<SessionId>,
}

impl ReceiptController {
    fn publishing(scope: &Scope, receipt: ReceiptMode) -> Arc<Self> {
        Arc::new(Self {
            scope: scope.clone(),
            next_id: AtomicU64::new(0),
            publish: true,
            receipt,
            fail: false,
            fixed_session_id: None,
        })
    }

    fn failing(scope: &Scope) -> Arc<Self> {
        Arc::new(Self {
            scope: scope.clone(),
            next_id: AtomicU64::new(0),
            publish: true,
            receipt: ReceiptMode::Exact,
            fail: true,
            fixed_session_id: None,
        })
    }

    fn stale_receipt(scope: &Scope, session_id: &str, event_id: u64) -> Arc<Self> {
        Arc::new(Self {
            scope: scope.clone(),
            next_id: AtomicU64::new(0),
            publish: false,
            receipt: ReceiptMode::Fixed(event_id),
            fail: false,
            fixed_session_id: Some(SessionId::new(session_id)),
        })
    }

    /// Returns a receipt for an event that will only be published after the create call.
    fn future_receipt(scope: &Scope, event_id: u64) -> Arc<Self> {
        Arc::new(Self {
            scope: scope.clone(),
            next_id: AtomicU64::new(0),
            publish: false,
            receipt: ReceiptMode::Fixed(event_id),
            fail: false,
            fixed_session_id: None,
        })
    }

    fn build_meta(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> SessionMeta {
        let session_id = self.fixed_session_id.clone().unwrap_or_else(|| {
            SessionId::new(format!(
                "session-{}",
                self.next_id.fetch_add(1, Ordering::SeqCst) + 1
            ))
        });
        SessionMeta {
            session_id,
            title,
            created_at_ms: 1,
            tags,
            metadata,
            extra: serde_json::Map::new(),
        }
    }

    async fn publish_created(&self, meta: &SessionMeta) -> CoreResult<u64> {
        self.scope
            .event_bus()
            .publish(
                &topics::SESSION_CREATED,
                &self.scope,
                "test_creator",
                None,
                SessionCreatedEvent {
                    meta: meta.clone(),
                    scope_id: self.scope.id(),
                },
            )
            .await
    }
}

#[async_trait::async_trait]
impl SessionController for ReceiptController {
    async fn create_session(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        Ok(self.build_meta(title, tags, metadata))
    }

    async fn create_session_with_receipt(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<(SessionMeta, Option<u64>)> {
        let meta = self.build_meta(title, tags, metadata);
        let published = if self.publish {
            Some(self.publish_created(&meta).await?)
        } else {
            None
        };
        if self.fail {
            return Err(CoreError::External {
                extension: "test_creator".to_string(),
                message: "create failed after publication".to_string(),
            });
        }
        let receipt = match (published, self.receipt) {
            (Some(id), ReceiptMode::Exact) => Some(id),
            (Some(_), ReceiptMode::None) => None,
            (Some(id), ReceiptMode::Wrong) => Some(id.wrapping_add(1)),
            (Some(_), ReceiptMode::Fixed(value)) => Some(value),
            (None, ReceiptMode::Fixed(value)) => Some(value),
            (None, ReceiptMode::Exact | ReceiptMode::None | ReceiptMode::Wrong) => None,
        };
        Ok((meta, receipt))
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(Vec::new())
    }

    async fn attach_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        Ok(session_meta(&session_id.0))
    }

    async fn close_session(&self, _session_id: &SessionId, _reason: String) -> CoreResult<()> {
        Ok(())
    }

    async fn cancel_turn(
        &self,
        _session_id: &SessionId,
        _turn_id: Option<&TurnId>,
    ) -> CoreResult<bool> {
        Ok(true)
    }
}

struct MockMetrics {
    snapshot: AgentMetrics,
}

impl MetricsReader for MockMetrics {
    fn global_snapshot(&self) -> AgentMetrics {
        self.snapshot.clone()
    }

    fn session_snapshot(&self, _session_id: &SessionId) -> Option<AgentMetrics> {
        None
    }
}

struct FixedStatusProvider {
    key: &'static str,
    value: Option<&'static str>,
    requested_sessions: Arc<Mutex<Vec<Option<String>>>>,
}

impl StatusBarItemProvider for FixedStatusProvider {
    fn key(&self) -> &'static str {
        self.key
    }

    fn value(&self, _scope: &Scope, session_id: Option<&SessionId>) -> Option<String> {
        lock_or_recover(&self.requested_sessions)
            .push(session_id.map(|session_id| session_id.0.clone()));
        self.value.map(|value| value.to_string())
    }
}


#[derive(Default)]
struct MockReloader {
    calls: AtomicU64,
}

#[async_trait::async_trait]
impl ConfigReloader for MockReloader {
    async fn reload_now(&self) -> CoreResult<ConfigReloadOutcome> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ConfigReloadOutcome {
            status: ConfigReloadStatus::Applied,
            version: 11,
            pending_paths: Vec::new(),
        })
    }
}

/// Minimal in-process stand-in for the agent runtime: streams a few deltas, tool/subagent
/// events, and a terminal completion per submitted turn.
fn spawn_fake_runtime(
    scope: &Scope,
    chunks_per_turn: usize,
    include_call_events: bool,
) -> tokio::task::JoinHandle<()> {
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("subscribe turn submissions");
    let root = scope.clone();
    tokio::spawn(async move {
        while let Some(envelope) = submitted.recv().await {
            let submitted = envelope.payload;
            let event_scope = root.fork();
            let session_id = submitted.session_id.clone();
            let turn_id = submitted.turn_id.clone();
            let agent_id = AgentId::new(format!("agent-{}", session_id.0));
            for index in 0..chunks_per_turn {
                let chunk = LlmResponseChunkEvent {
                    session_id: session_id.clone(),
                    agent_id: agent_id.clone(),
                    llm_call_id: if include_call_events && index == 0 {
                        Some(1)
                    } else {
                        None
                    },
                    turn_id: turn_id.clone(),
                    delta: format!("delta-{index}-{}", session_id.0),
                };
                if event_scope
                    .event_bus()
                    .publish(
                        &topics::LLM_RESPONSE_CHUNK,
                        &event_scope,
                        "test_runtime",
                        None,
                        chunk,
                    )
                    .await
                    .is_err()
                {
                    return;
                }
            }
            if include_call_events {
                let child_scope = event_scope.fork();
                let child_agent_id = AgentId::new(format!("subagent-{}", session_id.0));
                let child_turn_id = TurnId::new(format!("child-{}", turn_id.0));
                let child_chunk = LlmResponseChunkEvent {
                    session_id: session_id.clone(),
                    agent_id: child_agent_id.clone(),
                    llm_call_id: Some(1),
                    turn_id: child_turn_id.clone(),
                    delta: format!("child-delta-{}", session_id.0),
                };
                if child_scope
                    .event_bus()
                    .publish(
                        &topics::LLM_RESPONSE_CHUNK,
                        &child_scope,
                        "test_runtime",
                        None,
                        child_chunk,
                    )
                    .await
                    .is_err()
                {
                    return;
                }
                let completions: [(Option<u64>, &str); 3] = [
                    (Some(1), "accepted-streamed-message"),
                    (Some(2), "accepted-nonstream-message"),
                    (None, "synthetic-only-message"),
                ];
                for (llm_call_id, content) in completions {
                    let completed = rcode_protocol::LlmResponseCompletedEvent {
                        session_id: session_id.clone(),
                        agent_id: agent_id.clone(),
                        turn_id: turn_id.clone(),
                        llm_call_id,
                        message: DialogMessage::assistant(content, Vec::new(), 0),
                        finish_reason: FinishReason::Stop,
                        usage: TokenUsage::default(),
                    };
                    if event_scope
                        .event_bus()
                        .publish(
                            &topics::LLM_RESPONSE_COMPLETED,
                            &event_scope,
                            "test_runtime",
                            None,
                            completed,
                        )
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                let child_completed = rcode_protocol::LlmResponseCompletedEvent {
                    session_id: session_id.clone(),
                    agent_id: child_agent_id,
                    turn_id: child_turn_id,
                    llm_call_id: Some(1),
                    message: DialogMessage::assistant(
                        "accepted-child-message",
                        Vec::new(),
                        0,
                    ),
                    finish_reason: FinishReason::Stop,
                    usage: TokenUsage::default(),
                };
                if child_scope
                    .event_bus()
                    .publish(
                        &topics::LLM_RESPONSE_COMPLETED,
                        &child_scope,
                        "test_runtime",
                        None,
                        child_completed,
                    )
                    .await
                    .is_err()
                {
                    return;
                }
            }
            let call_id = format!("call-{}", turn_id.0);
            let started = ToolCallStartedEvent {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                call: ToolCallRequest {
                    id: call_id.clone(),
                    name: "echo".to_string(),
                    arguments: serde_json::Map::new(),
                },
            };
            if event_scope
                .event_bus()
                .publish(
                    &topics::TOOL_CALL_STARTED,
                    &event_scope,
                    "test_runtime",
                    None,
                    started,
                )
                .await
                .is_err()
            {
                return;
            }
            let output = ToolOutputChunkEvent {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                call_id: call_id.clone(),
                stream: "stdout".to_string(),
                chunk: format!("tool-out-{}", session_id.0),
            };
            if event_scope
                .event_bus()
                .publish(
                    &topics::TOOL_CALL_OUTPUT_CHUNK,
                    &event_scope,
                    "test_runtime",
                    None,
                    output,
                )
                .await
                .is_err()
            {
                return;
            }
            let completed_call = ToolCallCompletedEvent {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                result: ToolCallResult {
                    call_id,
                    name: "echo".to_string(),
                    output: format!("tool-{}", session_id.0),
                    is_error: false,
                    truncated: false,
                },
                duration_ms: 1,
            };
            if event_scope
                .event_bus()
                .publish(
                    &topics::TOOL_CALL_COMPLETED,
                    &event_scope,
                    "test_runtime",
                    None,
                    completed_call,
                )
                .await
                .is_err()
            {
                return;
            }
            let spawned = SubagentSpawnedEvent {
                session_id: session_id.clone(),
                parent_agent_id: agent_id.clone(),
                child_agent_id: AgentId::new(format!("subagent-{}", session_id.0)),
                depth: 1,
                context_mode: ContextMode::Isolated,
                task_summary: "probe".to_string(),
            };
            if event_scope
                .event_bus()
                .publish(
                    &topics::AGENT_SUBAGENT_SPAWNED,
                    &event_scope,
                    "test_runtime",
                    None,
                    spawned,
                )
                .await
                .is_err()
            {
                return;
            }
            let subagent_completed = SubagentCompletedEvent {
                session_id: session_id.clone(),
                parent_agent_id: agent_id.clone(),
                child_agent_id: AgentId::new(format!("subagent-{}", session_id.0)),
                status: TurnCompletionStatus::Completed,
                output: "done".to_string(),
                total_usage: TokenUsage::default(),
                turn_metrics: None,
            };
            if event_scope
                .event_bus()
                .publish(
                    &topics::AGENT_SUBAGENT_COMPLETED,
                    &event_scope,
                    "test_runtime",
                    None,
                    subagent_completed,
                )
                .await
                .is_err()
            {
                return;
            }
            let completed = TurnCompletedEvent {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                status: TurnCompletionStatus::Completed,
                final_content: Some(format!("final-{}", session_id.0)),
                error: None,
                total_usage: TokenUsage {
                    input_tokens: 3,
                    output_tokens: 4,
                    ..TokenUsage::default()
                },
                turn_metrics: None,
            };
            if event_scope
                .event_bus()
                .publish(
                    &topics::SESSION_TURN_COMPLETED,
                    &event_scope,
                    "test_runtime",
                    None,
                    completed,
                )
                .await
                .is_err()
            {
                return;
            }
        }
    })
}

// --- Test JSON-RPC client over any duplex transport ---

struct JsonClient<R, W> {
    reader: BufReader<R>,
    writer: W,
    next_id: u64,
}

impl<R, W> JsonClient<R, W>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    fn new(reader: R, writer: W) -> Self {
        Self {
            reader: BufReader::new(reader),
            writer,
            next_id: 1,
        }
    }

    async fn send_request(&mut self, method: &str, params: Value) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        let frame = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        self.write_frame(&frame).await;
        id
    }

    async fn write_frame(&mut self, frame: &Value) {
        let mut bytes = serde_json::to_vec(frame).expect("serialize request");
        bytes.push(b'\n');
        self.writer.write_all(&bytes).await.expect("write request");
        self.writer.flush().await.expect("flush request");
    }

    async fn write_raw_line(&mut self, line: &[u8]) {
        self.writer.write_all(line).await.expect("write raw line");
        self.writer.write_all(b"\n").await.expect("write raw newline");
        self.writer.flush().await.expect("flush raw line");
    }

    async fn read_frame(&mut self) -> std::io::Result<Option<Value>> {
        loop {
            let mut line = String::new();
            let read = self.reader.read_line(&mut line).await?;
            if read == 0 {
                return Ok(None);
            }
            if line.trim().is_empty() {
                continue;
            }
            return Ok(Some(
                serde_json::from_str(&line).expect("daemon emitted valid JSON"),
            ));
        }
    }

    async fn read_until_response(&mut self, id: u64) -> (Value, Vec<Value>) {
        let mut notifications = Vec::new();
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(5), self.read_frame())
                .await
                .expect("daemon response timed out")
                .expect("daemon frame read failed")
                .expect("daemon closed before responding");
            if frame.get("id") == Some(&Value::from(id)) {
                return (frame, notifications);
            }
            notifications.push(frame);
        }
    }

    /// Reads until every request `id` has a response, retaining interleaved notifications.
    ///
    /// The DMN-ACC-12 drain window releases two parked handlers together, so either response
    /// may arrive first; reading one at a time would misclassify the other as a notification.
    async fn read_until_responses(&mut self, ids: &[u64]) -> (Vec<Value>, Vec<Value>) {
        let mut responses = Vec::with_capacity(ids.len());
        let mut notifications = Vec::new();
        while responses.len() < ids.len() {
            let frame = tokio::time::timeout(Duration::from_secs(10), self.read_frame())
                .await
                .expect("daemon response timed out")
                .expect("daemon frame read failed")
                .expect("daemon closed before responding");
            match frame.get("id").and_then(Value::as_u64) {
                Some(id) if ids.contains(&id) => responses.push(frame),
                _ => notifications.push(frame),
            }
        }
        (responses, notifications)
    }

    async fn read_next_frame(&mut self) -> Value {
        tokio::time::timeout(Duration::from_secs(5), self.read_frame())
            .await
            .expect("daemon frame timed out")
            .expect("daemon frame read failed")
            .expect("daemon closed before emitting a frame")
    }

    async fn read_until_status_key(&mut self, key: &str) -> (Value, Vec<Value>) {
        let mut preceding = Vec::new();
        loop {
            let frame = self.read_next_frame().await;
            if frame["method"].as_str() == Some("status.updated")
                && frame["params"]["key"].as_str() == Some(key)
            {
                return (frame, preceding);
            }
            preceding.push(frame);
        }
    }


    async fn assert_no_frame_for(&mut self, duration: Duration) {
        match tokio::time::timeout(duration, self.read_frame()).await {
            Err(_) => {}
            Ok(Ok(Some(frame))) => panic!("unexpected daemon frame: {frame}"),
            Ok(Ok(None)) => panic!("daemon closed before the assertion window elapsed"),
            Ok(Err(error)) => panic!("daemon frame read failed: {error}"),
        }
    }

    /// Asserts the daemon closed this connection without emitting a frame. The timeout is a
    /// failure guard for the positive teardown signal (EOF or reset); it is never the evidence
    /// of refusal. Used after an engine-level teardown barrier so no arbitrary wait proves
    /// absence.
    async fn assert_closed_without_frame(&mut self) {
        match tokio::time::timeout(Duration::from_secs(5), self.read_frame()).await {
            Ok(Ok(Some(frame))) => panic!("unexpected daemon frame before teardown: {frame}"),
            Ok(Ok(None)) | Ok(Err(_)) => {}
            Err(_) => panic!("daemon left the connection open instead of closing it"),
        }
    }

    async fn health(&mut self) -> Value {
        let id = self.send_request("health", json!({})).await;
        self.read_until_response(id).await.0
    }

    async fn create_session(&mut self, title: &str) -> String {
        let id = self
            .send_request(
                "session.create",
                json!({ "title": title, "metadata": { "client": title } }),
            )
            .await;
        let (response, _) = self.read_until_response(id).await;
        response["result"]["session_id"]
            .as_str()
            .expect("session id in create response")
            .to_string()
    }

    async fn submit_turn(&mut self, session_id: &str, input: &str) -> (Value, Vec<Value>) {
        let id = self
            .send_request(
                "turn.submit",
                json!({ "session_id": session_id, "input": input }),
            )
            .await;
        self.read_until_response(id).await
    }
}

fn notification_session(frame: &Value) -> Option<&str> {
    let params = frame.get("params")?;
    let payload = params.get("payload").unwrap_or(params);
    payload.get("session_id")?.as_str()
}

fn assert_isolated_stream(
    notifications: &[Value],
    expected_session: &str,
    forbidden_session: &str,
) {
    let mut chunks = Vec::new();
    let mut methods = std::collections::HashSet::new();
    for notification in notifications {
        assert_eq!(
            notification_session(notification),
            Some(expected_session),
            "notification leaked another session: {notification}"
        );
        let method = notification["method"].as_str().expect("notification method");
        methods.insert(method.to_string());
        if method == "turn.chunk" {
            let params = notification["params"]
                .as_object()
                .expect("chunk params object");
            assert!(
                ["session_id", "agent_id", "turn_id", "delta"]
                    .iter()
                    .all(|field| params.contains_key(*field)),
                "turn.chunk includes the legacy payload fields"
            );
            let call_id = params.get("llm_call_id");
            assert_eq!(
                params.len(),
                if call_id.is_some() { 5 } else { 4 },
                "turn.chunk includes only the optional call identity in addition to legacy fields"
            );
            if let Some(call_id) = call_id {
                assert!(
                    call_id.as_u64().is_some(),
                    "turn.chunk call identity is a JSON unsigned integer"
                );
            }
            chunks.push(
                params
                    .get("delta")
                    .and_then(Value::as_str)
                    .expect("chunk delta")
                    .to_string(),
            );
        }
    }
    assert!(chunks.contains(&format!("delta-0-{expected_session}")));
    assert!(chunks.contains(&format!("delta-1-{expected_session}")));
    assert!(methods.contains("tool.event"), "tool.event stream missing");
    assert!(
        methods.contains("subagent.event"),
        "subagent.event stream missing"
    );
    let output_chunk = format!("tool-out-{expected_session}");
    assert!(
        notifications.iter().any(|notification| {
            notification["method"].as_str() == Some("tool.event")
                && notification["params"]["topic"].as_str() == Some("tool.call.output_chunk")
                && notification["params"]["payload"]["chunk"].as_str()
                    == Some(output_chunk.as_str())
        }),
        "tool output stream missing"
    );
    assert!(!notifications
        .iter()
        .any(|notification| notification_session(notification) == Some(forbidden_session)));
}
fn assert_call_identity_notifications(notifications: &[Value], expected_session: &str) {
    let chunks: Vec<_> = notifications
        .iter()
        .filter(|notification| notification["method"].as_str() == Some("turn.chunk"))
        .collect();
    assert_eq!(
        chunks.len(),
        3,
        "the fixture emits root and child identified chunks plus a legacy chunk"
    );
    let root_agent = format!("agent-{expected_session}");
    let child_agent = format!("subagent-{expected_session}");

    let identified_chunk = notifications
        .iter()
        .find(|notification| {
            notification["method"].as_str() == Some("turn.chunk")
                && notification["params"]["llm_call_id"].as_u64() == Some(1)
                && notification["params"]["agent_id"].as_str() == Some(root_agent.as_str())
        })
        .expect("root identified chunk is forwarded");
    let identified_chunk_params = identified_chunk["params"]
        .as_object()
        .expect("identified chunk params object");
    assert_eq!(identified_chunk_params.len(), 5);
    assert!(
        [
            "session_id",
            "agent_id",
            "turn_id",
            "llm_call_id",
            "delta",
        ]
        .iter()
        .all(|field| identified_chunk_params.contains_key(*field))
    );
    assert_eq!(identified_chunk_params["llm_call_id"].as_u64(), Some(1));
    assert_eq!(
        notification_session(identified_chunk),
        Some(expected_session)
    );

    let legacy_delta = format!("delta-1-{expected_session}");
    let legacy_chunk = notifications
        .iter()
        .find(|notification| {
            notification["method"].as_str() == Some("turn.chunk")
                && notification["params"]["delta"].as_str() == Some(legacy_delta.as_str())
        })
        .expect("legacy chunk is forwarded");
    let legacy_params = legacy_chunk["params"]
        .as_object()
        .expect("legacy chunk params object");
    assert_eq!(legacy_params.len(), 4);
    assert!(!legacy_params.contains_key("llm_call_id"));

    let call_completions: Vec<_> = notifications
        .iter()
        .filter(|notification| {
            notification["method"].as_str() == Some("turn.call.completed")
        })
        .collect();
    assert_eq!(
        call_completions.len(),
        3,
        "the ID-less synthetic completion is not forwarded"
    );
    let mut call_ids: Vec<_> = call_completions
        .iter()
        .map(|notification| {
            let params = notification["params"]
                .as_object()
                .expect("call completion params object");
            assert_eq!(params.len(), 4, "call completion is metadata-only");
            assert!(
                ["session_id", "agent_id", "turn_id", "llm_call_id"]
                    .iter()
                    .all(|field| params.contains_key(*field))
            );
            params["llm_call_id"]
                .as_u64()
                .expect("call identity is a JSON unsigned integer")
        })
        .collect();
    call_ids.sort_unstable();
    assert_eq!(call_ids, vec![1, 1, 2]);

    let streamed_completion = notifications
        .iter()
        .find(|notification| {
            notification["method"].as_str() == Some("turn.call.completed")
                && notification["params"]["llm_call_id"].as_u64() == Some(1)
                && notification["params"]["agent_id"].as_str() == Some(root_agent.as_str())
        })
        .expect("root streamed call completion is forwarded");
    let streamed_params = streamed_completion["params"]
        .as_object()
        .expect("streamed completion params object");
    assert_eq!(
        notification_session(streamed_completion),
        Some(expected_session)
    );
    for field in ["session_id", "agent_id", "turn_id"] {
        assert_eq!(
            identified_chunk_params.get(field),
            streamed_params.get(field),
            "chunk and accepted completion retain the same {field}"
        );
    }
    let child_chunk = notifications
        .iter()
        .find(|notification| {
            notification["method"].as_str() == Some("turn.chunk")
                && notification["params"]["llm_call_id"].as_u64() == Some(1)
                && notification["params"]["agent_id"].as_str() == Some(child_agent.as_str())
        })
        .expect("child identified chunk is forwarded");
    let child_chunk_params = child_chunk["params"]
        .as_object()
        .expect("child chunk params object");
    let child_completion = notifications
        .iter()
        .find(|notification| {
            notification["method"].as_str() == Some("turn.call.completed")
                && notification["params"]["llm_call_id"].as_u64() == Some(1)
                && notification["params"]["agent_id"].as_str() == Some(child_agent.as_str())
        })
        .expect("child call completion is forwarded independently of the root ID");
    let child_completion_params = child_completion["params"]
        .as_object()
        .expect("child completion params object");
    assert_eq!(notification_session(child_completion), Some(expected_session));
    for field in ["session_id", "agent_id", "turn_id"] {
        assert_eq!(
            child_chunk_params.get(field),
            child_completion_params.get(field),
            "child chunk and completion retain the same {field}"
        );
    }
    assert_ne!(
        child_completion_params["agent_id"],
        streamed_params["agent_id"]
    );
    assert_ne!(
        child_completion_params["turn_id"],
        streamed_params["turn_id"]
    );

    let nonstream_completion = notifications
        .iter()
        .find(|notification| {
            notification["method"].as_str() == Some("turn.call.completed")
                && notification["params"]["llm_call_id"].as_u64() == Some(2)
                && notification["params"]["agent_id"].as_str() == Some(root_agent.as_str())
        })
        .expect("non-streaming accepted completion is forwarded");
    assert!(!chunks.iter().any(|notification| {
        notification["params"]["llm_call_id"].as_u64() == Some(2)
    }));

    let last_chunk = notifications
        .iter()
        .enumerate()
        .filter(|(_, notification)| notification["method"].as_str() == Some("turn.chunk"))
        .map(|(index, _)| index)
        .max()
        .expect("chunks are present");
    let first_call_completion = notifications
        .iter()
        .position(|notification| {
            notification["method"].as_str() == Some("turn.call.completed")
        })
        .expect("call completion is present");
    assert!(
        last_chunk < first_call_completion,
        "ready chunks precede call completion notifications"
    );
    assert_eq!(
        notification_session(nonstream_completion),
        Some(expected_session)
    );
}

fn session_meta(session_id: &str) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(session_id),
        title: Some(session_id.to_string()),
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: serde_json::Map::new(),
    }
}

fn find_session_notification<'a>(
    notifications: &'a [Value],
    method: &str,
    session_id: &str,
) -> Option<&'a Value> {
    notifications.iter().find(|notification| {
        notification["method"].as_str() == Some(method)
            && notification["params"]["session_id"].as_str() == Some(session_id)
    })
}

fn assert_session_notification(
    notification: &Value,
    method: &str,
    session_id: &str,
) {
    assert_eq!(notification["jsonrpc"].as_str(), Some("2.0"));
    assert_eq!(notification["method"].as_str(), Some(method));
    assert!(
        notification.get("id").is_none(),
        "session lifecycle frame must be a notification: {notification}"
    );
    let params = notification["params"]
        .as_object()
        .expect("session lifecycle params must be an object");
    assert_eq!(
        params.len(),
        1,
        "session lifecycle params must contain only session_id: {notification}"
    );
    assert_eq!(params["session_id"].as_str(), Some(session_id));
}

fn find_status_notification<'a>(
    notifications: &'a [Value],
    session_id: Option<&str>,
    key: Option<&str>,
) -> Option<&'a Value> {
    notifications.iter().find(|notification| {
        notification["method"].as_str() == Some("status.updated")
            && notification["params"]["session_id"].as_str() == session_id
            && notification["params"]["key"].as_str() == key
    })
}

fn assert_status_notification(
    notification: &Value,
    session_id: Option<&str>,
    key: Option<&str>,
) {
    assert_eq!(notification["jsonrpc"].as_str(), Some("2.0"));
    assert_eq!(notification["method"].as_str(), Some("status.updated"));
    assert!(
        notification.get("id").is_none(),
        "status update must be a notification: {notification}"
    );
    let expected_params = match (session_id, key) {
        (Some(session_id), Some(key)) => json!({ "session_id": session_id, "key": key }),
        (Some(session_id), None) => json!({ "session_id": session_id }),
        (None, Some(key)) => json!({ "key": key }),
        (None, None) => json!({}),
    };
    assert_eq!(
        notification["params"], expected_params,
        "status update must contain only its optional scope and key: {notification}"
    );
}


// --- DMN-ACC-01 / DMN-EXC-04: two concurrent clients, ephemeral TCP endpoint ---

#[tokio::test]
async fn tcp_ephemeral_endpoint_isolates_client_session_streams() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::default());
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");

    let extension = Arc::new(FrontendDaemonExtension::new());
    assert_eq!(extension.bound_endpoint(), None);
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    assert_eq!(addr.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_ne!(addr.port(), 0, "ephemeral port must be resolved in init");

    let runtime = spawn_fake_runtime(&scope, 2, true);
    let run_task = spawn_run(&extension, &scope);

    let mut alpha = tcp_client(addr).await;
    let mut beta = tcp_client(addr).await;
    let alpha_session = alpha.create_session("alpha").await;
    let beta_session = beta.create_session("beta").await;
    assert_ne!(alpha_session, beta_session);
    assert_eq!(controller.sessions().len(), 2);

    let ((alpha_response, alpha_notifications), (beta_response, beta_notifications)) = tokio::join!(
        alpha.submit_turn(&alpha_session, "alpha input"),
        beta.submit_turn(&beta_session, "beta input"),
    );

    assert_isolated_stream(&alpha_notifications, &alpha_session, &beta_session);
    assert_isolated_stream(&beta_notifications, &beta_session, &alpha_session);
    assert_call_identity_notifications(&alpha_notifications, &alpha_session);
    assert_call_identity_notifications(&beta_notifications, &beta_session);
    assert_eq!(
        alpha_response["result"]["session_id"].as_str(),
        Some(alpha_session.as_str())
    );
    assert_eq!(alpha_response["result"]["status"].as_str(), Some("completed"));
    assert_eq!(
        alpha_response["result"]["final_content"].as_str(),
        Some(format!("final-{alpha_session}").as_str())
    );
    assert_eq!(
        beta_response["result"]["session_id"].as_str(),
        Some(beta_session.as_str())
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "TCP listener must be closed after shutdown"
    );
    runtime.abort();
}

// --- DMN-ACC-01 / DMN-API-03: stdio transport over injected streams ---

#[tokio::test]
async fn stdio_ndjson_rpc_methods_generate_and_preserve_turn_ids() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        max_connections: 2,
        max_frame_bytes: 8 * 1024,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::default());
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let reloader = Arc::new(MockReloader::default());
    scope
        .register_service::<dyn ConfigReloader>(reloader.clone())
        .expect("register config reloader");
    scope
        .register_service::<dyn MetricsReader>(Arc::new(MockMetrics {
            snapshot: AgentMetrics {
                total_turns: 5,
                ..AgentMetrics::default()
            },
        }))
        .expect("register metrics reader");

    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    assert_eq!(extension.bound_endpoint(), Some(BoundEndpoint::Stdio));

    let runtime = spawn_fake_runtime(&scope, 1, false);
    let (client_stream, server_stream) = tokio::io::duplex(1 << 20);
    let (server_reader, server_writer) = tokio::io::split(server_stream);
    let serve_extension = Arc::clone(&extension);
    let serve_scope = scope.clone();
    let serve_task = spawn_gracefully(&extension, &scope, async move {
        serve_extension
            .serve_stdio_for_test(serve_scope, server_reader, server_writer)
            .await
    });
    let (client_reader, client_writer) = tokio::io::split(client_stream);
    let mut client = JsonClient::new(client_reader, client_writer);

    let health = client.health().await;
    assert_eq!(health["result"]["status"].as_str(), Some("ok"));
    assert_eq!(health["result"]["config_version"], 1);
    assert_eq!(health["result"]["metrics"]["total_turns"], 5);

    let session_id = client.create_session("stdio").await;
    let list_id = client.send_request("session.list", json!({})).await;
    let (list, _) = client.read_until_response(list_id).await;
    let listed = list["result"].as_array().expect("session list array");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["session_id"].as_str(), Some(session_id.as_str()));

    let (response, notifications) = client.submit_turn(&session_id, "stdio input").await;
    assert_eq!(response["result"]["status"].as_str(), Some("completed"));
    assert_eq!(
        response["result"]["session_id"].as_str(),
        Some(session_id.as_str()),
        "turn.submit must use the supplied session_id verbatim"
    );
    let rpc_turn = response["result"]["turn_id"]
        .as_str()
        .expect("turn completion must carry the generated turn_id");
    generated_turn_uuid(&TurnId::new(rpc_turn));
    assert!(notifications
        .iter()
        .all(|notification| notification_session(notification) == Some(session_id.as_str())));

    let cancel_id = client
        .send_request(
            "turn.cancel",
            json!({ "session_id": session_id.as_str(), "turn_id": "turn-x" }),
        )
        .await;
    let (cancel, _) = client.read_until_response(cancel_id).await;
    assert_eq!(cancel["result"], json!(true));

    let close_id = client
        .send_request(
            "session.close",
            json!({ "session_id": session_id.as_str(), "reason": "bye" }),
        )
        .await;
    let (close, _) = client.read_until_response(close_id).await;
    assert_eq!(close["result"], json!({ "closed": true }));

    let reload_id = client.send_request("config.reload", json!({})).await;
    let (reload, _) = client.read_until_response(reload_id).await;
    assert_eq!(reload["result"]["status"].as_str(), Some("Applied"));
    assert_eq!(reload["result"]["version"], json!(11));
    assert_eq!(reload["result"]["pending_paths"], json!([]));

    let unknown_id = client.send_request("does.not_exist", json!({})).await;
    let (unknown, _) = client.read_until_response(unknown_id).await;
    assert_eq!(unknown["error"]["code"], json!(-32601));

    let invalid_id = client
        .send_request("turn.submit", json!({ "session_id": session_id.as_str() }))
        .await;
    let (invalid, _) = client.read_until_response(invalid_id).await;
    assert_eq!(invalid["error"]["code"], json!(-32602));

    assert_eq!(reloader.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        controller.cancellations(),
        vec![(session_id.clone(), Some("turn-x".to_string()))]
    );
    assert_eq!(
        controller.closed_sessions(),
        vec![(session_id.clone(), "bye".to_string())]
    );

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("stdio connection shutdown");
    runtime.abort();
}

#[tokio::test]
async fn status_get_returns_key_order_and_filters_empty_rendered_values() {
    let scope = Scope::new_root(document(&creator_config()));
    let registry = Arc::new(StatusBarRegistry::new());
    let requested_sessions = Arc::new(Mutex::new(Vec::new()));
    for (key, value) in [
        ("zeta", Some("last")),
        ("middle", Some("")),
        ("alpha", Some("first")),
        ("omitted", None),
    ] {
        registry
            .register(Arc::new(FixedStatusProvider {
                key,
                value,
                requested_sessions: Arc::clone(&requested_sessions),
            }))
            .expect("register status provider");
    }
    scope
        .register_service::<StatusBarRegistry>(registry)
        .expect("register status registry");
    let (mut client, run_task) = creator_client(&scope).await;

    let id = client
        .send_request("status.get", json!({ "session_id": "session-status" }))
        .await;
    let (response, notifications) = client.read_until_response(id).await;

    assert_eq!(
        response["result"]["items"],
        json!({ "alpha": "first", "middle": "", "zeta": "last" })
    );
    assert_eq!(response["result"]["rendered"], json!(["first", "last"]));
    assert_eq!(
        *lock_or_recover(&requested_sessions),
        vec![Some("session-status".to_string()); 4]
    );
    assert!(notifications.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("status daemon shutdown");
}

#[tokio::test]
async fn status_get_returns_empty_without_a_registry() {
    let scope = Scope::new_root(document(&creator_config()));
    let (mut client, run_task) = creator_client(&scope).await;

    let id = client.send_request("status.get", json!({})).await;
    let (response, notifications) = client.read_until_response(id).await;

    assert_eq!(response["result"], json!({ "items": {}, "rendered": [] }));
    assert!(notifications.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("status daemon shutdown");
}

// Spec: DMN-ACC-14.
#[tokio::test]
async fn command_rpc_lists_completes_and_executes_shared_commands() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    scope
        .register_service::<dyn SessionController>(Arc::new(MockController::default()))
        .expect("register session controller");
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register(Arc::new(SessionContextCommand {
            spec: CommandSpec {
                name: "/focus".to_string(),
                aliases: vec!["/f".to_string()],
                usage: "/focus <session_id>".to_string(),
                summary: "select a session".to_string(),
                takes_argument: true,
                arg_kind: CommandArgKind::SessionId,
            },
        }))
        .expect("register focus command");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register command registry");
    let (mut client, serve_task) = creator_client(&scope).await;
    let session_id = client.create_session("commands").await;

    let list_id = client.send_request("command.list", json!({})).await;
    let (list, _) = client.read_until_response(list_id).await;
    let specs = list["result"].as_array().expect("command spec array");
    assert!(specs.iter().any(|spec| {
        spec["name"].as_str() == Some("/focus") && spec["aliases"] == json!(["/f"])
    }));
    assert!(specs
        .iter()
        .any(|spec| spec["name"].as_str() == Some("/help")));

    let alias_id = client
        .send_request("command.complete", json!({ "input": "/f" }))
        .await;
    let (alias_completion, _) = client.read_until_response(alias_id).await;
    assert_eq!(
        alias_completion["result"]["candidates"][0]["insert_text"],
        json!("/focus")
    );
    assert_eq!(alias_completion["result"]["replace_range"], json!([0, 2]));

    let session_completion_id = client
        .send_request(
            "command.complete",
            json!({ "input": "/focus ", "session_id": session_id.as_str() }),
        )
        .await;
    let (session_completion, _) = client.read_until_response(session_completion_id).await;
    let candidates = session_completion["result"]["candidates"]
        .as_array()
        .expect("session completion candidates");
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0]["insert_text"], json!(session_id));
    assert_eq!(
        candidates[0]["label"],
        json!(format!("{session_id} (commands) [*]"))
    );
    assert_eq!(
        session_completion["result"]["replace_range"],
        json!([7, 7])
    );

    let execute_id = client
        .send_request(
            "command.execute",
            json!({
                "input": format!("/focus {session_id}"),
                "session_id": session_id.as_str(),
            }),
        )
        .await;
    let (execute, _) = client.read_until_response(execute_id).await;
    assert_eq!(
        execute["result"]["content"],
        json!(format!("context={session_id}; args={session_id}"))
    );
    assert_eq!(execute["result"]["is_error"], json!(false));

    let help_id = client
        .send_request("command.execute", json!({ "input": "/help" }))
        .await;
    let (help, _) = client.read_until_response(help_id).await;
    assert!(help["result"]["content"]
        .as_str()
        .expect("help content")
        .contains("/focus <session_id>"));

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("stdio connection shutdown");
}

// Spec: DMN-ACC-14.
#[tokio::test]
async fn command_rpc_handles_missing_registry() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    scope
        .register_service::<dyn SessionController>(Arc::new(MockController::default()))
        .expect("register session controller");
    let (mut client, serve_task) = creator_client(&scope).await;

    let list_id = client.send_request("command.list", json!({})).await;
    let (list, _) = client.read_until_response(list_id).await;
    assert_eq!(list["result"], json!([]));

    let complete_id = client
        .send_request("command.complete", json!({ "input": "/" }))
        .await;
    let (complete, _) = client.read_until_response(complete_id).await;
    assert_eq!(complete["result"]["candidates"], json!([]));

    let execute_id = client
        .send_request("command.execute", json!({ "input": "/help" }))
        .await;
    let (execute, _) = client.read_until_response(execute_id).await;
    assert_eq!(execute["error"]["code"], json!(-32603));
    assert_eq!(
        execute["error"]["message"],
        json!("command registry not registered")
    );

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("stdio connection shutdown");
}

// Spec: DMN-ACC-13.
#[tokio::test]
async fn session_update_model_sets_clears_and_preserves_metadata() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::default());
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let (mut client, serve_task) = creator_client(&scope).await;
    let session_id = client.create_session("models").await;

    let set_id = client
        .send_request(
            "session.update_model",
            json!({
                "session_id": session_id.as_str(),
                "model": "provider/model:high",
                "fallbacks": ["backup/first:low", "backup/second"]
            }),
        )
        .await;
    let (set, _) = client.read_until_response(set_id).await;
    assert_eq!(set["result"]["session_id"], json!(session_id));
    assert_eq!(set["result"]["metadata"]["model"], json!("provider/model:high"));
    assert_eq!(
        set["result"]["metadata"]["model_fallbacks"],
        json!("backup/first:low,backup/second")
    );
    assert_eq!(set["result"]["metadata"]["client"], json!("models"));

    let model_only_id = client
        .send_request(
            "session.update_model",
            json!({ "session_id": session_id.as_str(), "model": "provider/next:medium" }),
        )
        .await;
    let (model_only, _) = client.read_until_response(model_only_id).await;
    assert_eq!(model_only["result"]["metadata"]["model"], json!("provider/next:medium"));
    assert_eq!(
        model_only["result"]["metadata"]["model_fallbacks"],
        json!("backup/first:low,backup/second")
    );

    let fallbacks_only_id = client
        .send_request(
            "session.update_model",
            json!({
                "session_id": session_id.as_str(),
                "fallbacks": ["backup/third"]
            }),
        )
        .await;
    let (fallbacks_only, _) = client.read_until_response(fallbacks_only_id).await;
    assert_eq!(fallbacks_only["result"]["metadata"]["model"], json!("provider/next:medium"));
    assert_eq!(
        fallbacks_only["result"]["metadata"]["model_fallbacks"],
        json!("backup/third")
    );

    let clear_id = client
        .send_request(
            "session.update_model",
            json!({
                "session_id": session_id.as_str(),
                "model": null,
                "fallbacks": null
            }),
        )
        .await;
    let (cleared, _) = client.read_until_response(clear_id).await;
    let cleared_metadata = &cleared["result"]["metadata"];
    assert!(cleared_metadata.get("model").is_none());
    assert!(cleared_metadata.get("model_fallbacks").is_none());
    assert_eq!(cleared_metadata["client"], json!("models"));

    let set_fallbacks_id = client
        .send_request(
            "session.update_model",
            json!({
                "session_id": session_id.as_str(),
                "fallbacks": ["backup/fourth"]
            }),
        )
        .await;
    let (set_fallbacks, _) = client.read_until_response(set_fallbacks_id).await;
    assert_eq!(
        set_fallbacks["result"]["metadata"]["model_fallbacks"],
        json!("backup/fourth")
    );
    let clear_empty_fallbacks_id = client
        .send_request(
            "session.update_model",
            json!({ "session_id": session_id.as_str(), "fallbacks": [] }),
        )
        .await;
    let (empty_fallbacks_cleared, _) = client.read_until_response(clear_empty_fallbacks_id).await;
    assert!(empty_fallbacks_cleared["result"]["metadata"]
        .get("model_fallbacks")
        .is_none());
    assert_eq!(
        empty_fallbacks_cleared["result"]["metadata"]["client"],
        json!("models")
    );

    let saved = controller.sessions().remove(0);
    assert!(!saved.metadata.contains_key("model"));
    assert!(!saved.metadata.contains_key("model_fallbacks"));
    assert_eq!(saved.metadata.get("client").map(String::as_str), Some("models"));

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("stdio connection shutdown");
}

// Spec: DMN-ACC-13.
#[tokio::test]
async fn session_update_model_rejects_invalid_specs() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::default());
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let (mut client, serve_task) = creator_client(&scope).await;
    let session_id = client.create_session("invalid-models").await;

    let invalid_model_id = client
        .send_request(
            "session.update_model",
            json!({ "session_id": session_id.as_str(), "model": "invalid-model" }),
        )
        .await;
    let (invalid_model, _) = client.read_until_response(invalid_model_id).await;
    assert_eq!(invalid_model["error"]["code"], json!(-32602));

    let invalid_fallback_id = client
        .send_request(
            "session.update_model",
            json!({
                "session_id": session_id.as_str(),
                "fallbacks": ["backup/valid", "invalid-fallback"]
            }),
        )
        .await;
    let (invalid_fallback, _) = client.read_until_response(invalid_fallback_id).await;
    assert_eq!(invalid_fallback["error"]["code"], json!(-32602));

    let saved = controller.sessions().remove(0);
    assert!(!saved.metadata.contains_key("model"));
    assert!(!saved.metadata.contains_key("model_fallbacks"));

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("stdio connection shutdown");
}

// --- DMN-API-03: generated turn IDs ---

#[test]
fn generated_turn_ids_are_uuid_v4_and_unique() {
    let first = crate::next_turn_id();
    let second = crate::next_turn_id();
    let first_uuid = generated_turn_uuid(&first);
    let second_uuid = generated_turn_uuid(&second);
    assert_ne!(first, second);
    assert_ne!(first_uuid, second_uuid);
}

// --- DMN-ACC-02 / DMN-EXC-03: bounded frames isolate failures ---

#[tokio::test]
async fn oversized_and_malformed_frames_are_rejected_without_affecting_others() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 1024,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);

    let mut noisy = tcp_client(addr).await;
    let mut quiet = tcp_client(addr).await;

    let mut oversized = vec![b'a'; 2048];
    oversized[0] = b'{';
    let last = oversized.len() - 1;
    oversized[last] = b'}';
    noisy.write_raw_line(&oversized).await;
    let oversized_error = noisy
        .read_frame()
        .await
        .expect("read oversized error")
        .expect("oversized error frame");
    assert_eq!(oversized_error["id"], Value::Null);
    assert_eq!(oversized_error["error"]["code"], json!(-32600));
    assert!(oversized_error["error"]["message"]
        .as_str()
        .expect("error message")
        .contains("max_frame_bytes"));

    noisy.write_raw_line(b"this is not json").await;
    let parse_error = noisy
        .read_frame()
        .await
        .expect("read parse error")
        .expect("parse error frame");
    assert_eq!(parse_error["error"]["code"], json!(-32700));

    let noisy_health = noisy.health().await;
    assert_eq!(noisy_health["result"]["status"].as_str(), Some("ok"));
    let quiet_health = quiet.health().await;
    assert_eq!(quiet_health["result"]["status"].as_str(), Some("ok"));

    let mut fresh = tcp_client(addr).await;
    assert_eq!(
        fresh.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// --- DMN-ACC-03 / DMN-API-02: scheduled triggers + atomic reload ---

#[tokio::test]
async fn scheduled_turn_ids_follow_hot_reload_and_reject_invalid_updates() {
    let mut config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 4,
        max_frame_bytes: 16 * 1024,
        schedules: vec![ScheduledTrigger {
            id: "job".to_string(),
            session_id: "scheduler-session".to_string(),
            interval_secs: 1,
            prompt: "first prompt".to_string(),
            enabled: true,
        }],
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("subscribe turn submissions");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    let run_task = spawn_run(&extension, &scope);

    let first = tokio::time::timeout(Duration::from_secs(5), submitted.recv())
        .await
        .expect("scheduled submission timed out")
        .expect("turn submission channel closed");
    assert_eq!(first.payload.session_id.0.as_str(), "scheduler-session");
    assert_eq!(first.payload.input, "first prompt");
    assert_eq!(first.payload.source_frontend, "frontend_daemon");
    assert_eq!(first.correlation_id.as_deref(), Some("job"));
    let first_turn = generated_turn_uuid(&first.payload.turn_id);

    config.schedules[0].prompt = "second prompt".to_string();
    let outcome = scope
        .config_store()
        .propose_reload(&scope, document(&config))
        .await
        .expect("valid daemon reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());

    let second = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let event = submitted
                .recv()
                .await
                .expect("turn submission channel closed");
            if event.payload.input == "second prompt" {
                break event;
            }
        }
    })
    .await
    .expect("reloaded scheduled submission timed out");
    assert_eq!(second.payload.session_id.0.as_str(), "scheduler-session");
    assert_eq!(second.payload.source_frontend, "frontend_daemon");
    assert_ne!(
        first_turn,
        generated_turn_uuid(&second.payload.turn_id),
        "every scheduled submission must mint a fresh turn ID"
    );

    let mut invalid = config.clone();
    invalid.schedules[0].interval_secs = 0;
    let rejection = scope
        .config_store()
        .propose_reload(&scope, document(&invalid))
        .await
        .expect_err("invalid interval must be rejected");
    assert!(matches!(rejection, CoreError::ConfigReloadRejected { .. }));
    assert_eq!(scope.config().version(), 2);

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// --- DMN-ACC-04: Unix socket lifecycle and cleanup ---

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_transport_cleans_up_after_root_shutdown() {
    let directory = tempfile::tempdir().expect("unique tempdir");
    let path = directory.path().join("rcode-daemon.sock");
    let config = DaemonConfig {
        transport: DaemonTransport::UnixSocket { path: path.clone() },
        max_connections: 4,
        max_frame_bytes: 8 * 1024,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    assert_eq!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Unix(path.clone()))
    );
    assert!(path.exists(), "unix socket file must exist after init");
    let run_task = spawn_run(&extension, &scope);

    let stream = tokio::time::timeout(Duration::from_secs(5), UnixStream::connect(&path))
        .await
        .expect("unix connect timed out")
        .expect("connect unix daemon");
    let (reader, writer) = tokio::io::split(stream);
    let mut client = JsonClient::new(reader, writer);
    assert_eq!(
        client.health().await["result"]["status"].as_str(),
        Some("ok")
    );
    // Keep an idle second client connected while root shutdown drains the listener.
    let idle = tokio::time::timeout(Duration::from_secs(5), UnixStream::connect(&path))
        .await
        .expect("idle unix connect timed out")
        .expect("connect idle unix daemon");

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
    assert!(!path.exists(), "unix socket file must be unlinked");
    extension
        .shutdown(&scope)
        .await
        .expect("idempotent shutdown");
    assert!(
        UnixStream::connect(&path).await.is_err(),
        "unix listener must be closed after shutdown"
    );
    drop(idle);
}

// --- DMN-ACC-05: per-connection token bucket + hot reload ---

#[tokio::test]
async fn rate_limit_is_per_connection_and_hot_reloaded() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1,
        max_request_burst: 1,
        schedules: Vec::new(),
    };
    let scope = Scope::new_root(document(&config));
    scope
        .register_service::<dyn SessionController>(Arc::new(MockController::default()))
        .expect("register session controller");
    let clock = Arc::new(TestClock::default());
    let extension = Arc::new(FrontendDaemonExtension::new());
    let clock_for_daemon = Arc::clone(&clock);
    let clock_for_daemon: Arc<dyn MonotonicClock> = clock_for_daemon;
    extension.set_clock_for_test(clock_for_daemon);
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);

    let mut limited = tcp_client(addr).await;
    let mut other = tcp_client(addr).await;

    assert_eq!(
        limited.health().await["result"]["status"].as_str(),
        Some("ok")
    );
    let denied = limited.health().await;
    assert_eq!(denied["error"]["code"], json!(-32029));
    assert_eq!(
        other.health().await["result"]["status"].as_str(),
        Some("ok"),
        "a second connection has an independent budget"
    );

    // At zero tokens an over-budget notification is dropped without a response and without
    // executing its handler. A following `session.list` proves no session was created.
    limited
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "session.create",
            "params": { "title": "dropped" },
        }))
        .await;
    // The reader processes frames in order; this over-budget request fences the notification
    // before the clock/reload below can refill the bucket.
    let fence = limited.health().await;
    assert_eq!(fence["error"]["code"], json!(-32029));

    let reloaded = DaemonConfig {
        max_requests_per_second: 2,
        max_request_burst: 2,
        ..config.clone()
    };
    let outcome = scope
        .config_store()
        .propose_reload(&scope, document(&reloaded))
        .await
        .expect("valid rate reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert_eq!(
        extension.active_config_for_test().max_request_burst,
        2,
        "the synchronous commit observer must refresh the derived config cache"
    );
    assert_eq!(
        extension.active_config_for_test().max_requests_per_second,
        2
    );

    // The t=0 boundary leaves the empty bucket unchanged; the hot-reloaded 2/s rate then
    // refills one token over 500ms.
    clock.advance(Duration::from_millis(500));
    assert_eq!(
        limited.health().await["result"]["status"].as_str(),
        Some("ok"),
        "hot-reloaded refill rate must apply to the existing connection"
    );

    clock.advance(Duration::from_millis(500));
    let list_id = limited.send_request("session.list", json!({})).await;
    let (list, notifications) = limited.read_until_response(list_id).await;
    assert!(
        notifications.is_empty(),
        "over-budget notification must produce no frame: {notifications:?}"
    );
    assert_eq!(
        list["result"],
        json!([]),
        "over-budget session.create notification must not create a session"
    );

    let mut invalid = reloaded.clone();
    invalid.max_request_burst = 0;
    let rejection = scope
        .config_store()
        .propose_reload(&scope, document(&invalid))
        .await
        .expect_err("zero burst must be rejected");
    assert!(matches!(rejection, CoreError::ConfigReloadRejected { .. }));
    assert_eq!(scope.config().version(), 2);
    assert_eq!(extension.active_config_for_test().max_request_burst, 2);

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// --- DMN-ACC-08: piecewise token-bucket accounting across commit boundaries ---

type TcpJsonClient = JsonClient<tokio::io::ReadHalf<TcpStream>, tokio::io::WriteHalf<TcpStream>>;

/// Starts a standalone loopback daemon with an injected clock and a frozen config store.
async fn start_rate_test_daemon(
    config: &DaemonConfig,
    clock: Arc<TestClock>,
) -> (
    Arc<FrontendDaemonExtension>,
    Scope,
    tokio::task::JoinHandle<CoreResult<()>>,
    SocketAddr,
) {
    let scope = Scope::new_root(document(config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    let test_clock: Arc<dyn MonotonicClock> = clock;
    extension.set_clock_for_test(test_clock);
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    (extension, scope, run_task, addr)
}

async fn assert_admitted(client: &mut TcpJsonClient, count: usize) {
    for index in 0..count {
        let response = client.health().await;
        assert_eq!(
            response["result"]["status"].as_str(),
            Some("ok"),
            "request {} of {} must be admitted: {response}",
            index + 1,
            count
        );
    }
}

async fn assert_rate_limited(client: &mut TcpJsonClient) {
    let response = client.health().await;
    assert_eq!(
        response["error"]["code"],
        json!(-32029),
        "the next request must be rate limited: {response}"
    );
    assert!(
        response.get("result").is_none(),
        "a rate-limited request must not receive a result: {response}"
    );
}

#[tokio::test]
async fn fresh_connection_starts_with_a_full_effective_burst() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 10,
        max_request_burst: 10,
        schedules: Vec::new(),
    };
    let clock = Arc::new(TestClock::default());
    let (_extension, scope, run_task, addr) =
        start_rate_test_daemon(&config, Arc::clone(&clock)).await;
    let mut client = tcp_client(addr).await;
    assert_admitted(&mut client, 10).await;
    assert_rate_limited(&mut client).await;

    // The connection remains open after an over-budget request.
    clock.advance(Duration::from_millis(100));
    assert_admitted(&mut client, 1).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn commit_boundary_accrues_the_previous_rate_before_the_effective_rate() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 10,
        max_request_burst: 10,
        schedules: Vec::new(),
    };
    let clock = Arc::new(TestClock::default());
    let (extension, scope, run_task, addr) =
        start_rate_test_daemon(&config, Arc::clone(&clock)).await;
    let mut client = tcp_client(addr).await;

    assert_admitted(&mut client, 5).await;
    clock.advance(Duration::from_millis(100));
    let reloaded = DaemonConfig {
        max_requests_per_second: 20,
        ..config.clone()
    };
    let outcome = scope
        .config_store()
        .propose_reload(&scope, document(&reloaded))
        .await
        .expect("valid rate reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert_eq!(
        extension.active_config_for_test().max_requests_per_second,
        20,
        "the synchronous commit observer must refresh the derived cache"
    );

    // Boundary at t=100ms: 5 + 1 (old 10/s for 100ms) = 6; then 100ms at 20/s adds 2.
    clock.advance(Duration::from_millis(100));
    assert_admitted(&mut client, 8).await;
    assert_rate_limited(&mut client).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn burst_shrink_clamps_without_replenishing_accumulated_tokens() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 10,
        max_request_burst: 10,
        schedules: Vec::new(),
    };
    let clock = Arc::new(TestClock::default());
    let (extension, scope, run_task, addr) =
        start_rate_test_daemon(&config, Arc::clone(&clock)).await;
    let mut client = tcp_client(addr).await;

    assert_admitted(&mut client, 1).await;
    let reloaded = DaemonConfig {
        max_request_burst: 4,
        ..config.clone()
    };
    let outcome = scope
        .config_store()
        .propose_reload(&scope, document(&reloaded))
        .await
        .expect("valid burst reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert_eq!(extension.active_config_for_test().max_request_burst, 4);

    // No elapsed time: 9 remaining tokens clamp to 4 and are never reset to full.
    assert_admitted(&mut client, 4).await;
    assert_rate_limited(&mut client).await;

    // Growing the burst never adds tokens; later elapsed time fills only toward the capacity.
    let grown = DaemonConfig {
        max_request_burst: 20,
        ..config.clone()
    };
    let outcome = scope
        .config_store()
        .propose_reload(&scope, document(&grown))
        .await
        .expect("valid burst growth");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 3);
    assert_eq!(extension.active_config_for_test().max_request_burst, 20);
    assert_rate_limited(&mut client).await;
    clock.advance(Duration::from_millis(100));
    assert_admitted(&mut client, 1).await;
    assert_rate_limited(&mut client).await;

    // A connection established after the commit starts full at the then-effective burst.
    let mut fresh = tcp_client(addr).await;
    assert_admitted(&mut fresh, 20).await;
    assert_rate_limited(&mut fresh).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn idle_connection_receives_every_commit_boundary_without_coalescing() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 10,
        max_request_burst: 20,
        schedules: Vec::new(),
    };
    let clock = Arc::new(TestClock::default());
    let (extension, scope, run_task, addr) =
        start_rate_test_daemon(&config, Arc::clone(&clock)).await;
    let mut client = tcp_client(addr).await;

    assert_admitted(&mut client, 15).await;
    let mut reloaded = config.clone();

    clock.advance(Duration::from_millis(100));
    reloaded.max_requests_per_second = 20;
    let outcome = scope
        .config_store()
        .propose_reload(&scope, document(&reloaded))
        .await
        .expect("first rate reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert_eq!(extension.active_config_for_test().max_requests_per_second, 20);

    clock.advance(Duration::from_millis(100));
    reloaded.max_requests_per_second = 30;
    let outcome = scope
        .config_store()
        .propose_reload(&scope, document(&reloaded))
        .await
        .expect("second rate reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 3);
    assert_eq!(extension.active_config_for_test().max_requests_per_second, 30);

    // t=300ms: 5 + 1 (old 10/s) + 2 (20/s) + 3 (30/s) = 11 tokens.
    clock.advance(Duration::from_millis(100));
    assert_admitted(&mut client, 11).await;
    assert_rate_limited(&mut client).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn pending_transport_change_does_not_replenish_or_invoke_the_observer() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 10,
        max_request_burst: 10,
        schedules: Vec::new(),
    };
    let clock = Arc::new(TestClock::default());
    let (extension, scope, run_task, addr) =
        start_rate_test_daemon(&config, Arc::clone(&clock)).await;
    let mut client = tcp_client(addr).await;

    assert_admitted(&mut client, 5).await;
    clock.advance(Duration::from_millis(100));
    let pending = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 1 },
        ..config.clone()
    };
    let outcome = scope
        .config_store()
        .propose_reload(&scope, document(&pending))
        .await
        .expect("a schema-valid transport change is pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, vec![transport_path()]);
    assert_eq!(
        extension.active_config_for_test().transport,
        config.transport,
        "a pending-only change must not refresh the derived cache or reset buckets"
    );

    // No observer boundary was recorded; accrual remains 5 + 2 (old 10/s for 200ms) = 7.
    clock.advance(Duration::from_millis(100));
    assert_admitted(&mut client, 7).await;
    assert_rate_limited(&mut client).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

/// Blocks `config.validate` until the test releases it, signalling entry through `entered`.
fn gate_validation(
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
) -> impl for<'a> Fn(
    &'a Scope,
    &'a mut rcode_core::ConfigValidationPayload,
) -> rcode_core::BoxFuture<'a, CoreResult<HookOutcome>>
       + Send
       + Sync
       + 'static {
    move |_scope, _payload| {
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        Box::pin(async move {
            entered.add_permits(1);
            let _permit = release.acquire().await;
            Ok(HookOutcome::Continue)
        })
    }
}

#[tokio::test]
async fn admit_gate_charges_pre_commit_requests_against_the_old_bucket() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 10,
        max_request_burst: 10,
        schedules: Vec::new(),
    };
    let clock = Arc::new(TestClock::default());
    let (extension, scope, run_task, addr) =
        start_rate_test_daemon(&config, Arc::clone(&clock)).await;
    let mut client = tcp_client(addr).await;

    assert_admitted(&mut client, 5).await;
    clock.advance(Duration::from_millis(200));

    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    scope
        .hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            100,
            gate_validation(Arc::clone(&entered), Arc::clone(&release)),
        )
        .expect("register gated validation hook");

    let reloaded = DaemonConfig {
        max_requests_per_second: 20,
        ..config.clone()
    };
    let reload_scope = scope.clone();
    let reload_task = tokio::spawn(async move {
        reload_scope
            .config_store()
            .propose_reload(&reload_scope, document(&reloaded))
            .await
    });
    let entered_permit = tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .expect("reload validation must start")
        .expect("validation semaphore closed");
    drop(entered_permit);
    assert_eq!(
        extension.active_config_for_test().max_requests_per_second,
        10,
        "the commit observer must not run while validation is held"
    );

    // The write gate is still free while validation is held: all seven pre-commit requests
    // are charged at the old 10/s rate.
    assert_admitted(&mut client, 7).await;
    assert_rate_limited(&mut client).await;

    release.add_permits(1);
    let outcome = tokio::time::timeout(Duration::from_secs(5), reload_task)
        .await
        .expect("reload timed out")
        .expect("reload task panicked")
        .expect("valid reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert_eq!(extension.active_config_for_test().max_requests_per_second, 20);

    // The observer recorded the boundary at t=200ms with an empty bucket; 100ms at 20/s
    // admits exactly two requests, and no debit was charged twice.
    clock.advance(Duration::from_millis(100));
    assert_admitted(&mut client, 2).await;
    assert_rate_limited(&mut client).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// --- DMN-ACC-09 / DMN-API-04: live `max_connections` shrink grandfathers connections ---

/// Waits until the daemon owns exactly `expected` accepted connections (`CTR-INV-07`).
///
/// The live counter is incremented in `try_acquire_connection` and decremented when a
/// connection permit drops, so this observes permit release without sleeping or probing.
async fn await_active_connections(extension: &FrontendDaemonExtension, expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while extension.inner.active_connections.load(Ordering::Acquire) != expected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "daemon never reached {expected} live connections"
        );
        tokio::task::yield_now().await;
    }
}

/// Asserts the daemon refused one connection at the live limit: no frame, closed promptly.
async fn assert_connection_refused(mut client: TcpJsonClient) {
    match tokio::time::timeout(Duration::from_secs(5), client.read_frame()).await {
        Ok(Ok(None)) | Ok(Err(_)) => {}
        Ok(Ok(Some(frame))) => {
            panic!("connection beyond max_connections was admitted and answered: {frame}")
        }
        Err(_) => panic!("refused connection was not closed promptly"),
    }
}

#[tokio::test]
async fn max_connections_shrink_grandfathers_existing_connections_and_recovers() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 3,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let scope = Scope::new_root(document(&config));
    scope
        .register_service::<dyn SessionController>(Arc::new(MockController::default()))
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    let addr = tcp_endpoint(extension.as_ref());
    let runtime = spawn_fake_runtime(&scope, 2, false);
    let run_task = spawn_run(&extension, &scope);

    // Three connections fill the initial limit, each answering one request.
    let mut first = tcp_client(addr).await;
    let mut second = tcp_client(addr).await;
    let mut third = tcp_client(addr).await;
    for client in [&mut first, &mut second, &mut third] {
        assert_eq!(
            client.health().await["result"]["status"].as_str(),
            Some("ok"),
            "each connection up to max_connections must be admitted"
        );
    }
    await_active_connections(&extension, 3).await;

    let shrunk = DaemonConfig {
        max_connections: 2,
        ..config.clone()
    };
    let outcome = scope
        .config_store()
        .propose_reload(&scope, document(&shrunk))
        .await
        .expect("a lower max_connections is a valid hot reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(
        extension.active_config_for_test().max_connections,
        2,
        "the synchronous commit observer must refresh the admission limit"
    );

    // Grandfathering: the shrink closes no established connection and all stay usable.
    await_active_connections(&extension, 3).await;
    for client in [&mut first, &mut second, &mut third] {
        assert_eq!(
            client.health().await["result"]["status"].as_str(),
            Some("ok"),
            "an established connection must remain usable after the limit shrinks"
        );
    }

    // A fourth connection beyond the shrunk limit is refused without a frame and without
    // touching the three grandfathered connections.
    assert_connection_refused(tcp_client(addr).await).await;
    await_active_connections(&extension, 3).await;
    for client in [&mut first, &mut second, &mut third] {
        assert_eq!(
            client.health().await["result"]["status"].as_str(),
            Some("ok"),
            "a refused new connection must not disturb the grandfathered ones"
        );
    }

    // Streaming also remains available to every grandfathered connection.
    for (index, client) in [&mut first, &mut second, &mut third]
        .into_iter()
        .enumerate()
    {
        let session = client.create_session(&format!("grandfathered-{index}")).await;
        let (response, notifications) = client.submit_turn(&session, "after shrink").await;
        assert_eq!(response["result"]["status"].as_str(), Some("completed"));
        assert_eq!(
            response["result"]["session_id"].as_str(),
            Some(session.as_str())
        );
        assert_isolated_stream(&notifications, &session, "session-unrelated");
    }

    // Closing two established connections frees slots below the new limit.
    drop(second);
    drop(third);
    await_active_connections(&extension, 1).await;

    let mut recovered = tcp_client(addr).await;
    assert_eq!(
        recovered.health().await["result"]["status"].as_str(),
        Some("ok"),
        "a new connection must be admitted once the active count drops below the limit"
    );
    await_active_connections(&extension, 2).await;
    assert_eq!(
        first.health().await["result"]["status"].as_str(),
        Some("ok"),
        "the last original connection must remain usable after recovery"
    );

    // The shrunk limit still caps subsequent accepts.
    assert_connection_refused(tcp_client(addr).await).await;
    await_active_connections(&extension, 2).await;
    assert_eq!(
        recovered.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
    runtime.abort();
}

// --- DMN-ACC-06: scoped session lifecycle notifications ---

#[tokio::test]
async fn session_lifecycle_notifications_are_scoped_and_not_replayed() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::default());
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let runtime = spawn_fake_runtime(&scope, 1, false);
    let run_task = spawn_run(&extension, &scope);

    let mut alpha = tcp_client(addr).await;
    let mut beta = tcp_client(addr).await;

    // Published before alpha subscribes; it must not be replayed to alpha.
    scope
        .event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            &scope,
            "test",
            None,
            SessionClosedEvent {
                session_id: SessionId::new("session-1"),
                reason: "before-subscription".to_string(),
            },
        )
        .await
        .expect("publish earlier closed");

    let alpha_session = alpha.create_session("alpha").await;
    assert_eq!(alpha_session, "session-1");
    let beta_session = "beta-session".to_string();
    let (beta_initial, _) = beta.submit_turn(&beta_session, "beta initial").await;
    assert_eq!(beta_initial["result"]["status"].as_str(), Some("completed"));

    scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &scope,
            "test",
            None,
            SessionCreatedEvent {
                meta: session_meta(&alpha_session),
                scope_id: scope.id(),
            },
        )
        .await
        .expect("publish alpha created");

    let (alpha_turn, alpha_notes) = alpha.submit_turn(&alpha_session, "alpha after created").await;
    assert_eq!(alpha_turn["result"]["status"].as_str(), Some("completed"));
    let created_index = alpha_notes
        .iter()
        .position(|notification| {
            notification["method"].as_str() == Some("session.created")
                && notification["params"]["session_id"].as_str()
                    == Some(alpha_session.as_str())
        })
        .expect("alpha must receive its session.created");
    assert_session_notification(&alpha_notes[created_index], "session.created", &alpha_session);
    let created_status = alpha_notes
        .get(created_index + 1)
        .expect("session.created must be followed by a status refresh");
    assert_status_notification(created_status, Some(&alpha_session), None);
    assert!(
        !alpha_notes
            .iter()
            .any(|notification| notification["method"].as_str() == Some("session.closed")),
        "earlier session.closed must not be replayed: {alpha_notes:?}"
    );

    // Beta is subscribed to a different session and must not see alpha's lifecycle event.
    let (beta_after_alpha, beta_notes) = beta.submit_turn(&beta_session, "beta after alpha").await;
    assert_eq!(beta_after_alpha["result"]["status"].as_str(), Some("completed"));
    assert!(
        !beta_notes.iter().any(|notification| {
            notification["method"].as_str() == Some("session.created")
                && notification["params"]["session_id"].as_str() == Some(alpha_session.as_str())
        }),
        "cross-session session.created leaked: {beta_notes:?}"
    );
    assert!(
        find_status_notification(&beta_notes, Some(&alpha_session), None).is_none(),
        "cross-session status.updated leaked: {beta_notes:?}"
    );

    // A successful turn.submit also establishes a subscription.
    scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &scope,
            "test",
            None,
            SessionCreatedEvent {
                meta: session_meta(&beta_session),
                scope_id: scope.id(),
            },
        )
        .await
        .expect("publish beta created");
    let (beta_turn, beta_notes) = beta.submit_turn(&beta_session, "beta after created").await;
    assert_eq!(beta_turn["result"]["status"].as_str(), Some("completed"));
    let beta_created = find_session_notification(&beta_notes, "session.created", &beta_session)
        .expect("turn.submit must subscribe beta to session.created");
    assert_session_notification(beta_created, "session.created", &beta_session);
    let beta_status = find_status_notification(&beta_notes, Some(&beta_session), None)
        .expect("beta must receive a status refresh for session.created");
    assert_status_notification(beta_status, Some(&beta_session), None);

    scope
        .event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            &scope,
            "test",
            None,
            SessionClosedEvent {
                session_id: SessionId::new(alpha_session.clone()),
                reason: "shutdown".to_string(),
            },
        )
        .await
        .expect("publish alpha closed");
    let (alpha_closed_turn, alpha_notes) =
        alpha.submit_turn(&alpha_session, "alpha after closed").await;
    assert_eq!(
        alpha_closed_turn["result"]["status"].as_str(),
        Some("completed")
    );
    let closed_index = alpha_notes
        .iter()
        .position(|notification| {
            notification["method"].as_str() == Some("session.closed")
                && notification["params"]["session_id"].as_str()
                    == Some(alpha_session.as_str())
        })
        .expect("alpha must receive its session.closed");
    assert_session_notification(&alpha_notes[closed_index], "session.closed", &alpha_session);
    let closed_status = alpha_notes
        .get(closed_index + 1)
        .expect("session.closed must be followed by a status refresh");
    assert_status_notification(closed_status, Some(&alpha_session), None);

    let (beta_final, beta_notes) = beta.submit_turn(&beta_session, "beta after alpha closed").await;
    assert_eq!(beta_final["result"]["status"].as_str(), Some("completed"));
    assert!(
        !beta_notes
            .iter()
            .any(|notification| notification["method"].as_str() == Some("session.closed")),
        "cross-session session.closed leaked: {beta_notes:?}"
    );
    assert!(
        find_status_notification(&beta_notes, Some(&alpha_session), None).is_none(),
        "cross-session status.updated leaked: {beta_notes:?}"
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
    runtime.abort();
}

// --- DMN-API-03 / DMN-ACC-15: local session/status RPC contract ---

#[derive(Clone)]
struct ApiTestSession {
    meta: SessionMeta,
    status: rcode_protocol::LiveSessionStatus,
    summary: Option<rcode_protocol::TurnMetricsSummary>,
    turn_metrics: Option<Vec<TurnMetricsRecord>>,
}

#[derive(Clone, Default)]
struct ApiTestControllerCalls {
    create_calls: usize,
    stored_list_calls: usize,
    attach_calls: Vec<String>,
    live_status_calls: Vec<(String, bool)>,
    active_list_calls: usize,
    summary_calls: Vec<String>,
    turn_metrics_page_calls: Vec<(String, Option<String>, usize)>,
    turn_metrics_record_calls: Vec<(String, Vec<String>)>,
}

struct ApiTestController {
    default_scope_id: rcode_core::ScopeId,
    stored: Vec<SessionMeta>,
    live: Mutex<BTreeMap<String, ApiTestSession>>,
    turn_metrics_store: Mutex<BTreeMap<String, Option<Vec<TurnMetricsRecord>>>>,
    calls: Mutex<ApiTestControllerCalls>,
    next_id: AtomicU64,
    fail_active_list: std::sync::atomic::AtomicBool,
    fail_summary: std::sync::atomic::AtomicBool,
    status_read_gate: Mutex<Option<(usize, Arc<TestDispatchGate>)>>,
    metrics_page_gate: Mutex<Option<Arc<TestDispatchGate>>>,
    metrics_record_gate: Mutex<Option<Arc<TestDispatchGate>>>,
}

impl ApiTestController {
    fn new(default_scope_id: rcode_core::ScopeId, stored: Vec<SessionMeta>) -> Self {
        Self {
            default_scope_id,
            stored,
            live: Mutex::new(BTreeMap::new()),
            turn_metrics_store: Mutex::new(BTreeMap::new()),
            calls: Mutex::new(ApiTestControllerCalls::default()),
            next_id: AtomicU64::new(0),
            fail_active_list: std::sync::atomic::AtomicBool::new(false),
            fail_summary: std::sync::atomic::AtomicBool::new(false),
            status_read_gate: Mutex::new(None),
            metrics_page_gate: Mutex::new(None),
            metrics_record_gate: Mutex::new(None),
        }
    }

    fn add_live(
        &self,
        meta: SessionMeta,
        status: rcode_protocol::LiveSessionStatus,
        summary: Option<rcode_protocol::TurnMetricsSummary>,
    ) {
        let turn_metrics = lock_or_recover(&self.turn_metrics_store)
            .get(&meta.session_id.0)
            .cloned()
            .unwrap_or(None);
        lock_or_recover(&self.live).insert(
            meta.session_id.0.clone(),
            ApiTestSession {
                meta,
                status,
                summary,
                turn_metrics,
            },
        );
    }

    fn set_live_scope(&self, session_id: &str, scope_id: rcode_core::ScopeId) {
        if let Some(session) = lock_or_recover(&self.live).get_mut(session_id) {
            session.status.scope_id = scope_id;
        }
    }

    fn remove_live(&self, session_id: &str) {
        lock_or_recover(&self.live).remove(session_id);
    }

    fn calls(&self) -> ApiTestControllerCalls {
        lock_or_recover(&self.calls).clone()
    }

    fn live_sessions(&self) -> Vec<SessionMeta> {
        lock_or_recover(&self.live)
            .values()
            .map(|session| session.meta.clone())
            .collect()
    }
    fn fail_optional_reads(&self) {
        self.fail_active_list.store(true, Ordering::SeqCst);
        self.fail_summary.store(true, Ordering::SeqCst);
    }
    fn gate_live_status_call(&self, call_index: usize, gate: Arc<TestDispatchGate>) {
        *lock_or_recover(&self.status_read_gate) = Some((call_index, gate));
    }

    fn set_turn_metrics_records(
        &self,
        session_id: &str,
        records: Option<Vec<TurnMetricsRecord>>,
    ) {
        lock_or_recover(&self.turn_metrics_store)
            .insert(session_id.to_string(), records.clone());
        if let Some(session) = lock_or_recover(&self.live).get_mut(session_id) {
            session.turn_metrics = records;
        }
    }

    fn gate_turn_metrics_page_read(&self, gate: Arc<TestDispatchGate>) {
        *lock_or_recover(&self.metrics_page_gate) = Some(gate);
    }
    fn gate_turn_metrics_record_read(&self, gate: Arc<TestDispatchGate>) {
        *lock_or_recover(&self.metrics_record_gate) = Some(gate);
    }
}

fn api_live_status(
    meta: &SessionMeta,
    scope_id: rcode_core::ScopeId,
    busy: bool,
    turn_active: bool,
    background_busy_count: Option<usize>,
) -> rcode_protocol::LiveSessionStatus {
    rcode_protocol::LiveSessionStatus {
        scope_id,
        title: meta.title.clone(),
        created_at_ms: meta.created_at_ms,
        busy,
        turn_active,
        primary_model: None,
        background_busy_count,
    }
}

#[async_trait::async_trait]
impl SessionController for ApiTestController {
    async fn create_session(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        lock_or_recover(&self.calls).create_calls += 1;
        let id = format!(
            "session-{}",
            self.next_id.fetch_add(1, Ordering::SeqCst) + 1
        );
        let meta = SessionMeta {
            session_id: SessionId::new(id),
            title,
            created_at_ms: 1,
            tags,
            metadata,
            extra: serde_json::Map::new(),
        };
        self.add_live(
            meta.clone(),
            api_live_status(&meta, self.default_scope_id.clone(), false, false, Some(0)),
            None,
        );
        Ok(meta)
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        lock_or_recover(&self.calls).active_list_calls += 1;
        if self.fail_active_list.load(Ordering::SeqCst) {
            return Err(CoreError::External {
                extension: "api_test".to_string(),
                message: "private active-list failure".to_string(),
            });
        }
        Ok(self.live_sessions())
    }

    async fn list_stored_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        lock_or_recover(&self.calls).stored_list_calls += 1;
        Ok(self.stored.clone())
    }

    async fn read_live_session_status(
        &self,
        session_id: &SessionId,
        include_background_busy: bool,
    ) -> CoreResult<Option<rcode_protocol::LiveSessionStatus>> {
        let call_index = {
            let mut calls = lock_or_recover(&self.calls);
            calls
                .live_status_calls
                .push((session_id.0.clone(), include_background_busy));
            calls.live_status_calls.len()
        };
        let gate = lock_or_recover(&self.status_read_gate)
            .as_ref()
            .filter(|(expected_index, _)| *expected_index == call_index)
            .map(|(_, gate)| Arc::clone(gate));
        if let Some(gate) = gate {
            gate.entered.add_permits(1);
            let permit = gate
                .proceed
                .acquire()
                .await
                .expect("test status read gate proceed semaphore closed");
            permit.forget();
        }
        Ok(lock_or_recover(&self.live)
            .get(&session_id.0)
            .map(|session| session.status.clone()))
    }

    async fn attach_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        lock_or_recover(&self.calls)
            .attach_calls
            .push(session_id.0.clone());
        let meta = self
            .stored
            .iter()
            .find(|meta| &meta.session_id == session_id)
            .cloned()
            .ok_or_else(|| CoreError::Config("missing test session".to_string()))?;
        let already_live = lock_or_recover(&self.live).contains_key(&session_id.0);
        if !already_live {
            self.add_live(
                meta.clone(),
                api_live_status(
                    &meta,
                    self.default_scope_id.clone(),
                    false,
                    false,
                    Some(0),
                ),
                None,
            );
        }
        Ok(meta)
    }

    async fn close_session(&self, session_id: &SessionId, _reason: String) -> CoreResult<()> {
        self.remove_live(&session_id.0);
        Ok(())
    }

    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        let mut live = lock_or_recover(&self.live);
        let session = live
            .get_mut(&session_id.0)
            .ok_or_else(|| CoreError::Config("missing test session".to_string()))?;
        session.meta.metadata = metadata;
        Ok(session.meta.clone())
    }

    async fn cancel_turn(
        &self,
        _session_id: &SessionId,
        _turn_id: Option<&TurnId>,
    ) -> CoreResult<bool> {
        Ok(true)
    }

    async fn load_turn_metrics_summary(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Option<rcode_protocol::TurnMetricsSummary>> {
        lock_or_recover(&self.calls)
            .summary_calls
            .push(session_id.0.clone());
        if self.fail_summary.load(Ordering::SeqCst) {
            return Err(CoreError::External {
                extension: "api_test".to_string(),
                message: "private summary failure".to_string(),
            });
        }
        Ok(lock_or_recover(&self.live)
            .get(&session_id.0)
            .and_then(|session| session.summary.clone()))
    }
    async fn load_turn_metrics_page(
        &self,
        session_id: &SessionId,
        after_record_id: Option<&str>,
        limit: usize,
    ) -> CoreResult<Option<TurnMetricsPage>> {
        lock_or_recover(&self.calls)
            .turn_metrics_page_calls
            .push((
                session_id.0.clone(),
                after_record_id.map(str::to_string),
                limit,
            ));
        let page_gate = { lock_or_recover(&self.metrics_page_gate).take() };
        if let Some(gate) = page_gate {
            gate.entered.add_permits(1);
            let permit = gate
                .proceed
                .acquire()
                .await
                .expect("test metrics page gate proceed semaphore closed");
            permit.forget();
        }

        let turn_metrics = lock_or_recover(&self.live)
            .get(&session_id.0)
            .and_then(|session| session.turn_metrics.clone());
        let Some(records) = turn_metrics else {
            return Ok(None);
        };
        let start = match after_record_id {
            Some(record_id) => records
                .iter()
                .position(|record| record.record_id == record_id)
                .map(|index| index + 1)
                .ok_or_else(|| CoreError::External {
                    extension: "api_test".to_string(),
                    message: "unknown turn metrics cursor".to_string(),
                })?,
            None => 0,
        };
        let end = start.saturating_add(limit).min(records.len());
        let next_cursor = if end < records.len() {
            end.checked_sub(1)
                .and_then(|index| records.get(index))
                .map(|record| record.record_id.clone())
        } else {
            None
        };
        Ok(Some(TurnMetricsPage {
            records: records[start..end]
                .iter()
                .cloned()
                .map(TurnMetricsView::from)
                .collect(),
            next_cursor,
        }))
    }

    async fn load_turn_metrics_by_record_ids(
        &self,
        session_id: &SessionId,
        record_ids: &[String],
    ) -> CoreResult<Option<Vec<TurnMetricsView>>> {
        lock_or_recover(&self.calls)
            .turn_metrics_record_calls
            .push((session_id.0.clone(), record_ids.to_vec()));
        let record_gate = { lock_or_recover(&self.metrics_record_gate).take() };
        if let Some(gate) = record_gate {
            gate.entered.add_permits(1);
            let permit = gate
                .proceed
                .acquire()
                .await
                .expect("test exact metrics read gate proceed semaphore closed");
            permit.forget();
        }

        let records = lock_or_recover(&self.live)
            .get(&session_id.0)
            .and_then(|session| session.turn_metrics.clone());
        let Some(records) = records else {
            return Ok(None);
        };
        Ok(Some(
            records
                .into_iter()
                .filter(|record| record_ids.contains(&record.record_id))
                .map(TurnMetricsView::from)
                .collect(),
        ))
    }
}

fn api_test_config() -> DaemonConfig {
    DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 16,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        ..DaemonConfig::default()
    }
}

fn api_test_document(config: &DaemonConfig, mut frontend: Value) -> ConfigDocument {
    frontend
        .as_object_mut()
        .expect("shared frontend config object")
        .insert(
            "daemon".to_string(),
            serde_json::to_value(config).expect("serialize daemon config"),
        );
    ConfigDocument::from_iter([("frontend".to_string(), frontend)])
}


fn api_turn_metrics_record(
    record_id: &str,
    parent_record_id: Option<&str>,
    agent_id: &str,
    turn_id: &str,
    complete_output: bool,
) -> TurnMetricsRecord {
    let mut totals = TurnMetricsTotals {
        completed_responses: 2,
        tool_successes: 1,
        ..TurnMetricsTotals::default()
    };
    totals.input_tokens = TurnMetricCount {
        known_sum: 12,
        reported_responses: 2,
        overflowed: false,
    };
    totals.output_tokens = TurnMetricCount {
        known_sum: 7,
        reported_responses: if complete_output { 2 } else { 1 },
        overflowed: false,
    };
    totals.cache_read_input_tokens = TurnMetricCount {
        known_sum: 3,
        reported_responses: 1,
        overflowed: false,
    };
    totals.cache_write_input_tokens = TurnMetricCount {
        known_sum: 1,
        reported_responses: 1,
        overflowed: false,
    };
    TurnMetricsRecord {
        record_id: record_id.to_string(),
        parent_record_id: parent_record_id.map(str::to_string),
        agent_id: AgentId::new(agent_id),
        turn_id: TurnId::new(turn_id),
        status: TurnCompletionStatus::Completed,
        completed_at_ms: 1_764_806_400_000,
        duration_ms: 120,
        totals,
    }
}
fn api_measured_turn_metrics_record(
    record_id: &str,
    parent_record_id: Option<&str>,
    agent_id: &str,
    turn_id: &str,
) -> TurnMetricsRecord {
    let mut record =
        api_turn_metrics_record(record_id, parent_record_id, agent_id, turn_id, true);
    record.totals.request_output = Some(TurnRequestOutputMetrics {
        output_tokens: 7,
        duration_ns: 570_000_000,
        reported_responses: 2,
        overflowed: false,
    });
    record
}

async fn publish_scoped_status(source: &Scope, session_id: &str, key: Option<&str>) {
    source
        .event_bus()
        .publish(
            &topics::STATUS_BAR_UPDATED,
            source,
            "status_api_test",
            None,
            StatusBarUpdatedEvent {
                session_id: Some(SessionId::new(session_id)),
                key: key.map(str::to_string),
            },
        )
        .await
        .expect("publish scoped status update");
}

async fn publish_global_status(source: &Scope, key: Option<&str>) {
    source
        .event_bus()
        .publish(
            &topics::STATUS_BAR_UPDATED,
            source,
            "status_api_test",
            None,
            StatusBarUpdatedEvent {
                session_id: None,
                key: key.map(str::to_string),
            },
        )
        .await
        .expect("publish global status update");
}

async fn publish_scoped_close(source: &Scope, session_id: &str) {
    source
        .event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            source,
            "status_api_test",
            None,
            SessionClosedEvent {
                session_id: SessionId::new(session_id),
                reason: "test close".to_string(),
            },
        )
        .await
        .expect("publish scoped session close");
}

fn assert_bar_notification(notification: &Value, method: &str, session_id: Option<&str>) {
    assert_eq!(notification["jsonrpc"].as_str(), Some("2.0"));
    assert_eq!(notification["method"].as_str(), Some(method));
    assert!(notification.get("id").is_none());
    assert_eq!(
        notification["params"],
        session_id.map_or_else(|| json!({}), |session_id| json!({ "session_id": session_id }))
    );
}

fn assert_top_and_bottom_hints(notifications: &[Value], session_id: &str) {
    assert_eq!(notifications.len(), 2);
    let mut methods: Vec<_> = notifications
        .iter()
        .map(|notification| {
            notification["method"]
                .as_str()
                .expect("bar notification method")
        })
        .collect();
    methods.sort_unstable();
    assert_eq!(
        methods,
        vec!["status.bottom.updated", "status.top.updated"]
    );
    for notification in notifications {
        assert_bar_notification(
            notification,
            notification["method"]
                .as_str()
                .expect("bar notification method"),
            Some(session_id),
        );
    }
}

async fn drain_and_collect_health(
    extension: &FrontendDaemonExtension,
    scope: &Scope,
    client: &mut TcpJsonClient,
) -> Vec<Value> {
    extension
        .quiesce(scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain observer events");
    let id = client.send_request("health", json!({})).await;
    let (response, notifications) = client.read_until_response(id).await;
    assert_eq!(response["result"]["status"].as_str(), Some("ok"));
    notifications
}


#[tokio::test]
async fn turn_metrics_list_pages_root_child_history_and_reconnects_with_explicit_attach() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "metrics-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), vec![meta.clone()]));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.set_turn_metrics_records(
        session_id,
        Some(vec![
            api_turn_metrics_record("root-record-1", None, "agent-root", "turn-root-1", true),
            api_turn_metrics_record(
                "child-record-1",
                Some("root-record-1"),
                "agent-child",
                "turn-child-1",
                false,
            ),
            api_turn_metrics_record("root-record-2", None, "agent-root", "turn-root-2", true),
        ]),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let first_id = client
        .send_request(
            "turn.metrics.list",
            json!({ "session_id": session_id, "limit": 2 }),
        )
        .await;
    let (first, notifications) = client.read_until_response(first_id).await;
    assert!(notifications.is_empty());
    assert_eq!(first["result"]["records"].as_array().unwrap().len(), 2);
    assert_eq!(first["result"]["records"][0]["record_id"], "root-record-1");
    assert_eq!(
        first["result"]["records"][0]["totals"]["input_tokens"]["known_sum"],
        12
    );
    assert_eq!(
        first["result"]["records"][0]["totals"]["output_tokens"]["reported_responses"],
        2
    );
    assert_eq!(first["result"]["records"][0]["total_tokens"], 19);
    assert!(
        first["result"]["records"][0].get("record").is_none(),
        "the metrics view is flattened"
    );
    assert_eq!(
        first["result"]["records"][1]["record_id"],
        "child-record-1"
    );
    assert_eq!(
        first["result"]["records"][1]["parent_record_id"],
        "root-record-1"
    );
    assert!(
        first["result"]["records"][1]
            .get("total_tokens")
            .is_none(),
        "incomplete response coverage must not produce a combined total"
    );
    assert_eq!(first["result"]["next_cursor"], "child-record-1");

    let second_id = client
        .send_request(
            "turn.metrics.list",
            json!({
                "session_id": session_id,
                "after_record_id": "child-record-1"
            }),
        )
        .await;
    let (second, notifications) = client.read_until_response(second_id).await;
    assert!(notifications.is_empty());
    assert_eq!(second["result"]["records"].as_array().unwrap().len(), 1);
    assert_eq!(second["result"]["records"][0]["record_id"], "root-record-2");
    assert!(second["result"]["next_cursor"].is_null());
    assert_eq!(
        controller.calls().turn_metrics_page_calls,
        vec![
            (session_id.to_string(), None, 2),
            (
                session_id.to_string(),
                Some("child-record-1".to_string()),
                rcode_protocol::TURN_METRICS_PAGE_DEFAULT_LIMIT,
            ),
        ],
        "the exact cursor is passed through and omitted limit uses the protocol default"
    );

    let unknown_cursor_id = client
        .send_request(
            "turn.metrics.list",
            json!({
                "session_id": session_id,
                "after_record_id": "Child-record-1"
            }),
        )
        .await;
    let (unknown_cursor, notifications) = client.read_until_response(unknown_cursor_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        unknown_cursor["error"]["message"],
        "local daemon operation failed"
    );
    assert!(!unknown_cursor.to_string().contains(session_id));

    publish_scoped_status(&session_scope, session_id, Some("metrics_read")).await;
    assert!(
        drain_and_collect_health(extension.as_ref(), &scope, &mut client)
            .await
            .is_empty(),
        "a metrics read must not subscribe to ordinary session events"
    );
    assert!(controller.calls().attach_calls.is_empty());
    assert_eq!(controller.calls().create_calls, 0);

    drop(client);
    controller.remove_live(session_id);
    let page_call_count = controller.calls().turn_metrics_page_calls.len();
    let mut reconnected = tcp_client(addr).await;
    let detached_id = reconnected
        .send_request(
            "turn.metrics.list",
            json!({ "session_id": session_id }),
        )
        .await;
    let (detached, notifications) = reconnected.read_until_response(detached_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        detached["error"]["message"],
        "local daemon operation failed"
    );
    assert_eq!(
        controller.calls().turn_metrics_page_calls.len(),
        page_call_count,
        "a non-live session is rejected before the page call"
    );

    let attach_id = reconnected
        .send_request(
            "session.attach",
            json!({ "session_id": session_id }),
        )
        .await;
    let (attached, notifications) = reconnected.read_until_response(attach_id).await;
    assert!(notifications.is_empty());
    assert_eq!(attached["result"]["session_id"], session_id);
    let resumed_id = reconnected
        .send_request(
            "turn.metrics.list",
            json!({ "session_id": session_id }),
        )
        .await;
    let (resumed, notifications) = reconnected.read_until_response(resumed_id).await;
    assert!(notifications.is_empty());
    assert_eq!(resumed["result"]["records"].as_array().unwrap().len(), 3);
    assert_eq!(resumed["result"]["next_cursor"], Value::Null);
    assert_eq!(
        controller.calls().turn_metrics_page_calls.last().unwrap().2,
        rcode_protocol::TURN_METRICS_PAGE_DEFAULT_LIMIT
    );
    publish_scoped_status(&session_scope, session_id, Some("metrics_after_attach")).await;
    assert!(
        drain_and_collect_health(extension.as_ref(), &scope, &mut reconnected)
            .await
            .is_empty(),
        "explicit attach and metrics reads do not add an ordinary subscription"
    );
    assert_eq!(controller.calls().attach_calls, vec![session_id.to_string()]);
    assert_eq!(controller.calls().create_calls, 0);
    assert_eq!(controller.calls().stored_list_calls, 0);

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn turn_metrics_list_rejects_invalid_params_before_live_lookup() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "metrics-invalid-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.set_turn_metrics_records(session_id, Some(Vec::new()));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let invalid = [
        json!([]),
        json!([session_id, "cursor", 1]),
        json!({}),
        json!({ "session_id": session_id, "unexpected": "private-value" }),
        json!({ "session_id": session_id, "after_record_id": 5 }),
        json!({ "session_id": null }),
        json!({ "session_id": session_id, "after_record_id": null }),
        json!({ "session_id": session_id, "limit": null }),
        json!({ "session_id": session_id, "limit": 0 }),
        json!({ "session_id": session_id, "limit": 65 }),
        json!({ "session_id": session_id, "limit": -1 }),
        json!({ "session_id": session_id, "limit": "32" }),
    ];
    for params in invalid {
        let id = client.send_request("turn.metrics.list", params).await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_eq!(response["error"]["code"], -32602);
        assert_eq!(response["error"]["message"], "invalid params");
        assert!(!response.to_string().contains(session_id));
        assert!(!response.to_string().contains("private-value"));
    }
    assert!(controller.calls().live_status_calls.is_empty());
    assert!(controller.calls().turn_metrics_page_calls.is_empty());

    for limit in [1, rcode_protocol::TURN_METRICS_PAGE_MAX_LIMIT] {
        let id = client
            .send_request(
                "turn.metrics.list",
                json!({ "session_id": session_id, "limit": limit }),
            )
            .await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_eq!(response["result"]["records"], json!([]));
        assert!(response["result"]["next_cursor"].is_null());
    }
    assert_eq!(
        controller
            .calls()
            .turn_metrics_page_calls
            .iter()
            .map(|call| call.2)
            .collect::<Vec<_>>(),
        vec![1, rcode_protocol::TURN_METRICS_PAGE_MAX_LIMIT]
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}


#[tokio::test]
async fn turn_metrics_idless_page_read_offloads_followup_health_and_cancel() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "metrics-notification-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.set_turn_metrics_records(session_id, Some(Vec::new()));
    let gate = TestDispatchGate::new();
    controller.gate_turn_metrics_page_read(Arc::clone(&gate));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    client
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "turn.metrics.list",
            "params": { "session_id": session_id }
        }))
        .await;
    let entered = tokio::time::timeout(Duration::from_secs(5), gate.entered.acquire())
        .await
        .expect("metrics notification page read timed out")
        .expect("test page gate entered semaphore open");
    entered.forget();

    let health_id = client.send_request("health", json!({})).await;
    let cancel_id = client
        .send_request("turn.cancel", json!({ "session_id": session_id }))
        .await;
    let (responses, notifications) = client
        .read_until_responses(&[health_id, cancel_id])
        .await;
    assert!(notifications.is_empty());
    let health = responses
        .iter()
        .find(|response| response["id"].as_u64() == Some(health_id))
        .expect("health response before metrics read is released");
    assert_eq!(health["result"]["status"], "ok");
    let cancelled = responses
        .iter()
        .find(|response| response["id"].as_u64() == Some(cancel_id))
        .expect("cancel response before metrics read is released");
    assert_eq!(cancelled["result"], true);
    assert_eq!(gate.proceed.available_permits(), 0);
    assert_eq!(controller.calls().turn_metrics_page_calls.len(), 1);

    gate.proceed.add_permits(1);
    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}
#[tokio::test]
async fn turn_metrics_list_fails_privately_for_unsupported_and_oversized_pages() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let unsupported_id = "unsupported-metrics-session";
    let oversized_id = "oversized-metrics-session";
    let unsupported_scope = scope.fork();
    let oversized_scope = scope.fork();
    let unsupported_meta = session_meta(unsupported_id);
    let oversized_meta = session_meta(oversized_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        unsupported_meta.clone(),
        api_live_status(&unsupported_meta, unsupported_scope.id(), false, false, Some(0)),
        None,
    );
    controller.add_live(
        oversized_meta.clone(),
        api_live_status(&oversized_meta, oversized_scope.id(), false, false, Some(0)),
        None,
    );
    let private_record_id = "sensitive-record-marker-".repeat(8_000);
    controller.set_turn_metrics_records(
        oversized_id,
        Some(vec![api_turn_metrics_record(
            &private_record_id,
            None,
            "agent-oversized",
            "turn-oversized",
            true,
        )]),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let unsupported_request = client
        .send_request(
            "turn.metrics.list",
            json!({ "session_id": unsupported_id }),
        )
        .await;
    let (unsupported, notifications) = client.read_until_response(unsupported_request).await;
    assert!(notifications.is_empty());
    assert_eq!(
        unsupported["error"]["message"],
        "local daemon operation failed"
    );
    assert!(!unsupported.to_string().contains(unsupported_id));

    let oversized_request = client
        .send_request(
            "turn.metrics.list",
            json!({ "session_id": oversized_id }),
        )
        .await;
    let (oversized, notifications) = client.read_until_response(oversized_request).await;
    assert!(notifications.is_empty());
    assert_eq!(oversized["error"], unsupported["error"]);
    assert!(!oversized.to_string().contains(oversized_id));
    assert!(!oversized.to_string().contains("sensitive-record-marker"));
    assert_eq!(controller.calls().turn_metrics_page_calls.len(), 2);

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn turn_metrics_list_discards_a_page_when_the_live_scope_is_replaced() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "metrics-scope-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.set_turn_metrics_records(
        session_id,
        Some(vec![api_turn_metrics_record(
            "stale-record",
            None,
            "agent-root",
            "turn-stale",
            true,
        )]),
    );
    let gate = TestDispatchGate::new();
    controller.gate_turn_metrics_page_read(Arc::clone(&gate));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let id = client
        .send_request(
            "turn.metrics.list",
            json!({ "session_id": session_id, "limit": 1 }),
        )
        .await;
    let entered = tokio::time::timeout(Duration::from_secs(5), gate.entered.acquire())
        .await
        .expect("metrics page read timed out")
        .expect("test page gate entered semaphore open");
    entered.forget();
    controller.set_live_scope(session_id, scope.fork().id());
    gate.proceed.add_permits(1);

    let (response, notifications) = client.read_until_response(id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        response["error"]["message"],
        "local daemon operation failed"
    );
    assert!(response.get("result").is_none());
    assert!(!response.to_string().contains("stale-record"));
    assert!(!response.to_string().contains(session_id));
    assert_eq!(
        controller.calls().live_status_calls,
        vec![
            (session_id.to_string(), false),
            (session_id.to_string(), false)
        ]
    );
    assert_eq!(controller.calls().turn_metrics_page_calls.len(), 1);
    assert!(controller.calls().attach_calls.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn turn_metrics_list_accepts_official_stdio_provenance() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "stdio-metrics-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.set_turn_metrics_records(session_id, Some(Vec::new()));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let (mut client, serve_task) = official_stdio_client(&extension, &scope).await;

    let id = client
        .send_request("turn.metrics.list", json!({ "session_id": session_id }))
        .await;
    let (response, notifications) = client.read_until_response(id).await;
    assert!(notifications.is_empty());
    assert_eq!(response["result"]["records"], json!([]));
    assert_eq!(
        controller.calls().turn_metrics_page_calls[0].2,
        rcode_protocol::TURN_METRICS_PAGE_DEFAULT_LIMIT
    );

    controller.set_turn_metrics_records(
        session_id,
        Some(vec![api_measured_turn_metrics_record(
            "stdio-footer-record",
            None,
            "agent-stdio",
            "turn-stdio",
        )]),
    );
    let footer_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "stdio-footer-record"
            }),
        )
        .await;
    let (footer, notifications) = client.read_until_response(footer_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        footer["result"]["template"],
        json!(rcode_protocol::DEFAULT_TURN_FOOTER_TEMPLATE)
    );
    assert_eq!(
        footer["result"]["template"],
        json!([
            "in {turn_input_tokens}",
            "out {turn_output_tokens}",
            "cached {turn_cache_read_input_tokens}",
            "{turn_duration_seconds} s",
            "~{turn_estimated_output_tokens_per_second} tps"
        ])
    );
    assert_eq!(
        footer["result"]["values"],
        json!({
            "turn_input_tokens": "12",
            "turn_output_tokens": "7",
            "turn_cache_read_input_tokens": "≥3",
            "turn_duration_seconds": "0.12",
            "turn_estimated_output_tokens_per_second": "12.3"
        })
    );
    scope.request_shutdown();
    finish_run(serve_task).await.expect("stdio daemon shutdown");
}

#[cfg(unix)]
#[tokio::test]
async fn turn_metrics_list_accepts_official_unix_socket_provenance() {
    let directory = tempfile::tempdir().expect("unique tempdir");
    let path = directory.path().join("rcode-daemon.sock");
    let config = DaemonConfig {
        transport: DaemonTransport::UnixSocket { path: path.clone() },
        ..api_test_config()
    };
    let scope = Scope::new_root(document(&config));
    let session_id = "unix-metrics-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.set_turn_metrics_records(session_id, Some(Vec::new()));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let run_task = spawn_run(&extension, &scope);
    let stream = tokio::time::timeout(Duration::from_secs(5), UnixStream::connect(&path))
        .await
        .expect("unix connect timed out")
        .expect("connect unix daemon");
    let (reader, writer) = tokio::io::split(stream);
    let mut client = JsonClient::new(reader, writer);

    let id = client
        .send_request("turn.metrics.list", json!({ "session_id": session_id }))
        .await;
    let (response, notifications) = client.read_until_response(id).await;
    assert!(notifications.is_empty());
    assert_eq!(response["result"]["records"], json!([]));
    assert_eq!(
        controller.calls().turn_metrics_page_calls[0].2,
        rcode_protocol::TURN_METRICS_PAGE_DEFAULT_LIMIT
    );

    controller.set_turn_metrics_records(
        session_id,
        Some(vec![api_measured_turn_metrics_record(
            "unix-footer-record",
            None,
            "agent-unix",
            "turn-unix",
        )]),
    );
    let footer_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "unix-footer-record"
            }),
        )
        .await;
    let (footer, notifications) = client.read_until_response(footer_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        footer["result"]["template"],
        json!(rcode_protocol::DEFAULT_TURN_FOOTER_TEMPLATE)
    );
    assert_eq!(
        footer["result"]["values"],
        json!({
            "turn_input_tokens": "12",
            "turn_output_tokens": "7",
            "turn_cache_read_input_tokens": "≥3",
            "turn_duration_seconds": "0.12",
            "turn_estimated_output_tokens_per_second": "12.3"
        })
    );
    scope.request_shutdown();
    finish_run(run_task).await.expect("unix daemon shutdown");
}

#[tokio::test]
async fn turn_metrics_submit_preserves_root_and_child_event_views() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("subscribe turn submissions");
    let runtime_scope = scope.clone();
    let runtime = tokio::spawn(async move {
        let submission = submitted
            .recv()
            .await
            .expect("turn submission stream closed");
        let session_id = submission.payload.session_id.clone();
        let turn_id = submission.payload.turn_id.clone();
        let event_scope = runtime_scope.fork();
        let child = SubagentCompletedEvent {
            session_id: session_id.clone(),
            parent_agent_id: AgentId::new("agent-root"),
            child_agent_id: AgentId::new("agent-child"),
            status: TurnCompletionStatus::Completed,
            output: "child result".to_string(),
            total_usage: TokenUsage::default(),
            turn_metrics: Some(TurnMetricsView::from(api_turn_metrics_record(
                "child-live-record",
                Some("root-live-record"),
                "agent-child",
                "turn-child-live",
                false,
            ))),
        };
        event_scope
            .event_bus()
            .publish(
                &topics::AGENT_SUBAGENT_COMPLETED,
                &event_scope,
                "turn_metrics_test",
                None,
                child,
            )
            .await
            .expect("publish child completion");
        let root = TurnCompletedEvent {
            session_id,
            agent_id: AgentId::new("agent-root"),
            turn_id,
            status: TurnCompletionStatus::Completed,
            final_content: Some("root result".to_string()),
            error: None,
            total_usage: TokenUsage::default(),
            turn_metrics: Some(TurnMetricsView::from(api_turn_metrics_record(
                "root-live-record",
                None,
                "agent-root",
                "turn-root-live",
                true,
            ))),
        };
        event_scope
            .event_bus()
            .publish(
                &topics::SESSION_TURN_COMPLETED,
                &event_scope,
                "turn_metrics_test",
                None,
                root,
            )
            .await
            .expect("publish root completion");
    });

    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let (response, notifications) = client
        .submit_turn("metrics-submit-session", "measure this turn")
        .await;
    runtime.await.expect("metrics test runtime");
    assert_eq!(response["result"]["turn_metrics"]["record_id"], "root-live-record");
    assert_eq!(response["result"]["turn_metrics"]["total_tokens"], 19);
    assert!(response["result"]["total_usage"].is_object());
    let child = notifications
        .iter()
        .find(|notification| {
            notification["method"] == "subagent.event"
                && notification["params"]["payload"]["child_agent_id"] == "agent-child"
        })
        .expect("child completion notification");
    assert_eq!(
        child["params"]["payload"]["turn_metrics"]["record_id"],
        "child-live-record"
    );
    assert!(
        child["params"]["payload"]["turn_metrics"]
            .get("total_tokens")
            .is_none()
    );
    assert!(child["params"]["payload"]["total_usage"].is_object());

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}
#[tokio::test]
async fn stored_session_discovery_and_attach_are_passive_and_narrow() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let mut stored = session_meta("stored-1");
    stored.title = Some("safe stored title".to_string());
    stored.tags = vec!["private-tag".to_string()];
    stored.metadata.insert("private-key".to_string(), "private-value".to_string());
    stored
        .extra
        .insert("private-extra".to_string(), json!("private-extra-value"));
    let mut untitled = session_meta("stored-2");
    untitled.title = None;
    let unsafe_title = session_meta("unsafe-title-id");
    let controller = Arc::new(ApiTestController::new(
        scope.id(),
        vec![stored, untitled, unsafe_title],
    ));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let list_id = client.send_request("session.stored.list", json!({})).await;
    let (listed, notifications) = client.read_until_response(list_id).await;
    assert_eq!(
        listed["result"],
        json!([
            { "session_id": "stored-1", "title": "safe stored title" },
            { "session_id": "stored-2", "title": null },
            { "session_id": "unsafe-title-id", "title": "session" }
        ])
    );
    assert!(notifications.is_empty());
    assert_eq!(controller.calls().stored_list_calls, 1);
    assert!(controller.calls().attach_calls.is_empty());
    assert_eq!(controller.calls().create_calls, 0);

    let status_id = client
        .send_request(
            "status.top.get",
            json!({ "session_id": "stored-2" }),
        )
        .await;
    let (not_live, notifications) = client.read_until_response(status_id).await;
    assert!(not_live.get("error").is_some());
    assert!(!not_live["error"]
        .to_string()
        .contains("stored-2"));
    assert!(notifications.is_empty());
    assert!(controller.calls().attach_calls.is_empty());
    let watch_id = client
        .send_request(
            "status.top.watch",
            json!({ "session_id": "stored-2" }),
        )
        .await;
    let (stored_watch, notifications) = client.read_until_response(watch_id).await;
    assert!(stored_watch.get("error").is_some());
    assert!(!stored_watch["error"]
        .to_string()
        .contains("stored-2"));
    assert!(notifications.is_empty());
    assert!(controller.calls().attach_calls.is_empty());


    let attach_id = client
        .send_request("session.attach", json!({ "session_id": "stored-1" }))
        .await;
    let (attached, notifications) = client.read_until_response(attach_id).await;
    assert_eq!(
        attached["result"],
        json!({ "session_id": "stored-1", "title": "safe stored title" })
    );
    assert!(notifications.is_empty());
    assert_eq!(controller.calls().attach_calls, vec!["stored-1".to_string()]);
    assert_eq!(controller.calls().create_calls, 0);
    let unsafe_attach_id = client
        .send_request(
            "session.attach",
            json!({ "session_id": "unsafe-title-id" }),
        )
        .await;
    let (unsafe_attached, notifications) = client.read_until_response(unsafe_attach_id).await;
    assert_eq!(
        unsafe_attached["result"],
        json!({ "session_id": "unsafe-title-id", "title": "session" })
    );
    assert!(notifications.is_empty());

    let untitled_attach_id = client
        .send_request("session.attach", json!({ "session_id": "stored-2" }))
        .await;
    let (untitled_attached, notifications) = client.read_until_response(untitled_attach_id).await;
    assert_eq!(
        untitled_attached["result"],
        json!({ "session_id": "stored-2", "title": null })
    );
    assert!(notifications.is_empty());
    assert_eq!(
        controller.calls().attach_calls,
        vec![
            "stored-1".to_string(),
            "unsafe-title-id".to_string(),
            "stored-2".to_string()
        ]
    );
    assert_eq!(controller.calls().create_calls, 0);

    publish_scoped_status(&scope, "stored-1", Some("after_attach")).await;
    assert!(
        drain_and_collect_health(extension.as_ref(), &scope, &mut client)
            .await
            .is_empty(),
        "explicit attach must not add an ordinary status subscription"
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn standalone_frontend_status_templates_project_and_reject_invalid_shapes() {
    let session_id = "standalone-frontend-session";
    let session = SessionId::new(session_id);
    let scope = Scope::new_root(root_document(json!({
        "frontend": {
            "top_status_bar": ["{session}"],
            "status_bar": ["{background_busy}"],
            "turn_footer": ["{turn_output_tokens}"],
        },
        "frontend_cli": {
            "top_status_bar": ["legacy top"],
            "status_bar": ["legacy bottom"],
            "turn_footer": ["legacy footer"],
        }
    })));
    let session_scope = scope.fork();
    let mut meta = session_meta(session_id);
    meta.title = Some("Standalone title".to_string());
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), true, false, Some(2)),
        None,
    );
    let mut record =
        api_turn_metrics_record("standalone-record", None, "agent-root", "turn-root", true);
    record.totals.output_tokens.known_sum = 9;
    controller.set_turn_metrics_records(session_id, Some(vec![record]));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");

    let top = crate::status_api::read(&scope, crate::status_api::Bar::Top, &session)
        .await
        .expect("read standalone shared top template");
    assert_eq!(top["template"], json!(["{session}"]));
    assert_eq!(top["values"], json!({"session": "Standalone title"}));

    let bottom = crate::status_api::read(&scope, crate::status_api::Bar::Bottom, &session)
        .await
        .expect("read standalone shared bottom template");
    assert_eq!(bottom["template"], json!(["{background_busy}"]));
    assert!(
        !bottom["values"]["background_busy"]
            .as_str()
            .unwrap_or_default()
            .is_empty()
    );
    assert!(crate::status_api::mentions_background_busy(
        &scope,
        crate::status_api::Bar::Bottom
    ));

    let footer = crate::status_api::turn_status_get(
        &scope,
        &session,
        "standalone-record".to_string(),
    )
    .await
    .expect("read standalone shared turn footer");
    assert_eq!(footer["template"], json!(["{turn_output_tokens}"]));
    assert_eq!(footer["values"], json!({"turn_output_tokens": "9"}));

    let malformed = Scope::new_root(root_document(json!({
        "frontend": { "top_status_bar": "private-invalid-template" },
        "frontend_cli": { "top_status_bar": ["{session}"] }
    })));
    let error = crate::status_api::read(&malformed, crate::status_api::Bar::Top, &session)
        .await
        .expect_err("malformed standalone shared template must fail");
    match error {
        CoreError::External { message, .. } => {
            assert_eq!(message, "status template unavailable");
            assert!(!message.contains("private-invalid-template"));
        }
        other => panic!("unexpected status template error: {other}"),
    }
    assert!(!crate::status_api::mentions_background_busy(
        &malformed,
        crate::status_api::Bar::Top
    ));
}

#[tokio::test]
async fn status_get_uses_selected_templates_and_safe_typed_values() {
    let config = api_test_config();
    let frontend_cli = json!({
        "top_status_bar": [
            "literal",
            "{{literal}}",
            "{session}",
            "{session_state}",
            "{turn_status}",
            "{provider_secret}"
        ],
        "status_bar": [
            "{background_busy}",
            "{live_session_count}",
            "{recorded_root_turns}",
            "{input_tokens}",
            "{provider_secret}"
        ]
    });
    let scope = Scope::new_root(api_test_document(&config, frontend_cli));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    let session_id = "private-session-id";
    let session_scope = scope.fork();
    let mut meta = session_meta(session_id);
    meta.title = Some("Safe\nTitle".to_string());
    let status = api_live_status(&meta, session_scope.id(), true, false, Some(2));
    controller.add_live(
        meta,
        status,
        Some(rcode_protocol::TurnMetricsSummary {
            root_turns: 7,
            ..rcode_protocol::TurnMetricsSummary::default()
        }),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let provider_calls = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(StatusBarRegistry::new());
    registry
        .register(Arc::new(FixedStatusProvider {
            key: "provider_secret",
            value: Some("private-provider-value"),
            requested_sessions: Arc::clone(&provider_calls),
        }))
        .expect("register provider");
    scope
        .register_service::<StatusBarRegistry>(registry)
        .expect("register status registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let top_id = client
        .send_request(
            "status.top.get",
            json!({ "session_id": session_id }),
        )
        .await;
    let (top, notifications) = client.read_until_response(top_id).await;
    assert_eq!(
        top["result"]["template"],
        json!([
            "literal",
            "{{literal}}",
            "{session}",
            "{session_state}",
            "{turn_status}",
            "{provider_secret}"
        ])
    );
    assert_eq!(
        top["result"]["values"],
        json!({
            "session": "Safe Title",
            "session_state": "busy",
            "turn_status": "turn running"
        })
    );
    assert_eq!(
        top["result"].as_object().expect("status result object").len(),
        2
    );
    assert!(notifications.is_empty());
    assert!(controller.calls().summary_calls.is_empty());
    assert_eq!(controller.calls().active_list_calls, 0);
    assert_eq!(controller.calls().stored_list_calls, 0);
    assert_eq!(
        controller.calls().live_status_calls,
        vec![(session_id.to_string(), false)],
        "queued activity reads typed busy state without requesting the background aggregate"
    );

    let bottom_id = client
        .send_request(
            "status.bottom.get",
            json!({ "session_id": session_id }),
        )
        .await;
    let (bottom, notifications) = client.read_until_response(bottom_id).await;
    assert_eq!(
        bottom["result"]["template"],
        json!([
            "{background_busy}",
            "{live_session_count}",
            "{recorded_root_turns}",
            "{input_tokens}",
            "{provider_secret}"
        ])
    );
    assert_eq!(
        bottom["result"]
            .as_object()
            .expect("status result object")
            .len(),
        2
    );
    assert_eq!(bottom["result"]["values"]["live_session_count"], "1");
    assert_eq!(bottom["result"]["values"]["recorded_root_turns"], "7");
    assert!(bottom["result"]["values"].get("input_tokens").is_none());
    assert!(!bottom["result"]["values"]["background_busy"]
        .as_str()
        .unwrap_or_default()
        .is_empty());
    assert!(bottom["result"]["values"].get("provider_secret").is_none());
    assert!(notifications.is_empty());
    assert_eq!(controller.calls().summary_calls, vec![session_id]);
    assert_eq!(controller.calls().active_list_calls, 1);
    let live_status_calls = controller.calls().live_status_calls;
    assert_eq!(
        (live_status_calls[0].0.as_str(), live_status_calls[0].1),
        (session_id, false)
    );
    assert!(
        live_status_calls
            .iter()
            .all(|call| call.0.as_str() == session_id)
    );
    assert_eq!(
        live_status_calls.iter().filter(|call| call.1).count(),
        1,
        "the selected bottom background_busy token requests one aggregate snapshot"
    );
    assert!(
        live_status_calls.iter().skip(2).all(|call| !call.1),
        "post-summary identity revalidation does not request background busy"
    );
    assert!(provider_calls
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .is_empty());
    let values = serde_json::to_string(&json!([
        top["result"]["values"],
        bottom["result"]["values"]
    ]))
    .expect("serialize status values");
    assert!(!values.contains(session_id));
    assert!(!values.contains("private-provider-value"));
    assert!(controller.calls().attach_calls.is_empty());
    assert_eq!(controller.calls().create_calls, 0);
    publish_scoped_status(&session_scope, session_id, Some("after_get")).await;
    assert!(
        drain_and_collect_health(extension.as_ref(), &scope, &mut client)
            .await
            .is_empty(),
        "status.get must not add an ordinary session subscription"
    );


    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn optional_status_failures_omit_unknown_fields_only() {
    let config = api_test_config();
    let frontend_cli = json!({
        "top_status_bar": [],
        "status_bar": [
            "{session}",
            "{session_state}",
            "{turn_status}",
            "{config_version}",
            "{live_session_count}",
            "{recorded_root_turns}"
        ]
    });
    let scope = Scope::new_root(api_test_document(&config, frontend_cli));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.fail_optional_reads();
    let session_id = "optional-failure-session";
    let session_scope = scope.fork();
    let mut meta = session_meta(session_id);
    meta.title = Some("Available title".to_string());
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), true, false, None),
        Some(rcode_protocol::TurnMetricsSummary {
            root_turns: 4,
            ..rcode_protocol::TurnMetricsSummary::default()
        }),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let id = client
        .send_request(
            "status.bottom.get",
            json!({ "session_id": session_id }),
        )
        .await;
    let (response, notifications) = client.read_until_response(id).await;
    assert!(response.get("error").is_none());
    assert_eq!(
        response["result"]["values"],
        json!({
            "session": "Available title",
            "session_state": "busy",
            "turn_status": "turn running",
            "config_version": "1"
        })
    );
    assert!(response["result"]["values"]
        .get("live_session_count")
        .is_none());
    assert!(response["result"]["values"]
        .get("recorded_root_turns")
        .is_none());
    assert!(!response.to_string().contains("private active-list failure"));
    assert!(!response.to_string().contains("private summary failure"));
    assert!(notifications.is_empty());
    let calls = controller.calls();
    assert_eq!(calls.active_list_calls, 1);
    assert_eq!(calls.summary_calls, vec![session_id]);
    assert_eq!(calls.stored_list_calls, 0);
    assert!(calls.attach_calls.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_turn_get_projects_exact_root_and_child_records() {
    let config = api_test_config();
    let footer = json!({
        "turn_footer": [
            "{turn_input_tokens}",
            "{turn_output_tokens}",
            "{turn_total_tokens}",
            "{turn_completed_at_ms}",
            "{turn_duration_ms}",
            "{turn_estimated_output_tokens_per_second}",
            "{turn_output_tokens_per_second}",
            "{turn_cache_read_input_tokens}",
            "{turn_cache_write_input_tokens}",
            "{turn_status}",
            "{unknown}"
        ]
    });
    let scope = Scope::new_root(api_test_document(&config, footer));
    let session_id = "footer-root-child-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    let mut historical_child_record = api_turn_metrics_record(
        "footer-child-record",
        Some("footer-root-record"),
        "agent-child",
        "turn-child",
        false,
    );
    historical_child_record.totals.stream_output = Some(TurnStreamOutputMetrics {
        output_tokens: 7,
        duration_ns: 1,
        reported_responses: 1,
        overflowed: false,
    });
    controller.set_turn_metrics_records(
        session_id,
        Some(vec![
            api_measured_turn_metrics_record("footer-root-record", None, "agent-root", "turn-root"),
            historical_child_record,
        ]),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let root_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "footer-root-record"
            }),
        )
        .await;
    let (root, notifications) = client.read_until_response(root_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        root["result"]["template"],
        json!([
            "{turn_input_tokens}",
            "{turn_output_tokens}",
            "{turn_total_tokens}",
            "{turn_completed_at_ms}",
            "{turn_duration_ms}",
            "{turn_estimated_output_tokens_per_second}",
            "{turn_output_tokens_per_second}",
            "{turn_cache_read_input_tokens}",
            "{turn_cache_write_input_tokens}",
            "{turn_status}",
            "{unknown}"
        ])
    );
    assert_eq!(
        root["result"]["values"],
        json!({
            "turn_input_tokens": "12",
            "turn_output_tokens": "7",
            "turn_total_tokens": "19",
            "turn_completed_at_ms": "1764806400000",
            "turn_duration_ms": "120",
            "turn_estimated_output_tokens_per_second": "12.3",
            "turn_cache_read_input_tokens": "≥3",
            "turn_cache_write_input_tokens": "≥1"
        })
    );
    assert!(root["result"]["values"]
        .get("turn_output_tokens_per_second")
        .is_none());
    assert!(!root.to_string().contains(session_id));
    assert!(!root.to_string().contains("footer-root-record"));

    let child_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "footer-child-record"
            }),
        )
        .await;
    let (child, notifications) = client.read_until_response(child_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        child["result"]["values"],
        json!({
            "turn_input_tokens": "12",
            "turn_output_tokens": "≥7",
            "turn_completed_at_ms": "1764806400000",
            "turn_duration_ms": "120",
            "turn_cache_read_input_tokens": "≥3",
            "turn_cache_write_input_tokens": "≥1"
        })
    );
    assert!(child["result"]["values"]
        .get("turn_total_tokens")
        .is_none());
    assert!(child["result"]["values"]
        .get("turn_estimated_output_tokens_per_second")
        .is_none());
    assert!(child["result"]["values"]
        .get("turn_output_tokens_per_second")
        .is_none());
    assert!(!child.to_string().contains("footer-child-record"));

    let repeated_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "footer-root-record"
            }),
        )
        .await;
    let (repeated, notifications) = client.read_until_response(repeated_id).await;
    assert!(notifications.is_empty());
    assert_eq!(repeated["result"]["values"], root["result"]["values"]);
    assert_eq!(
        controller.calls().turn_metrics_record_calls,
        vec![
            (
                session_id.to_string(),
                vec!["footer-root-record".to_string()]
            ),
            (
                session_id.to_string(),
                vec!["footer-child-record".to_string()]
            ),
            (
                session_id.to_string(),
                vec!["footer-root-record".to_string()]
            )
        ]
    );
    assert!(controller.calls().turn_metrics_page_calls.is_empty());
    assert!(controller.calls().attach_calls.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_turn_get_scopes_matching_record_ids_by_session() {
    let config = api_test_config();
    let scope = Scope::new_root(api_test_document(
        &config,
        json!({
            "turn_footer": [
                "{turn_input_tokens}",
                "{turn_output_tokens}",
                "{turn_total_tokens}"
            ]
        }),
    ));
    let first_session_id = "footer-shared-record-session-a";
    let second_session_id = "footer-shared-record-session-b";
    let first_scope = scope.fork();
    let second_scope = scope.fork();
    let first_meta = session_meta(first_session_id);
    let second_meta = session_meta(second_session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        first_meta.clone(),
        api_live_status(&first_meta, first_scope.id(), false, false, Some(0)),
        None,
    );
    controller.add_live(
        second_meta.clone(),
        api_live_status(&second_meta, second_scope.id(), false, false, Some(0)),
        None,
    );

    let mut first_record =
        api_turn_metrics_record("shared-record-id", None, "agent-first", "turn-first", true);
    first_record.totals.input_tokens.known_sum = 10;
    first_record.totals.output_tokens.known_sum = 2;
    controller.set_turn_metrics_records(first_session_id, Some(vec![first_record]));

    let mut second_record =
        api_turn_metrics_record("shared-record-id", None, "agent-second", "turn-second", true);
    second_record.totals.input_tokens.known_sum = 60;
    second_record.totals.output_tokens.known_sum = 20;
    controller.set_turn_metrics_records(second_session_id, Some(vec![second_record]));

    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let first_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": first_session_id,
                "record_id": "shared-record-id"
            }),
        )
        .await;
    let (first, notifications) = client.read_until_response(first_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        first["result"]["values"],
        json!({
            "turn_input_tokens": "10",
            "turn_output_tokens": "2",
            "turn_total_tokens": "12"
        })
    );

    let second_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": second_session_id,
                "record_id": "shared-record-id"
            }),
        )
        .await;
    let (second, notifications) = client.read_until_response(second_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        second["result"]["values"],
        json!({
            "turn_input_tokens": "60",
            "turn_output_tokens": "20",
            "turn_total_tokens": "80"
        })
    );
    assert_eq!(
        controller.calls().turn_metrics_record_calls,
        vec![
            (
                first_session_id.to_string(),
                vec!["shared-record-id".to_string()]
            ),
            (
                second_session_id.to_string(),
                vec!["shared-record-id".to_string()]
            )
        ]
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_turn_get_ignores_idless_and_validates_strict_params_before_reads() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "footer-input-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.set_turn_metrics_records(
        session_id,
        Some(vec![api_turn_metrics_record(
            "footer-input-record",
            None,
            "agent-root",
            "turn-root",
            true,
        )]),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let invalid = [
        json!(null),
        json!([]),
        json!([session_id, "footer-input-record"]),
        json!({}),
        json!({ "session_id": session_id }),
        json!({ "record_id": "footer-input-record" }),
        json!({ "session_id": null, "record_id": "footer-input-record" }),
        json!({ "session_id": session_id, "record_id": null }),
        json!({ "session_id": session_id, "record_id": 5 }),
        json!({
            "session_id": session_id,
            "record_id": "footer-input-record",
            "unexpected": "private-param"
        }),
    ];
    for params in invalid {
        let id = client.send_request("status.turn.get", params).await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_eq!(response["error"]["code"], -32602);
        assert_eq!(response["error"]["message"], "invalid params");
        assert!(!response.to_string().contains(session_id));
        assert!(!response.to_string().contains("private-param"));
    }
    assert!(controller.calls().live_status_calls.is_empty());
    assert!(controller.calls().turn_metrics_record_calls.is_empty());

    client
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "status.turn.get",
            "params": ["malformed", "without", "an", "id"]
        }))
        .await;
    let health_id = client.send_request("health", json!({})).await;
    let (health, notifications) = client.read_until_response(health_id).await;
    assert_eq!(health["result"]["status"], "ok");
    assert!(notifications.is_empty());
    assert!(controller.calls().turn_metrics_record_calls.is_empty());

    let valid_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "footer-input-record"
            }),
        )
        .await;
    let (valid, notifications) = client.read_until_response(valid_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        valid["result"]["template"],
        json!(rcode_protocol::DEFAULT_TURN_FOOTER_TEMPLATE)
    );
    assert_eq!(
        valid["result"]["values"],
        json!({
            "turn_input_tokens": "12",
            "turn_output_tokens": "7",
            "turn_cache_read_input_tokens": "≥3",
            "turn_duration_seconds": "0.12"
        })
    );
    assert!(valid["result"]["values"]
        .get("turn_estimated_output_tokens_per_second")
        .is_none());
    assert!(valid["result"]["values"]
        .get("turn_output_tokens_per_second")
        .is_none());
    assert_eq!(
        controller.calls().turn_metrics_record_calls,
        vec![(
            session_id.to_string(),
            vec!["footer-input-record".to_string()]
        )]
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_turn_get_empty_and_literal_templates_return_no_values() {
    for (index, template) in [
        ("empty", json!([])),
        (
            "literal",
            json!(["literal", "{{escaped}}", "{unknown}"]),
        ),
    ] {
        let config = api_test_config();
        let scope = Scope::new_root(api_test_document(
            &config,
            json!({ "turn_footer": template.clone() }),
        ));
        let session_id = format!("footer-{index}-session");
        let session_scope = scope.fork();
        let meta = session_meta(&session_id);
        let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
        controller.add_live(
            meta.clone(),
            api_live_status(&meta, session_scope.id(), false, false, Some(0)),
            None,
        );
        controller.set_turn_metrics_records(
            &session_id,
            Some(vec![api_turn_metrics_record(
                "footer-literal-record",
                None,
                "agent-root",
                "turn-root",
                true,
            )]),
        );
        scope
            .register_service::<dyn SessionController>(controller.clone())
            .expect("register session controller");
        let extension = Arc::new(FrontendDaemonExtension::new());
        extension.init(&scope).await.expect("init daemon");
        let addr = tcp_endpoint(extension.as_ref());
        let run_task = spawn_run(&extension, &scope);
        let mut client = tcp_client(addr).await;

        let id = client
            .send_request(
                "status.turn.get",
                json!({
                    "session_id": session_id,
                    "record_id": "footer-literal-record"
                }),
            )
            .await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_eq!(response["result"]["template"], template);
        assert_eq!(response["result"]["values"], json!({}));
        assert_eq!(
            controller.calls().turn_metrics_record_calls,
            vec![(
                session_id.clone(),
                vec!["footer-literal-record".to_string()]
            )],
            "empty and literal-only templates still resolve the exact requested record"
        );

        scope.request_shutdown();
        finish_run(run_task).await.expect("daemon shutdown");
    }
}

#[tokio::test]
async fn status_turn_get_fails_for_pending_unsupported_and_wrong_records() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    let cases = [
        ("unsupported", "record-unsupported"),
        ("pending", "record-pending"),
        ("wrong", "record-wrong"),
    ];
    for (label, _) in cases {
        let session_id = format!("footer-{label}-session");
        let session_scope = scope.fork();
        let meta = session_meta(&session_id);
        controller.add_live(
            meta.clone(),
            api_live_status(&meta, session_scope.id(), false, false, Some(0)),
            None,
        );
        match label {
            "pending" => controller.set_turn_metrics_records(&session_id, Some(Vec::new())),
            "wrong" => controller.set_turn_metrics_records(
                &session_id,
                Some(vec![api_turn_metrics_record(
                    "different-record",
                    None,
                    "agent-root",
                    "turn-root",
                    true,
                )]),
            ),
            _ => {}
        }
    }
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    for (label, requested_record) in cases {
        let session_id = format!("footer-{label}-session");
        let id = client
            .send_request(
                "status.turn.get",
                json!({
                    "session_id": session_id,
                    "record_id": requested_record
                }),
            )
            .await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_eq!(
            response["error"]["message"],
            "local daemon operation failed"
        );
        assert!(!response.to_string().contains(&session_id));
        assert!(!response.to_string().contains(requested_record));
        assert!(response.get("result").is_none());
    }
    assert_eq!(
        controller.calls().turn_metrics_record_calls,
        cases
            .iter()
            .map(|(label, record_id)| (
                format!("footer-{label}-session"),
                vec![(*record_id).to_string()]
            ))
            .collect::<Vec<_>>()
    );
    assert!(controller.calls().turn_metrics_page_calls.is_empty());
    assert!(controller.calls().attach_calls.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_turn_get_discards_records_after_live_scope_replacement() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "footer-scope-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.set_turn_metrics_records(
        session_id,
        Some(vec![api_turn_metrics_record(
            "footer-stale-record",
            None,
            "agent-root",
            "turn-root",
            true,
        )]),
    );
    let gate = TestDispatchGate::new();
    controller.gate_turn_metrics_record_read(Arc::clone(&gate));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "footer-stale-record"
            }),
        )
        .await;
    let entered = tokio::time::timeout(Duration::from_secs(5), gate.entered.acquire())
        .await
        .expect("exact metrics read timed out")
        .expect("test exact metrics read gate entered semaphore open");
    entered.forget();
    controller.set_live_scope(session_id, scope.fork().id());
    gate.proceed.add_permits(1);

    let (response, notifications) = client.read_until_response(id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        response["error"]["message"],
        "local daemon operation failed"
    );
    assert!(response.get("result").is_none());
    assert!(!response.to_string().contains(session_id));
    assert!(!response.to_string().contains("footer-stale-record"));
    assert_eq!(
        controller.calls().live_status_calls,
        vec![
            (session_id.to_string(), false),
            (session_id.to_string(), false)
        ]
    );
    assert_eq!(
        controller.calls().turn_metrics_record_calls,
        vec![(
            session_id.to_string(),
            vec!["footer-stale-record".to_string()]
        )]
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_turn_get_rejects_invalid_template_before_live_lookup() {
    let config = api_test_config();
    let scope = Scope::new_root(api_test_document(
        &config,
        json!({ "turn_footer": "private-invalid-template" }),
    ));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": "private-session",
                "record_id": "private-record"
            }),
        )
        .await;
    let (response, notifications) = client.read_until_response(id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        response["error"]["message"],
        "local daemon operation failed"
    );
    assert!(!response.to_string().contains("private-invalid-template"));
    assert!(controller.calls().live_status_calls.is_empty());
    assert!(controller.calls().turn_metrics_record_calls.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_turn_get_rejects_oversized_serialized_results() {
    let config = api_test_config();
    let oversized_template = "private-footer-marker".repeat(7_000);
    let scope = Scope::new_root(api_test_document(
        &config,
        json!({ "turn_footer": [oversized_template] }),
    ));
    let session_id = "footer-oversized-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.set_turn_metrics_records(
        session_id,
        Some(vec![api_turn_metrics_record(
            "footer-oversized-record",
            None,
            "agent-root",
            "turn-root",
            true,
        )]),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "footer-oversized-record"
            }),
        )
        .await;
    let (response, notifications) = client.read_until_response(id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        response["error"]["message"],
        "local daemon operation failed"
    );
    assert!(!response.to_string().contains("private-footer-marker"));
    assert!(!response.to_string().contains(session_id));
    assert_eq!(
        controller.calls().turn_metrics_record_calls,
        vec![(
            session_id.to_string(),
            vec!["footer-oversized-record".to_string()]
        )]
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn unknown_injected_transport_denies_local_methods_and_idless_attach() {
    let scope = Scope::new_root(document(&creator_config()));
    let controller = Arc::new(ApiTestController::new(scope.id(), vec![session_meta("stored-secret")]));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let (mut client, run_task) = creator_client(&scope).await;
    let methods = [
        ("session.stored.list", json!({})),
        ("session.attach", json!({ "session_id": "private-session-id" })),
        ("status.top.get", json!({ "session_id": "private-session-id" })),
        ("turn.metrics.list", json!({ "session_id": "private-session-id" })),
        (
            "status.turn.get",
            json!({
                "session_id": "private-session-id",
                "record_id": "private-record-id"
            }),
        ),
        ("status.bottom.get", json!({ "session_id": "private-session-id" })),
        ("status.top.watch", json!({ "session_id": "private-session-id" })),
        ("status.bottom.watch", json!({ "session_id": "private-session-id" })),
        ("status.top.unwatch", json!({ "session_id": "private-session-id" })),
        ("status.bottom.unwatch", json!({ "session_id": "private-session-id" })),
    ];
    for (method, params) in methods {
        let id = client.send_request(method, params).await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(response.get("error").is_some(), "{method} must be denied");
        let diagnostic = response["error"].to_string();
        assert!(!diagnostic.contains("private-session-id"));
        assert!(!diagnostic.contains("stored-secret"));
        assert!(notifications.is_empty());
    }
    let malformed_metrics = client
        .send_request(
            "turn.metrics.list",
            json!(["private-session-id", "cursor", 1]),
        )
        .await;
    let (malformed_error, notifications) = client.read_until_response(malformed_metrics).await;
    assert!(notifications.is_empty());
    assert_eq!(malformed_error["error"]["code"], -32000);
    assert_eq!(
        malformed_error["error"]["message"],
        "official local transport required",
        "the provenance gate precedes metrics parameter validation"
    );

    let malformed_turn_status = client
        .send_request("status.turn.get", json!(["private-session-id", "private-record-id"]))
        .await;
    let (malformed_turn_error, notifications) =
        client.read_until_response(malformed_turn_status).await;
    assert!(notifications.is_empty());
    assert_eq!(malformed_turn_error["error"]["code"], -32000);
    assert_eq!(
        malformed_turn_error["error"]["message"],
        "official local transport required",
        "the provenance gate precedes turn-status parameter validation"
    );
    let first = client
        .send_request(
            "status.top.get",
            json!({ "session_id": "first-private-id" }),
        )
        .await;
    let (first_error, _) = client.read_until_response(first).await;
    let second = client
        .send_request(
            "status.top.get",
            json!({ "session_id": "second-private-id" }),
        )
        .await;
    let (second_error, _) = client.read_until_response(second).await;
    assert_eq!(first_error["error"], second_error["error"]);

    client
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "session.attach",
            "params": { "session_id": "idless-private-id" }
        }))
        .await;
    client
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "turn.metrics.list",
            "params": { "session_id": "idless-private-id" }
        }))
        .await;

    client
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "status.turn.get",
            "params": ["private-session-id", "private-record-id"]
        }))
        .await;
    let health_id = client.send_request("health", json!({})).await;
    let (health, notifications) = client.read_until_response(health_id).await;
    assert_eq!(health["result"]["status"].as_str(), Some("ok"));
    assert!(
        notifications.is_empty(),
        "a denied ID-less attach must be dropped without a response"
    );
    let calls = controller.calls();
    assert_eq!(calls.stored_list_calls, 0);
    assert!(calls.attach_calls.is_empty());
    assert_eq!(calls.create_calls, 0);
    assert!(calls.live_status_calls.is_empty());
    assert_eq!(calls.active_list_calls, 0);
    assert!(calls.summary_calls.is_empty());
    assert!(calls.turn_metrics_page_calls.is_empty());
    assert!(calls.turn_metrics_record_calls.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("injected connection shutdown");
}

#[tokio::test]
async fn status_watch_fence_drops_queued_pre_ack_updates_and_unwatch_stops_later_updates() {
    let config = api_test_config();
    let frontend_cli = json!({
        "top_status_bar": ["{session}"],
        "status_bar": []
    });
    let scope = Scope::new_root(api_test_document(&config, frontend_cli));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    let target_scope = scope.fork();
    let target_meta = session_meta("fenced-session");
    controller.add_live(
        target_meta.clone(),
        api_live_status(&target_meta, target_scope.id(), false, false, Some(0)),
        None,
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let gate = TestDispatchGate::new();
    let next_status_read = controller.calls().live_status_calls.len() + 1;
    controller.gate_live_status_call(next_status_read, Arc::clone(&gate));
    let watch_id = client
        .send_request(
            "status.top.watch",
            json!({ "session_id": "fenced-session" }),
        )
        .await;
    let entered = tokio::time::timeout(Duration::from_secs(5), gate.entered.acquire())
        .await
        .expect("watch reached its gated scope read")
        .expect("test gate entered semaphore open");
    entered.forget();

    publish_scoped_status(&target_scope, "fenced-session", Some("before_fence")).await;
    gate.proceed.add_permits(1);
    let (watched, notifications) = client.read_until_response(watch_id).await;
    assert_eq!(watched["result"], json!({ "watching": true }));
    assert!(
        notifications.is_empty(),
        "no queued pre-fence update may precede the watch acknowledgement"
    );

    publish_scoped_status(&target_scope, "fenced-session", Some("after_fence")).await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut client).await;
    assert_eq!(notifications.len(), 1);
    assert_bar_notification(
        &notifications[0],
        "status.top.updated",
        Some("fenced-session"),
    );

    let unwatch_id = client
        .send_request(
            "status.top.unwatch",
            json!({ "session_id": "fenced-session" }),
        )
        .await;
    let (unwatched, notifications) = client.read_until_response(unwatch_id).await;
    assert_eq!(unwatched["result"], json!({ "watching": false }));
    assert!(notifications.is_empty());

    publish_scoped_status(&target_scope, "fenced-session", Some("after_unwatch")).await;
    assert!(
        drain_and_collect_health(extension.as_ref(), &scope, &mut client)
            .await
            .is_empty(),
        "no scoped hint may follow an acknowledged unwatch"
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_watch_routes_scoped_hints_and_fences_replaced_sessions() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    let old_a_scope = scope.fork();
    let b_scope = scope.fork();
    for (session_id, session_scope) in [("session-a", &old_a_scope), ("session-b", &b_scope)] {
        let meta = session_meta(session_id);
        controller.add_live(
            meta.clone(),
            api_live_status(&meta, session_scope.id(), false, false, Some(0)),
            None,
        );
    }
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut watcher = tcp_client(addr).await;

    for (method, session_id) in [
        ("status.top.watch", "session-a"),
        ("status.bottom.watch", "session-a"),
        ("status.top.watch", "session-b"),
    ] {
        let id = watcher
            .send_request(method, json!({ "session_id": session_id }))
            .await;
        let (response, notifications) = watcher.read_until_response(id).await;
        assert_eq!(response["result"], json!({ "watching": true }));
        assert!(notifications.is_empty(), "watch acknowledgement is not a snapshot");
    }

    let chunk = LlmResponseChunkEvent {
        session_id: SessionId::new("session-a"),
        agent_id: AgentId::new("agent-watch"),
        llm_call_id: None,
        turn_id: TurnId::new("turn-watch"),
        delta: "conversation-secret".to_string(),
    };
    old_a_scope
        .event_bus()
        .publish(
            &topics::LLM_RESPONSE_CHUNK,
            &old_a_scope,
            "status_api_test",
            None,
            chunk,
        )
        .await
        .expect("publish conversation event");
    publish_scoped_status(&old_a_scope, "session-a", Some("activity")).await;
    publish_scoped_status(&b_scope, "session-b", Some("activity")).await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut watcher).await;
    assert_eq!(notifications.len(), 3, "only the authorized bar pairs receive hints");
    assert_top_and_bottom_hints(&notifications[..2], "session-a");
    assert_bar_notification(&notifications[2], "status.top.updated", Some("session-b"));
    assert!(
        notifications.iter().all(|notification| {
            !matches!(
                notification["method"].as_str(),
                Some("turn.chunk" | "tool.event" | "subagent.event" | "session.created" | "session.closed")
            )
        }),
        "a status watch is not a conversation subscription"
    );

    let new_a_scope = scope.fork();
    controller.set_live_scope("session-a", new_a_scope.id());
    for method in ["status.top.watch", "status.bottom.watch"] {
        let id = watcher
            .send_request(method, json!({ "session_id": "session-a" }))
            .await;
        let (response, notifications) = watcher.read_until_response(id).await;
        assert_eq!(response["result"], json!({ "watching": true }));
        assert!(notifications.is_empty());
    }

    old_a_scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &old_a_scope,
            "status_api_test",
            None,
            SessionCreatedEvent {
                meta: session_meta("session-a"),
                scope_id: new_a_scope.id(),
            },
        )
        .await
        .expect("publish created event with spoofed payload scope");
    publish_scoped_status(&b_scope, "session-b", Some("barrier")).await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut watcher).await;
    assert_eq!(notifications.len(), 1);
    assert_bar_notification(&notifications[0], "status.top.updated", Some("session-b"));

    publish_scoped_close(&old_a_scope, "session-a").await;
    publish_scoped_status(&old_a_scope, "session-a", Some("stale")).await;
    publish_scoped_status(&b_scope, "session-b", Some("barrier")).await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut watcher).await;
    assert_eq!(notifications.len(), 1);
    assert_bar_notification(&notifications[0], "status.top.updated", Some("session-b"));

    publish_scoped_status(&new_a_scope, "session-a", Some("current")).await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut watcher).await;
    assert_eq!(notifications.len(), 2);
    assert_top_and_bottom_hints(&notifications, "session-a");

    let unwatch_id = watcher
        .send_request(
            "status.top.unwatch",
            json!({ "session_id": "session-a" }),
        )
        .await;
    let (unwatch, notifications) = watcher.read_until_response(unwatch_id).await;
    assert_eq!(unwatch["result"], json!({ "watching": false }));
    assert!(notifications.is_empty());
    publish_scoped_status(&new_a_scope, "session-a", Some("after-unwatch")).await;
    publish_scoped_status(&b_scope, "session-b", Some("barrier")).await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut watcher).await;
    assert_eq!(notifications.len(), 2);
    assert_bar_notification(&notifications[0], "status.bottom.updated", Some("session-a"));
    assert_bar_notification(&notifications[1], "status.top.updated", Some("session-b"));

    controller.remove_live("session-a");
    let calls_before_unwatch = controller.calls().live_status_calls.len();
    let unwatch_id = watcher
        .send_request(
            "status.bottom.unwatch",
            json!({ "session_id": "session-a" }),
        )
        .await;
    let (unwatch, notifications) = watcher.read_until_response(unwatch_id).await;
    assert_eq!(unwatch["result"], json!({ "watching": false }));
    assert!(notifications.is_empty());
    assert_eq!(
        controller.calls().live_status_calls.len(),
        calls_before_unwatch,
        "unwatch remains available after the target is no longer live"
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_watch_capacity_does_not_evict_active_pairs() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    let mut session_scopes = Vec::new();
    for index in 0..65 {
        let session_scope = scope.fork();
        let session_id = format!("session-{index:03}");
        let meta = session_meta(&session_id);
        controller.add_live(
            meta.clone(),
            api_live_status(&meta, session_scope.id(), false, false, Some(0)),
            None,
        );
        session_scopes.push(session_scope);
    }
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    for index in 0..64 {
        let method = if index < 32 {
            "status.top.watch"
        } else {
            "status.bottom.watch"
        };
        let id = client
            .send_request(
                method,
                json!({ "session_id": format!("session-{index:03}") }),
            )
            .await;
        let (response, notifications) = client.read_until_response(id).await;
        assert_eq!(response["result"], json!({ "watching": true }));
        assert!(notifications.is_empty());
    }
    let overflow_id = client
        .send_request(
            "status.top.watch",
            json!({ "session_id": "session-064" }),
        )
        .await;
    let (overflow, notifications) = client.read_until_response(overflow_id).await;
    assert!(overflow.get("error").is_some());
    assert!(!overflow["error"]
        .to_string()
        .contains("session-064"));
    assert!(notifications.is_empty());

    let repeat_id = client
        .send_request(
            "status.top.watch",
            json!({ "session_id": "session-000" }),
        )
        .await;
    let (repeat, notifications) = client.read_until_response(repeat_id).await;
    assert_eq!(repeat["result"], json!({ "watching": true }));
    assert!(notifications.is_empty());
    publish_scoped_status(&session_scopes[0], "session-000", Some("still-watched")).await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut client).await;
    assert_eq!(notifications.len(), 1);
    assert_bar_notification(&notifications[0], "status.top.updated", Some("session-000"));

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_updates_keep_legacy_and_watch_delivery_independent() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut ordinary = tcp_client(addr).await;
    let session_id = ordinary.create_session("ordinary").await;

    publish_scoped_status(&scope, &session_id, Some("canonical-only")).await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut ordinary).await;
    assert_eq!(notifications.len(), 1);
    assert_status_notification(&notifications[0], Some(&session_id), Some("canonical-only"));

    let mut status_only = tcp_client(addr).await;
    let watch_id = status_only
        .send_request(
            "status.top.watch",
            json!({ "session_id": session_id.as_str() }),
        )
        .await;
    let (watch, notifications) = status_only.read_until_response(watch_id).await;
    assert_eq!(watch["result"], json!({ "watching": true }));
    assert!(notifications.is_empty());

    publish_scoped_status(&scope, &session_id, Some("both-paths")).await;
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain observer events");
    let ordinary_notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut ordinary).await;
    assert_eq!(ordinary_notifications.len(), 1);
    assert_status_notification(
        &ordinary_notifications[0],
        Some(&session_id),
        Some("both-paths"),
    );
    let watch_notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut status_only).await;
    assert_eq!(watch_notifications.len(), 1);
    assert_bar_notification(
        &watch_notifications[0],
        "status.top.updated",
        Some(&session_id),
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn busy_session_close_refreshes_ordinary_targets_without_bar_demand() {
    let config = api_test_config();
    let frontend_cli = json!({
        "top_status_bar": ["{session}"],
        "status_bar": ["{session}"]
    });
    let scope = Scope::new_root(api_test_document(&config, frontend_cli));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    let a_scope = scope.fork();
    let a_meta = session_meta("session-a");
    controller.add_live(
        a_meta.clone(),
        api_live_status(&a_meta, a_scope.id(), true, false, Some(0)),
        None,
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let target_id = client.create_session("background-target").await;

    for method in ["status.top.watch", "status.bottom.watch"] {
        let id = client
            .send_request(method, json!({ "session_id": target_id.as_str() }))
            .await;
        let (response, notifications) = client.read_until_response(id).await;
        assert_eq!(response["result"], json!({ "watching": true }));
        assert!(notifications.is_empty());
    }

    controller.remove_live("session-a");
    publish_scoped_close(&a_scope, "session-a").await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut client).await;
    assert_eq!(notifications.len(), 1);
    assert_status_notification(&notifications[0], Some(&target_id), None);
    assert_eq!(notifications[0]["method"], "status.updated");

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn background_busy_derivative_targets_only_selected_bar() {
    let config = api_test_config();
    let frontend_cli = json!({
        "top_status_bar": ["{session}"],
        "status_bar": ["{background_busy}"]
    });
    let scope = Scope::new_root(api_test_document(&config, frontend_cli));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    let a_scope = scope.fork();
    let a_meta = session_meta("session-a");
    controller.add_live(
        a_meta.clone(),
        api_live_status(&a_meta, a_scope.id(), true, false, Some(1)),
        None,
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let target_id = client.create_session("background-target").await;

    for method in ["status.top.watch", "status.bottom.watch"] {
        let id = client
            .send_request(method, json!({ "session_id": target_id.as_str() }))
            .await;
        let (response, notifications) = client.read_until_response(id).await;
        assert_eq!(response["result"], json!({ "watching": true }));
        assert!(notifications.is_empty());
    }

    publish_scoped_status(&a_scope, "session-a", Some("session_state")).await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut client).await;
    assert_eq!(notifications.len(), 2);
    let legacy = notifications
        .iter()
        .find(|notification| notification["method"] == "status.updated")
        .expect("ordinary target receives its canonical refresh");
    assert_status_notification(legacy, Some(&target_id), None);
    let bottom = notifications
        .iter()
        .find(|notification| notification["method"] == "status.bottom.updated")
        .expect("selected bottom demand receives its derived hint");
    assert_bar_notification(bottom, "status.bottom.updated", Some(&target_id));
    assert!(!notifications
        .iter()
        .any(|notification| notification["method"] == "status.top.updated"));
    assert!(notifications.iter().all(|notification| {
        notification["params"]["session_id"].as_str() == Some(target_id.as_str())
    }));

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn replaced_background_close_preserves_legacy_refresh_without_bar_hint() {
    let config = api_test_config();
    let frontend_cli = json!({
        "top_status_bar": [],
        "status_bar": ["{background_busy}"]
    });
    let scope = Scope::new_root(api_test_document(&config, frontend_cli));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    let old_a_scope = scope.fork();
    let a_meta = session_meta("session-a");
    controller.add_live(
        a_meta.clone(),
        api_live_status(&a_meta, old_a_scope.id(), true, false, Some(1)),
        None,
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let target_id = client.create_session("background-target").await;

    let watch_id = client
        .send_request(
            "status.bottom.watch",
            json!({ "session_id": target_id.as_str() }),
        )
        .await;
    let (watched, notifications) = client.read_until_response(watch_id).await;
    assert_eq!(watched["result"], json!({ "watching": true }));
    assert!(notifications.is_empty());

    let new_a_scope = scope.fork();
    controller.set_live_scope("session-a", new_a_scope.id());
    publish_scoped_close(&old_a_scope, "session-a").await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut client).await;
    assert_eq!(
        notifications.len(),
        1,
        "the stale close still refreshes the ordinary B subscriber but adds no bar hint"
    );
    assert_status_notification(&notifications[0], Some(&target_id), None);
    assert!(!notifications
        .iter()
        .any(|notification| notification["method"] == "status.bottom.updated"));

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn global_status_hints_coalesce_and_live_count_invalidates_once() {
    let config = api_test_config();
    let frontend_cli = json!({
        "top_status_bar": ["{live_session_count}"],
        "status_bar": ["{live_session_count}"]
    });
    let scope = Scope::new_root(api_test_document(&config, frontend_cli));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    let a_scope = scope.fork();
    let b_scope = scope.fork();
    for (session_id, session_scope) in [("session-a", &a_scope), ("session-b", &b_scope)] {
        let meta = session_meta(session_id);
        controller.add_live(
            meta.clone(),
            api_live_status(&meta, session_scope.id(), false, false, Some(0)),
            None,
        );
    }
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    for (method, session_id) in [
        ("status.top.watch", "session-a"),
        ("status.top.watch", "session-b"),
        ("status.bottom.watch", "session-a"),
        ("status.bottom.watch", "session-b"),
    ] {
        let id = client
            .send_request(method, json!({ "session_id": session_id }))
            .await;
        let (response, notifications) = client.read_until_response(id).await;
        assert_eq!(response["result"], json!({ "watching": true }));
        assert!(notifications.is_empty());
    }

    scope
        .event_bus()
        .publish(
            &TOPIC_CONFIG_RELOADED,
            &scope,
            "status_api_test",
            None,
            ConfigReloadedEvent {
                previous_version: 1,
                new_version: 2,
                changed_sections: Vec::new(),
            },
        )
        .await
        .expect("publish config reload");
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut client).await;
    let top_hints: Vec<_> = notifications
        .iter()
        .filter(|notification| notification["method"] == "status.top.updated")
        .collect();
    let bottom_hints: Vec<_> = notifications
        .iter()
        .filter(|notification| notification["method"] == "status.bottom.updated")
        .collect();
    assert_eq!(top_hints.len(), 1, "global top hint is coalesced per connection");
    assert_eq!(
        bottom_hints.len(),
        1,
        "global bottom hint is coalesced per connection"
    );
    assert_bar_notification(top_hints[0], "status.top.updated", None);
    assert_bar_notification(bottom_hints[0], "status.bottom.updated", None);

    publish_global_status(&scope, Some("live_session_count")).await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut client).await;
    let legacy_updates: Vec<_> = notifications
        .iter()
        .filter(|notification| notification["method"] == "status.updated")
        .collect();
    assert_eq!(
        legacy_updates.len(),
        1,
        "legacy global invalidation is delivered once, not once per watched pair"
    );
    assert_status_notification(legacy_updates[0], None, Some("live_session_count"));
    assert_eq!(
        notifications.len(),
        1,
        "live_session_count preserves only the single legacy update, with no bar hints"
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

// --- DMN-API-03 / DMN-ACC-15: status update scope and subscription fence ---

#[tokio::test]
async fn status_updates_are_scoped_and_not_replayed() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    scope
        .register_service::<dyn SessionController>(Arc::new(MockController::default()))
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);

    let mut alpha = tcp_client(addr).await;
    let mut beta = tcp_client(addr).await;
    assert_eq!(beta.health().await["result"]["status"].as_str(), Some("ok"));
    let mut gamma = tcp_client(addr).await;
    assert_eq!(gamma.health().await["result"]["status"].as_str(), Some("ok"));
    let alpha_session = alpha.create_session("alpha").await;
    let beta_session_id = SessionId::new("session-2");
    assert_eq!(alpha_session, "session-1");

    scope
        .event_bus()
        .publish(
            &topics::STATUS_BAR_UPDATED,
            &scope,
            "status_test",
            None,
            StatusBarUpdatedEvent {
                session_id: Some(beta_session_id.clone()),
                key: Some("stale".to_string()),
            },
        )
        .await
        .expect("publish pre-subscription status update");

    scope
        .event_bus()
        .publish(
            &topics::SESSION_METADATA_UPDATED,
            &scope,
            "status_test",
            None,
            SessionMetadataUpdatedEvent {
                meta: session_meta(&beta_session_id.0),
            },
        )
        .await
        .expect("publish pre-subscription metadata update");
    scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_STARTED,
            &scope,
            "status_test",
            None,
            TurnStartedEvent {
                session_id: beta_session_id.clone(),
                agent_id: AgentId::new("agent-status"),
                turn_id: TurnId::new("turn-stale"),
                config_version: 1,
            },
        )
        .await
        .expect("publish pre-subscription turn start");
    scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_COMPLETED,
            &scope,
            "status_test",
            None,
            TurnCompletedEvent {
                session_id: beta_session_id.clone(),
                agent_id: AgentId::new("agent-status"),
                turn_id: TurnId::new("turn-stale"),
                status: TurnCompletionStatus::Completed,
                final_content: None,
                error: None,
                total_usage: TokenUsage::default(),
                turn_metrics: None,
            },
        )
        .await
        .expect("publish pre-subscription turn completion");
    let beta_session = beta.create_session("beta").await;
    assert_eq!(beta_session, beta_session_id.0);

    scope
        .event_bus()
        .publish(
            &topics::STATUS_BAR_UPDATED,
            &scope,
            "status_test",
            None,
            StatusBarUpdatedEvent {
                session_id: Some(beta_session_id),
                key: Some("live".to_string()),
            },
        )
        .await
        .expect("publish live scoped status update");
    scope
        .event_bus()
        .publish(
            &topics::STATUS_BAR_UPDATED,
            &scope,
            "status_test",
            None,
            StatusBarUpdatedEvent {
                session_id: None,
                key: Some("live_session_count".to_string()),
            },
        )
        .await
        .expect("publish global status update");

    let (alpha_barrier, alpha_preceding) = alpha.read_until_status_key("live_session_count").await;
    let (beta_barrier, beta_preceding) = beta.read_until_status_key("live_session_count").await;
    let (gamma_barrier, gamma_preceding) = gamma.read_until_status_key("live_session_count").await;
    assert_status_notification(&alpha_barrier, None, Some("live_session_count"));
    assert_status_notification(&beta_barrier, None, Some("live_session_count"));
    assert_status_notification(&gamma_barrier, None, Some("live_session_count"));
    assert!(find_status_notification(&beta_preceding, Some("session-2"), Some("live")).is_some());
    assert!(find_status_notification(&beta_preceding, Some("session-2"), Some("stale")).is_none());
    assert!(find_status_notification(&alpha_preceding, Some("session-2"), Some("live")).is_none());
    assert!(find_status_notification(&alpha_preceding, Some("session-2"), Some("stale")).is_none());
    assert!(find_status_notification(&beta_preceding, Some("session-2"), None).is_none());
    assert!(find_status_notification(&gamma_preceding, Some("session-2"), Some("live")).is_none());
    assert!(find_status_notification(&gamma_preceding, Some("session-2"), Some("stale")).is_none());
    assert!(find_status_notification(&gamma_preceding, Some("session-2"), None).is_none());

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn status_refreshes_follow_metadata_turn_and_config_events() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    scope
        .register_service::<dyn SessionController>(Arc::new(MockController::default()))
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let session_id = client.create_session("status-refresh").await;

    scope
        .event_bus()
        .publish(
            &topics::SESSION_METADATA_UPDATED,
            &scope,
            "status_test",
            None,
            SessionMetadataUpdatedEvent {
                meta: session_meta(&session_id),
            },
        )
        .await
        .expect("publish metadata update");
    assert_status_notification(
        &client.read_next_frame().await,
        Some(&session_id),
        None,
    );

    scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_STARTED,
            &scope,
            "status_test",
            None,
            TurnStartedEvent {
                session_id: SessionId::new(session_id.clone()),
                agent_id: AgentId::new("agent-status"),
                turn_id: TurnId::new("turn-status"),
                config_version: 1,
            },
        )
        .await
        .expect("publish turn start");
    assert_status_notification(
        &client.read_next_frame().await,
        Some(&session_id),
        None,
    );
    let mut turn_submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("subscribe to turn submissions");
    let turn_request = client
        .send_request(
            "turn.submit",
            json!({ "session_id": session_id.clone(), "input": "completion-order" }),
        )
        .await;
    let submitted = tokio::time::timeout(Duration::from_secs(5), turn_submitted.recv())
        .await
        .expect("turn submission event timed out")
        .expect("turn submission event stream closed");
    let turn_id = submitted.payload.turn_id.clone();

    scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_COMPLETED,
            &scope,
            "status_test",
            None,
            TurnCompletedEvent {
                session_id: SessionId::new(session_id.clone()),
                agent_id: AgentId::new("agent-status"),
                turn_id,
                status: TurnCompletionStatus::Completed,
                final_content: None,
                error: None,
                total_usage: TokenUsage::default(),
                turn_metrics: None,
            },
        )
        .await
        .expect("publish turn completion");
    let (response, notifications) = client.read_until_response(turn_request).await;
    assert_eq!(response["result"]["status"].as_str(), Some("completed"));
    assert!(notifications
        .iter()
        .all(|frame| frame["method"].as_str() != Some("status.updated")));
    assert_status_notification(
        &client.read_next_frame().await,
        Some(&session_id),
        None,
    );

    scope
        .event_bus()
        .publish(
            &TOPIC_CONFIG_RELOADED,
            &scope,
            "status_test",
            None,
            ConfigReloadedEvent {
                previous_version: 1,
                new_version: 2,
                changed_sections: Vec::new(),
            },
        )
        .await
        .expect("publish config reload");
    assert_status_notification(&client.read_next_frame().await, None, None);

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// --- DMN-ACC-06: bounded slow-client lifecycle loss + session.list resync ---

#[tokio::test]
async fn slow_session_notifications_are_dropped_and_session_list_resyncs() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        max_connections: 1,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let scope = Scope::new_root(document(&config));
    scope
        .register_service::<dyn SessionController>(Arc::new(MockController::default()))
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    let (client_stream, server_stream) = tokio::io::duplex(64);
    let (server_reader, server_writer) = tokio::io::split(server_stream);
    let serve_extension = Arc::clone(&extension);
    let serve_scope = scope.clone();
    let serve_task = spawn_gracefully(&extension, &scope, async move {
        serve_extension
            .serve_stdio_for_test(serve_scope, server_reader, server_writer)
            .await
    });
    let (client_reader, client_writer) = tokio::io::split(client_stream);
    let mut client = JsonClient::new(client_reader, client_writer);

    let session_id = client.create_session("slow").await;
    let meta = session_meta(&session_id);
    let published = 1024usize;
    for _ in 0..published {
        scope
            .event_bus()
            .publish(
                &topics::SESSION_CREATED,
                &scope,
                "test",
                None,
                SessionCreatedEvent {
                    meta: meta.clone(),
                    scope_id: scope.id(),
                },
            )
            .await
            .expect("publish session.created");
    }

    // The client only starts reading now; the daemon must have bounded / dropped the backlog
    // instead of unboundedly buffering it, and `session.list` must still resynchronize.
    let list_id = client.send_request("session.list", json!({})).await;
    let (list, notifications) = client.read_until_response(list_id).await;
    let sessions = list["result"].as_array().expect("session list array");
    assert!(
        sessions
            .iter()
            .any(|session| session["session_id"].as_str() == Some(session_id.as_str())),
        "session.list must resynchronize after slow-client loss"
    );
    let delivered = notifications
        .iter()
        .filter(|notification| notification["method"].as_str() == Some("session.created"))
        .count();
    assert!(
        delivered < published,
        "slow-client lifecycle buffering must be bounded (delivered {delivered} of {published})"
    );

    drop(client);
    scope.request_shutdown();
    finish_run(serve_task).await.expect("stdio connection shutdown");
}

// --- DMN-ACC-06 / DMN-DEC-05: receipt-attributed creator notification ---

fn creator_config() -> DaemonConfig {
    DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    }
}

#[tokio::test]
async fn creator_notification_follows_the_success_response_and_matches_the_receipt() {
    let scope = Scope::new_root(document(&creator_config()));
    scope
        .register_service::<dyn SessionController>(ReceiptController::publishing(
            &scope,
            ReceiptMode::Exact,
        ))
        .expect("register session controller");
    let (mut client, run_task) = creator_client(&scope).await;

    let id = client
        .send_request("session.create", json!({ "title": "creator" }))
        .await;
    let response = client.read_next_frame().await;
    assert_eq!(response["id"], json!(id), "the success response must come first");
    let session_id = response["result"]["session_id"]
        .as_str()
        .expect("created session id")
        .to_string();
    let notification = client.read_next_frame().await;
    assert_session_notification(&notification, "session.created", &session_id);
    let status = client.read_next_frame().await;
    assert_status_notification(&status, Some(&session_id), None);
    client.assert_no_frame_for(Duration::from_millis(100)).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn creator_notification_is_suppressed_without_a_receipt() {
    let scope = Scope::new_root(document(&creator_config()));
    scope
        .register_service::<dyn SessionController>(ReceiptController::publishing(
            &scope,
            ReceiptMode::None,
        ))
        .expect("register session controller");
    let (mut client, run_task) = creator_client(&scope).await;

    let id = client
        .send_request("session.create", json!({ "title": "no-receipt" }))
        .await;
    let response = client.read_next_frame().await;
    assert_eq!(response["id"], json!(id));
    assert!(response["result"]["session_id"].is_string());
    client.assert_no_frame_for(Duration::from_millis(100)).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn creator_notification_requires_the_exact_in_window_event_id() {
    let scope = Scope::new_root(document(&creator_config()));
    scope
        .register_service::<dyn SessionController>(ReceiptController::publishing(
            &scope,
            ReceiptMode::Wrong,
        ))
        .expect("register session controller");
    let (mut client, run_task) = creator_client(&scope).await;

    let id = client
        .send_request("session.create", json!({ "title": "wrong-receipt" }))
        .await;
    let response = client.read_next_frame().await;
    assert_eq!(response["id"], json!(id));
    assert!(response["result"]["session_id"].is_string());
    client.assert_no_frame_for(Duration::from_millis(100)).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn creator_notification_never_replays_a_pre_window_event() {
    let scope = Scope::new_root(document(&creator_config()));
    let (mut client, run_task) = creator_client(&scope).await;
    // The connection's lifecycle observer is open before the request. This event is published
    // in the connection's pre-window backlog, and the controller's receipt names its exact ID.
    let stale_event = scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &scope,
            "test",
            None,
            SessionCreatedEvent {
                meta: session_meta("session-old"),
                scope_id: scope.id(),
            },
        )
        .await
        .expect("publish pre-window session.created");
    scope
        .register_service::<dyn SessionController>(ReceiptController::stale_receipt(
            &scope,
            "session-old",
            stale_event,
        ))
        .expect("register session controller");

    let id = client
        .send_request("session.create", json!({ "title": "old-receipt" }))
        .await;
    let response = client.read_next_frame().await;
    assert_eq!(response["id"], json!(id));
    assert_eq!(
        response["result"]["session_id"].as_str(),
        Some("session-old"),
        "the controller reuses the pre-window session id"
    );
    client.assert_no_frame_for(Duration::from_millis(100)).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn creator_notification_is_suppressed_for_an_event_published_after_close() {
    let scope = Scope::new_root(document(&creator_config()));
    let (mut client, run_task) = creator_client(&scope).await;
    // Learn the next bus-local ID; the session subscription consumes one private marker ID
    // before the controller-named event is published.
    let warmup = scope
        .event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            &scope,
            "test",
            None,
            SessionClosedEvent {
                session_id: SessionId::new("unrelated"),
                reason: "warmup".to_string(),
            },
        )
        .await
        .expect("publish warmup event");
    let expected_id = warmup + 2;
    scope
        .register_service::<dyn SessionController>(ReceiptController::future_receipt(
            &scope,
            expected_id,
        ))
        .expect("register session controller");

    let id = client
        .send_request("session.create", json!({ "title": "late-receipt" }))
        .await;
    let response = client.read_next_frame().await;
    assert_eq!(response["id"], json!(id));
    let session_id = response["result"]["session_id"]
        .as_str()
        .expect("created session id")
        .to_string();
    // The controller receipt names this event, but it is published only after the window closed.
    let published = scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &scope,
            "test",
            None,
            SessionCreatedEvent {
                meta: session_meta(&session_id),
                scope_id: scope.id(),
            },
        )
        .await
        .expect("publish late session.created");
    assert_eq!(published, expected_id);
    let status = client.read_next_frame().await;
    assert_status_notification(&status, Some(&session_id), None);
    client.assert_no_frame_for(Duration::from_millis(100)).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn failed_create_closes_the_window_without_a_creator_notification() {
    let scope = Scope::new_root(document(&creator_config()));
    scope
        .register_service::<dyn SessionController>(ReceiptController::failing(&scope))
        .expect("register session controller");
    let (mut client, run_task) = creator_client(&scope).await;

    let id = client
        .send_request("session.create", json!({ "title": "failure" }))
        .await;
    let response = client.read_next_frame().await;
    assert_eq!(response["id"], json!(id));
    assert_eq!(response["error"]["code"], json!(-32000));
    client.assert_no_frame_for(Duration::from_millis(100)).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn overlapping_create_windows_attribute_each_notification_by_receipt() {
    let scope = Scope::new_root(document(&creator_config()));
    scope
        .register_service::<dyn SessionController>(ReceiptController::publishing(
            &scope,
            ReceiptMode::Exact,
        ))
        .expect("register session controller");
    let (mut client, run_task) = creator_client(&scope).await;

    let first_id = client
        .send_request("session.create", json!({ "title": "first" }))
        .await;
    let second_id = client
        .send_request("session.create", json!({ "title": "second" }))
        .await;

    let mut frames = Vec::new();
    for _ in 0..6 {
        frames.push(client.read_next_frame().await);
    }

    let mut responses = Vec::new();
    let mut notifications = Vec::new();
    let mut status_notifications = Vec::new();
    for (index, frame) in frames.iter().enumerate() {
        if let Some(request_id) = frame["id"].as_u64() {
            let session_id = frame["result"]["session_id"]
                .as_str()
                .unwrap_or_else(|| panic!("create response missing session id: {frame}"))
                .to_string();
            responses.push((index, request_id, session_id));
        } else {
            let session_id = frame["params"]["session_id"]
                .as_str()
                .unwrap_or_else(|| panic!("creator notification missing session id: {frame}"))
                .to_string();
            match frame["method"].as_str() {
                Some("session.created") => {
                    assert_session_notification(frame, "session.created", &session_id);
                    notifications.push((index, session_id));
                }
                Some("status.updated") => {
                    assert_status_notification(frame, Some(&session_id), None);
                    status_notifications.push((index, session_id));
                }
                _ => panic!("unexpected notification: {frame}"),
            }
        }
    }
    assert_eq!(responses.len(), 2, "both creates must respond: {frames:?}");
    assert_eq!(
        notifications.len(),
        2,
        "each create must yield one own notification: {frames:?}"
    );
    assert_eq!(
        status_notifications.len(),
        2,
        "each attributed creator notification must be followed by one status refresh: {frames:?}"
    );
    let response_ids: Vec<u64> = responses.iter().map(|(_, id, _)| *id).collect();
    assert!(response_ids.contains(&first_id));
    assert!(response_ids.contains(&second_id));
    for (response_index, _, session_id) in &responses {
        let mut matching = notifications
            .iter()
            .filter(|(_, notification_session)| notification_session == session_id);
        let (notification_index, _) = matching
            .next()
            .unwrap_or_else(|| panic!("missing creator notification for {session_id}"));
        assert!(
            matching.next().is_none(),
            "duplicate creator notification for {session_id}: {frames:?}"
        );
        assert!(
            notification_index > response_index,
            "creator notification for {session_id} must follow its response: {frames:?}"
        );
        let mut matching_status = status_notifications
            .iter()
            .filter(|(_, status_session)| status_session == session_id);
        let (status_index, _) = matching_status
            .next()
            .unwrap_or_else(|| panic!("missing creator status update for {session_id}"));
        assert!(
            matching_status.next().is_none(),
            "duplicate creator status update for {session_id}: {frames:?}"
        );
        assert!(
            status_index > notification_index,
            "creator status update for {session_id} must follow session.created: {frames:?}"
        );
    }
    client.assert_no_frame_for(Duration::from_millis(100)).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// --- DMN-ACC-10 / DMN-DEC-06: schema/default-normalized transport equivalence ---

#[test]
fn transport_comparator_normalizes_absent_sections_and_serde_unknowns() {
    let path = transport_path();
    let absent = ConfigDocument::new();
    let shared_only = ConfigDocument::from_iter([(
        "frontend".to_string(),
        json!({"top_status_bar": ["{session}"]}),
    )]);
    assert!(
        crate::transport_comparator(&absent, &shared_only, &path)
            .expect("a shared-only frontend normalizes to the default daemon transport"),
        "shared frontend fields without a daemon child must not change transport equivalence"
    );


    let mut default_section = serde_json::to_value(DaemonConfig::default())
        .expect("serialize default daemon config")
        .as_object()
        .cloned()
        .expect("default daemon config object");
    default_section.insert(
        "transport".to_string(),
        json!({
            "port": 7878,
            "type": "tcp_loopback",
            "future_transport_field": { "ignored": true },
        }),
    );
    default_section.insert("future_section_field".to_string(), json!("ignored"));
    let explicit_default = raw_daemon_document(Value::Object(default_section));
    assert!(
        crate::transport_comparator(&absent, &explicit_default, &path)
            .expect("absent section normalizes to the default transport"),
        "an absent section and an explicit default-valued section must be restart-equivalent"
    );

    let other_transport = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 7879 },
        ..DaemonConfig::default()
    };
    assert!(
        !crate::transport_comparator(&absent, &document(&other_transport), &path)
            .expect("valid transports compare"),
        "a different typed transport must be restart-pending"
    );

    let mut missing_transport = serde_json::to_value(DaemonConfig::default())
        .expect("serialize default daemon config");
    missing_transport
        .as_object_mut()
        .expect("daemon config object")
        .remove("transport");
    let missing_transport_root = raw_daemon_document(missing_transport);
    assert!(
        crate::transport_comparator(&absent, &missing_transport_root, &path).is_err(),
        "a present section without transport is a schema error, not an implicit default"
    );

    let mut invalid_transport = serde_json::to_value(DaemonConfig::default())
        .expect("serialize default daemon config");
    invalid_transport["transport"] = json!({ "type": "tcp_loopback", "port": "not-a-port" });
    let invalid_transport_root = raw_daemon_document(invalid_transport);
    assert!(
        crate::transport_comparator(&absent, &invalid_transport_root, &path).is_err(),
        "an invalid transport schema must fail comparison"
    );
    for field in [
        "max_connections",
        "max_frame_bytes",
        "max_requests_per_second",
        "max_request_burst",
    ] {
        let mut incomplete = serde_json::to_value(DaemonConfig::default())
            .expect("serialize default daemon config");
        incomplete
            .as_object_mut()
            .expect("daemon config object")
            .remove(field);
        assert!(
            crate::transport_comparator(&absent, &raw_daemon_document(incomplete), &path)
                .is_err(),
            "a present daemon child missing {field} must fail schema comparison"
        );
    }
}

#[cfg(unix)]
#[test]
fn transport_comparator_compares_unix_paths_lexically_without_io() {
    let path = transport_path();
    let directory = tempfile::tempdir().expect("unique tempdir");
    let active_path = directory.path().join("daemon.sock");
    let equivalent_path = std::path::PathBuf::from(format!(
        "{}//daemon.sock//",
        directory.path().display()
    ));
    let alias_path = directory.path().join("alias.sock");
    let active = DaemonConfig {
        transport: DaemonTransport::UnixSocket {
            path: active_path.clone(),
        },
        ..DaemonConfig::default()
    };
    let equivalent = DaemonConfig {
        transport: DaemonTransport::UnixSocket {
            path: equivalent_path,
        },
        ..DaemonConfig::default()
    };
    let alias = DaemonConfig {
        transport: DaemonTransport::UnixSocket {
            path: alias_path,
        },
        ..DaemonConfig::default()
    };
    assert!(
        !active_path.exists(),
        "the spelling comparison must not require the socket path to exist"
    );
    assert!(
        crate::transport_comparator(&document(&active), &document(&equivalent), &path)
            .expect("nonexistent lexical path spellings compare without I/O"),
        "component-equivalent Unix paths must be restart-equivalent"
    );
    assert!(
        !crate::transport_comparator(&document(&active), &document(&alias), &path)
            .expect("lexically different paths compare"),
        "a lexical alias, including a symlink target spelling, must remain restart-pending"
    );
}

#[tokio::test]
async fn schema_equivalent_transport_change_applies_without_rebinding() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    assert_eq!(
        scope.config_store().restart_required_paths(),
        vec![transport_path()],
        "init must register exactly the daemon transport restart marker"
    );
    let bound = extension.bound_endpoint().expect("bound endpoint");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let mut reloaded = scope
        .event_bus()
        .subscribe(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut restart_required = scope
        .event_bus()
        .subscribe(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");

    let candidate = root_document(json!({
        "frontend": {
            "daemon": {
                "transport": {
                    "port": 0,
                    "type": "tcp_loopback",
                    "future_transport_field": { "ignored": true },
                },
                "max_connections": 8,
                "max_frame_bytes": 16 * 1024,
                "max_requests_per_second": 20,
                "max_request_burst": 40,
                "schedules": [],
                "future_section_field": "ignored",
            }
        }
    }));
    let outcome = scope
        .config_store()
        .propose_reload(&scope, candidate)
        .await
        .expect("schema-equivalent transport change must apply");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    let event = tokio::time::timeout(Duration::from_millis(100), reloaded.recv())
        .await
        .expect("raw-only change must emit config.reloaded")
        .expect("reload channel open");
    assert_eq!(event.payload.new_version, 2);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), restart_required.recv())
            .await
            .is_err(),
        "a raw-only equivalent change must not report restart pending"
    );
    assert_eq!(extension.bound_endpoint().as_ref(), Some(&bound));
    assert_eq!(
        client.health().await["result"]["status"].as_str(),
        Some("ok"),
        "the existing connection must remain usable"
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn normalized_transport_difference_stays_pending_and_keeps_the_listener() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    let bound = extension.bound_endpoint().expect("bound endpoint");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let mut reloaded = scope
        .event_bus()
        .subscribe(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut restart_required = scope
        .event_bus()
        .subscribe(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");

    let desired = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 1 },
        ..config.clone()
    };
    let outcome = scope
        .config_store()
        .propose_reload(&scope, document(&desired))
        .await
        .expect("a schema-valid transport change is pending, not rejected");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, vec![transport_path()]);
    let event = tokio::time::timeout(Duration::from_millis(100), restart_required.recv())
        .await
        .expect("pending transport must emit config.restart_required")
        .expect("restart channel open");
    assert_eq!(event.payload.version, 1);
    assert_eq!(event.payload.pending_paths, vec![transport_path()]);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), reloaded.recv())
            .await
            .is_err(),
        "a pending transport must not emit config.reloaded"
    );
    assert_eq!(extension.bound_endpoint().as_ref(), Some(&bound));
    assert_eq!(
        extension.active_config_for_test().transport,
        config.transport,
        "a pending transport must not replace the active transport"
    );
    assert_eq!(
        client.health().await["result"]["status"].as_str(),
        Some("ok"),
        "a pending transport must not disturb existing connections"
    );

    let outcome = scope
        .config_store()
        .propose_reload(&scope, document(&config))
        .await
        .expect("reverting the transport clears pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, 1);
    assert!(outcome.pending_paths.is_empty());
    let event = tokio::time::timeout(Duration::from_millis(100), restart_required.recv())
        .await
        .expect("reverting must publish the cleared pending set")
        .expect("restart channel open");
    assert!(event.payload.pending_paths.is_empty());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), reloaded.recv())
            .await
            .is_err(),
        "reverting to the active transport changes no effective state"
    );
    assert_eq!(extension.bound_endpoint().as_ref(), Some(&bound));
    assert_eq!(
        client.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn present_section_without_transport_is_rejected_by_schema_validation() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    let bound = extension.bound_endpoint().expect("bound endpoint");

    let mut failed = scope
        .event_bus()
        .subscribe(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let candidate = root_document(json!({
        "frontend": {
            "daemon": {
                "max_connections": 8,
                "max_frame_bytes": 16 * 1024,
                "max_requests_per_second": 20,
                "max_request_burst": 40,
                "schedules": [],
            }
        }
    }));
    let error = scope
        .config_store()
        .propose_reload(&scope, candidate)
        .await
        .expect_err("a present section must declare its transport");
    match error {
        CoreError::ConfigReloadRejected { reason } => assert!(
            reason.contains("transport"),
            "unexpected validation rejection: {reason}"
        ),
        other => panic!("unexpected reload error: {other}"),
    }
    let event = tokio::time::timeout(Duration::from_millis(100), failed.recv())
        .await
        .expect("schema rejection must emit config.reload.failed")
        .expect("failure channel open");
    assert_eq!(event.payload.active_version, 1);
    assert!(
        event.payload.reason.contains("transport"),
        "unexpected failure reason: {}",
        event.payload.reason
    );
    assert_eq!(scope.config().version(), 1);
    assert!(scope.config_store().pending_restart_paths().is_empty());
    assert_eq!(extension.bound_endpoint().as_ref(), Some(&bound));
}

#[cfg(unix)]
#[tokio::test]
async fn unix_transport_lexical_equivalence_applies_and_aliases_stay_pending() {
    let directory = tempfile::tempdir().expect("unique tempdir");
    let path = directory.path().join("rcode-daemon.sock");
    let config = DaemonConfig {
        transport: DaemonTransport::UnixSocket { path: path.clone() },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    assert_eq!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Unix(path.clone()))
    );
    assert!(path.exists(), "init binds the configured socket path");

    let lexical_equivalent = std::path::PathBuf::from(format!(
        "{}//{}//",
        path.parent().expect("socket parent").display(),
        path.file_name()
            .expect("socket file name")
            .to_string_lossy()
    ));
    let mut candidate = document(&config);
    daemon_section_mut(&mut candidate)
        .get_mut("transport")
        .expect("transport object")
        .as_object_mut()
        .expect("transport object")
        .insert("path".to_string(), json!(lexical_equivalent.to_string_lossy()));
    let outcome = scope
        .config_store()
        .propose_reload(&scope, candidate)
        .await
        .expect("a lexically equal Unix path must apply");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Unix(path.clone()))
    );
    assert!(
        path.exists(),
        "an equivalent spelling must not rebind, create, or unlink the socket"
    );

    let alias = directory.path().join("rcode-daemon-alias.sock");
    std::os::unix::fs::symlink(&path, &alias).expect("create symlink alias");
    let mut candidate = document(&config);
    daemon_section_mut(&mut candidate)
        .get_mut("transport")
        .expect("transport object")
        .as_object_mut()
        .expect("transport object")
        .insert("path".to_string(), json!(alias.to_string_lossy()));
    let outcome = scope
        .config_store()
        .propose_reload(&scope, candidate)
        .await
        .expect("a schema-valid alias transport is pending, not rejected");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert_eq!(outcome.pending_paths, vec![transport_path()]);
    assert_eq!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Unix(path.clone()))
    );
    assert!(path.exists());
    assert_eq!(
        std::fs::read_link(&alias).expect("alias target"),
        path,
        "the symlink alias must not be canonicalized into restart equivalence"
    );

    let other = directory.path().join("rcode-daemon-other.sock");
    let mut candidate = document(&config);
    daemon_section_mut(&mut candidate)
        .get_mut("transport")
        .expect("transport object")
        .as_object_mut()
        .expect("transport object")
        .insert("path".to_string(), json!(other.to_string_lossy()));
    let outcome = scope
        .config_store()
        .propose_reload(&scope, candidate)
        .await
        .expect("another schema-valid path stays pending, not rejected");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert_eq!(outcome.pending_paths, vec![transport_path()]);
    assert_eq!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Unix(path.clone()))
    );
    assert!(
        !other.exists(),
        "a pending transport must not create or bind its socket path"
    );

    let mut revert = document(&config);
    daemon_section_mut(&mut revert)
        .get_mut("transport")
        .expect("transport object")
        .as_object_mut()
        .expect("transport object")
        .insert("path".to_string(), json!(lexical_equivalent.to_string_lossy()));
    let outcome = scope
        .config_store()
        .propose_reload(&scope, revert)
        .await
        .expect("reverting to the active raw spelling clears pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Unix(path.clone()))
    );
    assert!(path.exists());

    extension.shutdown(&scope).await.expect("shutdown daemon");
    assert!(!path.exists(), "shutdown unlinks the bound socket path");
    assert!(
        std::fs::symlink_metadata(&alias).is_ok(),
        "shutdown must not touch a symlink alias"
    );
}

#[test]
fn shared_only_frontend_and_legacy_namespace_use_daemon_defaults() {
    let scope = Scope::new_root(root_document(json!({
        "frontend": {
            "top_status_bar": ["{session}"],
            "status_bar": [],
            "turn_footer": [],
        },
        "frontend_daemon": {
            "transport": { "type": "tcp_loopback", "port": 1234 },
            "max_connections": 8,
            "max_frame_bytes": 4096,
            "max_requests_per_second": 30,
            "max_request_burst": 60,
        }
    })));
    let config = crate::config_from_snapshot(
        &scope.config(),
        &rcode_core::ConfigResolutionContext::new(None),
    )
    .expect("shared-only frontend must leave the daemon config absent");
    assert_eq!(config.as_ref(), &DaemonConfig::default());
}

#[test]
fn present_daemon_child_requires_transport_and_all_four_limits() {
    let context = rcode_core::ConfigResolutionContext::new(None);
    for field in [
        "transport",
        "max_connections",
        "max_frame_bytes",
        "max_requests_per_second",
        "max_request_burst",
    ] {
        let mut section = serde_json::to_value(DaemonConfig::default())
            .expect("serialize default daemon config");
        section
            .as_object_mut()
            .expect("daemon config object")
            .remove(field);
        assert!(
            crate::resolve_config(&section, &context).is_err(),
            "a present daemon child missing {field} must fail deserialization"
        );
    }
}
// --- DMN-API-01/02: factory identity, defaults, and init-time validation ---

#[test]
fn factory_reports_identity_ordering_and_defaults() {
    let extension = create_extension().expect("extension factory");
    assert_eq!(extension.name(), "frontend_daemon");
    assert!(extension.depends_on().is_empty());
    assert_eq!(
        extension.after(),
        &["config_loader", "agent_runtime"][..]
    );

    let default = DaemonConfig::default();
    assert_eq!(
        default.transport,
        DaemonTransport::TcpLoopback { port: 7878 }
    );
    assert_eq!(default.max_connections, 64);
    assert_eq!(default.max_frame_bytes, 1_048_576);
    assert_eq!(default.max_requests_per_second, 20);
    assert_eq!(default.max_request_burst, 40);
    assert!(default.schedules.is_empty());
}

#[tokio::test]
async fn invalid_initial_configuration_is_rejected_before_binding() {
    let valid = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 4,
        max_frame_bytes: 4096,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };

    let mut zero_connections = valid.clone();
    zero_connections.max_connections = 0;
    assert_init_error(zero_connections, "max_connections").await;

    let mut small_frames = valid.clone();
    small_frames.max_frame_bytes = 1023;
    assert_init_error(small_frames, "max_frame_bytes").await;

    let mut zero_rate = valid.clone();
    zero_rate.max_requests_per_second = 0;
    assert_init_error(zero_rate, "max_requests_per_second").await;

    let mut zero_burst = valid.clone();
    zero_burst.max_request_burst = 0;
    assert_init_error(zero_burst, "max_request_burst").await;

    let mut bad_schedule = valid;
    bad_schedule.schedules.push(ScheduledTrigger {
        id: "bad".to_string(),
        session_id: "session".to_string(),
        interval_secs: 0,
        prompt: "prompt".to_string(),
        enabled: true,
    });
    assert_init_error(bad_schedule, "interval_secs").await;
}

async fn assert_init_error(config: DaemonConfig, expected_field: &str) {
    let scope = Scope::new_root(document(&config));
    let extension = FrontendDaemonExtension::new();
    let error = extension
        .init(&scope)
        .await
        .expect_err("invalid daemon configuration must fail init");
    match error {
        CoreError::Config(message) => assert!(
            message.contains(expected_field),
            "unexpected validation message: {message}"
        ),
        other => panic!("unexpected init error: {other}"),
    }
    assert_eq!(extension.bound_endpoint(), None);
}

// --- DMN-API-05 / DMN-ACC-11: graceful ingress sealing and producer/observer drain ---

/// Runtime whose completion is gated, so `DrainProducers` can be observed while an admitted
/// `turn.submit` is still awaiting its normal outcome (no cancellation, no synthetic events).
fn spawn_gated_runtime(
    scope: &Scope,
) -> (tokio::task::JoinHandle<()>, Arc<Notify>, Arc<Semaphore>) {
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("subscribe turn submissions");
    let root = scope.clone();
    let admitted = Arc::new(Notify::new());
    let release = Arc::new(Semaphore::new(0));
    let admitted_handle = Arc::clone(&admitted);
    let release_handle = Arc::clone(&release);
    let runtime = tokio::spawn(async move {
        while let Some(envelope) = submitted.recv().await {
            let event = envelope.payload;
            admitted_handle.notify_one();
            let Ok(permit) = release_handle.acquire().await else {
                return;
            };
            permit.forget();
            let event_scope = root.fork();
            let completed = TurnCompletedEvent {
                session_id: event.session_id.clone(),
                agent_id: AgentId::new(format!("agent-{}", event.session_id.0)),
                turn_id: event.turn_id.clone(),
                status: TurnCompletionStatus::Completed,
                final_content: Some("gated completion".to_string()),
                error: None,
                total_usage: TokenUsage::default(),
                turn_metrics: None,
            };
            if event_scope
                .event_bus()
                .publish(
                    &topics::SESSION_TURN_COMPLETED,
                    &event_scope,
                    "test_runtime",
                    None,
                    completed,
                )
                .await
                .is_err()
            {
                return;
            }
        }
    });
    (runtime, admitted, release)
}

#[tokio::test]
async fn stop_ingress_seals_admission_and_drain_producers_flushes_the_admitted_turn() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 4,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let scope = Scope::new_root(document(&config));
    scope
        .register_service::<dyn SessionController>(Arc::new(MockController::default()))
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    let addr = tcp_endpoint(extension.as_ref());
    let (runtime, admitted, release) = spawn_gated_runtime(&scope);
    let run_task = spawn_run(&extension, &scope);

    let mut client = tcp_client(addr).await;
    let session_id = client.create_session("drain").await;
    let turn_request = client
        .send_request(
            "turn.submit",
            json!({ "session_id": session_id, "input": "gated" }),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), admitted.notified())
        .await
        .expect("admitted turn must reach the runtime");

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress");

    // Post-seal frame and new-connection refusal are proven deterministically by
    // `stop_ingress_refuses_post_seal_frames_and_new_connections`; this test keeps its focus
    // on the admitted turn's real completion and response flush.
    let drain_extension = Arc::clone(&extension);
    let drain_scope = scope.clone();
    let drain = tokio::spawn(async move {
        drain_extension
            .quiesce(&drain_scope, QuiescePhase::DrainProducers)
            .await
    });

    release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), drain)
        .await
        .expect("DrainProducers timed out")
        .expect("DrainProducers task panicked")
        .expect("DrainProducers");

    // The admitted turn completed normally and its response was flushed during the drain.
    let (response, _) = client.read_until_response(turn_request).await;
    assert_eq!(response["result"]["status"].as_str(), Some("completed"));

    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("DrainObservers");
    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
    runtime.abort();
}

#[tokio::test]
async fn stop_ingress_stops_scheduled_triggers_and_a_reload_cannot_reopen_admission() {
    let mut config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 4,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: vec![ScheduledTrigger {
            id: "job".to_string(),
            session_id: "scheduler-session".to_string(),
            interval_secs: 1,
            prompt: "before seal".to_string(),
            enabled: true,
        }],
    };
    let scope = Scope::new_root(document(&config));
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("subscribe turn submissions");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    let run_task = spawn_run(&extension, &scope);

    let first = tokio::time::timeout(Duration::from_secs(5), submitted.recv())
        .await
        .expect("scheduled submission timed out")
        .expect("turn submission channel closed");
    assert_eq!(first.payload.input, "before seal");

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress");

    // A hot reload is committed after the latch. `DrainProducers` joins the scheduler task;
    // once it returns, the scheduler generation and every trigger timer are gone, so the
    // reloaded `schedules` list can never publish (`DMN-API-05`). The timeout is only a
    // failure guard for the positive drain completion, not evidence of absence.
    config.schedules[0].prompt = "after seal".to_string();
    let outcome = scope
        .config_store()
        .propose_reload(&scope, document(&config))
        .await
        .expect("valid daemon reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    tokio::time::timeout(
        Duration::from_secs(5),
        extension.quiesce(&scope, QuiescePhase::DrainProducers),
    )
    .await
    .expect("DrainProducers must join the stopped scheduler")
    .expect("DrainProducers");

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

/// Post-seal frames and connections are refused without an arbitrary quiet-period wait.
///
/// The handler gate is a positive barrier: if any post-seal request were admitted, its
/// spawned handler would park at the gate before dispatch and leave an `entered` permit. The
/// engine-equivalent run completion is the teardown barrier that closes both connections; a
/// dispatched-but-cancelled frame would still have entered the gate first.
#[tokio::test]
async fn stop_ingress_refuses_post_seal_frames_and_new_connections() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let scope = Scope::new_root(document(&config));
    scope
        .register_service::<dyn SessionController>(Arc::new(MockController::default()))
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);

    let mut client = tcp_client(addr).await;
    let _session = client.create_session("post-seal").await;

    // Installed only after setup completed; every later spawned request handler parks first.
    let gate = TestDispatchGate::new();
    extension.set_handler_dispatch_gate_for_test(Arc::clone(&gate));

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress");
    extension
        .quiesce(&scope, QuiescePhase::DrainProducers)
        .await
        .expect("DrainProducers without admitted work");

    // A frame written on the already-established connection after the latch.
    let _post_seal_request = client.send_request("session.list", json!({})).await;
    // A connection that completes against the still-bound listener after the latch.
    let mut late = tcp_client(addr).await;
    let _late_request = late.send_request("health", json!({})).await;

    // Engine-equivalent teardown barrier: run completion closes the listener and both
    // connections. No wall-clock quiet period is used as evidence.
    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");

    assert_eq!(
        gate.entered.available_permits(),
        0,
        "a post-seal frame was admitted and reached a spawned handler"
    );
    client.assert_closed_without_frame().await;
    late.assert_closed_without_frame().await;
}

/// Unix transport uses the same listener admission latch as TCP; a post-seal client that
/// completes against the still-bound socket enters the backlog but never a daemon handler.
#[cfg(unix)]
#[tokio::test]
async fn stop_ingress_refuses_post_seal_unix_connection() {
    let directory = tempfile::tempdir().expect("unique tempdir");
    let path = directory.path().join("rcode-daemon-post-seal.sock");
    let config = DaemonConfig {
        transport: DaemonTransport::UnixSocket { path: path.clone() },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let scope = Scope::new_root(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    let run_task = spawn_run(&extension, &scope);

    let stream = UnixStream::connect(&path)
        .await
        .expect("connect initial unix daemon");
    let (reader, writer) = tokio::io::split(stream);
    let mut client = JsonClient::new(reader, writer);
    assert_eq!(
        client.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    let gate = TestDispatchGate::new();
    extension.set_handler_dispatch_gate_for_test(Arc::clone(&gate));

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress");
    extension
        .quiesce(&scope, QuiescePhase::DrainProducers)
        .await
        .expect("DrainProducers without admitted work");

    let late = UnixStream::connect(&path)
        .await
        .expect("the sealed unix listener remains bound until teardown");
    let (reader, writer) = tokio::io::split(late);
    let mut late = JsonClient::new(reader, writer);
    let _late_request = late.send_request("health", json!({})).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
    assert!(!path.exists(), "run teardown must unlink the unix socket");
    assert_eq!(
        gate.entered.available_permits(),
        0,
        "a post-seal unix frame was admitted and reached a spawned handler"
    );
    client.assert_closed_without_frame().await;
    late.assert_closed_without_frame().await;
}

/// `DrainObservers` forwards queued lifecycle and status observer events.
///
/// `#[tokio::test]` uses the current-thread runtime, and publishing these observer events does
/// not yield; both envelopes are therefore queued when `DrainObservers` sends its control
/// message. The forwarder is biased to the control branch, so its `DrainObservers` handler
/// performs the actual observer-drain pass.
#[tokio::test]
async fn drain_observers_drains_queued_session_lifecycle_notifications() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let scope = Scope::new_root(document(&config));
    scope
        .register_service::<dyn SessionController>(Arc::new(MockController::default()))
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);

    let mut client = tcp_client(addr).await;
    let session_id = client.create_session("drain-observers").await;

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress");
    extension
        .quiesce(&scope, QuiescePhase::DrainProducers)
        .await
        .expect("DrainProducers");

    // No await yields to the forwarder between these publications and `DrainObservers`, so
    // both observer envelopes are still queued when the phase starts.
    scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &scope,
            "drain_observer_test",
            None,
            SessionCreatedEvent {
                meta: session_meta(&session_id),
                scope_id: scope.id(),
            },
        )
        .await
        .expect("publish queued session.created");
    scope
        .event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            &scope,
            "drain_observer_test",
            None,
            SessionClosedEvent {
                session_id: SessionId::new(session_id.clone()),
                reason: "drain-window".to_string(),
            },
        )
        .await
        .expect("publish queued session.closed");

    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("DrainObservers");

    let created = client.read_next_frame().await;
    assert_session_notification(&created, "session.created", &session_id);
    let created_status = client.read_next_frame().await;
    assert_status_notification(&created_status, Some(&session_id), None);
    let closed = client.read_next_frame().await;
    assert_session_notification(&closed, "session.closed", &session_id);
    let closed_status = client.read_next_frame().await;
    assert_status_notification(&closed_status, Some(&session_id), None);

    // Teardown closes the connection; no notification is replayed or fabricated afterwards.
    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
    client.assert_closed_without_frame().await;
}

/// StopIngress must return while a scheduled publication is parked after admission, and
/// DrainProducers must wait for that same admitted publication before it returns. Paused
/// virtual time advances only to the scheduler's real 1s tick; no wall-clock sleep is used.
#[tokio::test(start_paused = true)]
async fn stop_ingress_returns_before_an_admitted_schedule_publication_and_drain_joins_it() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 4,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: vec![ScheduledTrigger {
            id: "drain-schedule".to_string(),
            session_id: "scheduled-session".to_string(),
            interval_secs: 1,
            prompt: "scheduled-drain".to_string(),
            enabled: true,
        }],
    };
    let scope = Scope::new_root(document(&config));
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("subscribe scheduled turns");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");

    let schedule_gate = TestDispatchGate::new();
    extension.set_schedule_dispatch_gate_for_test(Arc::clone(&schedule_gate));
    let drain_entered = Arc::new(Semaphore::new(0));
    extension.set_drain_entered_for_test(Arc::clone(&drain_entered));
    let run_task = spawn_run(&extension, &scope);

    // With paused time the runtime advances to the scheduler's real 1s interval. The tick
    // parks after `try_admit` and before the publication future, holding its producer permit.
    tokio::time::timeout(Duration::from_secs(5), schedule_gate.entered.acquire())
        .await
        .expect("scheduled tick did not reach the post-admission gate")
        .expect("schedule dispatch gate closed")
        .forget();

    // The parked publication is admitted work. StopIngress completing is positive evidence
    // that it did not wait; 100ms virtual is only a failure guard and is below the next 1s tick.
    tokio::time::timeout(
        Duration::from_millis(100),
        extension.quiesce(&scope, QuiescePhase::StopIngress),
    )
    .await
    .expect("StopIngress waited for the parked schedule publication")
    .expect("StopIngress");

    let drain_extension = Arc::clone(&extension);
    let drain_scope = scope.clone();
    let mut drain = Box::pin(tokio::spawn(async move {
        drain_extension
            .quiesce(&drain_scope, QuiescePhase::DrainProducers)
            .await
    }));
    tokio::time::timeout(Duration::from_millis(100), drain_entered.acquire())
        .await
        .expect("DrainProducers did not start")
        .expect("drain entry signal closed")
        .forget();
    // One explicit poll after the entry barrier: the drain started but must be pending on the
    // publication still parked at the schedule gate.
    assert_pending_once(drain.as_mut());

    schedule_gate.proceed.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), drain.as_mut())
        .await
        .expect("DrainProducers did not join the released schedule publication")
        .expect("DrainProducers task panicked")
        .expect("DrainProducers");

    let scheduled = tokio::time::timeout(Duration::from_secs(5), submitted.recv())
        .await
        .expect("joined schedule publication was not delivered")
        .expect("turn submission channel closed");
    // The publication was admitted before the latch, so it completes and is delivered after
    // `StopIngress`; the pre-admission trigger path is covered by the existing scheduler-fencing
    // test (`DMN-DEC-07`, `DMN-ACC-11`).
    assert_eq!(scheduled.payload.input, "scheduled-drain");
    assert_eq!(scheduled.payload.source_frontend, "frontend_daemon");

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

/// An admitted handler must still complete and flush after the virtual clock passes the real,
/// unmodified 5-second per-layer teardown cap. DrainProducers is proven pending before and
/// after the advance, then released and observed through a real JSON-RPC response.
#[tokio::test(start_paused = true)]
async fn admitted_turn_completes_after_virtual_time_exceeds_the_5s_teardown_cap() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let scope = Scope::new_root(document(&config));
    scope
        .register_service::<dyn SessionController>(Arc::new(MockController::default()))
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    let addr = tcp_endpoint(extension.as_ref());
    let runtime = spawn_fake_runtime(&scope, 0, false);
    let run_task = spawn_run(&extension, &scope);

    let mut client = tcp_client(addr).await;
    let session_id = client.create_session("virtual-time").await;

    let handler_gate = TestDispatchGate::new();
    extension.set_handler_dispatch_gate_for_test(Arc::clone(&handler_gate));
    let turn_request = client
        .send_request(
            "turn.submit",
            json!({ "session_id": session_id, "input": "virtual-time" }),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), handler_gate.entered.acquire())
        .await
        .expect("admitted turn did not reach the pre-handler gate")
        .expect("handler dispatch gate closed")
        .forget();

    tokio::time::timeout(
        Duration::from_millis(100),
        extension.quiesce(&scope, QuiescePhase::StopIngress),
    )
    .await
    .expect("StopIngress waited for the parked handler")
    .expect("StopIngress");

    let drain_entered = Arc::new(Semaphore::new(0));
    extension.set_drain_entered_for_test(Arc::clone(&drain_entered));
    let drain_extension = Arc::clone(&extension);
    let drain_scope = scope.clone();
    let mut drain = Box::pin(tokio::spawn(async move {
        drain_extension
            .quiesce(&drain_scope, QuiescePhase::DrainProducers)
            .await
    }));
    tokio::time::timeout(Duration::from_millis(100), drain_entered.acquire())
        .await
        .expect("DrainProducers did not start")
        .expect("drain entry signal closed")
        .forget();
    assert_pending_once(drain.as_mut());

    // Advance the actual unmodified virtual clock six seconds: past the shipped 5s teardown
    // cap. A private drain timeout would complete the JoinHandle here.
    tokio::time::advance(Duration::from_secs(6)).await;
    assert_pending_once(drain.as_mut());

    handler_gate.proceed.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), drain.as_mut())
        .await
        .expect("DrainProducers did not finish after the handler release")
        .expect("DrainProducers task panicked")
        .expect("DrainProducers");

    let (response, _) = client.read_until_response(turn_request).await;
    assert_eq!(response["result"]["status"].as_str(), Some("completed"));
    assert_eq!(
        response["result"]["final_content"].as_str(),
        Some("final-session-1")
    );
    assert!(response["result"]["error"].is_null());

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
    runtime.abort();
}

// --- DMN-ACC-12 / DMN-EXC-02: real cross-extension drain-window regression ---

/// Controlled child configuration for the DMN-ACC-12 composition (`DMN-ACC-12`, `DMN-EXC-02`).
///
/// Both extension sections are complete because a present section deserializes as the full
/// configuration type. The watcher is disabled so only the gated programmatic `config.reload`
/// can commit the second revision.
fn dmn_acc_12_config(revision: u64) -> String {
    format!(
        r#"
[config_loader]
watch_enabled = false
debounce_ms = 20

[agent_runtime]
default_provider = "mock"
default_model = "mock-model"
request_timeout_ms = 5000
max_retries = 0
stream_responses = false
max_tool_iterations = 1
max_concurrent_sessions = 8
max_subagent_depth = 3
max_concurrent_subagents = 4
tool_batch_timeout_ms = 5000
auto_create_session = false
mailbox_capacity = 32

[frontend.daemon]
transport = {{ type = "tcp_loopback", port = 0 }}
max_connections = 8
max_frame_bytes = 1048576
max_requests_per_second = 10000
max_request_burst = 10000
schedules = []

[dmn_acc_12]
revision = {revision}
"#
    )
}

/// Protocol-only text provider; no provider/tool crate is linked (`DMN-EXC-02`).
#[derive(Default)]
struct MockTextProvider {
    calls: AtomicU64,
}

#[async_trait::async_trait]
impl LlmProvider for MockTextProvider {
    fn id(&self) -> &str {
        "mock"
    }

    async fn complete(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmResponse> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(LlmResponse {
            message: DialogMessage::assistant("dmn-acc-12-mock-completion", Vec::new(), 1),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage {
                input_tokens: 1,
                output_tokens: 2,
                ..TokenUsage::default()
            },
            request_output_duration_ns: None,
            extra: serde_json::Map::new(),
        })
    }

    async fn stream(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::External {
            extension: "dmn_acc_12_mock".to_string(),
            message: "streaming is disabled by the deterministic composition".to_string(),
        })
    }
}

/// Delegating extension wrapper that signals only after a real `StopIngress` callback returns.
///
/// Identity, ordering hints, and checkpoint participation are preserved verbatim so the engine
/// graph still sees the real `agent_runtime`/`config_loader` edges and the real participant.
struct StopIngressProbe {
    inner: Arc<dyn Extension>,
    completed: Arc<Semaphore>,
    completions: Arc<AtomicU64>,
}

impl StopIngressProbe {
    fn new(
        inner: Arc<dyn Extension>,
        completed: Arc<Semaphore>,
        completions: Arc<AtomicU64>,
    ) -> Self {
        Self {
            inner,
            completed,
            completions,
        }
    }
}

#[async_trait::async_trait]
impl Extension for StopIngressProbe {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn depends_on(&self) -> &[&str] {
        self.inner.depends_on()
    }

    fn after(&self) -> &[&str] {
        self.inner.after()
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        self.inner.checkpoint_participation()
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        self.inner.init(scope).await
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        self.inner.post_init(scope).await
    }

    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        self.inner.quiesce(scope, phase).await?;
        if phase == QuiescePhase::StopIngress {
            self.completions.fetch_add(1, Ordering::SeqCst);
            self.completed.add_permits(1);
        }
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        self.inner.run(scope).await
    }

    async fn shutdown(&self, scope: &Scope) -> CoreResult<()> {
        self.inner.shutdown(scope).await
    }
}

/// `InMemoryCheckpointBackend` behind a stage gate, so the test can hold checkpoint commit
/// while proving both drained responses were already flushed (`DMN-ACC-12`).
struct StageGatedCheckpointBackend {
    inner: Arc<InMemoryCheckpointBackend>,
    entered: Arc<Semaphore>,
    proceed: Arc<Semaphore>,
}

#[async_trait::async_trait]
impl CheckpointBackend for StageGatedCheckpointBackend {
    async fn load_latest(&self) -> CoreResult<Option<CheckpointData>> {
        self.inner.load_latest().await
    }

    async fn stage(
        &self,
        data: CheckpointData,
        expected_participants: &[String],
        deadline: Option<tokio::time::Instant>,
    ) -> CoreResult<Box<dyn CheckpointStaging>> {
        let staging = self
            .inner
            .stage(data, expected_participants, deadline)
            .await?;
        self.entered.add_permits(1);
        let permit = self.proceed.acquire().await.map_err(|_| {
            CoreError::Checkpoint("DMN-ACC-12 checkpoint stage gate closed".to_string())
        })?;
        permit.forget();
        Ok(staging)
    }
}

/// Parent half of the real child-process regression (`DMN-ACC-12`).
///
/// The test binary is re-executed by exact test name with an `env_clear`-equivalent environment
/// and a private working directory; only the temporary `RCODE_CONFIG` selector crosses into the
/// child. Neither process reads the tester's live configuration (`CTR-INV-07`, `DMN-EXC-02`).
#[test]
fn dmn_acc_12_real_composition_drain_window() {
    let config_dir = tempfile::tempdir().expect("unique child config directory");
    let config_path = config_dir.path().join("config.toml");
    std::fs::write(&config_path, dmn_acc_12_config(1)).expect("write initial child config");
    let child_cwd = tempfile::tempdir().expect("unique child working directory");
    let current_exe = std::env::current_exe().expect("current test binary");

    let output = std::process::Command::new(current_exe)
        .arg("--exact")
        .arg("--ignored")
        .arg("--nocapture")
        .arg("--test-threads=1")
        .arg("tests::dmn_acc_12_real_composition_drain_window_helper")
        .env_clear()
        .env("RCODE_CONFIG", &config_path)
        .current_dir(child_cwd.path())
        .output()
        .expect("launch DMN-ACC-12 child helper");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "DMN-ACC-12 child helper failed with {}:\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );
    assert!(
        stdout.contains("DMN_ACC_12_OK version=2 revision=2"),
        "child did not report the committed reload window:\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    let committed = std::fs::read_to_string(&config_path).expect("read child-controlled config");
    assert!(
        committed.contains("revision = 2"),
        "child did not exercise the expected temporary config file: {committed}"
    );

    // Tempdir teardown removes the child-only config and cwd; the child itself has exited.
    drop(child_cwd);
    drop(config_dir);
}

/// Child half: composes the real daemon, agent runtime, and config loader with a protocol-only
/// text provider and a gated `InMemoryCheckpointBackend` (`DMN-ACC-12`).
///
/// Both request handlers are admitted and parked before `StopIngress`; the handler gate is
/// released only after the real agent-runtime and config-loader `StopIngress` callbacks have
/// completed. The parked turn and manual reload then run during `DrainProducers`, commit their
/// effects, and flush their responses before checkpoint commit.
#[tokio::test]
#[ignore = "launched by dmn_acc_12_real_composition_drain_window via current_exe"]
async fn dmn_acc_12_real_composition_drain_window_helper() {
    let config_path = std::env::var("RCODE_CONFIG")
        .expect("DMN-ACC-12 parent must supply the controlled RCODE_CONFIG selector");
    let config_path = std::path::PathBuf::from(config_path);
    assert!(
        config_path.is_absolute(),
        "the parent must supply an absolute controlled config path"
    );
    assert!(
        std::env::vars_os().all(|(name, _)| !name.to_string_lossy().starts_with("RCODE__")),
        "the controlled child must not inherit RCODE__ environment overrides"
    );
    assert!(
        std::env::var_os("HOME").is_none() && std::env::var_os("USERPROFILE").is_none(),
        "the controlled child must not inherit the tester's home directory"
    );

    let provider = Arc::new(MockTextProvider::default());
    let daemon = Arc::new(FrontendDaemonExtension::new());
    let agent_real = rcode_agent_runtime::create_extension().expect("real agent runtime factory");
    let loader_real = rcode_config_loader::create_extension().expect("real config loader factory");

    let agent_stop_ingress = Arc::new(Semaphore::new(0));
    let loader_stop_ingress = Arc::new(Semaphore::new(0));
    let stop_ingress_completions = Arc::new(AtomicU64::new(0));
    let agent = Arc::new(StopIngressProbe::new(
        agent_real,
        Arc::clone(&agent_stop_ingress),
        Arc::clone(&stop_ingress_completions),
    ));
    let loader = Arc::new(StopIngressProbe::new(
        loader_real,
        Arc::clone(&loader_stop_ingress),
        Arc::clone(&stop_ingress_completions),
    ));

    let backend = Arc::new(InMemoryCheckpointBackend::new());
    let stage_entered = Arc::new(Semaphore::new(0));
    let stage_proceed = Arc::new(Semaphore::new(0));
    let gated_backend = Arc::new(StageGatedCheckpointBackend {
        inner: Arc::clone(&backend),
        entered: Arc::clone(&stage_entered),
        proceed: Arc::clone(&stage_proceed),
    });

    let loader_extension: Arc<dyn Extension> = loader.clone();
    let agent_extension: Arc<dyn Extension> = agent.clone();
    let daemon_extension: Arc<dyn Extension> = daemon.clone();
    let engine = EngineBuilder::new()
        .register_arc(loader_extension)
        .expect("register the real config loader")
        .register_arc(agent_extension)
        .expect("register the real agent runtime")
        .register_arc(daemon_extension)
        .expect("register the real frontend daemon")
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .build()
        .expect("build the real composition");

    let root = engine.root_scope();
    let providers = Arc::new(ProviderRegistry::new());
    let provider_service: Arc<dyn LlmProvider> = provider.clone();
    providers
        .register(provider_service)
        .expect("register the text-only mock provider");
    root.register_service::<ProviderRegistry>(providers)
        .expect("register the provider registry");
    let backend_service: Arc<dyn CheckpointBackend> = gated_backend;
    root.register_service::<dyn CheckpointBackend>(backend_service)
        .expect("register the gated in-memory checkpoint backend");
    let mut submissions = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("subscribe to submitted turns");

    let engine = Arc::new(engine);
    engine.init().await.expect("initialize the real composition");
    assert_eq!(root.config().version(), 1);
    assert_eq!(
        root.config()
            .document()
            .get("dmn_acc_12")
            .and_then(|section| section.get("revision"))
            .and_then(Value::as_u64),
        Some(1)
    );

    let address = tcp_endpoint(daemon.as_ref());
    assert_eq!(address.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_ne!(address.port(), 0, "ephemeral port must be resolved during init");
    let run_engine = Arc::clone(&engine);
    let run_task = tokio::spawn(async move { run_engine.run().await });

    let mut client = tcp_client(address).await;
    // A health round-trip proves `run` (post-restore admission) is serving before requests.
    let health = client.health().await;
    assert_eq!(health["result"]["status"], "ok");
    assert_eq!(health["result"]["config_version"].as_u64(), Some(1));
    let session_id = client.create_session("dmn-acc-12").await;

    // The watcher is disabled, so this change is invisible until the gated manual reload runs.
    std::fs::write(&config_path, dmn_acc_12_config(2)).expect("write reload sentinel");

    // Install the shared pre-handler gate only after setup completed, then admit both requests.
    let gate = TestDispatchGate::new();
    daemon.set_handler_dispatch_gate_for_test(Arc::clone(&gate));
    let turn_request = client
        .send_request(
            "turn.submit",
            json!({ "session_id": session_id, "input": "drain-window" }),
        )
        .await;
    let reload_request = client.send_request("config.reload", json!({})).await;

    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(5), gate.entered.acquire())
            .await
            .expect("an admitted handler did not reach the pre-dispatch gate")
            .expect("handler dispatch gate closed")
            .forget();
    }
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        0,
        "a parked turn handler must not have reached the provider"
    );
    assert_eq!(
        root.config().version(),
        1,
        "a parked reload handler must not have started"
    );
    let mut parked_publications = 0;
    while tokio::time::timeout(Duration::ZERO, submissions.recv())
        .await
        .ok()
        .flatten()
        .is_some()
    {
        parked_publications += 1;
    }
    assert_eq!(
        parked_publications, 0,
        "a handler parked before StopIngress must not have published a turn"
    );

    root.request_shutdown();

    // Both real consumer callbacks complete while the producers remain parked. The daemon's
    // own StopIngress precedes them in the reverse topological order.
    tokio::time::timeout(Duration::from_secs(5), agent_stop_ingress.acquire())
        .await
        .expect("real agent-runtime StopIngress did not complete")
        .expect("agent-runtime probe closed")
        .forget();
    tokio::time::timeout(Duration::from_secs(5), loader_stop_ingress.acquire())
        .await
        .expect("real config-loader StopIngress did not complete")
        .expect("config-loader probe closed")
        .forget();
    assert_eq!(
        stop_ingress_completions.load(Ordering::SeqCst),
        2,
        "both real consumer StopIngress callbacks must complete before release"
    );
    assert!(
        !run_task.is_finished(),
        "the engine must still be draining admitted producers"
    );

    // Only now may the parked handlers start and run inside DrainProducers.
    gate.proceed.add_permits(2);

    let (responses, notifications) = client
        .read_until_responses(&[turn_request, reload_request])
        .await;
    let turn_response = responses
        .iter()
        .find(|frame| (*frame).get("id").and_then(Value::as_u64) == Some(turn_request))
        .expect("turn.submit response");
    let reload_response = responses
        .iter()
        .find(|frame| (*frame).get("id").and_then(Value::as_u64) == Some(reload_request))
        .expect("config.reload response");

    assert_eq!(turn_response["result"]["status"].as_str(), Some("completed"));
    assert_eq!(
        turn_response["result"]["final_content"].as_str(),
        Some("dmn-acc-12-mock-completion")
    );
    assert!(turn_response["result"]["error"].is_null());
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        1,
        "the admitted turn must call the real agent loop exactly once"
    );
    assert!(
        !notifications.iter().any(|frame| matches!(
            frame["method"].as_str(),
            Some("session.closed") | Some("turn.cancelled")
        )),
        "quiesce emitted a cancellation/lifecycle notification: {notifications:?}"
    );

    let reload_version = reload_response["result"]["version"]
        .as_u64()
        .expect("reload result version");
    assert_eq!(reload_response["result"]["status"].as_str(), Some("Applied"));
    assert_eq!(reload_version, 2);
    assert_eq!(reload_response["result"]["pending_paths"], json!([]));
    assert_eq!(root.config().version(), reload_version);
    assert_eq!(
        root.config()
            .document()
            .get("dmn_acc_12")
            .and_then(|section| section.get("revision"))
            .and_then(Value::as_u64),
        Some(2),
        "the real loader must commit the sentinel revision"
    );

    // Hold checkpoint commit until both flushed responses are observed; the run task cannot
    // have finished while staging is parked.
    tokio::time::timeout(Duration::from_secs(5), stage_entered.acquire())
        .await
        .expect("checkpoint staging did not begin")
        .expect("checkpoint stage gate closed")
        .forget();
    assert!(
        !run_task.is_finished(),
        "daemon responses must be flushed before checkpoint commit completes"
    );
    stage_proceed.add_permits(1);

    let joined = tokio::time::timeout(Duration::from_secs(10), run_task)
        .await
        .expect("graceful engine run timed out");
    joined
        .expect("engine run task panicked")
        .expect("graceful engine run failed");
    assert_eq!(backend.latest_generation(), Some(1));

    let mut submitted_turns = 0;
    while tokio::time::timeout(Duration::ZERO, submissions.recv())
        .await
        .ok()
        .flatten()
        .is_some()
    {
        submitted_turns += 1;
    }
    assert_eq!(
        submitted_turns, 1,
        "the daemon must publish exactly the one pre-admitted turn and nothing afterwards"
    );

    // The loader's DrainObservers seal must leave no further commit possible.
    let reloader = root
        .service::<dyn ConfigReloader>()
        .expect("the real loader service remains registered");
    let post_seal = reloader
        .reload_now()
        .await
        .expect_err("the final internal seal must refuse later programmatic reloads");
    match post_seal {
        CoreError::Cancelled => {}
        other => panic!("unexpected post-seal reload outcome: {other}"),
    }
    assert_eq!(root.config().version(), reload_version);

    println!("DMN_ACC_12_OK version={reload_version} revision=2 turn=completed generation=1");
}

// --- DMN-ACC-16 / DMN-API-02: typed config units and ExpandHome resolution ---

#[cfg(unix)]
#[tokio::test]
async fn unit_strings_and_expand_home_resolve_at_startup_without_mutating_raw_snapshot() {
    let home = tempfile::tempdir().expect("unique tempdir");
    let socket_path = home.path().join("daemon.sock");
    let raw = json!({
        "transport": { "type": "unix_socket", "path": "~/daemon.sock" },
        "max_connections": 4,
        "max_frame_bytes": "2KiB",
        "max_requests_per_second": 20,
        "max_request_burst": 40,
        "schedules": [{
            "id": "job",
            "session_id": "scheduler-session",
            "interval_secs": "2s",
            "prompt": "prompt",
            "enabled": true,
        }],
    });
    let scope = Scope::new_root(raw_daemon_document(raw));
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.set_home_dir_for_test(Some(home.path().to_path_buf()));
    extension.init(&scope).await.expect("init resolves typed config");

    assert_eq!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Unix(socket_path.clone()))
    );
    assert!(socket_path.exists(), "resolved socket path must be bound");

    let config = extension.active_config_for_test();
    assert_eq!(config.max_frame_bytes, 2 * 1024);
    assert_eq!(config.schedules[0].interval_secs, 2);

    let raw_section = scope
        .config()
        .raw_section("frontend")
        .and_then(|frontend| frontend.get("daemon"))
        .expect("raw daemon section")
        .clone();
    assert_eq!(raw_section["max_frame_bytes"], json!("2KiB"));
    assert_eq!(raw_section["schedules"][0]["interval_secs"], json!("2s"));
    assert_eq!(
        raw_section["transport"]["path"],
        json!("~/daemon.sock")
    );

    extension.shutdown(&scope).await.expect("shutdown daemon");
}

#[cfg(unix)]
#[tokio::test]
async fn missing_home_rejects_unix_path_expansion_value_free() {
    let raw = json!({
        "transport": { "type": "unix_socket", "path": "~/daemon.sock" },
        "max_connections": 4,
        "max_frame_bytes": 1024,
        "max_requests_per_second": 20,
        "max_request_burst": 40,
        "schedules": [],
    });
    let scope = Scope::new_root(raw_daemon_document(raw));
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.set_home_dir_for_test(None);
    let error = extension
        .init(&scope)
        .await
        .expect_err("a home expansion without home must fail");
    match error {
        CoreError::Config(reason) => {
            assert!(reason.contains("transport.path"));
            assert!(reason.contains("missing_home"));
            assert!(!reason.contains("~/daemon.sock"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert_eq!(extension.bound_endpoint(), None);
}

#[tokio::test]
async fn invalid_byte_size_reload_is_rejected_without_changing_the_active_snapshot() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 4,
        max_frame_bytes: 8 * 1024,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");

    let mut invalid = serde_json::to_value(config).expect("serialize daemon config");
    invalid["max_frame_bytes"] = json!("1.5KB");
    let error = scope
        .config_store()
        .propose_reload(&scope, raw_daemon_document(invalid))
        .await
        .expect_err("invalid units must be rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert!(reason.contains("max_frame_bytes"));
            assert!(reason.contains("invalid_syntax"));
            assert!(!reason.contains("1.5KB"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert_eq!(scope.config().version(), 1);

    extension.shutdown(&scope).await.expect("shutdown daemon");
}

#[test]
fn interval_duration_units_must_convert_exactly_to_whole_seconds() {
    let raw = json!({
        "transport": { "type": "tcp_loopback", "port": 0 },
        "max_frame_bytes": 1024,
        "max_connections": 4,
        "max_requests_per_second": 20,
        "max_request_burst": 40,
        "schedules": [{
            "id": "job",
            "session_id": "scheduler-session",
            "interval_secs": "500ms",
            "prompt": "prompt",
            "enabled": true,
        }],
    });
    let error = crate::resolve_config(&raw, &rcode_core::ConfigResolutionContext::new(None))
        .expect_err("sub-second intervals are not exactly representable in seconds");
    let reason = error.to_string();
    assert!(reason.contains("interval_secs"));
    assert!(reason.contains("inexact_conversion"));
}

#[cfg(unix)]
#[test]
fn transport_comparator_stays_lexical_and_ignores_hot_unit_string_fields() {
    let path = transport_path();
    let raw_home = json!({
        "transport": { "type": "unix_socket", "path": "~/daemon.sock" },
        "max_frame_bytes": 1024,
        "max_connections": 4,
        "max_requests_per_second": 20,
        "max_request_burst": 40,
        "schedules": [],
    });
    let raw_home_units = json!({
        "transport": { "type": "unix_socket", "path": "~/daemon.sock" },
        "max_frame_bytes": "1.5KB",
        "max_connections": 8,
        "max_requests_per_second": 30,
        "max_request_burst": 60,
        "schedules": [],
    });
    let mut absolute_spelling = raw_home.clone();
    absolute_spelling["transport"]["path"] = json!("/home/example/daemon.sock");
    let raw_home = raw_daemon_document(raw_home);
    assert!(
        crate::transport_comparator(
            &raw_home,
            &raw_daemon_document(raw_home_units),
            &path,
        )
        .expect("hot unit-string changes must not break transport comparison"),
        "raw spelling is equal and hot fields must be ignored"
    );

    assert!(
        !crate::transport_comparator(
            &raw_home,
            &raw_daemon_document(absolute_spelling),
            &path,
        )
        .expect("raw path spellings compare lexically"),
        "the comparator must not expand a leading home reference"
    );
}
